/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	// OpenUsageMeterIndexName indexes non-closed ResourceUsage objects by spec.meterRef
	// so periodic sweeps scan only active windows instead of full retention history.
	OpenUsageMeterIndexName = "metering.openUsageByMeter"

	defaultSecretNSFallback = "metering-system"

	controllerNameMeter   = "resourcemeter"
	controllerNameUsage   = "resourceusage"
	controllerNameSummary = "resourceusagesummary"

	conditionTypeReady           = "Ready"
	conditionTypePaused          = "Paused"
	conditionTypeOverlapDetected = "OverlapDetected"
	conditionTypeExported        = "Exported"

	reasonReconciled        = "Reconciled"
	reasonPaused            = "Paused"
	reasonActive            = "Active"
	reasonOverlappingMeters = "OverlappingMeters"
	reasonNoOverlap         = "NoOverlap"
	reasonWindowClosed      = "WindowClosed"
	reasonMetering          = "Metering"
	reasonExportSucceeded   = "ExportSucceeded"
	reasonExportFailed      = "ExportFailed"

	eventReasonOverlap          = "OverlappingMeters"
	eventReasonOwnerForbidden   = "OwnerResolutionForbidden"
	eventReasonNamespaceFlushed = "NamespaceFlushed"
	eventReasonBufferEvicted    = "SnapshotBufferEvicted"
	eventReasonExportFailed     = "ExportFailed"

	eventActionDetectOverlap   = "DetectOverlap"
	eventActionResolveOwner    = "ResolveOwner"
	eventActionFlushNamespace  = "FlushNamespace"
	eventActionEvictBuffer     = "EvictBuffer"
	eventActionExport          = "Export"
	metricResultSuccess        = "success"
	metricResultError          = "error"
	exportConfigSinkLabel      = "config"
	labelBoolTrue              = "true"
	labelBoolFalse             = "false"
	maxExportErrorBytes        = 1024
	exportBackoffBase          = 10 * time.Second
	exportBackoffMax           = 5 * time.Minute
	maxBoundedCachePerGen      = 16384
	maxSelectorCacheSize       = 1024
	ownerForbiddenEventTTL     = 10 * time.Minute
	volumeSnapshotAPIGroup     = "snapshot.storage.k8s.io"
	volumeSnapshotAPIVersion   = "v1"
	volumeSnapshotKind         = "VolumeSnapshot"
	volumeSnapshotListKind     = "VolumeSnapshotList"
	resourceClaimAPIGroup      = "resource.k8s.io"
	resourceClaimKind          = "ResourceClaim"
	resourceClaimV1            = "v1"
	resourceClaimV1Beta1       = "v1beta1"
	summaryKindName            = "ResourceUsageSummary"
	podEventNamespacePrefix    = "Pod/"
	pvcEventNamespacePrefix    = "PVC/"
	svcEventNamespacePrefix    = "Service/"
	vsEventNamespacePrefix     = "VolumeSnapshot/"
	nodeEventNamespacePrefix   = "Node/"
	rqEventNamespacePrefix     = "ResourceQuota/"
	nsFlushEventPrefix         = "NamespaceFlush/"

	fieldSpec                    = "spec"
	fieldStatus                  = "status"
	fieldDevices                 = "devices"
	fieldRequests                = "requests"
	fieldRequest                 = "request"
	fieldDevice                  = "device"
	fieldDeviceClassName         = "deviceClassName"
	fieldCount                   = "count"
	fieldName                    = "name"
	fieldDriver                  = "driver"
	fieldAllocation              = "allocation"
	fieldResults                 = "results"
	fieldReadyToUse              = "readyToUse"
	fieldRestoreSize             = "restoreSize"
	fieldVolumeSnapshotClassName = "volumeSnapshotClassName"
)

type selectorCacheKey struct {
	uid types.UID
	gen int64
}

type compiledMeterSelectors struct {
	nsSel  labels.Selector
	objSel labels.Selector
	err    error
}

type boundedCache[K comparable, V any] struct {
	mu        sync.RWMutex
	maxPerGen int
	curr      map[K]V
	prev      map[K]V
}

func newBoundedCache[K comparable, V any]() *boundedCache[K, V] {
	return &boundedCache[K, V]{
		maxPerGen: maxBoundedCachePerGen,
		curr:      make(map[K]V),
	}
}

func (c *boundedCache[K, V]) get(key K) (V, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if v, ok := c.curr[key]; ok {
		return v, true
	}
	if c.prev != nil {
		v, ok := c.prev[key]
		return v, ok
	}
	var zero V
	return zero, false
}

func (c *boundedCache[K, V]) set(key K, val V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.curr == nil {
		c.curr = make(map[K]V)
	}
	if len(c.curr) >= c.maxPerGen {
		c.prev = c.curr
		c.curr = make(map[K]V, c.maxPerGen)
	}
	c.curr[key] = val
}

func (c *boundedCache[K, V]) setIfAbsent(key K, val V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.curr != nil {
		if _, ok := c.curr[key]; ok {
			return
		}
	}
	if c.prev != nil {
		if _, ok := c.prev[key]; ok {
			return
		}
	}
	if c.curr == nil {
		c.curr = make(map[K]V)
	}
	if len(c.curr) >= c.maxPerGen {
		c.prev = c.curr
		c.curr = make(map[K]V, c.maxPerGen)
	}
	c.curr[key] = val
}

func (c *boundedCache[K, V]) delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.curr, key)
	if c.prev != nil {
		delete(c.prev, key)
	}
}

func recordEventf(
	recorder events.EventRecorder,
	regarding, related runtime.Object,
	eventType, reason, action, note string,
	args ...any,
) {
	if recorder == nil || regarding == nil {
		return
	}
	recorder.Eventf(regarding, related, eventType, reason, action, note, args...)
}

func exportRetryBackoff(attempts int32) time.Duration {
	shift := max(attempts-1, 0)
	if shift > 10 {
		shift = 10
	}
	backoff := exportBackoffBase << shift
	return min(backoff, exportBackoffMax)
}

func truncateError(msg string) string {
	trimmed := strings.TrimSpace(msg)
	if len(trimmed) <= maxExportErrorBytes {
		return trimmed
	}
	return trimmed[:maxExportErrorBytes-3] + "..."
}

func effectiveSecretNamespace(configured string) string {
	if ns := strings.TrimSpace(configured); ns != "" {
		return ns
	}
	return defaultSecretNSFallback
}

func makeSecretResolver(reader client.Reader, defaultNS string) exporter.SecretResolverFunc {
	fallbackNS := effectiveSecretNamespace(defaultNS)
	return func(ctx context.Context, ref meteringv1alpha1.SecretRef) (exporter.Credentials, error) {
		name := strings.TrimSpace(ref.Name)
		if name == "" {
			return exporter.Credentials{}, errors.New("secretRef.name is required")
		}
		ns := strings.TrimSpace(ref.Namespace)
		if ns == "" {
			ns = fallbackNS
		}
		var secret corev1.Secret
		if err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &secret); err != nil {
			return exporter.Credentials{}, err
		}
		return exporter.CredentialsFromSecretData(secret.Data), nil
	}
}

func exportRecordsToMeterSinks(
	ctx context.Context,
	reader client.Reader,
	defaultSecretNS string,
	meter *meteringv1alpha1.ResourceMeter,
	clusterName string,
	nowFn func() time.Time,
	records []exporter.ExportRecord,
) error {
	if len(records) == 0 || meter == nil || meter.Spec.Export == nil || !meter.Spec.Export.HasSinks() {
		return nil
	}
	sinks, err := exporter.BuildSinksFromExportSpec(
		ctx,
		meter.Spec.Export,
		makeSecretResolver(reader, defaultSecretNS),
	)
	if err != nil {
		metering.RecordExport(clusterName, meter.Name, exportConfigSinkLabel, metricResultError)
		return err
	}
	if len(sinks) == 0 {
		return nil
	}

	var errs []error
	for _, sink := range sinks {
		if sink == nil {
			continue
		}
		start := nowFn()
		sendErr := sink.Export(ctx, records)
		metering.ObserveExportDuration(sink.Name(), nowFn().Sub(start))
		if sendErr != nil {
			metering.RecordExport(clusterName, meter.Name, sink.Name(), metricResultError)
			errs = append(errs, fmt.Errorf("sink %s: %w", sink.Name(), sendErr))
		} else {
			metering.RecordExport(clusterName, meter.Name, sink.Name(), metricResultSuccess)
		}
	}
	return errors.Join(errs...)
}

func compileMeterSelectors(meter *meteringv1alpha1.ResourceMeter) (compiledMeterSelectors, error) {
	var res compiledMeterSelectors
	if meter.Spec.Selector.NamespaceSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.NamespaceSelector)
		if err != nil {
			res.err = err
			return res, err
		}
		res.nsSel = sel
	}
	if meter.Spec.Selector.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.LabelSelector)
		if err != nil {
			res.err = err
			return res, err
		}
		res.objSel = sel
	}
	return res, nil
}

func namespaceMatches(meter *meteringv1alpha1.ResourceMeter, nsSel labels.Selector, ns *corev1.Namespace) bool {
	sel := meter.Spec.Selector
	if len(sel.Namespaces) > 0 {
		if !slices.Contains(sel.Namespaces, ns.Name) {
			return false
		}
		if sel.ExcludeNamespaces != nil && slices.Contains(sel.ExcludeNamespaces, ns.Name) {
			return false
		}
	} else {
		excludes := sel.ExcludeNamespaces
		if excludes == nil {
			excludes = meteringv1alpha1.DefaultExcludedNamespaces
		}
		if slices.Contains(excludes, ns.Name) {
			return false
		}
	}

	if nsSel != nil && !nsSel.Matches(labels.Set(ns.Labels)) {
		return false
	}
	return true
}

func isNamespaceTerminating(ns *corev1.Namespace) bool {
	return ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating
}

func listActiveMatchedNamespaces(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	nsSel labels.Selector,
) ([]corev1.Namespace, error) {
	var listOpts []client.ListOption
	if nsSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: nsSel})
	}

	var nsList corev1.NamespaceList
	if err := reader.List(ctx, &nsList, listOpts...); err != nil {
		return nil, err
	}

	matched := make([]corev1.Namespace, 0, len(nsList.Items))
	for i := range nsList.Items {
		ns := &nsList.Items[i]
		if isNamespaceTerminating(ns) {
			continue
		}
		if namespaceMatches(meter, nsSel, ns) {
			matched = append(matched, *ns)
		}
	}
	return matched, nil
}

func labelsContainAll(existing, desired map[string]string) bool {
	for k, v := range desired {
		if existing[k] != v {
			return false
		}
	}
	return true
}

func applyDesiredLabels(existing *map[string]string, desired map[string]string) bool {
	if labelsContainAll(*existing, desired) {
		return false
	}
	if *existing == nil {
		*existing = maps.Clone(desired)
		return true
	}
	maps.Copy(*existing, desired)
	return true
}

func effectiveExportMaxHold(spec *metav1.Duration) time.Duration {
	if spec != nil && spec.Duration > 0 {
		return spec.Duration
	}
	return meteringv1alpha1.DefaultExportMaxHoldPeriod
}

func windowReason(closed bool) string {
	if closed {
		return reasonWindowClosed
	}
	return reasonMetering
}

func reconcileOutcome(err error) string {
	if err != nil {
		return metricResultError
	}
	return metricResultSuccess
}

func ptrStrEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func listAllMeteredKinds() []meteringv1alpha1.MeteredResourceKind {
	return []meteringv1alpha1.MeteredResourceKind{
		meteringv1alpha1.MeteredKindPod,
		meteringv1alpha1.MeteredKindPVC,
		meteringv1alpha1.MeteredKindVolumeSnapshot,
		meteringv1alpha1.MeteredKindService,
		meteringv1alpha1.MeteredKindNode,
		meteringv1alpha1.MeteredKindResourceQuota,
	}
}
