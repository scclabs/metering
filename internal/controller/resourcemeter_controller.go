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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	maxDeletedSnapshots  = 4096
	maxDeletedPerKey     = 8
	deletedSnapshotTTL   = 10 * time.Minute
	maxSealedCachePerGen = 100000
)

var (
	volumeSnapshotGVK = schema.GroupVersionKind{
		Group:   volumeSnapshotAPIGroup,
		Version: volumeSnapshotAPIVersion,
		Kind:    volumeSnapshotKind,
	}
	volumeSnapshotListGVK = schema.GroupVersionKind{
		Group:   volumeSnapshotAPIGroup,
		Version: volumeSnapshotAPIVersion,
		Kind:    volumeSnapshotListKind,
	}
)

type deletedEntry[T runtime.Object] struct {
	obj       T
	deletedAt time.Time
}

type deletedBuffer[T runtime.Object] struct {
	mu      sync.Mutex
	kind    string
	onEvict func(kind string, count int, sample runtime.Object)
	entries map[string][]deletedEntry[T]
}

func (b *deletedBuffer[T]) configure(kind string, onEvict func(kind string, count int, sample runtime.Object)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.kind = kind
	b.onEvict = onEvict
}

func (b *deletedBuffer[T]) record(namespace, name string, obj T, deletedAt time.Time) {
	var (
		evicted int
		sample  runtime.Object
	)
	b.mu.Lock()
	if b.entries == nil {
		b.entries = make(map[string][]deletedEntry[T])
	}
	if len(b.entries) >= maxDeletedSnapshots {
		evicted, sample = b.evictLocked(deletedAt, true)
	}
	key := namespace + "/" + name
	list := b.entries[key]
	if len(list) >= maxDeletedPerKey {
		if sample == nil {
			sample = list[0].obj
		}
		evicted++
		copy(list, list[1:])
		list = list[:maxDeletedPerKey-1]
	}
	b.entries[key] = append(list, deletedEntry[T]{
		obj:       obj,
		deletedAt: deletedAt,
	})
	cb := b.onEvict
	kind := b.kind
	b.mu.Unlock()

	if evicted > 0 && cb != nil {
		cb(kind, evicted, sample)
	}
}

func (b *deletedBuffer[T]) pop(namespace, name string) []deletedEntry[T] {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.entries) == 0 {
		return nil
	}
	key := namespace + "/" + name
	list := b.entries[key]
	delete(b.entries, key)
	return list
}

func (b *deletedBuffer[T]) requeue(namespace, name string, items []deletedEntry[T]) {
	if len(items) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries == nil {
		b.entries = make(map[string][]deletedEntry[T])
	}
	key := namespace + "/" + name
	merged := make([]deletedEntry[T], 0, len(items)+len(b.entries[key]))
	merged = append(merged, items...)
	merged = append(merged, b.entries[key]...)
	if len(merged) > maxDeletedPerKey {
		merged = merged[len(merged)-maxDeletedPerKey:]
	}
	b.entries[key] = merged
}

func (b *deletedBuffer[T]) keys() []types.NamespacedName {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.entries) == 0 {
		return nil
	}
	out := make([]types.NamespacedName, 0, len(b.entries))
	for k := range b.entries {
		ns, name, _ := strings.Cut(k, "/")
		out = append(out, types.NamespacedName{Namespace: ns, Name: name})
	}
	return out
}

func (b *deletedBuffer[T]) gc(now time.Time) {
	b.mu.Lock()
	evicted, sample := b.evictLocked(now, false)
	cb := b.onEvict
	kind := b.kind
	b.mu.Unlock()

	if evicted > 0 && cb != nil {
		cb(kind, evicted, sample)
	}
}

func (b *deletedBuffer[T]) evictLocked(now time.Time, forceHalf bool) (int, runtime.Object) {
	evicted := 0
	var sample runtime.Object

	for k, list := range b.entries {
		filtered := list[:0]
		for _, item := range list {
			if now.Sub(item.deletedAt) < deletedSnapshotTTL {
				filtered = append(filtered, item)
			} else {
				evicted++
				if sample == nil {
					sample = item.obj
				}
			}
		}
		if len(filtered) == 0 {
			delete(b.entries, k)
		} else {
			b.entries[k] = filtered
		}
	}
	if forceHalf && len(b.entries) >= maxDeletedSnapshots {
		target := len(b.entries) / 2
		for k, list := range b.entries {
			evicted += len(list)
			if sample == nil && len(list) > 0 {
				sample = list[0].obj
			}
			delete(b.entries, k)
			target--
			if target <= 0 {
				break
			}
		}
	}
	return evicted, sample
}

type sealedCacheKey struct {
	meterName  string
	meterUID   types.UID
	meterGen   int64
	step       time.Duration
	namespace  string
	kind       meteringv1alpha1.MeteredResourceKind
	resourceID string
}

type nsSweepStats struct {
	observedResources int
	openWindows       int
	trackedByKind     map[meteringv1alpha1.MeteredResourceKind]int
}

// ResourceMeterReconciler reconciles cluster-scoped ResourceMeter policies
// and event-driven resource lifecycle transitions across all metered kinds.
type ResourceMeterReconciler struct {
	client.Client
	// APIReader performs direct uncached metadata GETs so arbitrary custom CRD owners,
	// ResourceClaims, PersistentVolumes, and Secrets never spin up failing Informer watches.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic testing.
	Now func() time.Time
	// MaxConcurrentReconciles controls worker parallelism (defaults to 1 when <= 0).
	MaxConcurrentReconciles int
	// ClusterName identifies the source cluster on produced records and Prometheus metrics.
	ClusterName string
	// Recorder emits Kubernetes Events (nil-safe for unit tests).
	Recorder events.EventRecorder
	// EnableVolumeSnapshots enables watching and sweeping snapshot.storage.k8s.io/v1 VolumeSnapshots.
	EnableVolumeSnapshots bool
	// DefaultSecretNamespace specifies the fallback Namespace for Sink SecretRef lookups.
	DefaultSecretNamespace string

	useFieldIndex bool
	initOnce      sync.Once
	resolver      *metering.WorkloadResolver

	deletedPods            deletedBuffer[*corev1.Pod]
	deletedPVCs            deletedBuffer[*corev1.PersistentVolumeClaim]
	deletedServices        deletedBuffer[*corev1.Service]
	deletedVolumeSnapshots deletedBuffer[*unstructured.Unstructured]
	deletedNodes           deletedBuffer[*corev1.Node]
	deletedResourceQuotas  deletedBuffer[*corev1.ResourceQuota]

	pvcBoundTimes    *boundedCache[types.UID, time.Time]
	pvCreationTimes  *boundedCache[string, time.Time]
	svcReadyTimes    *boundedCache[types.UID, time.Time]
	forbiddenEventAt *boundedCache[string, time.Time]
	flushedTermNS    *boundedCache[string, bool]

	sealedMu   sync.RWMutex
	sealedCurr map[sealedCacheKey]time.Time
	sealedPrev map[sealedCacheKey]time.Time

	selectorMu    sync.RWMutex
	selectorCache map[selectorCacheKey]compiledMeterSelectors
}

// OpenUsageMeterIndexValue extracts the index key for open ResourceUsage objects by MeterRef.
func OpenUsageMeterIndexValue(obj client.Object) []string {
	u, ok := obj.(*meteringv1alpha1.ResourceUsage)
	if !ok || u.Status.WindowClosed || u.Spec.MeterRef == "" {
		return nil
	}
	return []string{u.Spec.MeterRef}
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusagesummaries,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusagesummaries/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;nodes;pods;persistentvolumeclaims;services;resourcequotas,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes;secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=replicasets;deployments;statefulsets;daemonsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs;cronjobs,verbs=get
// +kubebuilder:rbac:groups=resource.k8s.io,resources=resourceclaims,verbs=get
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshots,verbs=get;list;watch

// Reconcile handles targeted single-resource events, Namespace terminating flushes,
// and periodic cluster-scoped ResourceMeter sweeps.
func (r *ResourceMeterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, retErr error) {
	r.ensureInit()
	reconcileStart := r.now()
	defer func() {
		metering.ObserveReconcileDuration(controllerNameMeter, reconcileOutcome(retErr), r.now().Sub(reconcileStart))
	}()

	if ns, ok := strings.CutPrefix(req.Namespace, podEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSinglePodEvent(ctx, r.Client, ns, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, pvcEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSinglePVCEvent(ctx, r.Client, ns, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, svcEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSingleServiceEvent(ctx, r.Client, ns, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, vsEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSingleVolumeSnapshotEvent(ctx, r.Client, ns, req.Name)
	}
	if req.Namespace == nodeEventNamespacePrefix {
		return ctrl.Result{}, r.reconcileSingleNodeEvent(ctx, r.Client, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, rqEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSingleResourceQuotaEvent(ctx, r.Client, ns, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, nsFlushEventPrefix); ok {
		return ctrl.Result{}, r.flushTerminatingNamespace(ctx, ns)
	}

	return r.reconcileResourceMeter(ctx, req.Name)
}

func (r *ResourceMeterReconciler) reconcileResourceMeter(
	ctx context.Context,
	meterName string,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	meter := &meteringv1alpha1.ResourceMeter{}
	if err := r.Get(ctx, types.NamespacedName{Name: meterName}, meter); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !meter.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	now := r.now()
	r.gcStaleDeletedSnapshots(now)

	if meter.Spec.Paused {
		if err := r.updatePausedMeterStatus(ctx, meter); err != nil {
			logger.Error(err, "Failed to update paused ResourceMeter status", "meter", meter.Name)
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	selectors, err := r.getCompiledSelectors(meter)
	if err != nil {
		logger.Error(err, "Invalid ResourceMeter selector", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	matchedNS, err := listActiveMatchedNamespaces(ctx, r.Client, meter, selectors.nsSel)
	if err != nil {
		logger.Error(err, "Failed to list matched tenant Namespaces", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	if err := r.flushUnflushedTerminatingNamespaces(ctx, meter, selectors.nsSel, now); err != nil {
		logger.Error(err, "Failed to flush terminating Namespaces", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	overlapping, overlapErr := r.detectOverlappingMeters(ctx, meter, matchedNS)
	if overlapErr != nil {
		logger.Error(overlapErr, "Failed to detect overlapping ResourceMeters", "meter", meter.Name)
		return ctrl.Result{}, overlapErr
	}

	nodesByNS, err := r.collectNodesByTenantNS(ctx, meter)
	if err != nil {
		logger.Error(err, "Failed to list Nodes for ResourceMeter", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	stats, err := r.sweepMatchedNamespaces(ctx, meter, selectors, matchedNS, nodesByNS, now)
	if err != nil {
		return ctrl.Result{}, err
	}

	totalObserved := r.publishSweepMetrics(meter, stats)
	if err := r.updateActiveMeterStatus(ctx, meter, len(matchedNS), totalObserved, overlapping, now); err != nil {
		logger.Error(err, "Failed to update ResourceMeter status", "meter", meter.Name)
		return ctrl.Result{}, err
	}
	if len(overlapping) > 0 {
		recordEventf(
			r.Recorder,
			meter,
			nil,
			corev1.EventTypeWarning,
			eventReasonOverlap,
			eventActionDetectOverlap,
			"ResourceMeter overlaps on namespaces and resourceTypes with meters: %s",
			strings.Join(overlapping, ", "),
		)
	}

	return ctrl.Result{RequeueAfter: meter.Spec.EffectiveCollectionInterval()}, nil
}

func (r *ResourceMeterReconciler) sweepMatchedNamespaces(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	selectors compiledMeterSelectors,
	matchedNS []corev1.Namespace,
	nodesByNS map[string][]*corev1.Node,
	now time.Time,
) ([]nsSweepStats, error) {
	if len(matchedNS) == 0 {
		return nil, nil
	}

	var nodeCache *nodeLabelCache
	if len(meter.Spec.Dimensions.NodeLabels) > 0 {
		nodeCache = newNodeLabelCache()
	}
	sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
	stats := make([]nsSweepStats, len(matchedNS))

	reconcileOne := func(idx int) error {
		ns := &matchedNS[idx]
		st, err := r.reconcileSingleNamespace(ctx, meter, sanitizedMeter, selectors.objSel, ns, nodesByNS[ns.Name], nodeCache, now)
		if err != nil {
			return err
		}
		stats[idx] = st
		return nil
	}

	workers := min(len(matchedNS), max(r.MaxConcurrentReconciles, 1))
	if workers <= 1 {
		for idx := range matchedNS {
			if err := reconcileOne(idx); err != nil {
				return nil, err
			}
		}
		return stats, nil
	}
	if err := runIndexedWorkers(ctx, len(matchedNS), workers, reconcileOne); err != nil {
		return nil, err
	}
	return stats, nil
}

func (r *ResourceMeterReconciler) reconcileSingleNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	attributedNodes []*corev1.Node,
	nodeCache *nodeLabelCache,
	now time.Time,
) (nsSweepStats, error) {
	logger := log.FromContext(ctx)
	openList, err := r.listOpenUsagesForMeter(ctx, meter.Name, sanitizedMeter, ns.Name)
	if err != nil {
		logger.Error(err, "Failed to list open ResourceUsages in Namespace", "namespace", ns.Name)
		return nsSweepStats{}, err
	}
	openByName := indexOpenUsagesByName(openList, meter.Name)
	tracker := newOpenWindowTracker(openByName)
	liveByKind := make(map[meteringv1alpha1.MeteredResourceKind]map[string]struct{}, 6)
	trackedByKind := make(map[meteringv1alpha1.MeteredResourceKind]int, 6)

	if err := r.sweepAllNamespaceKinds(
		ctx, meter, sanitizedMeter, objSel, ns, attributedNodes,
		openByName, tracker, nodeCache, liveByKind, trackedByKind, now,
	); err != nil {
		return nsSweepStats{}, err
	}

	if err := r.sealOrphanOpenWindows(
		ctx, meter, ns.Name, openList, liveByKind, tracker, now,
	); err != nil {
		logger.Error(err, "Failed to seal orphan open windows in Namespace", "namespace", ns.Name)
		return nsSweepStats{}, err
	}

	totalObserved := 0
	for _, count := range trackedByKind {
		totalObserved += count
	}
	return nsSweepStats{
		observedResources: totalObserved,
		openWindows:       tracker.count(),
		trackedByKind:     trackedByKind,
	}, nil
}

func (r *ResourceMeterReconciler) sweepAllNamespaceKinds(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	attributedNodes []*corev1.Node,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	nodeCache *nodeLabelCache,
	liveByKind map[meteringv1alpha1.MeteredResourceKind]map[string]struct{},
	trackedByKind map[meteringv1alpha1.MeteredResourceKind]int,
	now time.Time,
) error {
	logger := log.FromContext(ctx)
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
		live, err := r.reconcileNamespacePods(
			ctx, meter, sanitizedMeter, objSel, ns, openByName, tracker, nodeCache, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile Pods in Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindPod] = live
		trackedByKind[meteringv1alpha1.MeteredKindPod] = len(live)
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) {
		live, err := r.reconcileNamespacePVCs(
			ctx, meter, sanitizedMeter, objSel, ns, openByName, tracker, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile PVCs in Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindPVC] = live
		trackedByKind[meteringv1alpha1.MeteredKindPVC] = len(live)
	}
	if r.EnableVolumeSnapshots && meter.Spec.MetersKind(meteringv1alpha1.MeteredKindVolumeSnapshot) {
		live, err := r.reconcileNamespaceVolumeSnapshots(
			ctx, meter, sanitizedMeter, objSel, ns, openByName, tracker, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile VolumeSnapshots in Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindVolumeSnapshot] = live
		trackedByKind[meteringv1alpha1.MeteredKindVolumeSnapshot] = len(live)
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindService) {
		live, err := r.reconcileNamespaceServices(
			ctx, meter, sanitizedMeter, objSel, ns, openByName, tracker, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile Services in Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindService] = live
		trackedByKind[meteringv1alpha1.MeteredKindService] = len(live)
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindNode) {
		live, err := r.reconcileNamespaceNodes(
			ctx, meter, sanitizedMeter, ns, attributedNodes, openByName, tracker, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile Nodes for Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindNode] = live
		trackedByKind[meteringv1alpha1.MeteredKindNode] = len(live)
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindResourceQuota) {
		live, err := r.reconcileNamespaceResourceQuotas(
			ctx, meter, sanitizedMeter, objSel, ns, openByName, tracker, now,
		)
		if err != nil {
			logger.Error(err, "Failed to reconcile ResourceQuotas in Namespace", "namespace", ns.Name)
			return err
		}
		liveByKind[meteringv1alpha1.MeteredKindResourceQuota] = live
		trackedByKind[meteringv1alpha1.MeteredKindResourceQuota] = len(live)
	}
	return nil
}

func (r *ResourceMeterReconciler) publishSweepMetrics(
	meter *meteringv1alpha1.ResourceMeter,
	stats []nsSweepStats,
) int {
	var totalObserved, totalOpen int
	byKind := make(map[meteringv1alpha1.MeteredResourceKind]int, 6)
	for i := range stats {
		totalObserved += stats[i].observedResources
		totalOpen += stats[i].openWindows
		for k, v := range stats[i].trackedByKind {
			byKind[k] += v
		}
	}
	metering.SetOpenWindows(r.ClusterName, meter.Name, float64(totalOpen))
	for _, kind := range listAllMeteredKinds() {
		if meter.Spec.MetersKind(kind) {
			metering.SetTrackedResources(r.ClusterName, meter.Name, string(kind), float64(byKind[kind]))
		}
	}
	return totalObserved
}

func (r *ResourceMeterReconciler) updatePausedMeterStatus(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceMeter{}
		if err := r.Get(ctx, types.NamespacedName{Name: meter.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		latest.Status.OverlappingMeters = nil
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypePaused,
			Status:             metav1.ConditionTrue,
			Reason:             reasonPaused,
			Message:            "ResourceMeter reconciliation is paused",
			ObservedGeneration: latest.Generation,
		})
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionFalse,
			Reason:             reasonPaused,
			Message:            "ResourceMeter reconciliation is paused",
			ObservedGeneration: latest.Generation,
		})
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeOverlapDetected,
			Status:             metav1.ConditionFalse,
			Reason:             reasonNoOverlap,
			Message:            "Overlap check skipped while paused",
			ObservedGeneration: latest.Generation,
		})
		return r.Status().Update(ctx, latest)
	})
}

func (r *ResourceMeterReconciler) updateActiveMeterStatus(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	observedNS, observedRes int,
	overlapping []string,
	now time.Time,
) error {
	syncTime := metav1.NewTime(now)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceMeter{}
		if err := r.Get(ctx, types.NamespacedName{Name: meter.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		latest.Status.ObservedNamespaces = int32(observedNS)
		latest.Status.ObservedResources = int32(observedRes)
		latest.Status.OverlappingMeters = overlapping
		latest.Status.LastSyncTime = &syncTime

		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypePaused,
			Status:             metav1.ConditionFalse,
			Reason:             reasonActive,
			Message:            "ResourceMeter is active",
			ObservedGeneration: latest.Generation,
		})
		if len(overlapping) > 0 {
			meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
				Type:               conditionTypeOverlapDetected,
				Status:             metav1.ConditionTrue,
				Reason:             reasonOverlappingMeters,
				Message:            "Overlaps on matched namespaces and resourceTypes with: " + strings.Join(overlapping, ", "),
				ObservedGeneration: latest.Generation,
			})
		} else {
			meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
				Type:               conditionTypeOverlapDetected,
				Status:             metav1.ConditionFalse,
				Reason:             reasonNoOverlap,
				Message:            "No overlapping ResourceMeter policies detected",
				ObservedGeneration: latest.Generation,
			})
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             reasonReconciled,
			Message:            "Metering tenant namespaces",
			ObservedGeneration: latest.Generation,
		})
		return r.Status().Update(ctx, latest)
	})
}

func (r *ResourceMeterReconciler) detectOverlappingMeters(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	matchedNS []corev1.Namespace,
) ([]string, error) {
	if len(matchedNS) == 0 {
		return nil, nil
	}
	var allMeters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &allMeters); err != nil {
		return nil, err
	}

	overlapping := make([]string, 0, len(allMeters.Items))
	for i := range allMeters.Items {
		other := &allMeters.Items[i]
		if other.Name == meter.Name || other.Spec.Paused || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if !metersShareEnabledKind(meter, other) {
			continue
		}
		otherSel, err := r.getCompiledSelectors(other)
		if err != nil {
			continue
		}
		if metersShareNamespace(other, otherSel.nsSel, matchedNS) {
			overlapping = append(overlapping, other.Name)
		}
	}
	if len(overlapping) == 0 {
		return nil, nil
	}
	slices.Sort(overlapping)
	return overlapping, nil
}

func metersShareEnabledKind(a, b *meteringv1alpha1.ResourceMeter) bool {
	for _, kind := range listAllMeteredKinds() {
		if a.Spec.MetersKind(kind) && b.Spec.MetersKind(kind) {
			return true
		}
	}
	return false
}

func metersShareNamespace(
	other *meteringv1alpha1.ResourceMeter,
	otherNSSel labels.Selector,
	matchedNS []corev1.Namespace,
) bool {
	for i := range matchedNS {
		if namespaceMatches(other, otherNSSel, &matchedNS[i]) {
			return true
		}
	}
	return false
}

// FlushPendingDeleted drains all buffered DeleteEvent snapshots and reconciles them cleanly
// during graceful controller shutdown.
func (r *ResourceMeterReconciler) FlushPendingDeleted(ctx context.Context) error {
	r.ensureInit()
	reader := r.metadataReader()
	var errs []error

	for _, k := range r.deletedPods.keys() {
		if err := r.reconcileSinglePodEvent(ctx, reader, k.Namespace, k.Name); err != nil {
			errs = append(errs, err)
		}
	}
	for _, k := range r.deletedPVCs.keys() {
		if err := r.reconcileSinglePVCEvent(ctx, reader, k.Namespace, k.Name); err != nil {
			errs = append(errs, err)
		}
	}
	for _, k := range r.deletedServices.keys() {
		if err := r.reconcileSingleServiceEvent(ctx, reader, k.Namespace, k.Name); err != nil {
			errs = append(errs, err)
		}
	}
	if r.EnableVolumeSnapshots {
		for _, k := range r.deletedVolumeSnapshots.keys() {
			if err := r.reconcileSingleVolumeSnapshotEvent(ctx, reader, k.Namespace, k.Name); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, k := range r.deletedNodes.keys() {
		if err := r.reconcileSingleNodeEvent(ctx, reader, k.Name); err != nil {
			errs = append(errs, err)
		}
	}
	for _, k := range r.deletedResourceQuotas.keys() {
		if err := r.reconcileSingleResourceQuotaEvent(ctx, reader, k.Namespace, k.Name); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// SetupWithManager wires cluster-scoped ResourceMeter reconciliation together with
// FieldIndexers and event-driven Pod, PVC, Service, Node, ResourceQuota, VolumeSnapshot, and Namespace watchers.
func (r *ResourceMeterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.ensureInit()

	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&meteringv1alpha1.ResourceUsage{},
		OpenUsageMeterIndexName,
		OpenUsageMeterIndexValue,
	); err != nil {
		return err
	}
	r.useFieldIndex = true

	b := ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceMeter{}).
		Watches(&corev1.Pod{}, r.podEventHandler(), builder.WithPredicates(PodPredicate())).
		Watches(&corev1.PersistentVolumeClaim{}, r.pvcEventHandler(), builder.WithPredicates(PVCPredicate())).
		Watches(&corev1.Service{}, r.serviceEventHandler(), builder.WithPredicates(ServicePredicate())).
		Watches(&corev1.Node{}, r.nodeEventHandler(), builder.WithPredicates(NodePredicate())).
		Watches(&corev1.ResourceQuota{}, r.resourceQuotaEventHandler(), builder.WithPredicates(ResourceQuotaPredicate())).
		Watches(&corev1.Namespace{}, r.namespaceEventHandler(), builder.WithPredicates(namespacePredicate())).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1),
		}).
		Named(controllerNameMeter)

	if r.EnableVolumeSnapshots {
		vsWatch := &unstructured.Unstructured{}
		vsWatch.SetGroupVersionKind(volumeSnapshotGVK)
		b = b.Watches(vsWatch, r.volumeSnapshotEventHandler(), builder.WithPredicates(VolumeSnapshotPredicate()))
	}

	return b.Complete(r)
}

func namespacePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNS, ok1 := e.ObjectOld.(*corev1.Namespace)
			newNS, ok2 := e.ObjectNew.(*corev1.Namespace)
			if !ok1 || !ok2 {
				return false
			}
			if !maps.Equal(oldNS.Labels, newNS.Labels) {
				return true
			}
			return !isNamespaceTerminating(oldNS) && isNamespaceTerminating(newNS)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return false },
	}
}

// PodPredicate filters Pod events down to scheduling, readiness, phase, deletion,
// label, resource/limit/overhead, or DRA ResourceClaimStatus changes.
func PodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			return ok && (pod.Spec.NodeName != "" ||
				pod.Status.Phase == corev1.PodRunning ||
				pod.Status.Phase == corev1.PodSucceeded ||
				pod.Status.Phase == corev1.PodFailed)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return false
			}
			return oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				oldPod.Status.Phase != newPod.Status.Phase ||
				(oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil) ||
				!maps.Equal(oldPod.Labels, newPod.Labels) ||
				podConditionsChanged(oldPod, newPod) ||
				podRequestsOrLimitsChanged(oldPod, newPod) ||
				podResourceClaimStatusesChanged(oldPod.Status.ResourceClaimStatuses, newPod.Status.ResourceClaimStatuses)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

// PVCPredicate filters PersistentVolumeClaim events down to bound/lost transitions, deletion, labels, or capacity/requests.
func PVCPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
			return ok && pvc.Status.Phase == corev1.ClaimBound
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return false
			}
			return oldPVC.Status.Phase != newPVC.Status.Phase ||
				oldPVC.Spec.VolumeName != newPVC.Spec.VolumeName ||
				(oldPVC.DeletionTimestamp == nil) != (newPVC.DeletionTimestamp == nil) ||
				!maps.Equal(oldPVC.Labels, newPVC.Labels) ||
				!metering.ResourceListsEqual(oldPVC.Status.Capacity, newPVC.Status.Capacity) ||
				!metering.ResourceListsEqual(oldPVC.Spec.Resources.Requests, newPVC.Spec.Resources.Requests)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

// ServicePredicate filters LoadBalancer Service events down to type, ingress, class, label, or deletion changes.
func ServicePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			svc, ok := e.Object.(*corev1.Service)
			return ok && svc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(svc.Status.LoadBalancer.Ingress) > 0
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSvc, ok1 := e.ObjectOld.(*corev1.Service)
			newSvc, ok2 := e.ObjectNew.(*corev1.Service)
			if !ok1 || !ok2 {
				return false
			}
			return oldSvc.Spec.Type != newSvc.Spec.Type ||
				(len(oldSvc.Status.LoadBalancer.Ingress) > 0) != (len(newSvc.Status.LoadBalancer.Ingress) > 0) ||
				(oldSvc.DeletionTimestamp == nil) != (newSvc.DeletionTimestamp == nil) ||
				!maps.Equal(oldSvc.Labels, newSvc.Labels) ||
				!ptrStrEqual(oldSvc.Spec.LoadBalancerClass, newSvc.Spec.LoadBalancerClass)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

// NodePredicate filters Node events down to label, allocatable capacity, or deletion changes.
func NodePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			return !maps.Equal(oldNode.Labels, newNode.Labels) ||
				(oldNode.DeletionTimestamp == nil) != (newNode.DeletionTimestamp == nil) ||
				!metering.ResourceListsEqual(oldNode.Status.Allocatable, newNode.Status.Allocatable)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

// ResourceQuotaPredicate filters ResourceQuota events down to label, hard limit, or deletion changes.
func ResourceQuotaPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRQ, ok1 := e.ObjectOld.(*corev1.ResourceQuota)
			newRQ, ok2 := e.ObjectNew.(*corev1.ResourceQuota)
			if !ok1 || !ok2 {
				return false
			}
			return !maps.Equal(oldRQ.Labels, newRQ.Labels) ||
				(oldRQ.DeletionTimestamp == nil) != (newRQ.DeletionTimestamp == nil) ||
				!metering.ResourceListsEqual(oldRQ.Spec.Hard, newRQ.Spec.Hard) ||
				!metering.ResourceListsEqual(oldRQ.Status.Hard, newRQ.Status.Hard)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

// VolumeSnapshotPredicate filters unstructured VolumeSnapshot events down to readyToUse,
// restoreSize, class, label, or deletion changes.
func VolumeSnapshotPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			u, ok := e.Object.(*unstructured.Unstructured)
			if !ok {
				return false
			}
			ready, _, _ := unstructured.NestedBool(u.Object, fieldStatus, fieldReadyToUse)
			return ready
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			oldReady, _, _ := unstructured.NestedBool(oldU.Object, fieldStatus, fieldReadyToUse)
			newReady, _, _ := unstructured.NestedBool(newU.Object, fieldStatus, fieldReadyToUse)
			oldInfo := parseVolumeSnapshot(oldU)
			newInfo := parseVolumeSnapshot(newU)
			return oldReady != newReady ||
				!quantityPtrEqual(oldInfo.restoreSize, newInfo.restoreSize) ||
				oldInfo.className != newInfo.className ||
				(oldU.GetDeletionTimestamp() == nil) != (newU.GetDeletionTimestamp() == nil) ||
				!maps.Equal(oldU.GetLabels(), newU.GetLabels())
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return true },
	}
}

func podConditionsChanged(oldPod, newPod *corev1.Pod) bool {
	return findPodConditionStatus(oldPod.Status.Conditions, corev1.PodScheduled) !=
		findPodConditionStatus(newPod.Status.Conditions, corev1.PodScheduled) ||
		findPodConditionStatus(oldPod.Status.Conditions, corev1.PodReady) !=
			findPodConditionStatus(newPod.Status.Conditions, corev1.PodReady)
}

func findPodConditionStatus(conds []corev1.PodCondition, condType corev1.PodConditionType) corev1.ConditionStatus {
	for i := range conds {
		if conds[i].Type == condType {
			return conds[i].Status
		}
	}
	return ""
}

func podRequestsOrLimitsChanged(oldPod, newPod *corev1.Pod) bool {
	return !podResourceRequirementsEqual(oldPod.Spec.Resources, newPod.Spec.Resources) ||
		!metering.ResourceListsEqual(oldPod.Spec.Overhead, newPod.Spec.Overhead) ||
		!containersResourcesEqual(oldPod.Spec.Containers, newPod.Spec.Containers, false) ||
		!containersResourcesEqual(oldPod.Spec.InitContainers, newPod.Spec.InitContainers, true) ||
		!containerStatusesAllocatedEqual(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) ||
		!containerStatusesAllocatedEqual(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses)
}

func podResourceRequirementsEqual(a, b *corev1.ResourceRequirements) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		var nonNil *corev1.ResourceRequirements
		if a != nil {
			nonNil = a
		} else {
			nonNil = b
		}
		return len(nonNil.Requests) == 0 && len(nonNil.Limits) == 0
	}
	return metering.ResourceListsEqual(a.Requests, b.Requests) &&
		metering.ResourceListsEqual(a.Limits, b.Limits)
}

func containersResourcesEqual(a, b []corev1.Container, checkRestart bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			!metering.ResourceListsEqual(a[i].Resources.Requests, b[i].Resources.Requests) ||
			!metering.ResourceListsEqual(a[i].Resources.Limits, b[i].Resources.Limits) {
			return false
		}
		if checkRestart && !restartPolicyEqual(a[i].RestartPolicy, b[i].RestartPolicy) {
			return false
		}
	}
	return true
}

func restartPolicyEqual(a, b *corev1.ContainerRestartPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func containerStatusesAllocatedEqual(a, b []corev1.ContainerStatus) bool {
	anyA, anyB := false, false
	for i := range a {
		if len(a[i].AllocatedResources) > 0 {
			anyA = true
			break
		}
	}
	for i := range b {
		if len(b[i].AllocatedResources) > 0 {
			anyB = true
			break
		}
	}
	if !anyA && !anyB {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !metering.ResourceListsEqual(a[i].AllocatedResources, b[i].AllocatedResources) {
			return false
		}
	}
	return true
}

func podResourceClaimStatusesChanged(a, b []corev1.PodResourceClaimStatus) bool {
	if len(a) != len(b) {
		return true
	}
	for i := range a {
		if a[i].Name != b[i].Name || !ptrStrEqual(a[i].ResourceClaimName, b[i].ResourceClaimName) {
			return true
		}
	}
	return false
}

func (r *ResourceMeterReconciler) ensureInit() {
	r.initOnce.Do(func() {
		r.resolver = metering.NewWorkloadResolver()
		r.pvcBoundTimes = newBoundedCache[types.UID, time.Time]()
		r.pvCreationTimes = newBoundedCache[string, time.Time]()
		r.svcReadyTimes = newBoundedCache[types.UID, time.Time]()
		r.forbiddenEventAt = newBoundedCache[string, time.Time]()
		r.flushedTermNS = newBoundedCache[string, bool]()

		r.deletedPods.configure(string(meteringv1alpha1.MeteredKindPod), r.notifyDeletedEviction)
		r.deletedPVCs.configure(string(meteringv1alpha1.MeteredKindPVC), r.notifyDeletedEviction)
		r.deletedServices.configure(string(meteringv1alpha1.MeteredKindService), r.notifyDeletedEviction)
		r.deletedVolumeSnapshots.configure(string(meteringv1alpha1.MeteredKindVolumeSnapshot), r.notifyDeletedEviction)
		r.deletedNodes.configure(string(meteringv1alpha1.MeteredKindNode), r.notifyDeletedEviction)
		r.deletedResourceQuotas.configure(string(meteringv1alpha1.MeteredKindResourceQuota), r.notifyDeletedEviction)
	})
}

func (r *ResourceMeterReconciler) notifyDeletedEviction(kind string, count int, sample runtime.Object) {
	if count <= 0 {
		return
	}
	for range count {
		metering.RecordDeletedBufferEviction(kind)
	}
	ctrl.Log.WithName(controllerNameMeter).Info(
		"Evicted unprocessed deleted resource snapshots from buffer",
		"kind", kind,
		"evicted", count,
	)
	regarding := sample
	if regarding == nil {
		regarding = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "cluster"}}
	}
	recordEventf(
		r.Recorder,
		regarding,
		nil,
		corev1.EventTypeWarning,
		eventReasonBufferEvicted,
		eventActionEvictBuffer,
		"Evicted %d unprocessed deleted %s snapshot(s) from bounded buffer",
		count, kind,
	)
}

func (r *ResourceMeterReconciler) namespaceEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ns, ok := e.Object.(*corev1.Namespace); ok && isNamespaceTerminating(ns) {
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: nsFlushEventPrefix + ns.Name,
					Name:      ns.Name,
				}})
			}
			for _, req := range r.enqueueAllMeters(ctx, e.Object) {
				q.Add(req)
			}
		},
		UpdateFunc: func(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldNS, ok1 := e.ObjectOld.(*corev1.Namespace)
			newNS, ok2 := e.ObjectNew.(*corev1.Namespace)
			if ok1 && ok2 && !isNamespaceTerminating(oldNS) && isNamespaceTerminating(newNS) {
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: nsFlushEventPrefix + newNS.Name,
					Name:      newNS.Name,
				}})
			}
			for _, req := range r.enqueueAllMeters(ctx, e.ObjectNew) {
				q.Add(req)
			}
		},
		DeleteFunc: func(_ context.Context, _ event.TypedDeleteEvent[client.Object], _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		},
	}
}

func (r *ResourceMeterReconciler) podEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: podEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: podEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if pod, ok := e.Object.(*corev1.Pod); ok {
				r.recordDeletedPod(pod, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: podEventNamespacePrefix + pod.Namespace,
					Name:      pod.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) pvcEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: pvcEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			r.ensureInit()
			if oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim); ok1 {
				if newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim); ok2 {
					if oldPVC.Status.Phase != corev1.ClaimBound && newPVC.Status.Phase == corev1.ClaimBound {
						r.recordPVCBoundTime(newPVC.UID, r.now())
					}
				}
			}
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: pvcEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if pvc, ok := e.Object.(*corev1.PersistentVolumeClaim); ok {
				r.recordDeletedPVC(pvc, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: pvcEventNamespacePrefix + pvc.Namespace,
					Name:      pvc.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) serviceEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: svcEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			r.ensureInit()
			if oldSvc, ok1 := e.ObjectOld.(*corev1.Service); ok1 {
				if newSvc, ok2 := e.ObjectNew.(*corev1.Service); ok2 {
					isLBReady := newSvc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(newSvc.Status.LoadBalancer.Ingress) > 0
					wasLBReady := oldSvc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(oldSvc.Status.LoadBalancer.Ingress) > 0
					if isLBReady && !wasLBReady {
						r.svcReadyTimes.setIfAbsent(newSvc.UID, r.now())
					} else if !isLBReady && wasLBReady {
						r.svcReadyTimes.delete(newSvc.UID)
					}
				}
			}
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: svcEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if svc, ok := e.Object.(*corev1.Service); ok {
				r.recordDeletedService(svc, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: svcEventNamespacePrefix + svc.Namespace,
					Name:      svc.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) nodeEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: nodeEventNamespacePrefix,
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: nodeEventNamespacePrefix,
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if node, ok := e.Object.(*corev1.Node); ok {
				r.recordDeletedNode(node, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: nodeEventNamespacePrefix,
					Name:      node.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) resourceQuotaEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: rqEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: rqEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if rq, ok := e.Object.(*corev1.ResourceQuota); ok {
				r.recordDeletedResourceQuota(rq, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: rqEventNamespacePrefix + rq.Namespace,
					Name:      rq.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) volumeSnapshotEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: vsEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: vsEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if u, ok := e.Object.(*unstructured.Unstructured); ok {
				r.recordDeletedVolumeSnapshot(u, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: vsEventNamespacePrefix + u.GetNamespace(),
					Name:      u.GetName(),
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) enqueueAllMeters(ctx context.Context, _ client.Object) []reconcile.Request {
	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(meters.Items))
	for i := range meters.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: meters.Items[i].Name}})
	}
	return reqs
}

func (r *ResourceMeterReconciler) recordPVCBoundTime(uid types.UID, boundAt time.Time) {
	if uid == "" || boundAt.IsZero() {
		return
	}
	r.ensureInit()
	r.pvcBoundTimes.setIfAbsent(uid, boundAt.UTC())
}

func (r *ResourceMeterReconciler) recordDeletedPod(pod *corev1.Pod, deletedAt time.Time) {
	if pod == nil {
		return
	}
	r.ensureInit()
	r.deletedPods.record(pod.Namespace, pod.Name, metering.CompactPodSnapshot(pod), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedPVC(pvc *corev1.PersistentVolumeClaim, deletedAt time.Time) {
	if pvc == nil {
		return
	}
	r.ensureInit()
	r.deletedPVCs.record(pvc.Namespace, pvc.Name, metering.CompactPVCSnapshot(pvc), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedService(svc *corev1.Service, deletedAt time.Time) {
	if svc == nil {
		return
	}
	r.ensureInit()
	r.deletedServices.record(svc.Namespace, svc.Name, metering.CompactServiceSnapshot(svc), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedVolumeSnapshot(vs *unstructured.Unstructured, deletedAt time.Time) {
	if vs == nil {
		return
	}
	r.ensureInit()
	r.deletedVolumeSnapshots.record(vs.GetNamespace(), vs.GetName(), compactVolumeSnapshotSnapshot(vs), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedNode(node *corev1.Node, deletedAt time.Time) {
	if node == nil {
		return
	}
	r.ensureInit()
	r.deletedNodes.record("", node.Name, compactNodeSnapshot(node), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedResourceQuota(rq *corev1.ResourceQuota, deletedAt time.Time) {
	if rq == nil {
		return
	}
	r.ensureInit()
	r.deletedResourceQuotas.record(rq.Namespace, rq.Name, metering.CompactResourceQuotaSnapshot(rq), deletedAt)
}

func (r *ResourceMeterReconciler) gcStaleDeletedSnapshots(now time.Time) {
	r.ensureInit()
	r.deletedPods.gc(now)
	r.deletedPVCs.gc(now)
	r.deletedServices.gc(now)
	r.deletedVolumeSnapshots.gc(now)
	r.deletedNodes.gc(now)
	r.deletedResourceQuotas.gc(now)
}

func (r *ResourceMeterReconciler) getCompiledSelectors(
	meter *meteringv1alpha1.ResourceMeter,
) (compiledMeterSelectors, error) {
	key := selectorCacheKey{uid: meter.UID, gen: meter.Generation}
	if key.uid != "" {
		r.selectorMu.RLock()
		cached, ok := r.selectorCache[key]
		r.selectorMu.RUnlock()
		if ok {
			return cached, cached.err
		}
	}

	res, err := compileMeterSelectors(meter)
	if err != nil {
		return res, err
	}

	if key.uid != "" {
		r.selectorMu.Lock()
		if r.selectorCache == nil {
			r.selectorCache = make(map[selectorCacheKey]compiledMeterSelectors, 8)
		}
		if len(r.selectorCache) >= maxSelectorCacheSize {
			clear(r.selectorCache)
		}
		r.selectorCache[key] = res
		r.selectorMu.Unlock()
	}
	return res, nil
}

func (r *ResourceMeterReconciler) listOpenUsagesForMeter(
	ctx context.Context,
	meterName, sanitizedMeter, namespace string,
) ([]meteringv1alpha1.ResourceUsage, error) {
	var openList meteringv1alpha1.ResourceUsageList
	if r.useFieldIndex {
		if err := r.List(ctx, &openList,
			client.InNamespace(namespace),
			client.MatchingFields{OpenUsageMeterIndexName: meterName},
		); err != nil {
			return nil, err
		}
		return openList.Items, nil
	}

	if err := r.List(ctx, &openList,
		client.InNamespace(namespace),
		client.MatchingLabels{
			meteringv1alpha1.LabelMeterName:    sanitizedMeter,
			meteringv1alpha1.LabelWindowClosed: labelBoolFalse,
		},
	); err != nil {
		return nil, err
	}
	return openList.Items, nil
}

func indexOpenUsagesByName(
	items []meteringv1alpha1.ResourceUsage,
	meterName string,
) map[string]*meteringv1alpha1.ResourceUsage {
	if len(items) == 0 {
		return nil
	}
	byName := make(map[string]*meteringv1alpha1.ResourceUsage, len(items))
	for i := range items {
		u := &items[i]
		if !u.Status.WindowClosed && u.Spec.MeterRef == meterName {
			byName[u.Name] = u
		}
	}
	return byName
}

type openWindowTracker struct {
	mu   sync.Mutex
	open map[string]struct{}
}

func newOpenWindowTracker(openByName map[string]*meteringv1alpha1.ResourceUsage) *openWindowTracker {
	open := make(map[string]struct{}, len(openByName))
	for name := range openByName {
		open[name] = struct{}{}
	}
	return &openWindowTracker{open: open}
}

func (t *openWindowTracker) update(name string, closed bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if closed {
		delete(t.open, name)
	} else {
		t.open[name] = struct{}{}
	}
}

func (t *openWindowTracker) count() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.open)
}

func (r *ResourceMeterReconciler) upsertWindows(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	activeStart time.Time,
	activeEnd *time.Time,
	step time.Duration,
	floor time.Time,
	reqs corev1.ResourceList,
	dims map[string]string,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	windows := metering.SliceWindows(activeStart, activeEnd, floor, now, step)
	if len(windows) == 0 {
		return nil
	}

	sanitizedWorkloadKind := metering.SanitizeLabelValue(workloadRef.Kind)
	sanitizedWorkloadName := metering.SanitizeLabelValue(workloadRef.Name)

	allPrevClosed := true
	var contiguousClosedEnd time.Time

	for _, win := range windows {
		usageName := metering.WindowRecordName(meter.Name, kind, resourceRef.Name, resourceRef.UID, win.BucketStart)
		var existing *meteringv1alpha1.ResourceUsage
		if openByName != nil {
			existing = openByName[usageName]
		}
		closedNow, err := r.upsertSingleWindowWithReader(
			ctx, reader, meter, sanitizedMeter, namespace, usageName, kind,
			resourceRef, workloadRef, sanitizedWorkloadKind, sanitizedWorkloadName,
			ownerChain, win, reqs, dims, existing, now,
		)
		if err != nil {
			if apierrors.IsForbidden(err) {
				return nil
			}
			return err
		}
		tracker.update(usageName, closedNow)
		if allPrevClosed && closedNow {
			contiguousClosedEnd = win.BucketEnd
		} else {
			allPrevClosed = false
		}
	}

	if !contiguousClosedEnd.IsZero() {
		r.markSealedUntil(meter, step, namespace, kind, resourceRef.UID, contiguousClosedEnd)
	}
	return nil
}

func (r *ResourceMeterReconciler) getSealedUntil(
	meter *meteringv1alpha1.ResourceMeter,
	step time.Duration,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceUID string,
) time.Time {
	if resourceUID == "" {
		return time.Time{}
	}
	key := sealedCacheKey{
		meterName:  meter.Name,
		meterUID:   meter.UID,
		meterGen:   meter.Generation,
		step:       step,
		namespace:  namespace,
		kind:       kind,
		resourceID: resourceUID,
	}
	r.sealedMu.RLock()
	defer r.sealedMu.RUnlock()
	if t, ok := r.sealedCurr[key]; ok {
		return t
	}
	if r.sealedPrev != nil {
		return r.sealedPrev[key]
	}
	return time.Time{}
}

func (r *ResourceMeterReconciler) markSealedUntil(
	meter *meteringv1alpha1.ResourceMeter,
	step time.Duration,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceUID string,
	closedEnd time.Time,
) {
	if resourceUID == "" || closedEnd.IsZero() {
		return
	}
	key := sealedCacheKey{
		meterName:  meter.Name,
		meterUID:   meter.UID,
		meterGen:   meter.Generation,
		step:       step,
		namespace:  namespace,
		kind:       kind,
		resourceID: resourceUID,
	}
	r.sealedMu.Lock()
	defer r.sealedMu.Unlock()
	if r.sealedCurr == nil {
		r.sealedCurr = make(map[sealedCacheKey]time.Time)
	}
	if len(r.sealedCurr) >= maxSealedCachePerGen {
		r.sealedPrev = r.sealedCurr
		r.sealedCurr = make(map[sealedCacheKey]time.Time, maxSealedCachePerGen)
	}
	if prev, ok := r.sealedCurr[key]; !ok || closedEnd.After(prev) {
		r.sealedCurr[key] = closedEnd
	}
}

func computeBackfillFloor(meter *meteringv1alpha1.ResourceMeter, now time.Time, step time.Duration) time.Time {
	var floor time.Time
	if ret := meter.Spec.EffectiveRetentionPeriod(); ret > 0 {
		floor = now.UTC().Add(-ret).Truncate(step)
	}
	if !meter.CreationTimestamp.IsZero() && !meter.CreationTimestamp.After(now) {
		meterBucket := meter.CreationTimestamp.UTC().Truncate(step)
		if meterBucket.After(floor) {
			floor = meterBucket
		}
	}
	return floor
}

func (r *ResourceMeterReconciler) buildDesiredUsageLabels(
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	kind meteringv1alpha1.MeteredResourceKind,
	sanitizedWorkloadKind, sanitizedWorkloadName, stamp string,
	closed, alreadyExported bool,
) map[string]string {
	desired := map[string]string{
		meteringv1alpha1.LabelMeterName:    sanitizedMeter,
		meteringv1alpha1.LabelResourceKind: string(kind),
		meteringv1alpha1.LabelWorkloadKind: sanitizedWorkloadKind,
		meteringv1alpha1.LabelWorkloadName: sanitizedWorkloadName,
		meteringv1alpha1.LabelWindowStart:  stamp,
		meteringv1alpha1.LabelWindowClosed: strconv.FormatBool(closed),
	}
	if r.ClusterName != "" {
		desired[meteringv1alpha1.LabelClusterName] = metering.SanitizeLabelValue(r.ClusterName)
	}
	if meter.Spec.Export != nil && meter.Spec.Export.HasSinks() {
		if alreadyExported {
			desired[meteringv1alpha1.LabelExported] = labelBoolTrue
		} else {
			desired[meteringv1alpha1.LabelExported] = labelBoolFalse
		}
	}
	return desired
}

func (r *ResourceMeterReconciler) buildNewResourceUsage(
	meter *meteringv1alpha1.ResourceMeter,
	namespace, usageName, sourceNamespace string,
	desiredLabels map[string]string,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
) *meteringv1alpha1.ResourceUsage {
	var retentionPtr *metav1.Duration
	if ret := meter.Spec.EffectiveRetentionPeriod(); ret > 0 {
		retentionPtr = &metav1.Duration{Duration: ret}
	}
	var exportMaxHoldPtr *metav1.Duration
	exportReq := meter.Spec.Export.EffectiveRequireExportBeforeDelete()
	if exportReq || (meter.Spec.Export != nil && meter.Spec.Export.HasSinks()) {
		exportMaxHoldPtr = &metav1.Duration{Duration: meter.Spec.Export.EffectiveExportMaxHoldPeriod()}
	}

	return &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      usageName,
			Namespace: namespace,
			Labels:    desiredLabels,
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef:            meter.Name,
			ClusterName:         r.ClusterName,
			SourceNamespace:     sourceNamespace,
			ResourceRef:         resourceRef,
			WorkloadRef:         workloadRef,
			OwnerChain:          ownerChain,
			WindowStart:         metav1.NewTime(win.BucketStart),
			WindowEnd:           metav1.NewTime(win.BucketEnd),
			RetentionPeriod:     retentionPtr,
			ExportRequired:      exportReq,
			ExportMaxHoldPeriod: exportMaxHoldPtr,
		},
	}
}

func (r *ResourceMeterReconciler) upsertSingleWindow(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace, usageName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	sanitizedWorkloadKind, sanitizedWorkloadName string,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
	preloaded *meteringv1alpha1.ResourceUsage,
	now time.Time,
) (bool, error) {
	return r.upsertSingleWindowWithReader(
		ctx, r.Client, meter, sanitizedMeter, namespace, usageName, kind,
		resourceRef, workloadRef, sanitizedWorkloadKind, sanitizedWorkloadName,
		ownerChain, win, reqs, dims, preloaded, now,
	)
}

func (r *ResourceMeterReconciler) upsertSingleWindowWithReader(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace, usageName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	sanitizedWorkloadKind, sanitizedWorkloadName string,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
	preloaded *meteringv1alpha1.ResourceUsage,
	now time.Time,
) (bool, error) {
	if reader == nil {
		reader = r.Client
	}
	var (
		recordedDelta meteringv1alpha1.UsageQuantities
		windowClosed  bool
		sealedNow     bool
	)

	stamp := metering.WindowStamp(win.BucketStart)
	attempt := 0

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		recordedDelta = meteringv1alpha1.UsageQuantities{}
		sealedNow = false

		var usage *meteringv1alpha1.ResourceUsage
		var getErr error

		if attempt == 0 && preloaded != nil {
			usage = preloaded
		} else {
			usage = &meteringv1alpha1.ResourceUsage{}
			getErr = reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: usageName}, usage)
			if getErr != nil && !apierrors.IsNotFound(getErr) {
				return getErr
			}
		}
		attempt++

		if apierrors.IsNotFound(getErr) {
			desiredLabels := r.buildDesiredUsageLabels(
				meter, sanitizedMeter, kind,
				sanitizedWorkloadKind, sanitizedWorkloadName, stamp, win.Closed, false,
			)
			usage = r.buildNewResourceUsage(
				meter, namespace, usageName, "", desiredLabels,
				resourceRef, workloadRef, ownerChain, win,
			)
			if createErr := r.Create(ctx, usage); createErr != nil {
				return createErr
			}

			var status meteringv1alpha1.ResourceUsageStatus
			recordedDelta = metering.IntegrateWindow(&status, kind, win, reqs)
			status.Dimensions = dims
			nowMeta := metav1.NewTime(now)
			status.LastUpdateTime = &nowMeta
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type:               conditionTypeReady,
				Status:             metav1.ConditionTrue,
				Reason:             windowReason(win.Closed),
				Message:            "Resource usage integrated",
				ObservedGeneration: usage.Generation,
			})
			usage.Status = status
			windowClosed = status.WindowClosed
			sealedNow = windowClosed
			return r.Status().Update(ctx, usage)
		}

		if !usageMatchesIdentity(usage, meter.Name, resourceRef, win) {
			log.FromContext(ctx).Info("Skipping ResourceUsage with mismatched immutable identity",
				"namespace", namespace, "name", usageName, "meter", meter.Name, "existingMeter", usage.Spec.MeterRef)
			windowClosed = usage.Status.WindowClosed
			return nil
		}

		if usage.Status.WindowClosed {
			windowClosed = true
			return nil
		}

		desiredLabels := r.buildDesiredUsageLabels(
			meter, sanitizedMeter, kind,
			sanitizedWorkloadKind, sanitizedWorkloadName, stamp, win.Closed, usage.Status.Exported,
		)
		if applyDesiredLabels(&usage.Labels, desiredLabels) {
			if updateErr := r.Update(ctx, usage); updateErr != nil {
				return updateErr
			}
		}

		if !statusNeedsUpdate(&usage.Status, win, reqs, dims) {
			windowClosed = usage.Status.WindowClosed
			return nil
		}

		delta := metering.IntegrateWindow(&usage.Status, kind, win, reqs)
		usage.Status.Dimensions = dims

		nowMeta := metav1.NewTime(now)
		usage.Status.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&usage.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(usage.Status.WindowClosed),
			Message:            "Resource usage integrated",
			ObservedGeneration: usage.Generation,
		})
		recordedDelta = delta
		windowClosed = usage.Status.WindowClosed
		sealedNow = windowClosed
		return r.Status().Update(ctx, usage)
	})
	if err != nil {
		return false, err
	}

	if !isZeroDelta(recordedDelta) {
		metering.RecordUsageDeltaWithCluster(
			r.ClusterName, meter.Name, namespace, workloadRef.Kind, workloadRef.Name, recordedDelta,
		)
	}
	if sealedNow {
		metering.RecordWindowSealed(r.ClusterName, meter.Name, string(kind))
	}
	return windowClosed, nil
}

func usageMatchesIdentity(
	u *meteringv1alpha1.ResourceUsage,
	meterName string,
	resourceRef meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
) bool {
	return u.Spec.MeterRef == meterName &&
		u.Spec.ResourceRef.Kind == resourceRef.Kind &&
		u.Spec.ResourceRef.Name == resourceRef.Name &&
		u.Spec.ResourceRef.UID == resourceRef.UID &&
		u.Spec.WindowStart.Time.Equal(win.BucketStart) &&
		u.Spec.WindowEnd.Time.Equal(win.BucketEnd)
}

func statusNeedsUpdate(
	status *meteringv1alpha1.ResourceUsageStatus,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
) bool {
	if status.ActiveRange == nil {
		return true
	}
	if win.Closed && !status.WindowClosed {
		return true
	}
	prevSample := status.ActiveRange.LastSampleTime.UTC()
	if win.ActiveEnd.After(prevSample) && int64(win.ActiveEnd.Sub(prevSample).Seconds()) > 0 {
		return true
	}
	if len(reqs) > 0 && !metering.ResourceListsEqual(status.Requests, reqs) {
		return true
	}
	return !maps.Equal(status.Dimensions, dims)
}

func isZeroDelta(d meteringv1alpha1.UsageQuantities) bool {
	return d.CPUMilliCoreSeconds == 0 &&
		d.MemoryByteSeconds == 0 &&
		d.EphemeralStorageByteSeconds == 0 &&
		d.StorageByteSeconds == 0 &&
		d.SnapshotStorageByteSeconds == 0 &&
		len(d.ExtendedSeconds) == 0
}

// sealOrphanOpenWindows closes open ResourceUsage records left unsealed if a metered resource
// disappeared during controller downtime or after its UTC bucket already elapsed.
func (r *ResourceMeterReconciler) sealOrphanOpenWindows(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	openUsages []meteringv1alpha1.ResourceUsage,
	liveByKind map[meteringv1alpha1.MeteredResourceKind]map[string]struct{},
	tracker *openWindowTracker,
	now time.Time,
) error {
	nowUTC := now.UTC()
	for i := range openUsages {
		u := &openUsages[i]
		if u.Status.WindowClosed || u.Spec.MeterRef != meter.Name {
			continue
		}
		windowElapsed := !nowUTC.Before(u.Spec.WindowEnd.UTC())
		resourceGone := false
		if !windowElapsed {
			kind := meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind)
			if liveSet := liveByKind[kind]; liveSet != nil {
				if _, alive := liveSet[u.Spec.ResourceRef.Name+"/"+u.Spec.ResourceRef.UID]; alive {
					continue
				}
			}
			gone, err := r.isReferencedResourceGone(ctx, meter, namespace, u.Spec.ResourceRef)
			if err != nil {
				return err
			}
			resourceGone = gone
		}
		if !windowElapsed && !resourceGone {
			continue
		}
		if err := r.sealUsageRecord(ctx, namespace, u.Name, meter.Name, now); err != nil {
			return err
		}
		tracker.update(u.Name, true)
	}
	return nil
}

func (r *ResourceMeterReconciler) isReferencedResourceGone(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	ref meteringv1alpha1.ObjectReference,
) (bool, error) {
	key := types.NamespacedName{Namespace: namespace, Name: ref.Name}
	switch meteringv1alpha1.MeteredResourceKind(ref.Kind) {
	case meteringv1alpha1.MeteredKindPod:
		var pod corev1.Pod
		return checkNamespacedResourceGone(ctx, r.Client, key, ref.UID, &pod)
	case meteringv1alpha1.MeteredKindPVC:
		var pvc corev1.PersistentVolumeClaim
		return checkNamespacedResourceGone(ctx, r.Client, key, ref.UID, &pvc)
	case meteringv1alpha1.MeteredKindResourceQuota:
		var rq corev1.ResourceQuota
		return checkNamespacedResourceGone(ctx, r.Client, key, ref.UID, &rq)
	case meteringv1alpha1.MeteredKindService:
		var svc corev1.Service
		err := r.Get(ctx, key, &svc)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if ref.UID != "" && string(svc.UID) != ref.UID {
			return true, nil
		}
		return svc.Spec.Type != corev1.ServiceTypeLoadBalancer || len(svc.Status.LoadBalancer.Ingress) == 0, nil
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		if !r.EnableVolumeSnapshots {
			return false, nil
		}
		vs := &unstructured.Unstructured{}
		vs.SetGroupVersionKind(volumeSnapshotGVK)
		err := r.Get(ctx, key, vs)
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return ref.UID != "" && string(vs.GetUID()) != ref.UID, nil
	case meteringv1alpha1.MeteredKindNode:
		var node corev1.Node
		err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, &node)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if ref.UID != "" && string(node.UID) != ref.UID {
			return true, nil
		}
		tenantLabel := meter.Spec.NodeMetering.EffectiveTenantNamespaceLabel()
		return strings.TrimSpace(node.Labels[tenantLabel]) != namespace, nil
	default:
		return false, nil
	}
}

func checkNamespacedResourceGone(
	ctx context.Context,
	reader client.Reader,
	key types.NamespacedName,
	expectedUID string,
	obj client.Object,
) (bool, error) {
	err := reader.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return expectedUID != "" && string(obj.GetUID()) != expectedUID, nil
}

func (r *ResourceMeterReconciler) sealUsageRecord(
	ctx context.Context,
	namespace, name, meterName string,
	now time.Time,
) error {
	var sealedKind string
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sealedKind = ""
		var u meteringv1alpha1.ResourceUsage
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &u); err != nil {
			return client.IgnoreNotFound(err)
		}
		if u.Spec.MeterRef != meterName {
			return nil
		}
		if u.Labels[meteringv1alpha1.LabelWindowClosed] != labelBoolTrue {
			if u.Labels == nil {
				u.Labels = make(map[string]string, 1)
			}
			u.Labels[meteringv1alpha1.LabelWindowClosed] = labelBoolTrue
			if err := r.Update(ctx, &u); err != nil {
				return client.IgnoreNotFound(err)
			}
		}
		if u.Status.WindowClosed {
			return nil
		}
		if u.Status.ActiveRange != nil && u.Status.ActiveRange.EndTime == nil {
			endMeta := u.Status.ActiveRange.LastSampleTime
			u.Status.ActiveRange.EndTime = &endMeta
		}
		u.Status.WindowClosed = true
		nowMeta := metav1.NewTime(now)
		u.Status.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&u.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(true),
			Message:            "Window sealed after resource termination or bucket completion",
			ObservedGeneration: u.Generation,
		})
		if err := r.Status().Update(ctx, &u); err != nil {
			return client.IgnoreNotFound(err)
		}
		sealedKind = u.Spec.ResourceRef.Kind
		return nil
	})
	if err != nil {
		return err
	}
	if sealedKind != "" {
		metering.RecordWindowSealed(r.ClusterName, meterName, sealedKind)
	}
	return nil
}

func (r *ResourceMeterReconciler) metadataReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *ResourceMeterReconciler) metadataReaderFor(reader client.Reader) client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	if reader != nil {
		return reader
	}
	return r.Client
}

func (r *ResourceMeterReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

type nodeLabelCache struct {
	mu     sync.RWMutex
	labels map[string]map[string]string
}

func newNodeLabelCache() *nodeLabelCache {
	return &nodeLabelCache{
		labels: make(map[string]map[string]string),
	}
}

func (c *nodeLabelCache) get(ctx context.Context, reader client.Reader, nodeName string) map[string]string {
	c.mu.RLock()
	cached, ok := c.labels[nodeName]
	c.mu.RUnlock()
	if ok {
		return cached
	}
	var node corev1.Node
	var lbls map[string]string
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err == nil {
		lbls = node.Labels
	}
	c.mu.Lock()
	c.labels[nodeName] = lbls
	c.mu.Unlock()
	return lbls
}

func runIndexedWorkers(
	ctx context.Context,
	count, workers int,
	fn func(idx int) error,
) error {
	ch := make(chan int, count)
	for idx := range count {
		ch <- idx
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for range workers {
		wg.Go(func() {
			for idx := range ch {
				if ctx.Err() != nil {
					return
				}
				errMu.Lock()
				hasErr := firstErr != nil
				errMu.Unlock()
				if hasErr {
					return
				}
				if err := fn(idx); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
			}
		})
	}
	wg.Wait()
	return firstErr
}
