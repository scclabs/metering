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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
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
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

// ResourceUsageSummaryReconciler aggregates closed ResourceUsage records into aligned
// ResourceUsageSummary rollup buckets, exports summaries when enabled, compacts source
// ResourceUsages when safe, and enforces summary TTL cleanup.
type ResourceUsageSummaryReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic testing.
	Now func() time.Time
	// MaxConcurrentReconciles controls worker parallelism (defaults to 1 when <= 0).
	MaxConcurrentReconciles int
	// ClusterName identifies the source cluster on produced summaries and Prometheus metrics.
	ClusterName string
	// Recorder emits Kubernetes Events on export failures (nil-safe in tests).
	Recorder events.EventRecorder
	// DefaultSecretNamespace specifies the fallback Namespace for Sink SecretRef lookups.
	DefaultSecretNamespace string
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusagesummaries,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusagesummaries/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile handles both cluster-scoped ResourceMeter rollup sweeps (req.Namespace == "")
// and namespaced ResourceUsageSummary export/TTL enforcement (req.Namespace != "").
func (r *ResourceUsageSummaryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, retErr error) {
	start := r.now()
	defer func() {
		metering.ObserveReconcileDuration(controllerNameSummary, reconcileOutcome(retErr), r.now().Sub(start))
	}()

	if req.Namespace == "" {
		return r.reconcileMeterRollup(ctx, req.Name)
	}
	return r.reconcileSummaryRecord(ctx, req.NamespacedName)
}

type rollupGroup struct {
	summaryName  string
	groupKeyHash string
	bucketStart  time.Time
	bucketEnd    time.Time
	workloadRef  *meteringv1alpha1.ObjectReference
	resourceKind meteringv1alpha1.MeteredResourceKind
	dimensions   map[string]string
	sources      []*meteringv1alpha1.ResourceUsage
}

func (r *ResourceUsageSummaryReconciler) reconcileMeterRollup(
	ctx context.Context,
	meterName string,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	meter := &meteringv1alpha1.ResourceMeter{}
	if err := r.Get(ctx, types.NamespacedName{Name: meterName}, meter); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !meter.DeletionTimestamp.IsZero() || meter.Spec.Paused || meter.Spec.Rollup == nil || !meter.Spec.Rollup.Enabled {
		return ctrl.Result{}, nil
	}

	selectors, err := compileMeterSelectors(meter)
	if err != nil {
		logger.Error(err, "Invalid ResourceMeter selector for rollup", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	matchedNS, err := listActiveMatchedNamespaces(ctx, r.Client, meter, selectors.nsSel)
	if err != nil {
		logger.Error(err, "Failed to list matched namespaces for rollup", "meter", meter.Name)
		return ctrl.Result{}, err
	}

	now := r.now()
	for i := range matchedNS {
		if err := r.rollupNamespace(ctx, meter, matchedNS[i].Name, now); err != nil {
			logger.Error(err, "Failed to rollup ResourceUsages in Namespace",
				"meter", meter.Name, "namespace", matchedNS[i].Name)
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{RequeueAfter: meter.Spec.EffectiveCollectionInterval()}, nil
}

func (r *ResourceUsageSummaryReconciler) rollupNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	now time.Time,
) error {
	sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
	var usageList meteringv1alpha1.ResourceUsageList
	if err := r.List(ctx, &usageList,
		client.InNamespace(namespace),
		client.MatchingLabels{meteringv1alpha1.LabelMeterName: sanitizedMeter},
	); err != nil {
		return err
	}

	openWindows := make([]*meteringv1alpha1.ResourceUsage, 0, len(usageList.Items))
	closedWindows := make([]*meteringv1alpha1.ResourceUsage, 0, len(usageList.Items))
	for i := range usageList.Items {
		u := &usageList.Items[i]
		if u.Spec.MeterRef != meter.Name || !u.DeletionTimestamp.IsZero() {
			continue
		}
		if u.Spec.SourceNamespace != "" && u.Spec.SourceNamespace != namespace {
			continue
		}
		if !u.Status.WindowClosed {
			openWindows = append(openWindows, u)
		} else {
			closedWindows = append(closedWindows, u)
		}
	}
	if len(closedWindows) == 0 {
		return nil
	}

	groups, groupKeys := buildRollupGroups(meter, namespace, closedWindows)
	groupBy := meter.Spec.Rollup.EffectiveGroupBy()

	for _, key := range groupKeys {
		grp := groups[key]
		shouldClose := !now.UTC().Before(grp.bucketEnd) &&
			!hasOverlappingOpenWindow(openWindows, grp.bucketStart, grp.bucketEnd)

		summary, err := r.upsertSummaryGroup(ctx, meter, sanitizedMeter, namespace, groupBy, grp, shouldClose, now)
		if err != nil {
			return err
		}

		if meter.Spec.Rollup.CompactSourceAfterRollup &&
			summary != nil &&
			summary.Status.WindowClosed &&
			(!summary.Spec.ExportRequired || summary.Status.Exported) {
			if err := r.compactRolledUpSources(ctx, grp.sources); err != nil {
				return err
			}
		}
	}
	return nil
}

func buildRollupGroups(
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	closedWindows []*meteringv1alpha1.ResourceUsage,
) (map[string]*rollupGroup, []string) {
	step := meter.Spec.Rollup.EffectiveWindowDuration()
	groupBy := normalizedGroupBy(meter.Spec.Rollup.EffectiveGroupBy())
	dimKeys := normalizedDimensionKeys(meter.Spec.Rollup.DimensionKeys)

	byWorkload := slices.Contains(groupBy, meteringv1alpha1.RollupGroupByWorkload)
	byKind := slices.Contains(groupBy, meteringv1alpha1.RollupGroupByResourceKind)

	groups := make(map[string]*rollupGroup)
	keys := make([]string, 0, len(closedWindows))

	for _, u := range closedWindows {
		bStart := u.Spec.WindowStart.UTC().Truncate(step)
		bEnd := bStart.Add(step)

		var wlRef *meteringv1alpha1.ObjectReference
		if byWorkload {
			cp := u.Spec.WorkloadRef
			wlRef = &cp
		}
		var resKind meteringv1alpha1.MeteredResourceKind
		if byKind {
			resKind = meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind)
		}
		dims := extractSelectedDimensions(u.Status.Dimensions, dimKeys)
		groupHash := hashRollupGroupKey(namespace, byWorkload, wlRef, resKind, dimKeys, dims)
		mapKey := metering.WindowStamp(bStart) + "/" + groupHash

		grp, exists := groups[mapKey]
		if !exists {
			grp = &rollupGroup{
				summaryName:  metering.SummaryRecordName(meter.Name, bStart, groupHash),
				groupKeyHash: groupHash,
				bucketStart:  bStart,
				bucketEnd:    bEnd,
				workloadRef:  wlRef,
				resourceKind: resKind,
				dimensions:   dims,
			}
			groups[mapKey] = grp
			keys = append(keys, mapKey)
		}
		grp.sources = append(grp.sources, u)
	}

	slices.Sort(keys)
	for _, k := range keys {
		slices.SortFunc(groups[k].sources, func(a, b *meteringv1alpha1.ResourceUsage) int {
			return strings.Compare(a.Name, b.Name)
		})
	}
	return groups, keys
}

func normalizedGroupBy(in []meteringv1alpha1.RollupGroupBy) []meteringv1alpha1.RollupGroupBy {
	seen := make(map[meteringv1alpha1.RollupGroupBy]struct{}, len(in))
	out := make([]meteringv1alpha1.RollupGroupBy, 0, len(in))
	for _, g := range in {
		if _, ok := seen[g]; ok {
			continue
		}
		seen[g] = struct{}{}
		out = append(out, g)
	}
	slices.Sort(out)
	return out
}

func normalizedDimensionKeys(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func extractSelectedDimensions(src map[string]string, sortedKeys []string) map[string]string {
	if len(src) == 0 || len(sortedKeys) == 0 {
		return nil
	}
	out := make(map[string]string, len(sortedKeys))
	for _, k := range sortedKeys {
		if v := strings.TrimSpace(src[k]); v != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func hashRollupGroupKey(
	namespace string,
	byWorkload bool,
	wlRef *meteringv1alpha1.ObjectReference,
	resKind meteringv1alpha1.MeteredResourceKind,
	sortedDimKeys []string,
	dims map[string]string,
) string {
	h := sha256.New()
	writePart := func(k, v string) {
		_, _ = h.Write([]byte(k))
		_, _ = h.Write([]byte{'\x00'})
		_, _ = h.Write([]byte(v))
		_, _ = h.Write([]byte{'\n'})
	}
	writePart("ns", namespace)
	if byWorkload && wlRef != nil {
		writePart("wl.apiVersion", wlRef.APIVersion)
		writePart("wl.kind", wlRef.Kind)
		writePart("wl.name", wlRef.Name)
		writePart("wl.uid", wlRef.UID)
	}
	if resKind != "" {
		writePart("kind", string(resKind))
	}
	for _, k := range sortedDimKeys {
		writePart("dim."+k, dims[k])
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:6])
}

func hasOverlappingOpenWindow(
	openWindows []*meteringv1alpha1.ResourceUsage,
	bucketStart, bucketEnd time.Time,
) bool {
	for _, u := range openWindows {
		wStart := u.Spec.WindowStart.UTC()
		wEnd := u.Spec.WindowEnd.UTC()
		if wStart.Before(bucketEnd) && wEnd.After(bucketStart) {
			return true
		}
	}
	return false
}

func sumGroupUsage(sources []*meteringv1alpha1.ResourceUsage) (int32, int64, meteringv1alpha1.UsageQuantities) {
	var (
		activeSecs int64
		total      meteringv1alpha1.UsageQuantities
	)
	for _, src := range sources {
		activeSecs += src.Status.ActiveSeconds
		metering.AddUsage(&total, src.Status.Usage)
	}
	return int32(len(sources)), activeSecs, total
}

func (r *ResourceUsageSummaryReconciler) upsertSummaryGroup(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace string,
	groupBy []meteringv1alpha1.RollupGroupBy,
	grp *rollupGroup,
	shouldClose bool,
	now time.Time,
) (*meteringv1alpha1.ResourceUsageSummary, error) {
	recordCount, activeSeconds, totalUsage := sumGroupUsage(grp.sources)
	stamp := metering.WindowStamp(grp.bucketStart)
	includeSummaries := meter.Spec.Export != nil && meter.Spec.Export.HasSinks() && meter.Spec.Export.IncludeSummaries
	exportRequired := includeSummaries && meter.Spec.Export.EffectiveRequireExportBeforeDelete()

	var (
		resultSummary *meteringv1alpha1.ResourceUsageSummary
		updatedMetric bool
		sealedNow     bool
	)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		updatedMetric = false
		sealedNow = false

		existing := &meteringv1alpha1.ResourceUsageSummary{}
		getErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: grp.summaryName}, existing)
		if getErr != nil && !apierrors.IsNotFound(getErr) {
			return getErr
		}

		if apierrors.IsNotFound(getErr) {
			summary := r.buildNewSummary(
				meter, sanitizedMeter, namespace, stamp, groupBy, grp, shouldClose, includeSummaries, exportRequired,
			)
			if err := r.Create(ctx, summary); err != nil {
				return err
			}
			nowMeta := metav1.NewTime(now)
			summary.Status = meteringv1alpha1.ResourceUsageSummaryStatus{
				RecordCount:    recordCount,
				ActiveSeconds:  activeSeconds,
				Usage:          totalUsage,
				WindowClosed:   shouldClose,
				LastUpdateTime: &nowMeta,
			}
			meta.SetStatusCondition(&summary.Status.Conditions, metav1.Condition{
				Type:               conditionTypeReady,
				Status:             metav1.ConditionTrue,
				Reason:             windowReason(shouldClose),
				Message:            "Rollup summary aggregated",
				ObservedGeneration: summary.Generation,
			})
			if err := r.Status().Update(ctx, summary); err != nil {
				return err
			}
			resultSummary = summary
			updatedMetric = true
			sealedNow = shouldClose
			return nil
		}

		if existing.Spec.MeterRef != meter.Name ||
			!existing.Spec.WindowStart.Time.Equal(grp.bucketStart) ||
			!existing.Spec.WindowEnd.Time.Equal(grp.bucketEnd) {
			resultSummary = existing
			return nil
		}

		if existing.Status.WindowClosed {
			resultSummary = existing
			return nil
		}

		desiredLabels := buildSummaryLabels(
			sanitizedMeter, stamp, grp, shouldClose, includeSummaries, existing.Status.Exported, r.ClusterName,
		)
		if applyDesiredLabels(&existing.Labels, desiredLabels) {
			if err := r.Update(ctx, existing); err != nil {
				return err
			}
		}

		if !summaryNeedsStatusUpdate(existing, recordCount, activeSeconds, totalUsage, shouldClose) {
			resultSummary = existing
			return nil
		}

		nowMeta := metav1.NewTime(now)
		existing.Status.RecordCount = recordCount
		existing.Status.ActiveSeconds = activeSeconds
		existing.Status.Usage = totalUsage
		existing.Status.WindowClosed = shouldClose
		existing.Status.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&existing.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(shouldClose),
			Message:            "Rollup summary aggregated",
			ObservedGeneration: existing.Generation,
		})
		if err := r.Status().Update(ctx, existing); err != nil {
			return err
		}
		resultSummary = existing
		updatedMetric = true
		sealedNow = shouldClose
		return nil
	})
	if err != nil {
		return nil, err
	}

	if updatedMetric {
		metering.RecordRollupSummary(r.ClusterName, meter.Name)
	}
	if sealedNow {
		metering.RecordWindowSealed(r.ClusterName, meter.Name, summaryKindName)
	}
	return resultSummary, nil
}

func (r *ResourceUsageSummaryReconciler) buildNewSummary(
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace, stamp string,
	groupBy []meteringv1alpha1.RollupGroupBy,
	grp *rollupGroup,
	shouldClose, includeSummaries, exportRequired bool,
) *meteringv1alpha1.ResourceUsageSummary {
	var retentionPtr *metav1.Duration
	if ret := meter.Spec.Rollup.EffectiveRetentionPeriod(); ret > 0 {
		retentionPtr = &metav1.Duration{Duration: ret}
	}
	var exportMaxHoldPtr *metav1.Duration
	if exportRequired || includeSummaries {
		exportMaxHoldPtr = &metav1.Duration{Duration: meter.Spec.Export.EffectiveExportMaxHoldPeriod()}
	}

	return &meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{
			Name:      grp.summaryName,
			Namespace: namespace,
			Labels: buildSummaryLabels(
				sanitizedMeter, stamp, grp, shouldClose, includeSummaries, false, r.ClusterName,
			),
		},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef:            meter.Name,
			ClusterName:         r.ClusterName,
			WindowStart:         metav1.NewTime(grp.bucketStart),
			WindowEnd:           metav1.NewTime(grp.bucketEnd),
			GroupBy:             groupBy,
			WorkloadRef:         grp.workloadRef,
			ResourceKind:        grp.resourceKind,
			Dimensions:          maps.Clone(grp.dimensions),
			RetentionPeriod:     retentionPtr,
			ExportRequired:      exportRequired,
			ExportMaxHoldPeriod: exportMaxHoldPtr,
		},
	}
}

func buildSummaryLabels(
	sanitizedMeter, stamp string,
	grp *rollupGroup,
	closed, includeSummaries, exported bool,
	clusterName string,
) map[string]string {
	lbls := map[string]string{
		meteringv1alpha1.LabelMeterName:    sanitizedMeter,
		meteringv1alpha1.LabelWindowStart:  stamp,
		meteringv1alpha1.LabelWindowClosed: strconv.FormatBool(closed),
	}
	if grp.workloadRef != nil {
		lbls[meteringv1alpha1.LabelWorkloadKind] = metering.SanitizeLabelValue(grp.workloadRef.Kind)
		lbls[meteringv1alpha1.LabelWorkloadName] = metering.SanitizeLabelValue(grp.workloadRef.Name)
	}
	if grp.resourceKind != "" {
		lbls[meteringv1alpha1.LabelResourceKind] = string(grp.resourceKind)
	}
	if clusterName != "" {
		lbls[meteringv1alpha1.LabelClusterName] = metering.SanitizeLabelValue(clusterName)
	}
	if includeSummaries {
		if exported {
			lbls[meteringv1alpha1.LabelExported] = labelBoolTrue
		} else {
			lbls[meteringv1alpha1.LabelExported] = labelBoolFalse
		}
	}
	return lbls
}

func summaryNeedsStatusUpdate(
	existing *meteringv1alpha1.ResourceUsageSummary,
	recordCount int32,
	activeSeconds int64,
	usage meteringv1alpha1.UsageQuantities,
	shouldClose bool,
) bool {
	if existing.Status.RecordCount != recordCount ||
		existing.Status.ActiveSeconds != activeSeconds ||
		existing.Status.WindowClosed != shouldClose {
		return true
	}
	return !usageQuantitiesEqual(existing.Status.Usage, usage)
}

func usageQuantitiesEqual(a, b meteringv1alpha1.UsageQuantities) bool {
	return a.CPUMilliCoreSeconds == b.CPUMilliCoreSeconds &&
		a.MemoryByteSeconds == b.MemoryByteSeconds &&
		a.EphemeralStorageByteSeconds == b.EphemeralStorageByteSeconds &&
		a.StorageByteSeconds == b.StorageByteSeconds &&
		a.SnapshotStorageByteSeconds == b.SnapshotStorageByteSeconds &&
		maps.Equal(a.ExtendedSeconds, b.ExtendedSeconds)
}

func (r *ResourceUsageSummaryReconciler) compactRolledUpSources(
	ctx context.Context,
	sources []*meteringv1alpha1.ResourceUsage,
) error {
	for _, src := range sources {
		if !src.Status.WindowClosed {
			continue
		}
		if src.Spec.ExportRequired && !src.Status.Exported {
			continue
		}
		if err := r.Delete(ctx, src); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *ResourceUsageSummaryReconciler) reconcileSummaryRecord(
	ctx context.Context,
	key types.NamespacedName,
) (ctrl.Result, error) {
	summary := &meteringv1alpha1.ResourceUsageSummary{}
	if err := r.Get(ctx, key, summary); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !summary.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var exportBackoff time.Duration
	if summary.Status.WindowClosed && summary.Spec.ExportRequired && !summary.Status.Exported {
		var err error
		exportBackoff, err = r.exportSummaryRecord(ctx, summary)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	return r.reconcileSummaryTTL(ctx, summary, exportBackoff)
}

func (r *ResourceUsageSummaryReconciler) exportSummaryRecord(
	ctx context.Context,
	summary *meteringv1alpha1.ResourceUsageSummary,
) (time.Duration, error) {
	logger := log.FromContext(ctx)

	meter := &meteringv1alpha1.ResourceMeter{}
	meterErr := r.Get(ctx, types.NamespacedName{Name: summary.Spec.MeterRef}, meter)

	var exportErr error
	switch {
	case meterErr != nil:
		exportErr = meterErr
		metering.RecordExport(r.ClusterName, summary.Spec.MeterRef, exportConfigSinkLabel, metricResultError)
	case meter.Spec.Export == nil || !meter.Spec.Export.HasSinks() || !meter.Spec.Export.IncludeSummaries:
		exportErr = errors.New("summary export sink configuration unavailable on ResourceMeter")
		metering.RecordExport(r.ClusterName, summary.Spec.MeterRef, exportConfigSinkLabel, metricResultError)
	default:
		rec := exporter.FromResourceUsageSummary(summary, r.ClusterName)
		exportErr = exportRecordsToMeterSinks(
			ctx,
			r.metadataReader(),
			r.DefaultSecretNamespace,
			meter,
			r.ClusterName,
			r.now,
			[]exporter.ExportRecord{rec},
		)
	}

	if exportErr == nil {
		if err := r.markSummaryExported(ctx, summary); err != nil {
			return 0, err
		}
		summary.Status.Exported = true
		return 0, nil
	}

	attempts, err := r.markSummaryExportFailed(ctx, summary, exportErr)
	if err != nil {
		return 0, err
	}
	logger.Error(exportErr, "Failed to export ResourceUsageSummary record",
		"namespace", summary.Namespace, "name", summary.Name, "attempts", attempts)
	recordEventf(
		r.Recorder,
		summary,
		nil,
		corev1.EventTypeWarning,
		eventReasonExportFailed,
		eventActionExport,
		"Summary export attempt %d failed: %s",
		attempts,
		truncateError(exportErr.Error()),
	)
	return exportRetryBackoff(attempts), nil
}

func (r *ResourceUsageSummaryReconciler) markSummaryExported(
	ctx context.Context,
	summary *meteringv1alpha1.ResourceUsageSummary,
) error {
	exportedAt := metav1.NewTime(r.now())
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceUsageSummary{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: summary.Namespace, Name: summary.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Labels[meteringv1alpha1.LabelExported] != labelBoolTrue {
			if latest.Labels == nil {
				latest.Labels = make(map[string]string, 1)
			}
			latest.Labels[meteringv1alpha1.LabelExported] = labelBoolTrue
			if err := r.Update(ctx, latest); err != nil {
				return client.IgnoreNotFound(err)
			}
		}
		if latest.Status.Exported {
			return nil
		}
		latest.Status.Exported = true
		latest.Status.ExportedAt = &exportedAt
		latest.Status.LastExportError = ""
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeExported,
			Status:             metav1.ConditionTrue,
			Reason:             reasonExportSucceeded,
			Message:            "ResourceUsageSummary exported to configured sinks",
			ObservedGeneration: latest.Generation,
		})
		return client.IgnoreNotFound(r.Status().Update(ctx, latest))
	})
}

func (r *ResourceUsageSummaryReconciler) markSummaryExportFailed(
	ctx context.Context,
	summary *meteringv1alpha1.ResourceUsageSummary,
	exportErr error,
) (int32, error) {
	var attempts int32
	errMsg := truncateError(exportErr.Error())
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceUsageSummary{}
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: summary.Namespace, Name: summary.Name}, latest); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil
			}
			return getErr
		}
		latest.Status.ExportAttempts++
		attempts = latest.Status.ExportAttempts
		latest.Status.LastExportError = errMsg
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeExported,
			Status:             metav1.ConditionFalse,
			Reason:             reasonExportFailed,
			Message:            errMsg,
			ObservedGeneration: latest.Generation,
		})
		return client.IgnoreNotFound(r.Status().Update(ctx, latest))
	})
	return attempts, err
}

func (r *ResourceUsageSummaryReconciler) reconcileSummaryTTL(
	ctx context.Context,
	summary *meteringv1alpha1.ResourceUsageSummary,
	exportBackoff time.Duration,
) (ctrl.Result, error) {
	if summary.Spec.RetentionPeriod == nil || summary.Spec.RetentionPeriod.Duration <= 0 {
		if exportBackoff > 0 {
			return ctrl.Result{RequeueAfter: exportBackoff}, nil
		}
		return ctrl.Result{}, nil
	}

	expireAt := summary.Spec.WindowEnd.Add(summary.Spec.RetentionPeriod.Duration)
	if summary.Spec.ExportRequired && !summary.Status.Exported {
		expireAt = expireAt.Add(effectiveExportMaxHold(summary.Spec.ExportMaxHoldPeriod))
	}

	now := r.now()
	if !now.Before(expireAt) {
		err := r.Delete(ctx, summary)
		if err == nil {
			metering.RecordExpired(r.ClusterName, summaryKindName)
			return ctrl.Result{}, nil
		}
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	requeueAfter := expireAt.Sub(now)
	if exportBackoff > 0 && exportBackoff < requeueAfter {
		requeueAfter = exportBackoff
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// SetupWithManager wires ResourceUsageSummaryReconciler for rollup sweeps, summary exports, and TTL cleanup.
func (r *ResourceUsageSummaryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	hasTTL := func(s *meteringv1alpha1.ResourceUsageSummary) bool {
		return s.Spec.RetentionPeriod != nil && s.Spec.RetentionPeriod.Duration > 0
	}
	needsExport := func(s *meteringv1alpha1.ResourceUsageSummary) bool {
		return s.Status.WindowClosed && s.Spec.ExportRequired && !s.Status.Exported
	}

	summaryPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			s, ok := e.Object.(*meteringv1alpha1.ResourceUsageSummary)
			return ok && (hasTTL(s) || needsExport(s))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldS, ok1 := e.ObjectOld.(*meteringv1alpha1.ResourceUsageSummary)
			newS, ok2 := e.ObjectNew.(*meteringv1alpha1.ResourceUsageSummary)
			if !ok1 || !ok2 {
				return false
			}
			return (!hasTTL(oldS) && hasTTL(newS)) || (!needsExport(oldS) && needsExport(newS))
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	meterPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			m, ok := e.Object.(*meteringv1alpha1.ResourceMeter)
			return ok && !m.Spec.Paused && m.Spec.Rollup != nil && m.Spec.Rollup.Enabled
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			m, ok := e.ObjectNew.(*meteringv1alpha1.ResourceMeter)
			return ok && !m.Spec.Paused && m.Spec.Rollup != nil && m.Spec.Rollup.Enabled
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	usagePred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			u, ok := e.Object.(*meteringv1alpha1.ResourceUsage)
			return ok && u.Status.WindowClosed
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldU, ok1 := e.ObjectOld.(*meteringv1alpha1.ResourceUsage)
			newU, ok2 := e.ObjectNew.(*meteringv1alpha1.ResourceUsage)
			if !ok1 || !ok2 {
				return false
			}
			return (!oldU.Status.WindowClosed && newU.Status.WindowClosed) ||
				(!oldU.Status.Exported && newU.Status.Exported)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	mapUsageToMeter := func(_ context.Context, obj client.Object) []reconcile.Request {
		u, ok := obj.(*meteringv1alpha1.ResourceUsage)
		if !ok || u.Spec.MeterRef == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: u.Spec.MeterRef}}}
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceUsageSummary{}, builder.WithPredicates(summaryPred)).
		Watches(&meteringv1alpha1.ResourceMeter{}, &handler.EnqueueRequestForObject{}, builder.WithPredicates(meterPred)).
		Watches(&meteringv1alpha1.ResourceUsage{}, handler.EnqueueRequestsFromMapFunc(mapUsageToMeter), builder.WithPredicates(usagePred)).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1),
		}).
		Named(controllerNameSummary).
		Complete(r)
}

func (r *ResourceUsageSummaryReconciler) metadataReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *ResourceUsageSummaryReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
