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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

const statusRequeue = time.Minute

func (m *Metering) setupMeterController(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("resourcemeter").
		For(&meteringv1alpha1.ResourceMeter{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: m.opts.Workers}).
		Complete(reconcile.Func(m.reconcileMeter))
}

func (m *Metering) reconcileMeter(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	start := time.Now()
	res, err := m.doReconcileMeter(ctx, req.Name)
	prommetrics.ObserveReconcileDuration("resourcemeter", prommetrics.Result(err), time.Since(start))
	return res, err
}

func (m *Metering) doReconcileMeter(ctx context.Context, name string) (ctrl.Result, error) {
	now := m.now()
	var meter meteringv1alpha1.ResourceMeter
	if err := m.client.Get(ctx, types.NamespacedName{Name: name}, &meter); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, m.removeMeter(ctx, name, now)
		}
		return ctrl.Result{}, err
	}
	if !meter.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, m.removeMeter(ctx, name, now)
	}
	// CLN-06: Hot-widen the annotation cache projection in-place without killing/restarting all shards.
	widened := metering.AddAnnotationWhitelist(metering.AnnotationKeysForMeters([]meteringv1alpha1.ResourceMeter{meter}))
	if widened {
		m.refreshNamespaceAnnotations(ctx)
	}

	s := m.state(name)
	step := int64(meter.Spec.EffectiveWindowDuration() / time.Second)
	var floorOverride time.Time
	if s != nil && s.engine.Step() != step {
		// Window length changed: close every slot now and restart on the new grid from now on.
		if err := m.removeMeter(ctx, name, now); err != nil {
			return ctrl.Result{}, err
		}
		s, floorOverride = nil, now
	}
	if s == nil {
		s = &meterState{
			name:        name,
			engine:      metering.NewEngine(meter.Spec.EffectiveWindowDuration()),
			attrsCurr:   map[string]*metering.Attribution{},
			pending:     map[string]metering.RollupContribution{},
			nsGroups:    map[int64]map[string]map[string]struct{}{},
			manifestAcc: map[winKey]*exporter.ManifestAccumulator{},
		}
		m.mu.Lock()
		m.meters[name] = s
		m.mu.Unlock()
	}
	changed := m.configure(ctx, s, &meter)

	s.mu.Lock()
	ready := s.ready
	s.mu.Unlock()
	if !ready {
		if err := m.initMeter(ctx, s, now, floorOverride, widened); err != nil {
			return ctrl.Result{}, err
		}
	} else {
		nowSec := metering.FloorSec(now)
		switch {
		case meter.Spec.Paused && !s.engine.Paused():
			if err := m.handleSeals(ctx, s, s.engine.Pause(nowSec, nil)); err != nil {
				return ctrl.Result{}, err
			}
			prommetrics.DeleteMeterMetrics(name)
		case !meter.Spec.Paused && s.engine.Paused():
			s.engine.Resume()
			changed = true
		}
		if changed || widened {
			if err := m.resync(ctx, s, true, widened); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	return ctrl.Result{RequeueAfter: statusRequeue}, m.updateStatus(ctx, s, now)
}

// configure compiles selectors and sinks of a new generation; it returns true when the spec changed.
func (m *Metering) configure(ctx context.Context, s *meterState, meter *meteringv1alpha1.ResourceMeter) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := s.meter == nil || s.gen != meter.Generation
	if changed || s.sinkErr != nil {
		closeSinks(s.sinks)
		s.sinks, s.sinkErr = exporter.BuildSinksFromExportSpec(ctx, meter.Spec.Export, m.secrets, m.opts.ExportPolicy)
		if s.sinkErr != nil {
			m.recorder.Eventf(meter, nil, corev1.EventTypeWarning, "ExportConfigInvalid", "BuildSinks", "%s",
				exporter.SanitizeError("sink", s.sinkErr))
		}
	}
	s.meter = meter.DeepCopy()
	s.gen = meter.Generation
	s.nsSel = metering.CompileLabelSelector(meter.Spec.Selector.NamespaceSelector)
	s.objSel = metering.CompileLabelSelector(meter.Spec.Selector.LabelSelector)
	if nm := meter.Spec.NodeMetering; nm != nil {
		s.nodeSel = metering.CompileLabelSelector(nm.NodeSelector)
	} else {
		s.nodeSel = metering.CompileLabelSelector(nil)
	}
	return changed
}

// initMeter restores checkpoints, lists every matched live object and marks the engine synced.
func (m *Metering) initMeter(ctx context.Context, s *meterState, now, floorOverride time.Time, widened bool) error {
	meter := s.spec()
	nowSec := metering.FloorSec(now)
	settled := shardSettled(meter, m.opts.ShardIndex)
	if !floorOverride.IsZero() || settled.IsZero() {
		// First start: never backfill history; begin at the current window.
		settled = time.Unix(s.engine.Align(nowSec), 0).UTC()
		if err := m.persistSettled(ctx, s, settled); err != nil {
			return err
		}
	}
	floor := max(metering.FloorSec(settled), metering.FloorSec(meter.CreationTimestamp.Time),
		metering.FloorSec(now.Add(-maxBackfill)))
	if !floorOverride.IsZero() {
		floor = max(floor, metering.FloorSec(floorOverride))
	}
	s.engine.SetFloor(floor)
	s.mu.Lock()
	s.settled, s.lastCP = settled, now
	s.mu.Unlock()

	if meter.Spec.PersistsResourceUsage() {
		if err := m.restore(ctx, s, settled); err != nil {
			return err
		}
	}
	if meter.Spec.Paused {
		s.engine.Pause(nowSec, nil)
	}
	s.mu.Lock()
	s.ready = true
	s.mu.Unlock()
	if err := m.resync(ctx, s, false, widened); err != nil {
		s.mu.Lock()
		s.ready = false
		s.mu.Unlock()
		return err
	}
	s.engine.MarkSynced(nowSec)
	return m.handleSeals(ctx, s, s.engine.ReapUnseen(nil))
}

// restore reloads open checkpoints (server-side filtered by window-closed=false) and, only when
// rollup summaries are enabled, scans PartialObjectMetadata of closed windows after settled
// before fetching those specific objects (reducing startup API load by >10,000x).
func (m *Metering) restore(ctx context.Context, s *meterState, settled time.Time) error {
	meter := s.spec()
	meterLbl := metering.SanitizeLabelValue(meter.Name)
	shardStr := strconv.Itoa(m.opts.ShardIndex)

	recordOwned := func(u *meteringv1alpha1.ResourceUsage) bool {
		if u.Spec.MeterRef != meter.Name {
			return false
		}
		if sh, ok := u.Labels[meteringv1alpha1.LabelShard]; ok && m.opts.ShardTotal > 1 {
			return sh == shardStr
		}
		return m.ownsObject(
			meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind),
			u.Namespace, u.Spec.ResourceRef.Name,
		)
	}

	// Phase 1: Open dirty checkpoints only (window-closed=false).
	openSel := client.MatchingLabels{
		meteringv1alpha1.LabelMeterName:    meterLbl,
		meteringv1alpha1.LabelWindowClosed: "false",
	}
	err := pageList(ctx, m.reader,
		func() *meteringv1alpha1.ResourceUsageList { return &meteringv1alpha1.ResourceUsageList{} },
		func(l *meteringv1alpha1.ResourceUsageList) error {
			for i := range l.Items {
				u := &l.Items[i]
				if !recordOwned(u) || u.Status.WindowClosed {
					continue
				}
				cp := metering.SealedFromStatus(u, s.intern(metering.NewAttribution(
					u.Spec.WorkloadRef, u.Spec.OwnerChain, u.Status.Dimensions,
				)))
				s.engine.Restore(&cp)
			}
			return nil
		}, openSel)
	if err != nil || !meter.Spec.PersistsSummaries() {
		return err
	}

	// Phase 2: Metadata-only scan for recently closed windows not yet folded into summaries.
	settledStamp := metering.WindowStamp(settled)
	closedSel := client.MatchingLabels{
		meteringv1alpha1.LabelMeterName:    meterLbl,
		meteringv1alpha1.LabelWindowClosed: labelTrue,
	}
	return pageList(ctx, m.reader, newUsagePartialList, func(l *metav1.PartialObjectMetadataList) error {
		for i := range l.Items {
			meta := &l.Items[i]
			if sh, ok := meta.Labels[meteringv1alpha1.LabelShard]; ok && m.opts.ShardTotal > 1 && sh != shardStr {
				continue
			}
			if !m.participatesInNamespace(meta.Namespace) {
				continue
			}
			weStamp := meta.Labels[meteringv1alpha1.LabelWindowEnd]
			if weStamp != "" && weStamp <= settledStamp {
				continue
			}
			var u meteringv1alpha1.ResourceUsage
			if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &u); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return err
			}
			if recordOwned(&u) && u.Status.WindowClosed && u.Spec.WindowEnd.After(settled) {
				c := metering.NewRollupContributionWithShard(meter, &u, m.rollupShardSuffix(u.Namespace))
				if s.addPendingWithCap(u.Name, c, meter.Name, m.opts.MaxSummaryGroupsPerNS) {
					prommetrics.RollupCardinalityOverflowTotal.WithLabelValues(m.opts.ClusterName, meter.Name).Inc()
				}
			}
		}
		return nil
	}, closedSel)
}

// resync observes every live object of every metered kind; with forget, tracked resources that are
// no longer matched are closed now. When widened is true and resourceAnnotations are requested,
// live objects are read via m.reader once so pre-existing annotations stripped prior to widening are captured.
func (m *Metering) resync(ctx context.Context, s *meterState, forget, widened bool) error {
	meter := s.spec()
	useDirect := widened && len(meter.Spec.Dimensions.ResourceAnnotations) > 0
	seen := map[string]struct{}{}
	for _, a := range m.adapters() {
		if !meter.Spec.MetersKind(a.kind) ||
			(a.kind == meteringv1alpha1.MeteredKindVolumeSnapshot && !m.vsEnabled.Load()) ||
			(a.kind == meteringv1alpha1.MeteredKindGateway && !m.gwEnabled.Load()) {
			continue
		}
		objs, err := a.listWith(ctx, m, useDirect)
		if err != nil {
			return err
		}
		for _, obj := range objs {
			if a.kind != meteringv1alpha1.MeteredKindNode && !m.ownsObject(a.kind, obj.GetNamespace(), obj.GetName()) {
				continue
			}
			if err := m.observe(ctx, s, a, obj, nil); err != nil {
				return err
			}
			seen[string(obj.GetUID())] = struct{}{}
		}
	}
	if !forget {
		return nil
	}
	nowSec := metering.FloorSec(m.now())
	var seals []metering.Sealed
	for _, id := range s.engine.UIDs("") {
		if _, ok := seen[id.UID]; !ok {
			seals = s.engine.Forget(id.UID, nowSec, seals)
		}
	}
	return m.handleSeals(ctx, s, seals)
}

// removeMeter seals every slot of a deleted (or re-gridded) meter and drops its runtime.
func (m *Metering) removeMeter(ctx context.Context, name string, now time.Time) error {
	m.mu.Lock()
	s := m.meters[name]
	delete(m.meters, name)
	m.mu.Unlock()
	prommetrics.DeleteMeterMetrics(name)
	if s == nil {
		return nil
	}
	if err := m.handleSeals(ctx, s, s.engine.SealAll(metering.FloorSec(now), nil)); err != nil {
		return err
	}
	err := m.foldRollup(ctx, s, now)
	s.mu.Lock()
	closeSinks(s.sinks)
	s.sinks = nil
	s.mu.Unlock()
	return err
}

func shardSettled(meter *meteringv1alpha1.ResourceMeter, idx int) time.Time {
	for _, sh := range meter.Status.Shards {
		if int(sh.Index) == idx && sh.SettledWindowEnd != nil {
			return sh.SettledWindowEnd.UTC()
		}
	}
	return time.Time{}
}

// persistSettled records that every window ending at or before t has been sealed.
func (m *Metering) persistSettled(ctx context.Context, s *meterState, t time.Time) error {
	err := m.patchMeterStatus(ctx, s.name, func(meter *meteringv1alpha1.ResourceMeter) {
		sh := shardEntry(meter, m.opts.ShardIndex)
		mt := metav1.NewTime(t)
		sh.SettledWindowEnd = &mt
	})
	if err == nil {
		s.mu.Lock()
		s.settled = t
		s.mu.Unlock()
	}
	return client.IgnoreNotFound(err)
}

func (m *Metering) updateStatus(ctx context.Context, s *meterState, now time.Time) error {
	resources, namespaces := int32(s.engine.Len()), int32(s.engine.Namespaces())
	totalSlots, topRatio := s.engine.NamespaceSlotStats()
	s.mu.Lock()
	meterSnap, sinkErr := s.meter, s.sinkErr
	paused, dryRun, settled := s.meter.Spec.Paused, s.meter.Spec.DryRun, s.settled
	wantVS := meterSnap.Spec.MetersKind(meteringv1alpha1.MeteredKindVolumeSnapshot) &&
		len(meterSnap.Spec.Selector.ResourceTypes) > 0
	wantGW := meterSnap.Spec.MetersKind(meteringv1alpha1.MeteredKindGateway) &&
		len(meterSnap.Spec.Selector.ResourceTypes) > 0
	s.mu.Unlock()
	shardLbl := strconv.Itoa(m.opts.ShardIndex)
	prommetrics.ShardActiveSlotsGauge.WithLabelValues(m.opts.ClusterName, s.name, shardLbl).Set(float64(totalSlots))
	prommetrics.ShardTopNamespaceRatioGauge.WithLabelValues(m.opts.ClusterName, s.name, shardLbl).Set(topRatio)
	if !settled.IsZero() {
		prommetrics.ShardSealLagSecondsGauge.WithLabelValues(m.opts.ClusterName, s.name, shardLbl).
			Set(max(0, now.Sub(settled).Seconds()))
	}
	// O(1) zero-allocation per-kind resource count (replaces 7 full-index UIDs(kind) slice scans).
	for _, kind := range meteringv1alpha1.AllMeteredResourceKinds {
		prommetrics.SetTrackedResources(m.opts.ClusterName, s.name, string(kind), float64(s.engine.TrackedByKind(kind)))
	}

	var allMeters meteringv1alpha1.ResourceMeterList
	_ = m.client.List(ctx, &allMeters)
	var overlaps []string
	if len(allMeters.Items) > 1 && !paused {
		var allNS corev1.NamespaceList
		_ = m.client.List(ctx, &allNS)
		overlaps = metering.DetectMeterOverlaps(meterSnap, allMeters.Items, allNS.Items, m.protected)
	}
	var emitOverlap bool
	err := m.patchMeterStatus(ctx, s.name, func(meter *meteringv1alpha1.ResourceMeter) {
		st := &meter.Status
		st.ObservedGeneration = meter.Generation
		nt := metav1.NewTime(now)
		sh := shardEntry(meter, m.opts.ShardIndex)
		sh.ObservedNamespaces, sh.ObservedResources, sh.LastSyncTime = namespaces, resources, &nt
		kept := st.Shards[:0]
		var totalNS, totalRes int32
		for i := range st.Shards {
			if int(st.Shards[i].Index) < m.opts.ShardTotal {
				totalNS += st.Shards[i].ObservedNamespaces
				totalRes += st.Shards[i].ObservedResources
				kept = append(kept, st.Shards[i])
			}
		}
		st.Shards, st.ObservedNamespaces, st.ObservedResources, st.LastSyncTime = kept, totalNS, totalRes, &nt
		emitOverlap = len(overlaps) > 0 && !slices.Equal(st.OverlappingMeters, overlaps)
		st.OverlappingMeters = overlaps
		ready := metav1.Condition{Type: meteringv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Active",
			Message: "metering is active", ObservedGeneration: meter.Generation}
		pCond := metav1.Condition{Type: meteringv1alpha1.ConditionPaused, Status: metav1.ConditionFalse, Reason: "Active",
			Message: "ResourceMeter is active", ObservedGeneration: meter.Generation}
		if paused {
			ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "Paused", "metering is paused"
			pCond.Status, pCond.Reason, pCond.Message = metav1.ConditionTrue, "Paused", "ResourceMeter is paused"
		}
		oCond := metav1.Condition{
			Type: meteringv1alpha1.ConditionOverlapDetected, Status: metav1.ConditionFalse, Reason: "NoOverlap",
			Message: "No overlapping ResourceMeter policies detected", ObservedGeneration: meter.Generation,
		}
		if len(overlaps) > 0 {
			oCond.Status, oCond.Reason = metav1.ConditionTrue, "OverlappingMeters"
			oCond.Message = "Overlaps on matched namespaces and resourceTypes with: " + strings.Join(overlaps, ", ")
		}
		exp := metav1.Condition{
			Type: meteringv1alpha1.ConditionExportConfigured, Status: metav1.ConditionTrue, Reason: "SinksReady",
			ObservedGeneration: meter.Generation,
		}
		if sinkErr != nil {
			exp.Status, exp.Reason, exp.Message = metav1.ConditionFalse, "InvalidSinkConfig",
				exporter.SanitizeError("sink", sinkErr)
		}
		for _, c := range []metav1.Condition{ready, pCond, oCond, exp} {
			apimeta.SetStatusCondition(&st.Conditions, c)
		}
		if dryRun {
			apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{
				Type: meteringv1alpha1.ConditionDryRun, Status: metav1.ConditionTrue,
				Reason: meteringv1alpha1.ReasonDryRunActive, ObservedGeneration: meter.Generation,
				Message: "ResourceMeter is in dry-run mode; ledgers are not persisted and exports are suppressed",
			})
		} else {
			apimeta.RemoveStatusCondition(&st.Conditions, meteringv1alpha1.ConditionDryRun)
		}
		if wantVS && !m.vsEnabled.Load() {
			apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{
				Type:   meteringv1alpha1.ConditionVolumeSnapshotAvailable,
				Status: metav1.ConditionFalse, Reason: "UnavailableOrForbidden", ObservedGeneration: meter.Generation,
				Message: "snapshot.storage.k8s.io VolumeSnapshots are not served or not readable by the controller",
			})
		} else {
			apimeta.RemoveStatusCondition(&st.Conditions, meteringv1alpha1.ConditionVolumeSnapshotAvailable)
		}
		if wantGW && !m.gwEnabled.Load() {
			apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{
				Type:   meteringv1alpha1.ConditionGatewayAvailable,
				Status: metav1.ConditionFalse, Reason: "UnavailableOrForbidden", ObservedGeneration: meter.Generation,
				Message: "gateway.networking.k8s.io Gateways are not served or not readable by the controller",
			})
		} else {
			apimeta.RemoveStatusCondition(&st.Conditions, meteringv1alpha1.ConditionGatewayAvailable)
		}
	})
	if err == nil && emitOverlap && m.recorder != nil {
		m.recorder.Eventf(meterSnap, nil, corev1.EventTypeWarning, "OverlappingMeters", "DetectOverlap",
			"ResourceMeter overlaps on namespaces and resourceTypes with meters: %s", strings.Join(overlaps, ", "))
	}
	return client.IgnoreNotFound(err)
}

func shardEntry(meter *meteringv1alpha1.ResourceMeter, idx int) *meteringv1alpha1.ShardStatus {
	for i := range meter.Status.Shards {
		if int(meter.Status.Shards[i].Index) == idx {
			return &meter.Status.Shards[i]
		}
	}
	meter.Status.Shards = append(meter.Status.Shards, meteringv1alpha1.ShardStatus{Index: int32(idx)})
	return &meter.Status.Shards[len(meter.Status.Shards)-1]
}

func (m *Metering) patchMeterStatus(ctx context.Context, name string, mutate func(*meteringv1alpha1.ResourceMeter)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur meteringv1alpha1.ResourceMeter
		if err := m.reader.Get(ctx, types.NamespacedName{Name: name}, &cur); err != nil {
			return err
		}
		mutate(&cur)
		if err := m.client.Status().Update(ctx, &cur); err != nil {
			return fmt.Errorf("updating ResourceMeter %s status: %w", name, err)
		}
		return nil
	})
}
