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
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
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
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

const (
	statusRequeue      = time.Minute
	leaseSettledAnnPfx = "metering.scclabs.dev/settled-"
)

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
	// CLN-06: Hot-widen the annotation cache projection in-place without restarting pods.
	widened := metering.AddAnnotationWhitelist(metering.AnnotationKeysForMeters([]meteringv1alpha1.ResourceMeter{meter}))
	if widened {
		m.resolver.Invalidate()
		m.refreshNamespaceAnnotations(ctx)
	}

	s := m.state(name)
	// ROB-07: Detect delete+recreate with the same name via UID mismatch so stale state is purged.
	if s != nil && s.uid != "" && meter.UID != "" && s.uid != meter.UID {
		if err := m.removeMeter(ctx, name, now); err != nil {
			return ctrl.Result{}, err
		}
		s = nil
	}
	if s == nil {
		s = &meterState{
			name:        name,
			uid:         meter.UID,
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
	if changed {
		s.resyncNeeded = true
	}
	if widened {
		s.resyncNeeded = true
		s.widenedPending = true
	}
	s.mu.Unlock()
	if !ready {
		if err := m.initMeter(ctx, s, now, widened); err != nil {
			return ctrl.Result{}, err
		}
		s.mu.Lock()
		s.resyncNeeded = false
		s.widenedPending = false
		s.mu.Unlock()
	} else {
		nowSec := metering.FloorSec(now)
		switch {
		case meter.Spec.Paused && !s.engine.Paused():
			prommetrics.DeletePausedMeterMetrics(name)
			if err := m.enqueueAndFlushSeals(ctx, s, s.engine.Pause(nowSec, nil)); err != nil {
				return ctrl.Result{}, err
			}
		case !meter.Spec.Paused && s.engine.Paused():
			s.engine.Resume()
			s.mu.Lock()
			s.resyncNeeded = true
			s.mu.Unlock()
		}
		s.mu.Lock()
		needResync, useWidened := s.resyncNeeded, s.widenedPending
		s.mu.Unlock()
		if needResync {
			if err := m.resync(ctx, s, true, useWidened); err != nil {
				return ctrl.Result{}, err
			}
			s.mu.Lock()
			s.resyncNeeded = false
			s.widenedPending = false
			s.mu.Unlock()
		}
	}
	// Deterministic per-shard stagger prevents 32 shards from colliding on ResourceMeter.status.
	jitter := time.Duration(m.opts.ShardIndex%30) * 2 * time.Second
	return ctrl.Result{RequeueAfter: statusRequeue + jitter}, m.updateStatus(ctx, s, now)
}

// configure compiles selectors and builds sinks OUTSIDE s.mu (RACE-01), atomically swapping the
// refcounted sinkSet and releasing old sinks after in-flight exports complete.
func (m *Metering) configure(ctx context.Context, s *meterState, meter *meteringv1alpha1.ResourceMeter) bool {
	s.mu.Lock()
	changed := s.meter == nil || s.gen != meter.Generation
	needRebuild := changed || s.sinkErr != nil
	s.mu.Unlock()

	var (
		newSet  *sinkSet
		sinkErr error
	)
	if needRebuild {
		var built []sinks.Sink
		built, sinkErr = sinks.BuildSinksFromExportSpec(
			ctx, meter.Name, meter.Spec.Export, m.secrets, m.tlsSecrets, m.opts.ExportPolicy,
		)
		newSet = newSinkSet(built)
		if sinkErr != nil && m.recorder != nil {
			m.recorder.Eventf(meter, nil, corev1.EventTypeWarning, "ExportConfigInvalid", "BuildSinks", "%s",
				sinks.SanitizeError("sink", sinkErr))
		}
	}

	nsSel := metering.CompileLabelSelector(meter.Spec.Selector.NamespaceSelector)
	objSel := metering.CompileLabelSelector(meter.Spec.Selector.LabelSelector)
	var nodeSel = metering.CompileLabelSelector(nil)
	if nm := meter.Spec.NodeMetering; nm != nil {
		nodeSel = metering.CompileLabelSelector(nm.NodeSelector)
	}

	var oldSet *sinkSet
	s.mu.Lock()
	if needRebuild {
		oldSet = s.sinkSet
		s.sinkSet = newSet
		s.sinkErr = sinkErr
	}
	s.meter = meter.DeepCopy()
	s.gen = meter.Generation
	s.nsSel = nsSel
	s.objSel = objSel
	s.nodeSel = nodeSel
	// VULN-03: Release memory for disabled features immediately.
	if !meter.Spec.PersistsSummaries() {
		clear(s.pending)
		clear(s.nsGroups)
	}
	if meter.Spec.Export == nil || !meter.Spec.Export.EmitWindowManifest {
		clear(s.manifestAcc)
	}
	s.mu.Unlock()

	if needRebuild {
		m.clearSinkBackoffForMeter(meter.Name)
	}
	oldSet.release()
	return changed
}

// initMeter restores checkpoints, lists every matched live object and marks the engine synced.
func (m *Metering) initMeter(ctx context.Context, s *meterState, now time.Time, widened bool) error {
	meter := s.spec()
	nowSec := metering.FloorSec(now)
	settled := m.loadSettled(ctx, meter)
	if settled.IsZero() {
		// First start: never backfill history; begin at the current window.
		settled = time.Unix(s.engine.Align(nowSec), 0).UTC()
		if err := m.persistSettled(ctx, s, settled); err != nil {
			return err
		}
	}
	floor := max(metering.FloorSec(settled), metering.FloorSec(meter.CreationTimestamp.Time),
		metering.FloorSec(now.Add(-maxBackfill)))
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
	// Capture sync timestamp AFTER resync completes so newly created resources during resync are not clipped.
	s.engine.MarkSynced(metering.FloorSec(m.now()))
	return m.enqueueAndFlushSeals(ctx, s, s.engine.ReapUnseen(nil))
}

// restore reloads open checkpoints (server-side filtered by window-closed=false and shard) and,
// only when rollup summaries are enabled, scans PartialObjectMetadata of closed windows after settled
// before fetching those specific objects in parallel.
func (m *Metering) restore(ctx context.Context, s *meterState, settled time.Time) error {
	meter := s.spec()
	meterLbl := metering.SanitizeLabelValue(meter.Name)
	shardStr := strconv.Itoa(m.opts.ShardIndex)

	recordOwned := func(u *meteringv1alpha1.ResourceUsage) bool {
		if u.Spec.MeterRef != meter.Name {
			return false
		}
		kind := meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind)
		if kind == meteringv1alpha1.MeteredKindNode {
			return m.ownsNamespace(u.Namespace)
		}
		return m.ownsObject(kind, u.Namespace, u.Spec.ResourceRef.Name)
	}

	// Phase 1: Open dirty checkpoints only (window-closed=false). Intentionally do NOT filter by
	// LabelShard so resharding (--shard-total changes) lets the new owning shard resume open
	// checkpoints seamlessly instead of the old shard closing them via ReapUnseen.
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
				// ROB-04: Never reopen a stale checkpoint whose window already ended at or before settled.
				if !u.Spec.WindowEnd.After(settled) {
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

	// Seed s.nsGroups from already-existing open ResourceUsageSummary metadata so restarts do not
	// reset the per-namespace rollup cardinality cap mid-bucket.
	m.seedOpenSummaryGroups(ctx, s, meter, meterLbl, shardStr)

	// Phase 2: Metadata-only scan for recently closed windows not yet folded into summaries.
	settledStamp := metering.WindowStamp(settled)
	closedSel := client.MatchingLabels{
		meteringv1alpha1.LabelMeterName:    meterLbl,
		meteringv1alpha1.LabelWindowClosed: labelTrue,
	}
	if m.opts.ShardTotal > 1 {
		closedSel[meteringv1alpha1.LabelShard] = shardStr
	}
	return pageList(ctx, m.reader, newUsagePartialList, func(l *metav1.PartialObjectMetadataList) error {
		var toFetch []types.NamespacedName
		for i := range l.Items {
			meta := &l.Items[i]
			if !m.participatesInNamespace(meta.Namespace) {
				continue
			}
			weStamp := meta.Labels[meteringv1alpha1.LabelWindowEnd]
			if weStamp != "" && weStamp <= settledStamp {
				continue
			}
			toFetch = append(toFetch, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name})
		}
		return metering.Parallel(m.opts.Workers*2, toFetch, func(nn types.NamespacedName) error {
			var u meteringv1alpha1.ResourceUsage
			if err := m.reader.Get(ctx, nn, &u); err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				return err
			}
			if recordOwned(&u) && u.Status.WindowClosed && u.Spec.WindowEnd.After(settled) {
				c := metering.NewRollupContributionWithShard(meter, &u, m.rollupShardSuffix(u.Namespace))
				if s.addPendingWithCap(u.Namespace+"/"+u.Name, c, meter.Name, m.opts.MaxSummaryGroupsPerNS) {
					prommetrics.RecordRollupCardinalityOverflow(m.opts.ClusterName, meter.Name)
				}
			}
			return nil
		})
	}, closedSel)
}

func (m *Metering) seedOpenSummaryGroups(
	ctx context.Context,
	s *meterState,
	meter *meteringv1alpha1.ResourceMeter,
	meterLbl, shardStr string,
) {
	if m.opts.MaxSummaryGroupsPerNS <= 0 || meter.Spec.Rollup == nil ||
		(len(meter.Spec.Rollup.GroupByDimensions) == 0 && len(meter.Spec.Rollup.DimensionKeys) == 0) {
		return
	}
	sumSel := client.MatchingLabels{
		meteringv1alpha1.LabelMeterName:    meterLbl,
		meteringv1alpha1.LabelWindowClosed: "false",
	}
	if m.opts.ShardTotal > 1 {
		sumSel[meteringv1alpha1.LabelShard] = shardStr
	}
	_ = pageList(ctx, m.reader, newSummaryPartialList, func(l *metav1.PartialObjectMetadataList) error {
		s.mu.Lock()
		for i := range l.Items {
			meta := &l.Items[i]
			if !m.participatesInNamespace(meta.Namespace) {
				continue
			}
			ws, ok := parseWindowStamp(meta.Labels[meteringv1alpha1.LabelWindowStart])
			if !ok {
				continue
			}
			bUnix := ws.Unix()
			if s.nsGroups == nil {
				s.nsGroups = map[int64]map[string]map[string]struct{}{}
			}
			byNS := s.nsGroups[bUnix]
			if byNS == nil {
				byNS = map[string]map[string]struct{}{}
				s.nsGroups[bUnix] = byNS
			}
			set := byNS[meta.Namespace]
			if set == nil {
				set = map[string]struct{}{}
				byNS[meta.Namespace] = set
			}
			set[meta.Name] = struct{}{}
		}
		s.mu.Unlock()
		return nil
	}, sumSel)
}

// resync observes every live object of every metered kind; with forget, tracked resources that are
// no longer matched are closed now.
func (m *Metering) resync(ctx context.Context, s *meterState, forget, widened bool) error {
	meter := s.spec()
	useDirect := widened && len(meter.Spec.Dimensions.ResourceAnnotations) > 0
	seen := map[string]struct{}{}
	for _, a := range m.adapters() {
		if !meter.Spec.MetersKind(a.kind) || !m.kindEnabled(a.kind) {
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
	return m.enqueueAndFlushSeals(ctx, s, seals)
}

// removeMeter stops concurrent observations, seals every slot of a deleted meter, force-folds
// its final partial rollup bucket, emits final manifests, and deletes m.meters[name] & releases
// sinks only once final sealing and rollup succeed (ROB-06, RACE-01).
func (m *Metering) removeMeter(ctx context.Context, name string, now time.Time) error {
	s := m.state(name)
	if s == nil {
		prommetrics.DeleteMeterMetrics(name)
		m.clearSinkBackoffForMeter(name)
		return nil
	}
	// Mark not-ready BEFORE SealAll so concurrent observe/tickMeter/reapMissing stop touching this meter.
	s.mu.Lock()
	s.ready = false
	s.mu.Unlock()

	sealErr := m.enqueueAndFlushSeals(ctx, s, s.engine.SealAll(metering.FloorSec(now), nil))
	rollupErr := m.foldRollup(ctx, s, now, true)
	if sealErr != nil {
		return sealErr
	}
	if rollupErr != nil {
		return rollupErr
	}
	m.emitWindowManifests(s, now, now, true)
	if m.opts.ShardTotal > 1 {
		_ = m.deleteSettledFromLease(ctx, name)
	}

	m.mu.Lock()
	if m.meters[name] == s {
		delete(m.meters, name)
	}
	m.mu.Unlock()
	s.mu.Lock()
	old := s.sinkSet
	s.sinkSet = nil
	s.mu.Unlock()
	old.release()
	m.clearSinkBackoffForMeter(name)
	prommetrics.DeleteMeterMetrics(name)
	return nil
}

func (m *Metering) shardLeaseKey() types.NamespacedName {
	return types.NamespacedName{
		Namespace: m.opts.ControllerNamespace,
		Name:      fmt.Sprintf("metering.scclabs.dev-shard-%d", m.opts.ShardIndex),
	}
}

// leaseSettledKey returns a valid Kubernetes annotation key (name part <= 63 chars) for meterName.
func leaseSettledKey(meterName string) string {
	san := metering.SanitizeLabelValue(meterName)
	const maxSuffix = 63 - len("settled-")
	if len(san) <= maxSuffix {
		return leaseSettledAnnPfx + san
	}
	sum := sha256.Sum256([]byte(meterName))
	hashHex := hex.EncodeToString(sum[:6]) // 12 chars
	prefix := strings.TrimRight(san[:maxSuffix-len(hashHex)-1], "-_.")
	if prefix == "" {
		return leaseSettledAnnPfx + hashHex
	}
	return leaseSettledAnnPfx + prefix + "-" + hashHex
}

func (m *Metering) loadSettled(ctx context.Context, meter *meteringv1alpha1.ResourceMeter) time.Time {
	best := shardSettled(meter, m.opts.ShardIndex)
	// Also inspect shard Lease annotation (primary conflict-free watermark store in multi-shard clusters).
	if m.opts.ShardTotal > 1 && m.reader != nil {
		var lease coordinationv1.Lease
		if err := m.reader.Get(ctx, m.shardLeaseKey(), &lease); err == nil {
			key := leaseSettledKey(meter.Name)
			if raw := lease.Annotations[key]; raw != "" {
				if parsed, err := time.Parse(time.RFC3339, raw); err == nil && parsed.After(best) {
					best = parsed.UTC()
				}
			}
		}
	}
	return best
}

func shardSettled(meter *meteringv1alpha1.ResourceMeter, idx int) time.Time {
	for _, sh := range meter.Status.Shards {
		if int(sh.Index) == idx && sh.SettledWindowEnd != nil {
			return sh.SettledWindowEnd.UTC()
		}
	}
	return time.Time{}
}

// persistSettled records that every window ending at or before t has been sealed and advances
// the engine's monotonic floor so closed windows can never be backfilled (ROB-02).
func (m *Metering) persistSettled(ctx context.Context, s *meterState, t time.Time) error {
	// Best-effort update on the shard's own Lease (zero cross-shard 409 contention).
	if m.opts.ShardTotal > 1 {
		_ = m.persistSettledToLease(ctx, s.name, t)
	}
	err := m.patchMeterStatus(ctx, s.name, func(meter *meteringv1alpha1.ResourceMeter) {
		sh := shardEntry(meter, m.opts.ShardIndex)
		mt := metav1.NewTime(t)
		sh.SettledWindowEnd = &mt
	})
	if err == nil {
		s.mu.Lock()
		if t.After(s.settled) {
			s.settled = t
		}
		s.mu.Unlock()
		s.engine.AdvanceFloor(t.Unix())
	}
	return client.IgnoreNotFound(err)
}

func (m *Metering) persistSettledToLease(ctx context.Context, meterName string, t time.Time) error {
	var lease coordinationv1.Lease
	if err := m.reader.Get(ctx, m.shardLeaseKey(), &lease); err != nil {
		return err
	}
	patch := client.MergeFrom(lease.DeepCopy())
	if lease.Annotations == nil {
		lease.Annotations = map[string]string{}
	}
	lease.Annotations[leaseSettledKey(meterName)] = t.UTC().Format(time.RFC3339)
	return m.client.Patch(ctx, &lease, patch)
}

func (m *Metering) deleteSettledFromLease(ctx context.Context, meterName string) error {
	var lease coordinationv1.Lease
	if err := m.reader.Get(ctx, m.shardLeaseKey(), &lease); err != nil {
		return err
	}
	key := leaseSettledKey(meterName)
	if _, exists := lease.Annotations[key]; !exists {
		return nil
	}
	patch := client.MergeFrom(lease.DeepCopy())
	delete(lease.Annotations, key)
	return m.client.Patch(ctx, &lease, patch)
}

func (m *Metering) updateStatus(ctx context.Context, s *meterState, now time.Time) error {
	stats := s.engine.Stats()
	resources, namespaces := int32(stats.Total), int32(stats.Namespaces)
	s.mu.Lock()
	meterSnap, sinkErr := s.meter, s.sinkErr
	paused, dryRun, settled := s.meter.Spec.Paused, s.meter.Spec.DryRun, s.settled
	wantVS := meterSnap.Spec.MetersKind(meteringv1alpha1.MeteredKindVolumeSnapshot) &&
		len(meterSnap.Spec.Selector.ResourceTypes) > 0
	wantGW := meterSnap.Spec.MetersKind(meteringv1alpha1.MeteredKindGateway) &&
		len(meterSnap.Spec.Selector.ResourceTypes) > 0
	s.mu.Unlock()

	shardLbl := strconv.Itoa(m.opts.ShardIndex)
	lagSec := -1.0
	if !settled.IsZero() {
		lagSec = max(0, now.Sub(settled).Seconds())
	}
	prommetrics.SetShardStats(m.opts.ClusterName, s.name, shardLbl, stats.Total, stats.TopNamespaceRatio, lagSec)
	for _, kind := range meteringv1alpha1.AllMeteredResourceKinds {
		prommetrics.SetTrackedResources(m.opts.ClusterName, s.name, string(kind), float64(stats.CountFor(kind)))
	}

	var (
		overlaps      []string
		overlapsValid bool
	)
	var allMeters meteringv1alpha1.ResourceMeterList
	if listErr := m.client.List(ctx, &allMeters); listErr == nil {
		if len(allMeters.Items) <= 1 || paused {
			overlapsValid = true
		} else {
			var allNS corev1.NamespaceList
			if nsErr := m.client.List(ctx, &allNS); nsErr == nil {
				overlaps = metering.DetectMeterOverlaps(meterSnap, allMeters.Items, allNS.Items, m.protected)
				overlapsValid = true
			}
		}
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
		if overlapsValid {
			emitOverlap = len(overlaps) > 0 && !slices.Equal(st.OverlappingMeters, overlaps)
			st.OverlappingMeters = overlaps
		}
		ready := metav1.Condition{Type: meteringv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Active",
			Message: "metering is active", ObservedGeneration: meter.Generation}
		pCond := metav1.Condition{Type: meteringv1alpha1.ConditionPaused, Status: metav1.ConditionFalse, Reason: "Active",
			Message: "ResourceMeter is active", ObservedGeneration: meter.Generation}
		if paused {
			ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "Paused", "metering is paused"
			pCond.Status, pCond.Reason, pCond.Message = metav1.ConditionTrue, "Paused", "ResourceMeter is paused"
		}
		if overlapsValid {
			oCond := metav1.Condition{
				Type: meteringv1alpha1.ConditionOverlapDetected, Status: metav1.ConditionFalse, Reason: "NoOverlap",
				Message: "No overlapping ResourceMeter policies detected", ObservedGeneration: meter.Generation,
			}
			if len(overlaps) > 0 {
				oCond.Status, oCond.Reason = metav1.ConditionTrue, "OverlappingMeters"
				oCond.Message = "Overlaps on matched namespaces and resourceTypes with: " + strings.Join(overlaps, ", ")
			}
			apimeta.SetStatusCondition(&st.Conditions, oCond)
		}
		exp := metav1.Condition{
			Type: meteringv1alpha1.ConditionExportConfigured, Status: metav1.ConditionTrue, Reason: "SinksReady",
			ObservedGeneration: meter.Generation,
		}
		if sinkErr != nil {
			exp.Status, exp.Reason, exp.Message = metav1.ConditionFalse, "InvalidSinkConfig",
				sinks.SanitizeError("sink", sinkErr)
		}
		for _, c := range []metav1.Condition{ready, pCond, exp} {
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
