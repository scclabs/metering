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
	"slices"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	exporterk8s "github.com/scclabs/metering/pkg/exporter/k8s"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

func newUsagePartialList() *metav1.PartialObjectMetadataList {
	l := &metav1.PartialObjectMetadataList{}
	l.SetGroupVersionKind(meteringv1alpha1.GroupVersion.WithKind("ResourceUsageList"))
	return l
}

func newSummaryPartialList() *metav1.PartialObjectMetadataList {
	l := &metav1.PartialObjectMetadataList{}
	l.SetGroupVersionKind(meteringv1alpha1.GroupVersion.WithKind("ResourceUsageSummaryList"))
	return l
}

func parseWindowStamp(stamp string) (time.Time, bool) {
	if len(stamp) != 12 {
		return time.Time{}, false
	}
	t, err := time.Parse("200601021504", stamp)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

type deleteReq struct {
	obj  client.Object
	typ  string
	kind string
}

// runGC periodically expires closed ledger records, retries exports to sinks that have not
// acknowledged a record, closes elapsed summaries and closes records orphaned by a deleted meter.
func (m *Metering) runGC(ctx context.Context) {
	t := time.NewTicker(m.opts.GCInterval)
	defer t.Stop()
	initialDelay := min(30*time.Second, m.opts.GCInterval)
	select {
	case <-ctx.Done():
		return
	case <-time.After(initialDelay):
	}
	for {
		if err := m.GC(ctx); err != nil && ctx.Err() == nil {
			ctrl.LoggerFrom(ctx).Error(err, "ledger garbage collection failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// GC runs one metadata-first garbage-collection pass over the ledger objects owned by this shard.
// Colliding >63-char ResourceMeter label hashes are marked ambiguous and resolved via full Get (ROB-06);
// shard-0 reclaims orphaned shard>=ShardTotal records after scale-down; deletions run in parallel.
func (m *Metering) GC(ctx context.Context) error {
	var meters meteringv1alpha1.ResourceMeterList
	if err := m.client.List(ctx, &meters); err != nil {
		return err
	}
	byName := make(map[string]*meteringv1alpha1.ResourceMeter, len(meters.Items))
	byLabel := make(map[string]*meteringv1alpha1.ResourceMeter, len(meters.Items))
	ambiguousLabel := make(map[string]bool)
	for i := range meters.Items {
		ptr := &meters.Items[i]
		byName[ptr.Name] = ptr
		lbl := metering.SanitizeLabelValue(ptr.Name)
		if existing, exists := byLabel[lbl]; exists && existing.Name != ptr.Name {
			ambiguousLabel[lbl] = true
		} else {
			byLabel[lbl] = ptr
		}
	}
	now := m.now()
	for _, s := range m.readyStates() {
		if err := m.reapMissing(ctx, s, now); err != nil {
			return err
		}
	}

	var toDelete []deleteReq
	optsList, hasLegacyPass := m.gcShardListOptions()
	legacyRemaining := false
	for idx, listOpt := range optsList {
		isLegacyPass := hasLegacyPass && idx == 1
		err := pageList(ctx, m.reader, newUsagePartialList, func(l *metav1.PartialObjectMetadataList) error {
			for i := range l.Items {
				req := m.gcUsageMeta(ctx, byName, byLabel, ambiguousLabel, &l.Items[i], now)
				if req != nil {
					toDelete = append(toDelete, *req)
				} else if isLegacyPass {
					legacyRemaining = true
				}
			}
			return nil
		}, listOpt...)
		if err != nil {
			return err
		}
		err = pageList(ctx, m.reader, newSummaryPartialList, func(l *metav1.PartialObjectMetadataList) error {
			for i := range l.Items {
				req := m.gcSummaryMeta(ctx, byName, byLabel, ambiguousLabel, &l.Items[i], now)
				if req != nil {
					toDelete = append(toDelete, *req)
				} else if isLegacyPass {
					legacyRemaining = true
				}
			}
			return nil
		}, listOpt...)
		if err != nil {
			return err
		}
	}
	if hasLegacyPass && !legacyRemaining {
		m.legacyGCSwept.Store(true)
	}

	if len(toDelete) > 0 {
		_ = metering.Parallel(m.opts.Workers*2, toDelete, func(req deleteReq) error {
			m.deleteRecord(ctx, req.obj, req.typ, req.kind)
			return nil
		})
	}
	return nil
}

// gcShardListOptions returns server-side label selectors scoping GC to this shard.
// In multi-shard clusters, the legacy unsharded (!shard) sweep runs until zero legacy records
// remain, and shard-0 also reclaims orphaned records from scaled-down shards (shard >= ShardTotal).
func (m *Metering) gcShardListOptions() ([][]client.ListOption, bool) {
	if m.opts.ShardTotal <= 1 {
		return [][]client.ListOption{nil}, false
	}
	shardSel := client.MatchingLabels{meteringv1alpha1.LabelShard: strconv.Itoa(m.opts.ShardIndex)}
	out := [][]client.ListOption{{shardSel}}
	hasLegacy := false
	if !m.legacyGCSwept.Load() {
		legacySel, _ := labels.Parse("!" + meteringv1alpha1.LabelShard)
		out = append(out, []client.ListOption{client.MatchingLabelsSelector{Selector: legacySel}})
		hasLegacy = true
	}
	// Shard-0 sweeps orphaned records whose shard label is >= current ShardTotal after scale-down.
	if m.opts.ShardIndex == 0 {
		notIn := make([]string, m.opts.ShardTotal)
		for i := range m.opts.ShardTotal {
			notIn[i] = strconv.Itoa(i)
		}
		if orphanSel, err := labels.Parse(meteringv1alpha1.LabelShard + " notin (" + joinComma(notIn) + ")," + meteringv1alpha1.LabelShard); err == nil {
			out = append(out, []client.ListOption{client.MatchingLabelsSelector{Selector: orphanSel}})
		}
	}
	return out, hasLegacy
}

func joinComma(ss []string) string {
	if len(ss) == 0 {
		return ""
	}
	n := len(ss) - 1
	for _, s := range ss {
		n += len(s)
	}
	b := make([]byte, 0, n)
	for i, s := range ss {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, s...)
	}
	return string(b)
}

func (m *Metering) ownsLedgerMeta(meta *metav1.PartialObjectMetadata) bool {
	if meta.Namespace == "" || slices.Contains(m.protected, meta.Namespace) {
		return false
	}
	if m.opts.ShardTotal <= 1 {
		return true
	}
	if sh, ok := meta.Labels[meteringv1alpha1.LabelShard]; ok {
		idx, err := strconv.Atoi(sh)
		if err == nil {
			if idx == m.opts.ShardIndex {
				return true
			}
			// Shard-0 adopts records orphaned by scale-down (idx >= ShardTotal).
			return m.opts.ShardIndex == 0 && (idx < 0 || idx >= m.opts.ShardTotal)
		}
		return m.opts.ShardIndex == 0
	}
	return m.ownsNamespace(meta.Namespace)
}

func (m *Metering) gcUsageMeta(
	ctx context.Context,
	byName, byLabel map[string]*meteringv1alpha1.ResourceMeter,
	ambiguousLabel map[string]bool,
	meta *metav1.PartialObjectMetadata,
	now time.Time,
) *deleteReq {
	if !m.ownsLedgerMeta(meta) {
		return nil
	}
	meterLbl := meta.Labels[meteringv1alpha1.LabelMeterName]
	if ambiguousLabel[meterLbl] {
		// ROB-06: >63-char meter label collision — fetch full object to resolve exact spec.meterRef.
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}
	meter := byLabel[meterLbl]
	closed := meta.Labels[meteringv1alpha1.LabelWindowClosed] == labelTrue
	winEnd, hasStamp := parseWindowStamp(meta.Labels[meteringv1alpha1.LabelWindowEnd])
	if !closed {
		// Mirror gcSummaryMeta: only skip open checkpoints still inside an active window owned by a
		// live meter. Elapsed windows (winEnd <= now) are fetched to heal torn labels or close stale checkpoints.
		if hasStamp && winEnd.After(now) && meter != nil {
			return nil
		}
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}

	retention := meteringv1alpha1.DefaultRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention, export = meter.Spec.EffectiveRetentionPeriod(), meter.Spec.Export
	}
	needExport := export.HasSinks() || export.EffectiveRequireExportBeforeDelete()
	exported := meta.Labels[meteringv1alpha1.LabelExported] == labelTrue
	if needExport && !exported {
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}

	if retention <= 0 {
		return nil
	}
	if !hasStamp {
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}
	deadline := winEnd.Add(retention)
	if now.Before(deadline) {
		return nil // fast path: active retention window, zero Get calls
	}
	if now.After(deadline.Add(time.Minute)) {
		kind := meta.Labels[meteringv1alpha1.LabelResourceKind]
		if kind == "" {
			kind = "Pod"
		}
		u := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Namespace: meta.Namespace, Name: meta.Name, UID: meta.UID},
		}
		return &deleteReq{obj: u, typ: recordUsage, kind: kind}
	}
	// Within the 60s sub-minute stamp precision window: verify exact spec.windowEnd.
	var full meteringv1alpha1.ResourceUsage
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
		return m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
	}
	return nil
}

func (m *Metering) gcSummaryMeta(
	ctx context.Context,
	byName, byLabel map[string]*meteringv1alpha1.ResourceMeter,
	ambiguousLabel map[string]bool,
	meta *metav1.PartialObjectMetadata,
	now time.Time,
) *deleteReq {
	if !m.ownsLedgerMeta(meta) {
		return nil
	}
	meterLbl := meta.Labels[meteringv1alpha1.LabelMeterName]
	if ambiguousLabel[meterLbl] {
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}
	meter := byLabel[meterLbl]
	closed := meta.Labels[meteringv1alpha1.LabelWindowClosed] == labelTrue
	winEnd, hasStamp := parseWindowStamp(meta.Labels[meteringv1alpha1.LabelWindowEnd])
	if !closed {
		if hasStamp && winEnd.After(now) && meter != nil {
			return nil // rollup bucket still open; zero Get calls
		}
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}

	retention := meteringv1alpha1.DefaultRollupRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention = meter.Spec.Rollup.EffectiveRetentionPeriod()
		if meter.Spec.Export.ExportsSummaries() {
			export = meter.Spec.Export
		}
	}
	needExport := export.HasSinks() || export.EffectiveRequireExportBeforeDelete()
	exported := meta.Labels[meteringv1alpha1.LabelExported] == labelTrue
	if needExport && !exported {
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}

	if retention <= 0 {
		return nil
	}
	if !hasStamp {
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			return m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return nil
	}
	deadline := winEnd.Add(retention)
	if now.Before(deadline) {
		return nil
	}
	if now.After(deadline.Add(time.Minute)) {
		sum := &meteringv1alpha1.ResourceUsageSummary{
			ObjectMeta: metav1.ObjectMeta{Namespace: meta.Namespace, Name: meta.Name, UID: meta.UID},
		}
		return &deleteReq{obj: sum, typ: recordSummary, kind: "ResourceUsageSummary"}
	}
	var full meteringv1alpha1.ResourceUsageSummary
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
		return m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
	}
	return nil
}

// reapMissing closes slots whose object vanished without a reconciled delete event (tombstone
// evicted from a full buffer or a missed watch event).
func (m *Metering) reapMissing(ctx context.Context, s *meterState, now time.Time) error {
	var seals []metering.Sealed
	for _, id := range s.engine.UIDs("") {
		k := resKey{Kind: id.Kind, Namespace: id.Namespace, Name: id.Name}
		if id.Kind == meteringv1alpha1.MeteredKindNode {
			k.Namespace = ""
		}
		a := m.adapterFor(id.Kind)
		if a == nil || m.deleted.Has(k) {
			continue
		}
		obj := a.newObj()
		err := m.client.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: k.Name}, obj)
		if (err == nil && string(obj.GetUID()) != id.UID) || apierrors.IsNotFound(err) {
			seals = s.engine.Forget(id.UID, metering.FloorSec(now), seals)
		}
	}
	return m.enqueueAndFlushSeals(ctx, s, seals)
}

func (m *Metering) gcUsage(
	ctx context.Context, meter *meteringv1alpha1.ResourceMeter, u *meteringv1alpha1.ResourceUsage, now time.Time,
) *deleteReq {
	log := ctrl.LoggerFrom(ctx).WithValues("resourceUsage", client.ObjectKeyFromObject(u).String())
	if !u.Status.WindowClosed {
		if meter != nil {
			st := m.state(u.Spec.MeterRef)
			var settled time.Time
			if st != nil {
				st.mu.Lock()
				settled = st.settled
				st.mu.Unlock()
			}
			// Still owned by the live engine unless the window already settled or ledger persistence was turned off.
			if meter.Spec.PersistsResourceUsage() && !meter.Spec.DryRun &&
				(u.Spec.WindowEnd.After(now) || settled.IsZero() || u.Spec.WindowEnd.After(settled)) {
				return nil
			}
		}
		// Orphaned by a deleted meter or stale open checkpoint past settledWindowEnd: close at last checkpoint.
		closed := u.DeepCopy()
		closed.Status.WindowClosed = true
		if ar := closed.Status.ActiveRange; ar != nil {
			end := ar.LastSampleTime
			ar.EndTime = &end
		}
		if closed.Labels == nil {
			closed.Labels = map[string]string{}
		}
		closed.Labels[meteringv1alpha1.LabelWindowClosed] = labelTrue
		nowMeta := metav1.NewTime(now)
		apimeta.SetStatusCondition(&closed.Status.Conditions, metav1.Condition{
			Type: meteringv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
			Reason: meteringv1alpha1.ReasonWindowClosed, LastTransitionTime: nowMeta,
		})
		if _, err := m.writeUsage(ctx, closed, true); err != nil {
			log.V(1).Info("closing orphaned record failed", "error", err.Error())
		}
		return nil
	}
	// Self-heal missing window-closed or exported labels after partial patch failures (ROB-05/ROB-07).
	m.repairLedgerLabels(ctx, u, u.Status.WindowClosed, u.Status.Exported)

	retention := meteringv1alpha1.DefaultRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention, export = meter.Spec.EffectiveRetentionPeriod(), meter.Spec.Export
	}
	if meter != nil && !meter.Spec.DryRun && export.HasSinks() && !u.Status.Exported {
		m.enqueueExport(exportItem{
			meter: meter.Name, ref: ptrKey(u), done: slices.Clone(u.Status.ExportedSinks),
			attempts: int(u.Status.ExportAttempts),
			rec:      exporterk8s.FromResourceUsage(u, m.opts.ClusterName),
		})
	}
	if expired(u.Spec.WindowEnd, u.Status.LedgerWindowStatus, retention, export, now) {
		return &deleteReq{obj: u, typ: recordUsage, kind: u.Spec.ResourceRef.Kind}
	}
	return nil
}

func (m *Metering) gcSummary(
	ctx context.Context, meter *meteringv1alpha1.ResourceMeter, s *meteringv1alpha1.ResourceUsageSummary, now time.Time,
) *deleteReq {
	if !s.Status.WindowClosed {
		st := m.state(s.Spec.MeterRef)
		var settled time.Time
		if st != nil {
			st.mu.Lock()
			settled = st.settled
			st.mu.Unlock()
		}
		if s.Spec.WindowEnd.After(now) || (meter != nil && s.Spec.WindowEnd.After(settled)) {
			return nil
		}
		// ROB-07: Use RetryOnConflict, set Ready & Exported conditions, and ALWAYS patch window-closed label.
		key := client.ObjectKeyFromObject(s)
		var updated *meteringv1alpha1.ResourceUsageSummary
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur meteringv1alpha1.ResourceUsageSummary
			if err := m.reader.Get(ctx, key, &cur); err != nil {
				return client.IgnoreNotFound(err)
			}
			if cur.Status.WindowClosed {
				updated = &cur
				return nil
			}
			t := metav1.NewTime(now)
			cur.Status.WindowClosed = true
			cur.Status.LastUpdateTime = &t
			expStatus, expReason := metav1.ConditionTrue, meteringv1alpha1.ReasonExportNotRequired
			if meter != nil && meter.Spec.Export.ExportsSummaries() {
				expStatus, expReason = metav1.ConditionFalse, meteringv1alpha1.ReasonExportPending
			}
			apimeta.SetStatusCondition(&cur.Status.Conditions, metav1.Condition{
				Type: meteringv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
				Reason: meteringv1alpha1.ReasonWindowClosed, LastTransitionTime: t,
			})
			apimeta.SetStatusCondition(&cur.Status.Conditions, metav1.Condition{
				Type: meteringv1alpha1.ConditionExported, Status: expStatus, Reason: expReason, LastTransitionTime: t,
			})
			if err := m.ledgerStatusUpdate(ctx, &cur, recordSummary); err != nil {
				return err
			}
			updated = &cur
			return nil
		})
		if err != nil || updated == nil {
			return nil
		}
		if meter != nil {
			_ = m.closeSummary(ctx, st, meter, updated)
		} else {
			m.repairLedgerLabels(ctx, updated, true, updated.Status.Exported)
		}
		return nil
	}
	m.repairLedgerLabels(ctx, s, s.Status.WindowClosed, s.Status.Exported)

	retention := meteringv1alpha1.DefaultRollupRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention = meter.Spec.Rollup.EffectiveRetentionPeriod()
		if meter.Spec.Export.ExportsSummaries() {
			export = meter.Spec.Export
		}
	}
	if meter != nil && !meter.Spec.DryRun && export.HasSinks() && !s.Status.Exported {
		m.enqueueExport(exportItem{
			meter: meter.Name, summary: true, ref: ptrKey(s), done: slices.Clone(s.Status.ExportedSinks),
			attempts: int(s.Status.ExportAttempts),
			rec:      exporterk8s.FromResourceUsageSummary(s, m.opts.ClusterName),
		})
	}
	if expired(s.Spec.WindowEnd, s.Status.LedgerWindowStatus, retention, export, now) {
		return &deleteReq{obj: s, typ: recordSummary, kind: "ResourceUsageSummary"}
	}
	return nil
}

func (m *Metering) repairLedgerLabels(ctx context.Context, obj client.Object, closed, exported bool) {
	lbls := obj.GetLabels()
	needClosed := closed && lbls[meteringv1alpha1.LabelWindowClosed] != labelTrue
	needExported := exported && lbls[meteringv1alpha1.LabelExported] != labelTrue
	if !needClosed && !needExported {
		return
	}
	patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
	if lbls == nil {
		lbls = map[string]string{}
	}
	if needClosed {
		lbls[meteringv1alpha1.LabelWindowClosed] = labelTrue
	}
	if needExported {
		lbls[meteringv1alpha1.LabelExported] = labelTrue
	}
	obj.SetLabels(lbls)
	_ = m.client.Patch(ctx, obj, patch)
}

func expired(
	windowEnd metav1.Time, st meteringv1alpha1.LedgerWindowStatus,
	retention time.Duration, export *meteringv1alpha1.ExportSpec,
	now time.Time,
) bool {
	if retention <= 0 {
		return false
	}
	deadline := windowEnd.Add(retention)
	if export.EffectiveRequireExportBeforeDelete() && !st.Exported {
		deadline = deadline.Add(export.EffectiveExportMaxHoldPeriod())
	}
	return now.After(deadline)
}

func (m *Metering) deleteRecord(ctx context.Context, obj client.Object, typ, kind string) {
	err := client.IgnoreNotFound(m.client.Delete(ctx, obj, client.Preconditions{UID: ptrUID(obj)}))
	if err == nil {
		prommetrics.RecordExpired(m.opts.ClusterName, kind)
	}
	prommetrics.LedgerWritesTotal.WithLabelValues(typ, "delete", prommetrics.Result(err)).Inc()
}

func ptrKey(o client.Object) *client.ObjectKey {
	k := client.ObjectKeyFromObject(o)
	return &k
}

func ptrUID(o client.Object) *types.UID {
	u := o.GetUID()
	return &u
}

// pageList pages through a list read directly from the API server.
func pageList[L client.ObjectList](
	ctx context.Context, r client.Reader, newList func() L, each func(L) error, opts ...client.ListOption,
) error {
	cont := ""
	for {
		l := newList()
		o := append([]client.ListOption{client.Limit(listPageSize)}, opts...)
		if cont != "" {
			o = append(o, client.Continue(cont))
		}
		if err := r.List(ctx, l, o...); err != nil {
			return err
		}
		if err := each(l); err != nil {
			return err
		}
		cont = l.GetContinue()
		if cont == "" {
			return nil
		}
	}
}
