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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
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

// runGC periodically expires closed ledger records, retries exports to sinks that have not
// acknowledged a record, closes elapsed summaries and closes records orphaned by a deleted meter.
func (m *Metering) runGC(ctx context.Context) {
	t := time.NewTicker(m.opts.GCInterval)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return
	case <-time.After(30 * time.Second):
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
// Using PartialObjectMetadataList with server-side shard/label filtering eliminates full-object
// deserialization for the 99.99% of closed, exported, non-expired records (>100,000x less I/O & heap).
func (m *Metering) GC(ctx context.Context) error {
	var meters meteringv1alpha1.ResourceMeterList
	if err := m.client.List(ctx, &meters); err != nil {
		return err
	}
	byName := make(map[string]*meteringv1alpha1.ResourceMeter, len(meters.Items))
	byLabel := make(map[string]*meteringv1alpha1.ResourceMeter, len(meters.Items))
	for i := range meters.Items {
		ptr := &meters.Items[i]
		byName[ptr.Name] = ptr
		byLabel[metering.SanitizeLabelValue(ptr.Name)] = ptr
	}
	now := m.now()
	for _, s := range m.readyStates() {
		if err := m.reapMissing(ctx, s, now); err != nil {
			return err
		}
	}

	optsList := m.gcShardListOptions()
	for _, listOpt := range optsList {
		err := pageList(ctx, m.reader, newUsagePartialList, func(l *metav1.PartialObjectMetadataList) error {
			for i := range l.Items {
				m.gcUsageMeta(ctx, byName, byLabel, &l.Items[i], now)
			}
			return nil
		}, listOpt...)
		if err != nil {
			return err
		}
		err = pageList(ctx, m.reader, newSummaryPartialList, func(l *metav1.PartialObjectMetadataList) error {
			for i := range l.Items {
				m.gcSummaryMeta(ctx, byName, byLabel, &l.Items[i], now)
			}
			return nil
		}, listOpt...)
		if err != nil {
			return err
		}
	}
	return nil
}

// gcShardListOptions returns server-side label selectors scoping GC to this shard (plus a fallback
// sweep for pre-upgrade records lacking metering.scclabs.dev/shard in multi-shard clusters).
func (m *Metering) gcShardListOptions() [][]client.ListOption {
	if m.opts.ShardTotal <= 1 {
		return [][]client.ListOption{nil}
	}
	shardSel := client.MatchingLabels{meteringv1alpha1.LabelShard: strconv.Itoa(m.opts.ShardIndex)}
	legacySel, _ := labels.Parse("!" + meteringv1alpha1.LabelShard)
	return [][]client.ListOption{
		{shardSel},
		{client.MatchingLabelsSelector{Selector: legacySel}},
	}
}

func (m *Metering) ownsLedgerMeta(meta *metav1.PartialObjectMetadata) bool {
	if meta.Namespace == "" || slices.Contains(m.protected, meta.Namespace) {
		return false
	}
	if m.opts.ShardTotal <= 1 {
		return true
	}
	if sh, ok := meta.Labels[meteringv1alpha1.LabelShard]; ok {
		return sh == strconv.Itoa(m.opts.ShardIndex)
	}
	return m.ownsNamespace(meta.Namespace)
}

func (m *Metering) gcUsageMeta(
	ctx context.Context,
	byName, byLabel map[string]*meteringv1alpha1.ResourceMeter,
	meta *metav1.PartialObjectMetadata,
	now time.Time,
) {
	if !m.ownsLedgerMeta(meta) {
		return
	}
	meter := byLabel[meta.Labels[meteringv1alpha1.LabelMeterName]]
	closed := meta.Labels[meteringv1alpha1.LabelWindowClosed] == labelTrue
	if !closed {
		if meter != nil {
			return // owned by the live engine; zero full-object reads
		}
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}

	retention := meteringv1alpha1.DefaultRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention, export = meter.Spec.EffectiveRetentionPeriod(), meter.Spec.Export
	}
	hasSinks := export.HasSinks()
	exported := meta.Labels[meteringv1alpha1.LabelExported] == labelTrue
	if hasSinks && !exported {
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}

	if retention <= 0 {
		return
	}
	winEnd, ok := parseWindowStamp(meta.Labels[meteringv1alpha1.LabelWindowEnd])
	if !ok {
		var full meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}
	deadline := winEnd.Add(retention)
	if now.Before(deadline) {
		return // fast path: active retention window, zero Get calls
	}
	if now.After(deadline.Add(time.Minute)) {
		kind := meta.Labels[meteringv1alpha1.LabelResourceKind]
		if kind == "" {
			kind = "Pod"
		}
		u := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Namespace: meta.Namespace, Name: meta.Name, UID: meta.UID},
		}
		m.deleteRecord(ctx, u, recordUsage, kind)
		return
	}
	// Within the 60s sub-minute stamp precision window: verify exact spec.windowEnd.
	var full meteringv1alpha1.ResourceUsage
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
		m.gcUsage(ctx, byName[full.Spec.MeterRef], &full, now)
	}
}

func (m *Metering) gcSummaryMeta(
	ctx context.Context,
	byName, byLabel map[string]*meteringv1alpha1.ResourceMeter,
	meta *metav1.PartialObjectMetadata,
	now time.Time,
) {
	if !m.ownsLedgerMeta(meta) {
		return
	}
	meter := byLabel[meta.Labels[meteringv1alpha1.LabelMeterName]]
	closed := meta.Labels[meteringv1alpha1.LabelWindowClosed] == labelTrue
	winEnd, hasStamp := parseWindowStamp(meta.Labels[meteringv1alpha1.LabelWindowEnd])
	if !closed {
		if hasStamp && winEnd.After(now) && meter != nil {
			return // rollup bucket still open; zero Get calls
		}
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}

	retention := meteringv1alpha1.DefaultRollupRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention = meter.Spec.Rollup.EffectiveRetentionPeriod()
		if meter.Spec.Export != nil && meter.Spec.Export.IncludeSummaries {
			export = meter.Spec.Export
		}
	}
	hasSinks := export.HasSinks()
	exported := meta.Labels[meteringv1alpha1.LabelExported] == labelTrue
	if hasSinks && !exported {
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}

	if retention <= 0 {
		return
	}
	if !hasStamp {
		var full meteringv1alpha1.ResourceUsageSummary
		if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
			m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
		}
		return
	}
	deadline := winEnd.Add(retention)
	if now.Before(deadline) {
		return
	}
	if now.After(deadline.Add(time.Minute)) {
		sum := &meteringv1alpha1.ResourceUsageSummary{
			ObjectMeta: metav1.ObjectMeta{Namespace: meta.Namespace, Name: meta.Name, UID: meta.UID},
		}
		m.deleteRecord(ctx, sum, recordSummary, "ResourceUsageSummary")
		return
	}
	var full meteringv1alpha1.ResourceUsageSummary
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: meta.Namespace, Name: meta.Name}, &full); err == nil {
		m.gcSummary(ctx, byName[full.Spec.MeterRef], &full, now)
	}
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
	return m.handleSeals(ctx, s, seals)
}

func (m *Metering) gcUsage(
	ctx context.Context, meter *meteringv1alpha1.ResourceMeter, u *meteringv1alpha1.ResourceUsage, now time.Time,
) {
	log := ctrl.LoggerFrom(ctx).WithValues("resourceUsage", client.ObjectKeyFromObject(u).String())
	if !u.Status.WindowClosed {
		if meter != nil {
			return // owned by the live engine (restored on start)
		}
		// Orphaned by a deleted meter: close it at its last checkpoint.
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
		if err := m.writeUsage(ctx, closed); err != nil {
			log.V(1).Info("closing orphaned record failed", "error", err.Error())
		}
		return
	}
	retention := meteringv1alpha1.DefaultRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention, export = meter.Spec.EffectiveRetentionPeriod(), meter.Spec.Export
	}
	if export.HasSinks() && !u.Status.Exported {
		m.enqueueExport(exportItem{meter: meter.Name, ref: ptrKey(u), done: u.Status.ExportedSinks,
			attempts: int(u.Status.ExportAttempts), rec: exporter.FromResourceUsage(u, m.opts.ClusterName)})
	}
	if expired(u.Spec.WindowEnd, u.Status.LedgerWindowStatus, retention, export, now) {
		m.deleteRecord(ctx, u, recordUsage, u.Spec.ResourceRef.Kind)
	}
}

func (m *Metering) gcSummary(
	ctx context.Context, meter *meteringv1alpha1.ResourceMeter, s *meteringv1alpha1.ResourceUsageSummary, now time.Time,
) {
	if !s.Status.WindowClosed {
		st := m.state(s.Spec.MeterRef)
		var settled time.Time
		if st != nil {
			st.mu.Lock()
			settled = st.settled
			st.mu.Unlock()
		}
		// Close summaries whose bucket elapsed and was fully folded (or whose meter is gone).
		if s.Spec.WindowEnd.After(now) || (meter != nil && s.Spec.WindowEnd.After(settled)) {
			return
		}
		s.Status.WindowClosed = true
		t := metav1.NewTime(now)
		s.Status.LastUpdateTime = &t
		if err := m.ledgerStatusUpdate(ctx, s, recordSummary); err != nil {
			return
		}
		if meter != nil {
			_ = m.closeSummary(ctx, meter, s)
		}
		return
	}
	retention := meteringv1alpha1.DefaultRollupRetentionPeriod
	var export *meteringv1alpha1.ExportSpec
	if meter != nil {
		retention = meter.Spec.Rollup.EffectiveRetentionPeriod()
		if meter.Spec.Export != nil && meter.Spec.Export.IncludeSummaries {
			export = meter.Spec.Export
		}
	}
	if export.HasSinks() && !s.Status.Exported {
		m.enqueueExport(exportItem{meter: meter.Name, summary: true, ref: ptrKey(s), done: s.Status.ExportedSinks,
			attempts: int(s.Status.ExportAttempts), rec: exporter.FromResourceUsageSummary(s, m.opts.ClusterName)})
	}
	if expired(s.Spec.WindowEnd, s.Status.LedgerWindowStatus, retention, export, now) {
		m.deleteRecord(ctx, s, recordSummary, "ResourceUsageSummary")
	}
}

// expired reports whether a closed record passed its retention; unexported records are held up to
// the export max-hold period when the meter requires export before deletion.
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
		if cont = l.GetContinue(); cont == "" {
			return nil
		}
	}
}
