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
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	recordUsage    = "usage"
	recordSummary  = "summary"
	maxStreamRetry = 5
	listPageSize   = 500
	labelTrue      = "true"
)

// handleSeals records metrics, persists the sealed windows according to the ledger mode, queues
// rollup contributions and enqueues exports.
func (m *Metering) handleSeals(ctx context.Context, s *meterState, seals []metering.Sealed) error {
	if len(seals) == 0 {
		return nil
	}
	meter := s.spec()
	persist := meter.Spec.PersistsResourceUsage()
	rollup := meter.Spec.PersistsSummaries()
	export := meter.Spec.Export.HasSinks()
	return metering.Parallel(m.opts.Workers*2, seals, func(sd metering.Sealed) error {
		u := m.usageRecord(meter, &sd, true)
		wn := u.Spec.WorkloadRef.Name
		if u.Spec.WorkloadRef.UID == u.Spec.ResourceRef.UID {
			wn = standaloneWorkload // BUG-15: standalone objects share one series per kind
		}
		if persist {
			if err := m.writeUsage(ctx, u); err != nil {
				return err
			}
		}
		metering.RecordUsageDeltaWithCluster(m.opts.ClusterName, meter.Name, u.Namespace,
			u.Spec.WorkloadRef.Kind, wn, u.Status.Usage)
		metering.RecordWindowSealed(m.opts.ClusterName, meter.Name, u.Spec.ResourceRef.Kind)
		if rollup {
			s.addPending(u.Name, metering.NewRollupContribution(meter, u))
		}
		if export {
			item := exportItem{meter: meter.Name, rec: exporter.FromResourceUsage(u, m.opts.ClusterName)}
			if persist {
				item.ref = &types.NamespacedName{Namespace: u.Namespace, Name: u.Name}
			}
			m.enqueueExport(item)
		}
		return nil
	})
}

func (m *Metering) ledgerCtx(meter *meteringv1alpha1.ResourceMeter, summary bool) metering.LedgerContext {
	track := meter.Spec.Export.HasSinks() && (!summary || meter.Spec.Export.IncludeSummaries)
	return metering.LedgerContext{Meter: meter.Name, ClusterName: m.opts.ClusterName, TrackExport: track, Now: m.now()}
}

func (m *Metering) usageRecord(meter *meteringv1alpha1.ResourceMeter, sd *metering.Sealed, final bool) *meteringv1alpha1.ResourceUsage {
	return metering.UsageRecord(m.ledgerCtx(meter, false), sd, final)
}

// writeUsage creates or updates a ResourceUsage. A record that is already closed is never touched
// again, which makes every seal and checkpoint write idempotent.
func (m *Metering) writeUsage(ctx context.Context, desired *meteringv1alpha1.ResourceUsage) error {
	status := desired.Status
	obj := desired.DeepCopy()
	err := m.client.Create(ctx, obj)
	switch {
	case err == nil:
		metering.LedgerWritesTotal.WithLabelValues(recordUsage, "create", "success").Inc()
		obj.Status = status
		return m.ledgerStatusUpdate(ctx, obj, recordUsage)
	case apierrors.IsNotFound(err):
		return nil // tenant Namespace is gone
	case apierrors.IsForbidden(err) && strings.Contains(err.Error(), "being terminated"):
		// Terminating Namespace: creates are rejected but an existing checkpoint can still be closed.
	case !apierrors.IsAlreadyExists(err):
		metering.LedgerWritesTotal.WithLabelValues(recordUsage, "create", "error").Inc()
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, client.ObjectKeyFromObject(desired), &cur); err != nil {
			return client.IgnoreNotFound(err)
		}
		if cur.Status.WindowClosed {
			return nil
		}
		if status.WindowClosed && cur.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
			patch := client.MergeFrom(cur.DeepCopy())
			cur.Labels = desired.Labels
			if err := m.client.Patch(ctx, &cur, patch); err != nil {
				return err
			}
		}
		st := status
		st.Conditions = cur.Status.Conditions
		for _, cond := range status.Conditions {
			apimeta.SetStatusCondition(&st.Conditions, cond)
		}
		cur.Status = st
		return m.ledgerStatusUpdate(ctx, &cur, recordUsage)
	})
}

func (m *Metering) ledgerStatusUpdate(ctx context.Context, obj client.Object, typ string) error {
	err := m.client.Status().Update(ctx, obj)
	metering.LedgerWritesTotal.WithLabelValues(typ, "status", metering.Result(err)).Inc()
	return err
}

// checkpoint persists open snapshots of dirty slots (PerResourceOnSeal only).
func (m *Metering) checkpoint(ctx context.Context, s *meterState, now time.Time) {
	meter := s.spec()
	s.mu.Lock()
	s.lastCP = now
	s.mu.Unlock()
	if meter == nil || !meter.Spec.PersistsResourceUsage() {
		return
	}
	seals, cps := s.engine.Checkpoint(metering.FloorSec(now), nil, nil)
	if err := m.handleSeals(ctx, s, seals); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "sealing windows during checkpoint failed", "meter", s.name)
	}
	_ = metering.Parallel(m.opts.Workers*2, cps, func(cp metering.Sealed) error {
		if err := m.writeUsage(ctx, m.usageRecord(meter, &cp, false)); err != nil {
			s.engine.MarkDirty(cp.ID.UID)
			ctrl.LoggerFrom(ctx).V(1).Info("checkpoint write failed; will retry", "meter", s.name, "error", err.Error())
		}
		return nil
	})
}

func (s *meterState) addPending(name string, c metering.RollupContribution) {
	s.mu.Lock()
	s.pending[name] = c
	s.mu.Unlock()
}

// foldRollup applies every pending contribution of windows ending at or before boundary to its
// summary. Each summary records the latest window end it folded (sealedThrough) so replays after a
// crash are never applied twice.
func (m *Metering) foldRollup(ctx context.Context, s *meterState, boundary time.Time) error {
	meter := s.spec()
	if meter == nil || !meter.Spec.PersistsSummaries() {
		return nil
	}
	s.mu.Lock()
	groups := map[types.NamespacedName][]string{}
	for name, c := range s.pending {
		if !c.WindowEnd.After(boundary) {
			k := types.NamespacedName{Namespace: c.Namespace, Name: c.Summary}
			groups[k] = append(groups[k], name)
		}
	}
	s.mu.Unlock()
	keys := slices.Collect(maps.Keys(groups))
	return metering.Parallel(m.opts.Workers*2, keys, func(k types.NamespacedName) error {
		s.mu.Lock()
		cs := make([]metering.RollupContribution, 0, len(groups[k]))
		for _, n := range groups[k] {
			cs = append(cs, s.pending[n])
		}
		s.mu.Unlock()
		if err := m.upsertSummary(ctx, meter, k, cs); err != nil {
			return err
		}
		s.mu.Lock()
		for _, n := range groups[k] {
			delete(s.pending, n)
		}
		s.mu.Unlock()
		return nil
	})
}

func (m *Metering) upsertSummary(
	ctx context.Context, meter *meteringv1alpha1.ResourceMeter, k types.NamespacedName, cs []metering.RollupContribution,
) error {
	c0 := cs[0]
	var closed bool
	var sum *meteringv1alpha1.ResourceUsageSummary
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := &meteringv1alpha1.ResourceUsageSummary{}
		err := m.reader.Get(ctx, k, cur)
		if apierrors.IsNotFound(err) {
			cur = c0.NewSummary(m.ledgerCtx(meter, true))
			if err = m.client.Create(ctx, cur); err != nil {
				return err
			}
			metering.LedgerWritesTotal.WithLabelValues(recordSummary, "create", "success").Inc()
		} else if err != nil {
			return err
		}
		if cur.Status.WindowClosed {
			return nil
		}
		var through time.Time
		if cur.Status.SealedThrough != nil {
			through = cur.Status.SealedThrough.UTC()
		}
		latest := through
		for _, c := range cs {
			if !c.WindowEnd.After(through) {
				continue // already folded before a restart
			}
			metering.AddUsage(&cur.Status.Usage, c.Usage)
			cur.Status.ActiveSeconds += c.Active
			cur.Status.RecordCount++
			if c.WindowEnd.After(latest) {
				latest = c.WindowEnd
			}
		}
		if !latest.After(through) {
			return nil
		}
		lt, now := metav1.NewTime(latest), metav1.NewTime(m.now())
		cur.Status.SealedThrough, cur.Status.LastUpdateTime = &lt, &now
		closed = !latest.Before(c0.BucketEnd)
		cur.Status.WindowClosed = closed
		if closed {
			expStatus, expReason := metav1.ConditionTrue, meteringv1alpha1.ReasonExportNotRequired
			if meter.Spec.Export.HasSinks() && meter.Spec.Export.IncludeSummaries {
				expStatus, expReason = metav1.ConditionFalse, meteringv1alpha1.ReasonExportPending
			}
			apimeta.SetStatusCondition(&cur.Status.Conditions, metav1.Condition{
				Type: meteringv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
				Reason: meteringv1alpha1.ReasonWindowClosed, LastTransitionTime: now,
			})
			apimeta.SetStatusCondition(&cur.Status.Conditions, metav1.Condition{
				Type: meteringv1alpha1.ConditionExported, Status: expStatus, Reason: expReason, LastTransitionTime: now,
			})
		}
		if err := m.ledgerStatusUpdate(ctx, cur, recordSummary); err != nil {
			return err
		}
		sum = cur
		return nil
	})
	if err != nil || sum == nil {
		return client.IgnoreNotFound(err)
	}
	metering.RecordRollupSummary(m.opts.ClusterName, meter.Name)
	if closed {
		return m.closeSummary(ctx, meter, sum)
	}
	return nil
}

// closeSummary flips the window-closed label and enqueues the summary export.
func (m *Metering) closeSummary(ctx context.Context, meter *meteringv1alpha1.ResourceMeter, sum *meteringv1alpha1.ResourceUsageSummary) error {
	if sum.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
		patch := client.MergeFrom(sum.DeepCopy())
		sum.Labels[meteringv1alpha1.LabelWindowClosed] = labelTrue
		if err := m.client.Patch(ctx, sum, patch); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	if meter.Spec.Export.HasSinks() && meter.Spec.Export.IncludeSummaries {
		ref := client.ObjectKeyFromObject(sum)
		m.enqueueExport(exportItem{meter: meter.Name, summary: true, ref: &ref,
			rec: exporter.FromResourceUsageSummary(sum, m.opts.ClusterName)})
	}
	return nil
}

// exportItem is one sealed record waiting to be exported.
type exportItem struct {
	meter    string
	summary  bool
	ref      *types.NamespacedName // persisted ledger object to patch, nil for streamed records
	rec      exporter.ExportRecord
	done     []string
	attempts int
}

func (m *Metering) enqueueExport(it exportItem) {
	select {
	case m.exportQ <- it:
	default:
		// Persisted records are retried by the GC loop; streamed records are lost.
		metering.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(it.meter), "queue_full").Inc()
	}
	metering.ExportQueueDepth.Set(float64(len(m.exportQ)))
}

// runExportFlusher batches queued records per meter and exports them to every sink that has not
// acknowledged them yet.
func (m *Metering) runExportFlusher(ctx context.Context) {
	t := time.NewTicker(m.opts.ExportFlushInterval)
	defer t.Stop()
	var batch []exportItem
	for {
		flush := false
		select {
		case <-ctx.Done():
			for {
				select {
				case it := <-m.exportQ:
					batch = append(batch, it)
				default:
					if len(batch) > 0 {
						dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						m.flushExports(dctx, batch)
						cancel()
						metering.ExportQueueDepth.Set(float64(len(m.exportQ)))
					}
					return
				}
			}
		case it := <-m.exportQ:
			batch = append(batch, it)
			flush = len(batch) >= m.opts.ExportBatchSize
		case <-t.C:
			flush = len(batch) > 0
		}
		if flush {
			batch = m.flushExports(ctx, batch)
			metering.ExportQueueDepth.Set(float64(len(m.exportQ)))
		}
	}
}

// flushExports exports one batch and returns the streamed items that must be retried.
func (m *Metering) flushExports(ctx context.Context, batch []exportItem) []exportItem {
	byMeter := map[string][]int{}
	for i, it := range batch {
		byMeter[it.meter] = append(byMeter[it.meter], i)
	}
	errs := make([]string, len(batch))
	for name, idx := range byMeter {
		s := m.state(name)
		var sinks []exporter.Sink
		if s != nil {
			s.mu.Lock()
			sinks = s.sinks
			s.mu.Unlock()
		}
		for _, sink := range sinks {
			var recs []exporter.ExportRecord
			var pick []int
			for _, i := range idx {
				if !slices.Contains(batch[i].done, sink.Name()) {
					recs, pick = append(recs, batch[i].rec), append(pick, i)
				}
			}
			if len(recs) == 0 {
				continue
			}
			start := time.Now()
			err := sink.Export(ctx, recs)
			metering.ObserveExportDuration(sink.Name(), time.Since(start))
			for _, i := range pick {
				if err != nil {
					errs[i] = exporter.SanitizeError(sink.Name(), err)
				} else {
					batch[i].done = append(batch[i].done, sink.Name())
				}
			}
			metering.RecordExport(m.opts.ClusterName, name, sink.Name(), metering.Result(err))
		}
		if len(sinks) == 0 {
			for _, i := range idx {
				errs[i] = "no export sink is configured"
			}
		}
	}
	idx := make([]int, len(batch))
	for i := range batch {
		idx[i] = i
		batch[i].attempts++
	}
	_ = metering.Parallel(m.opts.Workers*2, idx, func(i int) error {
		if batch[i].ref != nil {
			m.patchExportStatus(ctx, &batch[i], errs[i])
		}
		return nil
	})
	var again []exportItem
	for i, it := range batch {
		if it.ref != nil || errs[i] == "" {
			continue
		}
		if it.attempts >= maxStreamRetry {
			metering.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(it.meter), "retries_exhausted").Inc()
			continue
		}
		again = append(again, it)
	}
	return again
}

// patchExportStatus records acknowledged sinks on the persisted ledger object.
func (m *Metering) patchExportStatus(ctx context.Context, it *exportItem, errMsg string) {
	var obj client.Object
	var ledger func() *meteringv1alpha1.LedgerWindowStatus
	typ := recordUsage
	if it.summary {
		o := &meteringv1alpha1.ResourceUsageSummary{}
		obj, ledger, typ = o, func() *meteringv1alpha1.LedgerWindowStatus { return &o.Status.LedgerWindowStatus }, recordSummary
	} else {
		o := &meteringv1alpha1.ResourceUsage{}
		obj, ledger = o, func() *meteringv1alpha1.LedgerWindowStatus { return &o.Status.LedgerWindowStatus }
	}
	var exported bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := m.reader.Get(ctx, *it.ref, obj); err != nil {
			return err
		}
		st := ledger()
		for _, d := range it.done {
			if !slices.Contains(st.ExportedSinks, d) {
				st.ExportedSinks = append(st.ExportedSinks, d)
			}
		}
		slices.Sort(st.ExportedSinks)
		it.done = slices.Clone(st.ExportedSinks)
		st.ExportAttempts++
		st.LastExportError = errMsg
		now := metav1.NewTime(m.now())
		st.LastUpdateTime = &now
		cond := metav1.Condition{Type: meteringv1alpha1.ConditionExported, Status: metav1.ConditionFalse,
			Reason: meteringv1alpha1.ReasonExportFailed, Message: errMsg}
		if errMsg == "" {
			st.Exported, st.ExportedAt = true, &now
			cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, meteringv1alpha1.ReasonExportSucceeded, ""
		}
		apimeta.SetStatusCondition(&st.Conditions, cond)
		exported = st.Exported
		return m.ledgerStatusUpdate(ctx, obj, typ)
	})
	if err == nil && errMsg != "" && m.recorder != nil {
		m.recorder.Eventf(obj, nil, corev1.EventTypeWarning, meteringv1alpha1.ReasonExportFailed, "Export", "%s", errMsg)
	}
	if err == nil && exported && obj.GetLabels()[meteringv1alpha1.LabelExported] != labelTrue {
		patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
		lbls := obj.GetLabels()
		if lbls == nil {
			lbls = map[string]string{}
		}
		lbls[meteringv1alpha1.LabelExported] = labelTrue
		obj.SetLabels(lbls)
		err = m.client.Patch(ctx, obj, patch)
	}
	if client.IgnoreNotFound(err) != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("recording export status failed", "record", it.ref.String(), "error", err.Error())
	}
}

// fetchSecret reads sink credentials from the controller Namespace (never cached in an informer).
func (m *Metering) fetchSecret(ctx context.Context, name string) (map[string][]byte, error) {
	var sec corev1.Secret
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: m.opts.ControllerNamespace, Name: name}, &sec); err != nil {
		return nil, err
	}
	return sec.Data, nil
}
