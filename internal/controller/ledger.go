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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	exporterk8s "github.com/scclabs/metering/pkg/exporter/k8s"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

const (
	recordUsage    = "usage"
	recordSummary  = "summary"
	maxStreamRetry = 5
	listPageSize   = 500
	spillBatchSize = 512
	labelTrue      = "true"
	minSinkBackoff = time.Second
	maxSinkBackoff = time.Minute
)

// flushNewSeals persists newly sealed windows from a single resource observation without letting
// unrelated pending seals from another tenant block or fail the current reconcile. Transiently
// failed seals are appended to s.pendingSeals for tickMeter to retry; terminal errors are dead-lettered.
func (m *Metering) flushNewSeals(ctx context.Context, s *meterState, seals []metering.Sealed) error {
	if len(seals) == 0 {
		return nil
	}
	items := make([]pendingSeal, len(seals))
	for i := range seals {
		items[i] = pendingSeal{sealed: seals[i]}
	}
	failed, firstErr := m.processSeals(ctx, s, items)
	if len(failed) > 0 {
		s.sealMu.Lock()
		s.pendingSeals = append(s.pendingSeals, failed...)
		s.sealMu.Unlock()
	}
	return firstErr
}

// enqueueAndFlushSeals appends newly sealed windows to s.pendingSeals and flushes all pending
// seals, removing succeeded and terminal/dead-lettered entries so transient API failures never
// drop windows (ROB-01) while permanent single-tenant rejections cannot stall cluster sealing.
func (m *Metering) enqueueAndFlushSeals(ctx context.Context, s *meterState, seals []metering.Sealed) error {
	if len(seals) == 0 && !s.hasPendingSeals() {
		return nil
	}
	s.sealMu.Lock()
	defer s.sealMu.Unlock()
	for i := range seals {
		s.pendingSeals = append(s.pendingSeals, pendingSeal{sealed: seals[i]})
	}
	if len(s.pendingSeals) == 0 {
		return nil
	}
	failed, firstErr := m.processSeals(ctx, s, s.pendingSeals)
	s.pendingSeals = failed
	return firstErr
}

// isTerminalLedgerError identifies permanent API rejections (e.g., tenant ResourceQuota Forbidden,
// admission policy rejection, or 422 Invalid) that retrying will never cure.
func isTerminalLedgerError(err error) bool {
	return apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) ||
		apierrors.IsForbidden(err) ||
		apierrors.IsMethodNotSupported(err) ||
		apierrors.IsRequestEntityTooLargeError(err)
}

// processSeals persists sealed windows according to ledgerMode, queues rollup contributions,
// accumulates window manifests, and enqueues exports. Returns any transiently failed seals to retry.
func (m *Metering) processSeals(
	ctx context.Context, s *meterState, items []pendingSeal,
) (failed []pendingSeal, firstErr error) {
	if len(items) == 0 {
		return nil, nil
	}
	meter := s.spec()
	if meter == nil {
		return nil, nil
	}
	if meter.Spec.DryRun {
		for i := range items {
			prommetrics.RecordDryRunEstimated(m.opts.ClusterName, meter.Name, string(items[i].sealed.ID.Kind))
		}
		return nil, nil
	}
	persist := meter.Spec.PersistsResourceUsage()
	rollup := meter.Spec.PersistsSummaries()
	export := meter.Spec.Export.HasSinks()
	wantManifest := export && meter.Spec.Export != nil && meter.Spec.Export.EmitWindowManifest

	errs := make([]error, len(items))
	idx := make([]int, len(items))
	for i := range idx {
		idx[i] = i
	}
	_ = metering.Parallel(m.opts.Workers*2, idx, func(i int) error {
		sd := items[i].sealed
		u := m.usageRecord(meter, &sd, true)
		if persist {
			alreadyClosed, err := m.writeUsage(ctx, u, sd.Persisted)
			if err != nil {
				errs[i] = err
				return nil
			}
			// ROB-02: Skip duplicate metrics/rollup/export when an already-closed record was encountered.
			if alreadyClosed {
				return nil
			}
		}
		prommetrics.RecordWindowSealed(m.opts.ClusterName, meter.Name, u.Spec.ResourceRef.Kind)
		if rollup {
			c := metering.NewRollupContributionWithShard(meter, u, m.rollupShardSuffix(u.Namespace))
			if s.addPendingWithCap(u.Namespace+"/"+u.Name, c, meter.Name, m.opts.MaxSummaryGroupsPerNS) {
				prommetrics.RecordRollupCardinalityOverflow(m.opts.ClusterName, meter.Name)
			}
		}
		if export {
			rec := exporterk8s.FromResourceUsage(u, m.opts.ClusterName)
			if wantManifest {
				s.recordManifestUsage(sd.WindowStart, sd.WindowEnd, rec)
			}
			item := exportItem{meter: meter.Name, rec: rec, fallbackSinks: s.retainSinks()}
			if persist {
				item.ref = &types.NamespacedName{Namespace: u.Namespace, Name: u.Name}
			}
			m.enqueueExport(item)
		}
		return nil
	})

	for i, err := range errs {
		if err == nil {
			continue
		}
		next := items[i]
		next.retries++
		if isTerminalLedgerError(err) || next.retries >= maxSealRetries {
			ctrl.LoggerFrom(ctx).Error(err, "dead-lettering sealed usage window after terminal error or max retries",
				"meter", meter.Name, "namespace", next.sealed.ID.Namespace,
				"resource", next.sealed.ID.Name, "retries", next.retries)
			if m.recorder != nil {
				m.recorder.Eventf(meter, nil, corev1.EventTypeWarning, "SealWriteDropped", "WriteUsage",
					"Dropped sealed usage for %s/%s after %d attempt(s): %s",
					next.sealed.ID.Namespace, next.sealed.ID.Name, next.retries, err.Error())
			}
			continue
		}
		if firstErr == nil {
			firstErr = err
		}
		failed = append(failed, next)
	}
	return failed, firstErr
}

func (m *Metering) rollupShardSuffix(ns string) string {
	if metering.IsSubshardedNamespace(ns, m.opts.ShardTotal, m.subshard) {
		return "s" + strconv.Itoa(m.opts.ShardIndex)
	}
	return ""
}

func (m *Metering) ledgerCtx(meter *meteringv1alpha1.ResourceMeter, summary bool) metering.LedgerContext {
	track := meter.Spec.Export.HasSinks() && (!summary || meter.Spec.Export.ExportsSummaries())
	return metering.LedgerContext{
		Meter:       meter.Name,
		ClusterName: m.opts.ClusterName,
		ShardIndex:  m.opts.ShardIndex,
		HasShard:    true,
		TrackExport: track,
		Now:         m.now(),
	}
}

func (m *Metering) usageRecord(
	meter *meteringv1alpha1.ResourceMeter, sd *metering.Sealed, final bool,
) *meteringv1alpha1.ResourceUsage {
	return metering.UsageRecord(m.ledgerCtx(meter, false), sd, final)
}

// writeUsage creates or updates a ResourceUsage, copying the assigned Kubernetes UID back onto
// desired (ROB-05). On updates, status is written BEFORE patching window-closed=true so a crash
// between the two calls never leaves a torn record. Returns alreadyClosed=true when the server
// already holds a closed record (ROB-02).
func (m *Metering) writeUsage(
	ctx context.Context, desired *meteringv1alpha1.ResourceUsage, persisted bool,
) (alreadyClosed bool, err error) {
	status := desired.Status
	if !persisted {
		obj := desired.DeepCopy()
		createErr := m.client.Create(ctx, obj)
		switch {
		case createErr == nil:
			prommetrics.LedgerWritesTotal.WithLabelValues(recordUsage, "create", "success").Inc()
			desired.UID = obj.UID
			obj.Status = status
			return false, m.ledgerStatusUpdate(ctx, obj, recordUsage)
		case apierrors.IsNotFound(createErr):
			return false, nil // tenant Namespace is gone
		case apierrors.IsForbidden(createErr) && strings.Contains(createErr.Error(), "being terminated"):
			// Terminating Namespace: creates are rejected but an existing checkpoint can still be closed.
		case !apierrors.IsAlreadyExists(createErr):
			prommetrics.LedgerWritesTotal.WithLabelValues(recordUsage, "create", "error").Inc()
			return false, createErr
		}
	}

	var updated *meteringv1alpha1.ResourceUsage
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur meteringv1alpha1.ResourceUsage
		if err := m.reader.Get(ctx, client.ObjectKeyFromObject(desired), &cur); err != nil {
			if apierrors.IsNotFound(err) && persisted {
				// Checkpoint was deleted externally (e.g. manual cleanup); create fresh once.
				obj := desired.DeepCopy()
				if cerr := m.client.Create(ctx, obj); cerr != nil {
					if apierrors.IsNotFound(cerr) ||
						(apierrors.IsForbidden(cerr) && strings.Contains(cerr.Error(), "being terminated")) {
						return nil
					}
					return cerr
				}
				prommetrics.LedgerWritesTotal.WithLabelValues(recordUsage, "create", "success").Inc()
				desired.UID = obj.UID
				obj.Status = status
				return m.ledgerStatusUpdate(ctx, obj, recordUsage)
			}
			return client.IgnoreNotFound(err)
		}
		desired.UID = cur.UID
		if cur.Status.WindowClosed {
			// Only report alreadyClosed when both status and the window-closed label were already
			// finalized; if a previous attempt failed between Status().Update and Patch(label),
			// repairing the label below lets processSeals finish rollup/manifest/export.
			alreadyClosed = cur.Labels[meteringv1alpha1.LabelWindowClosed] == labelTrue
			updated = &cur
			return nil
		}
		st := status
		st.Conditions = cur.Status.Conditions
		for _, cond := range status.Conditions {
			apimeta.SetStatusCondition(&st.Conditions, cond)
		}
		cur.Status = st
		// ROB-05: Persist status BEFORE flipping the window-closed label.
		if err := m.ledgerStatusUpdate(ctx, &cur, recordUsage); err != nil {
			return err
		}
		updated = &cur
		return nil
	})
	if err != nil || updated == nil {
		return alreadyClosed, err
	}
	if status.WindowClosed && updated.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
		patch := client.MergeFrom(updated.DeepCopy())
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		maps.Copy(updated.Labels, desired.Labels)
		updated.Labels[meteringv1alpha1.LabelWindowClosed] = labelTrue
		if pErr := m.client.Patch(ctx, updated, patch); pErr != nil && !apierrors.IsNotFound(pErr) {
			return alreadyClosed, pErr
		}
	}
	return alreadyClosed, nil
}

func (m *Metering) ledgerStatusUpdate(ctx context.Context, obj client.Object, typ string) error {
	err := m.client.Status().Update(ctx, obj)
	prommetrics.LedgerWritesTotal.WithLabelValues(typ, "status", prommetrics.Result(err)).Inc()
	return err
}

// checkpoint persists open snapshots of dirty slots (PerResourceOnSeal only).
func (m *Metering) checkpoint(ctx context.Context, s *meterState, now time.Time) {
	meter := s.spec()
	s.mu.Lock()
	s.lastCP = now
	s.mu.Unlock()
	if meter == nil || meter.Spec.DryRun || !meter.Spec.PersistsResourceUsage() {
		return
	}
	seals, cps := s.engine.Checkpoint(metering.FloorSec(now), nil, nil)
	if err := m.enqueueAndFlushSeals(ctx, s, seals); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "sealing windows during checkpoint failed", "meter", s.name)
	}
	_ = metering.Parallel(m.opts.Workers*2, cps, func(cp metering.Sealed) error {
		if _, err := m.writeUsage(ctx, m.usageRecord(meter, &cp, false), cp.Persisted); err != nil {
			s.engine.MarkDirty(cp.ID.UID)
			ctrl.LoggerFrom(ctx).V(1).Info("checkpoint write failed; will retry", "meter", s.name, "error", err.Error())
		}
		return nil
	})
}

// addPendingWithCap enforces per-(namespace, rollup bucket) summary cardinality bounds whenever
// groupByDimensions OR dimensionKeys partitions summaries (VULN-03), conserving totals in _overflow.
func (s *meterState) addPendingWithCap(
	key string, c metering.RollupContribution, meterName string, maxGroups int,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	overflowed := false
	if c.HasDimensionPartition() && maxGroups > 0 {
		if s.nsGroups == nil {
			s.nsGroups = map[int64]map[string]map[string]struct{}{}
		}
		bUnix := c.Bucket.Unix()
		byNS := s.nsGroups[bUnix]
		if byNS == nil {
			byNS = map[string]map[string]struct{}{}
			s.nsGroups[bUnix] = byNS
		}
		set := byNS[c.Namespace]
		if set == nil {
			set = map[string]struct{}{}
			byNS[c.Namespace] = set
		}
		if _, exists := set[c.Summary]; !exists {
			if len(set) >= maxGroups {
				c.CollapseToOverflow(meterName)
				overflowed = true
			} else {
				set[c.Summary] = struct{}{}
			}
		}
	}
	s.pending[key] = c
	return overflowed
}

// emitWindowManifests pops completed window manifest accumulators (or all accumulators when
// forceFinal is true on meter deletion) and enqueues them onto exportQ behind the sealed records.
func (m *Metering) emitWindowManifests(s *meterState, boundary, now time.Time, forceFinal bool) {
	meter := s.spec()
	if meter == nil || meter.Spec.DryRun || meter.Spec.Export == nil || !meter.Spec.Export.EmitWindowManifest {
		return
	}
	boundUnix := boundary.Unix()
	var ready []*exporter.ManifestAccumulator
	s.mu.Lock()
	for k, acc := range s.manifestAcc {
		if forceFinal || k.end <= boundUnix {
			ready = append(ready, acc)
			delete(s.manifestAcc, k)
		}
	}
	s.mu.Unlock()
	for _, acc := range ready {
		manifest := acc.Build(m.opts.ClusterName, meter.Name, m.opts.ShardIndex, m.opts.ShardTotal, now)
		if manifest.RecordCount > 0 {
			m.enqueueExport(exportItem{
				meter:         meter.Name,
				manifest:      &manifest,
				fallbackSinks: s.retainSinks(),
			})
		}
	}
}

type namedRollupContrib struct {
	key string
	c   metering.RollupContribution
}

// foldRollup applies pending contributions to their ResourceUsageSummary. Serialized per meter
// via s.rollupMu (RACE-02). When forceFinal is true (meter removal), partial open buckets are
// folded and closed immediately (ROB-06).
func (m *Metering) foldRollup(ctx context.Context, s *meterState, boundary time.Time, forceFinal bool) error {
	s.rollupMu.Lock()
	defer s.rollupMu.Unlock()

	meter := s.spec()
	if meter == nil || meter.Spec.DryRun || !meter.Spec.PersistsSummaries() {
		return nil
	}
	s.mu.Lock()
	groups := map[types.NamespacedName][]namedRollupContrib{}
	for key, c := range s.pending {
		if forceFinal || !c.WindowEnd.After(boundary) {
			k := types.NamespacedName{Namespace: c.Namespace, Name: c.Summary}
			groups[k] = append(groups[k], namedRollupContrib{key: key, c: c})
		}
	}
	s.mu.Unlock()
	keys := slices.Collect(maps.Keys(groups))
	err := metering.Parallel(m.opts.Workers*2, keys, func(k types.NamespacedName) error {
		entries := groups[k]
		if len(entries) == 0 {
			return nil
		}
		if err := m.upsertSummary(ctx, s, meter, k, entries, forceFinal); err != nil {
			return err
		}
		s.mu.Lock()
		for _, e := range entries {
			delete(s.pending, e.key)
		}
		s.mu.Unlock()
		return nil
	})
	if err == nil {
		stepSec := int64(meter.Spec.Rollup.EffectiveWindowDuration() / time.Second)
		boundUnix := boundary.Unix()
		s.mu.Lock()
		for bUnix := range s.nsGroups {
			if forceFinal || bUnix+stepSec <= boundUnix {
				delete(s.nsGroups, bUnix)
			}
		}
		s.mu.Unlock()
	}
	return err
}

func (m *Metering) upsertSummary(
	ctx context.Context, s *meterState, meter *meteringv1alpha1.ResourceMeter,
	k types.NamespacedName, entries []namedRollupContrib, forceFinal bool,
) error {
	c0 := entries[0].c
	var closed bool
	var sum *meteringv1alpha1.ResourceUsageSummary

	err := retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		cur := &meteringv1alpha1.ResourceUsageSummary{}
		err := m.reader.Get(ctx, k, cur)
		if apierrors.IsNotFound(err) {
			cur = c0.NewSummary(m.ledgerCtx(meter, true))
			if err = m.client.Create(ctx, cur); err != nil {
				if apierrors.IsNotFound(err) ||
					(apierrors.IsForbidden(err) && strings.Contains(err.Error(), "being terminated")) {
					return nil
				}
				return err
			}
			prommetrics.LedgerWritesTotal.WithLabelValues(recordSummary, "create", "success").Inc()
		} else if err != nil {
			return err
		}
		if cur.Status.WindowClosed {
			// If a previous closeSummary failed between Status().Update and Patch(window-closed=true),
			// complete the label patch and export enqueue on retry.
			if cur.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
				sum = cur
				closed = true
			}
			return nil
		}
		var through time.Time
		if cur.Status.SealedThrough != nil {
			through = cur.Status.SealedThrough.UTC()
		}
		latest := through
		applied := 0
		for _, e := range entries {
			c := e.c
			if !c.WindowEnd.After(through) {
				continue // already folded before a restart
			}
			metering.AddUsage(&cur.Status.Usage, c.Usage)
			cur.Status.ActiveSeconds = metering.SatAddInt64(cur.Status.ActiveSeconds, c.Active)
			cur.Status.RecordCount = metering.SatAddInt32(cur.Status.RecordCount, 1)
			applied++
			if c.WindowEnd.After(latest) {
				latest = c.WindowEnd
			}
		}
		if applied == 0 && !forceFinal {
			return nil
		}
		now := metav1.NewTime(m.now())
		if !latest.IsZero() {
			lt := metav1.NewTime(latest)
			cur.Status.SealedThrough = &lt
		}
		cur.Status.LastUpdateTime = &now
		closed = forceFinal || (!latest.IsZero() && !latest.Before(c0.BucketEnd))
		cur.Status.WindowClosed = closed
		if closed {
			expStatus, expReason := metav1.ConditionTrue, meteringv1alpha1.ReasonExportNotRequired
			if meter.Spec.Export.ExportsSummaries() {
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
	prommetrics.RecordRollupSummary(m.opts.ClusterName, meter.Name)
	if closed {
		return m.closeSummary(ctx, s, meter, sum)
	}
	return nil
}

// closeSummary flips the window-closed label and enqueues the summary export.
func (m *Metering) closeSummary(
	ctx context.Context, s *meterState, meter *meteringv1alpha1.ResourceMeter, sum *meteringv1alpha1.ResourceUsageSummary,
) error {
	if sum.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
		patch := client.MergeFrom(sum.DeepCopy())
		if sum.Labels == nil {
			sum.Labels = map[string]string{}
		}
		sum.Labels[meteringv1alpha1.LabelWindowClosed] = labelTrue
		if err := m.client.Patch(ctx, sum, patch); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	if meter.Spec.Export.ExportsSummaries() {
		ref := client.ObjectKeyFromObject(sum)
		var fb *sinkSet
		if s != nil {
			fb = s.retainSinks()
		}
		m.enqueueExport(exportItem{
			meter: meter.Name, summary: true, ref: &ref,
			rec:           exporterk8s.FromResourceUsageSummary(sum, m.opts.ClusterName),
			fallbackSinks: fb,
		})
	}
	return nil
}

// exportItem is one sealed record (or window manifest barrier) waiting to be exported.
type exportItem struct {
	meter         string
	summary       bool
	ref           *types.NamespacedName // persisted ledger object to patch, nil for streamed records
	rec           exporter.ExportRecord
	manifest      *exporter.WindowManifest // non-nil for window reconciliation manifest barriers
	done          []string
	attempts      int
	spillSeg      string   // non-empty when replayed from SpilloverWAL (two-phase Peek/Ack)
	fallbackSinks *sinkSet // retained ref for in-flight exports surviving removeMeter (RACE-01/ROB-06)
}

func (it *exportItem) releaseSinks() {
	if it.fallbackSinks != nil {
		it.fallbackSinks.release()
		it.fallbackSinks = nil
	}
}

func (m *Metering) enqueueExport(it exportItem) {
	select {
	case m.exportQ <- it:
	default:
		it.releaseSinks()
		if m.spill != nil && it.ref == nil && it.manifest == nil {
			m.bufferSpill(sinks.SpillEntry{Meter: it.meter, Record: it.rec, Done: slices.Clone(it.done)})
			return
		}
		prommetrics.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(it.meter), "queue_full").Inc()
	}
	prommetrics.ExportQueueDepth.Set(float64(len(m.exportQ)))
}

func (m *Metering) bufferSpill(e sinks.SpillEntry) {
	var toFlush []sinks.SpillEntry
	m.spillMu.Lock()
	m.spillBuf = append(m.spillBuf, e)
	if len(m.spillBuf) >= spillBatchSize {
		toFlush = m.spillBuf
		m.spillBuf = nil
	}
	m.spillMu.Unlock()
	if len(toFlush) > 0 {
		m.writeSpillBatch(toFlush)
	}
}

func (m *Metering) flushSpillBuffer() {
	if m.spill == nil {
		return
	}
	m.spillMu.Lock()
	toFlush := m.spillBuf
	m.spillBuf = nil
	m.spillMu.Unlock()
	if len(toFlush) > 0 {
		m.writeSpillBatch(toFlush)
	}
}

func (m *Metering) writeSpillBatch(entries []sinks.SpillEntry) {
	if m.spill == nil || len(entries) == 0 {
		return
	}
	if err := m.spill.Append(entries); err != nil {
		for _, e := range entries {
			prommetrics.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(e.Meter), "spill_error").Inc()
		}
		return
	}
	prommetrics.ExportSpillBytesGauge.Set(float64(m.spill.Bytes()))
}

// runExportFlusher batches queued records per meter and exports them concurrently across sinks,
// using two-phase PeekOldest/Ack on the SpilloverWAL and flushing unsent streamed items to WAL on exit.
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
						dctx, cancel := context.WithTimeout(context.Background(), shutdownExportDrainTimeout)
						again := m.flushExports(dctx, batch, true)
						cancel()
						// ROB-03: Persist any remaining unsent streamed records to WAL on shutdown.
						m.spillRemainingOnShutdown(again)
						prommetrics.ExportQueueDepth.Set(float64(len(m.exportQ)))
					}
					m.flushSpillBuffer()
					return
				}
			}
		case it := <-m.exportQ:
			batch = append(batch, it)
			flush = len(batch) >= m.opts.ExportBatchSize
		case <-t.C:
			m.flushSpillBuffer()
			if m.spill != nil && len(batch) < m.opts.ExportBatchSize {
				// ROB-03: Two-phase PeekOldestFiltered — segments stay on disk until Ack after export
				// succeeds, skipping meters whose sinks are all backed off so healthy meters aren't blocked.
				if walBatches, err := m.spill.PeekOldestFiltered(4, m.isMeterAllSinksBackedOff); err == nil && len(walBatches) > 0 {
					for _, wb := range walBatches {
						for _, e := range wb.Entries {
							batch = append(batch, exportItem{
								meter:    e.Meter,
								rec:      e.Record,
								done:     slices.Clone(e.Done),
								spillSeg: wb.Segment,
							})
						}
					}
				}
			}
			flush = len(batch) > 0
		}
		if flush {
			batch = m.flushExports(ctx, batch, false)
			prommetrics.ExportQueueDepth.Set(float64(len(m.exportQ)))
		}
	}
}

func (m *Metering) spillRemainingOnShutdown(again []exportItem) {
	if len(again) == 0 {
		return
	}
	var toSpill []sinks.SpillEntry
	for i := range again {
		it := &again[i]
		it.releaseSinks()
		if it.manifest != nil || it.ref != nil || it.spillSeg != "" {
			continue // already persisted in CR or still unacked in WAL
		}
		if m.spill != nil {
			toSpill = append(toSpill, sinks.SpillEntry{Meter: it.meter, Record: it.rec, Done: slices.Clone(it.done)})
		} else {
			prommetrics.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(it.meter), "shutdown_drop").Inc()
		}
	}
	if len(toSpill) > 0 {
		m.writeSpillBatch(toSpill)
	}
}

func (m *Metering) sinkBackoffKey(meterName, sinkName string) string {
	return meterName + "|" + sinkName
}

func (m *Metering) clearSinkBackoffForMeter(meterName string) {
	prefix := meterName + "|"
	m.backoffMu.Lock()
	for k := range m.sinkBackoff {
		if strings.HasPrefix(k, prefix) {
			delete(m.sinkBackoff, k)
		}
	}
	m.backoffMu.Unlock()
}

func (m *Metering) isMeterAllSinksBackedOff(meterName string) bool {
	s := m.state(meterName)
	if s == nil {
		// Deleted meter must NOT be skipped so its dead WAL segments get drained and Acked.
		return false
	}
	ss := s.retainSinks()
	if ss == nil || len(ss.list) == 0 {
		ss.release()
		return false
	}
	defer ss.release()
	now := m.now()
	for _, sink := range ss.list {
		if !m.isSinkBackedOff(meterName, sink.Name(), now) {
			return false
		}
	}
	return true
}

func (m *Metering) isSinkBackedOff(meterName, sinkName string, now time.Time) bool {
	m.backoffMu.Lock()
	st := m.sinkBackoff[m.sinkBackoffKey(meterName, sinkName)]
	backedOff := st != nil && now.Before(st.nextAt)
	m.backoffMu.Unlock()
	return backedOff
}

func (m *Metering) recordSinkOutcome(meterName, sinkName string, err error, now time.Time) {
	key := m.sinkBackoffKey(meterName, sinkName)
	m.backoffMu.Lock()
	defer m.backoffMu.Unlock()
	if err == nil {
		delete(m.sinkBackoff, key)
		return
	}
	st := m.sinkBackoff[key]
	if st == nil {
		st = &sinkBackoffState{}
		m.sinkBackoff[key] = st
	}
	st.failures++
	delay := min(minSinkBackoff<<min(st.failures-1, 6), maxSinkBackoff)
	if ra := sinks.RetryAfterFrom(err); ra > delay {
		delay = min(ra, maxSinkBackoff)
	}
	st.nextAt = now.Add(delay)
}

func (m *Metering) acquireSinksForMeter(meterName string, fallback *sinkSet) *sinkSet {
	if s := m.state(meterName); s != nil {
		if ss := s.retainSinks(); ss != nil {
			return ss
		}
	}
	if fallback != nil && fallback.retain() {
		return fallback
	}
	return nil
}

// flushExports exports one batch concurrently per (meter, sink) with per-sink backoff isolation
// (ADD-02), two-phase WAL Ack (ROB-03), and per-sink WindowManifest progress tracking.
func (m *Metering) flushExports(ctx context.Context, batch []exportItem, shuttingDown bool) []exportItem {
	byMeter := map[string][]int{}
	var manifests []exportItem
	for i := range batch {
		if batch[i].manifest != nil {
			manifests = append(manifests, batch[i])
			continue
		}
		byMeter[batch[i].meter] = append(byMeter[batch[i].meter], i)
	}

	errs := make([]string, len(batch))
	deadSpill := make([]bool, len(batch))
	var resMu sync.Mutex
	failedWin := map[string]bool{}
	markWinFailed := func(meterName string, wsSec int64) {
		failedWin[fmt.Sprintf("%s|%d", meterName, wsSec)] = true
		if st := m.state(meterName); st != nil {
			st.markManifestWindowFailed(wsSec)
		}
	}
	now := m.now()

	type sinkTask struct {
		meterName string
		sink      sinks.Sink
		ss        *sinkSet
		recs      []exporter.ExportRecord
		pick      []int
	}
	var tasks []sinkTask
	var retainedSets []*sinkSet

	for name, idx := range byMeter {
		var fb *sinkSet
		for _, i := range idx {
			if batch[i].fallbackSinks != nil {
				fb = batch[i].fallbackSinks
				break
			}
		}
		ss := m.acquireSinksForMeter(name, fb)
		if ss == nil || len(ss.list) == 0 {
			ss.release()
			meterGone := m.state(name) == nil
			for _, i := range idx {
				errs[i] = "no export sink is configured"
				if batch[i].spillSeg != "" && (meterGone || (m.state(name) != nil && !m.state(name).spec().Spec.Export.HasSinks())) {
					deadSpill[i] = true
				}
				markWinFailed(name, batch[i].rec.WindowStart.UTC().Unix())
			}
			continue
		}
		retainedSets = append(retainedSets, ss)
		for _, sink := range ss.list {
			var recs []exporter.ExportRecord
			var pick []int
			for _, i := range idx {
				if !slices.Contains(batch[i].done, sink.Name()) {
					recs = append(recs, batch[i].rec)
					pick = append(pick, i)
				}
			}
			if len(recs) == 0 {
				continue
			}
			if !shuttingDown && m.isSinkBackedOff(name, sink.Name(), now) {
				for _, i := range pick {
					if errs[i] == "" {
						errs[i] = sink.Name() + " export delayed by backoff"
					}
					markWinFailed(name, batch[i].rec.WindowStart.UTC().Unix())
				}
				continue
			}
			tasks = append(tasks, sinkTask{meterName: name, sink: sink, ss: ss, recs: recs, pick: pick})
		}
	}

	// ADD-02: Execute each (meter, sink) export concurrently so slow sinks never block healthy ones.
	var wg sync.WaitGroup
	for _, tk := range tasks {
		wg.Go(func() {
			start := time.Now()
			err := tk.sink.Export(ctx, tk.recs)
			prommetrics.ObserveExportDuration(tk.sink.Name(), time.Since(start))
			prommetrics.RecordExport(m.opts.ClusterName, tk.meterName, tk.sink.Name(), prommetrics.Result(err))
			m.recordSinkOutcome(tk.meterName, tk.sink.Name(), err, m.now())

			resMu.Lock()
			for _, i := range tk.pick {
				if err != nil {
					errs[i] = sinks.SanitizeError(tk.sink.Name(), err)
					markWinFailed(tk.meterName, batch[i].rec.WindowStart.UTC().Unix())
				} else {
					batch[i].done = append(batch[i].done, tk.sink.Name())
				}
			}
			resMu.Unlock()
		})
	}
	wg.Wait()
	for _, ss := range retainedSets {
		ss.release()
	}

	// Acknowledge completed WAL segments, prune dead-meter entries, and persist multi-sink Done progress (ROB-03).
	m.reconcileSpillSegments(batch, errs, deadSpill)

	again := m.flushManifestItems(ctx, manifests, failedWin, shuttingDown)
	return m.finalizeExportBatch(ctx, batch, errs, again)
}

func (m *Metering) reconcileSpillSegments(batch []exportItem, errs []string, deadSpill []bool) {
	if m.spill == nil {
		return
	}
	type segState struct {
		remaining []sinks.SpillEntry
		changed   bool
		total     int
	}
	bySeg := map[string]*segState{}
	for i := range batch {
		seg := batch[i].spillSeg
		if seg == "" {
			continue
		}
		st := bySeg[seg]
		if st == nil {
			st = &segState{}
			bySeg[seg] = st
		}
		st.total++
		if deadSpill[i] {
			st.changed = true
			prommetrics.ExportDroppedTotal.WithLabelValues(metering.SanitizeLabelValue(batch[i].meter), "meter_deleted").Inc()
			continue
		}
		if errs[i] == "" {
			st.changed = true
			continue
		}
		// Keep failed entry with its updated Done slice so healthy sinks are never redelivered.
		st.remaining = append(st.remaining, sinks.SpillEntry{
			Meter:  batch[i].meter,
			Record: batch[i].rec,
			Done:   slices.Clone(batch[i].done),
		})
		if len(batch[i].done) > 0 {
			st.changed = true
		}
	}
	var ackSegs []string
	for seg, st := range bySeg {
		if len(st.remaining) == 0 {
			ackSegs = append(ackSegs, seg)
			continue
		}
		if st.changed {
			_ = m.spill.UpdateSegment(seg, st.remaining)
		}
	}
	if len(ackSegs) > 0 {
		_ = m.spill.Ack(ackSegs)
	}
	if len(bySeg) > 0 {
		prommetrics.ExportSpillBytesGauge.Set(float64(m.spill.Bytes()))
	}
}

func (m *Metering) flushManifestItems(
	ctx context.Context, manifests []exportItem, failedWin map[string]bool, shuttingDown bool,
) []exportItem {
	var again []exportItem
	for i := range manifests {
		mi := manifests[i]
		wsSec := mi.manifest.WindowStart.UTC().Unix()
		winID := fmt.Sprintf("%s|%d", mi.meter, wsSec)
		priorFailed := false
		if st := m.state(mi.meter); st != nil {
			priorFailed = st.isManifestWindowFailed(wsSec)
		}
		spillPending := m.spill != nil && m.spill.HasMeter(mi.meter)
		if failedWin[winID] || priorFailed || spillPending {
			// ROB-07: Never fall through to emit an incomplete WindowManifest when records for this
			// meter/window failed or remain in WAL (scoped per-meter so one failing meter never
			// suppresses manifests for healthy meters).
			if mi.attempts < maxStreamRetry && !shuttingDown && !priorFailed {
				mi.attempts++
				again = append(again, mi)
			} else {
				prommetrics.RecordWindowManifest(m.opts.ClusterName, mi.meter, "deferred", "error")
				ctrl.LoggerFrom(ctx).Info("window manifest suppressed due to incomplete window delivery",
					"meter", mi.meter, "windowStart", mi.manifest.WindowStart)
				if st := m.state(mi.meter); st != nil {
					st.clearManifestWindowFailed(wsSec)
				}
				mi.releaseSinks()
			}
			continue
		}
		if !m.deliverManifest(ctx, &mi) {
			if mi.attempts < maxStreamRetry && !shuttingDown {
				mi.attempts++
				again = append(again, mi)
				continue
			}
		}
		if st := m.state(mi.meter); st != nil {
			st.clearManifestWindowFailed(wsSec)
		}
		mi.releaseSinks()
	}
	return again
}

func (m *Metering) finalizeExportBatch(
	ctx context.Context, batch []exportItem, errs []string, again []exportItem,
) []exportItem {
	idx := make([]int, 0, len(batch))
	for i := range batch {
		if batch[i].manifest != nil {
			continue
		}
		idx = append(idx, i)
		batch[i].attempts++
	}
	_ = metering.Parallel(m.opts.Workers*2, idx, func(i int) error {
		if batch[i].ref != nil {
			m.patchExportStatus(ctx, &batch[i], errs[i])
		}
		return nil
	})

	var toSpill []sinks.SpillEntry
	for i := range batch {
		it := &batch[i]
		if it.manifest != nil {
			continue
		}
		if it.ref != nil || errs[i] == "" {
			it.releaseSinks()
			continue
		}
		// WAL-replayed items stay on disk (unacked) until a subsequent tick succeeds; do not duplicate them.
		if it.spillSeg != "" {
			it.releaseSinks()
			continue
		}
		if it.attempts >= maxStreamRetry {
			if m.spill != nil {
				toSpill = append(toSpill, sinks.SpillEntry{Meter: it.meter, Record: it.rec, Done: slices.Clone(it.done)})
				it.releaseSinks()
				continue
			}
			prommetrics.ExportDroppedTotal.WithLabelValues(
				metering.SanitizeLabelValue(it.meter), "retries_exhausted",
			).Inc()
			it.releaseSinks()
			continue
		}
		again = append(again, *it)
	}
	if len(toSpill) > 0 {
		m.writeSpillBatch(toSpill)
	}
	return again
}

// deliverManifest sends a WindowManifest only to ManifestSinks not yet recorded in mi.done (ADD-02).
func (m *Metering) deliverManifest(ctx context.Context, mi *exportItem) bool {
	ss := m.acquireSinksForMeter(mi.meter, mi.fallbackSinks)
	if ss == nil {
		return true
	}
	defer ss.release()

	allOK := true
	for _, sink := range ss.list {
		if slices.Contains(mi.done, sink.Name()) {
			continue
		}
		ms, ok := sinks.SupportsManifest(sink)
		if !ok {
			continue
		}
		err := ms.ExportManifest(ctx, *mi.manifest)
		prommetrics.RecordWindowManifest(m.opts.ClusterName, mi.meter, sink.Name(), prommetrics.Result(err))
		if err != nil {
			allOK = false
			ctrl.LoggerFrom(ctx).Info("window manifest delivery failed; will retry",
				"meter", mi.meter, "sink", sink.Name(), "reason", sinks.SanitizeError(sink.Name(), err))
		} else {
			mi.done = append(mi.done, sink.Name())
		}
	}
	return allOK
}

// patchExportStatus records acknowledged sinks on the persisted ledger object.
func (m *Metering) patchExportStatus(ctx context.Context, it *exportItem, errMsg string) {
	var obj client.Object
	var ledger func() *meteringv1alpha1.LedgerWindowStatus
	typ := recordUsage
	if it.summary {
		o := &meteringv1alpha1.ResourceUsageSummary{}
		obj = o
		ledger = func() *meteringv1alpha1.LedgerWindowStatus { return &o.Status.LedgerWindowStatus }
		typ = recordSummary
	} else {
		o := &meteringv1alpha1.ResourceUsage{}
		obj = o
		ledger = func() *meteringv1alpha1.LedgerWindowStatus { return &o.Status.LedgerWindowStatus }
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

// fetchSecret reads sink credential or CA/mTLS Secrets strictly from the controller Namespace
// (never cached in an informer) and enforces AUTH-02 opt-in authorization:
//   - Secret MUST carry label metering.scclabs.dev/export-secret: "true"
//   - Credential lookups (RequireOpaque=true) allow only Secret.Type == Opaque
//   - CA/mTLS lookups (RequireOpaque=false) allow Opaque or kubernetes.io/tls
//   - Optional annotation metering.scclabs.dev/allowed-meters restricts which ResourceMeters may read it
//   - Optional annotation metering.scclabs.dev/allowed-hosts restricts which destination hostnames may receive it
func (m *Metering) fetchSecret(ctx context.Context, req sinks.SecretRequest) (map[string][]byte, error) {
	var sec corev1.Secret
	if err := m.reader.Get(ctx, types.NamespacedName{Namespace: m.opts.ControllerNamespace, Name: req.Name}, &sec); err != nil {
		return nil, err
	}
	if sec.Labels[meteringv1alpha1.LabelExportSecret] != labelTrue {
		return nil, fmt.Errorf("secret %q is not authorized for metering export (missing label %s=true)",
			req.Name, meteringv1alpha1.LabelExportSecret)
	}
	if req.RequireOpaque {
		if sec.Type != "" && sec.Type != corev1.SecretTypeOpaque {
			return nil, fmt.Errorf("secret %q has disallowed type %q (only Opaque secrets are accepted)", req.Name, sec.Type)
		}
	} else {
		if sec.Type != "" && sec.Type != corev1.SecretTypeOpaque && sec.Type != corev1.SecretTypeTLS {
			return nil, fmt.Errorf("secret %q has disallowed TLS secret type %q", req.Name, sec.Type)
		}
	}
	if allowed := strings.TrimSpace(sec.Annotations[meteringv1alpha1.AnnotationAllowedMeters]); allowed != "" {
		if !csvAllowlistMatches(allowed, req.MeterName, false) {
			return nil, fmt.Errorf("secret %q does not allow ResourceMeter %q", req.Name, req.MeterName)
		}
	}
	if allowedHosts := strings.TrimSpace(sec.Annotations[meteringv1alpha1.AnnotationAllowedHosts]); allowedHosts != "" {
		if len(req.TargetHosts) == 0 {
			return nil, fmt.Errorf("secret %q restricts allowed hosts but target host list is empty", req.Name)
		}
		for _, host := range req.TargetHosts {
			if !csvAllowlistMatches(allowedHosts, host, true) {
				return nil, fmt.Errorf("secret %q does not allow target host", req.Name)
			}
		}
	}
	return sec.Data, nil
}

func csvAllowlistMatches(csvList, candidate string, wildcardHost bool) bool {
	cand := strings.ToLower(strings.TrimSpace(candidate))
	if cand == "" {
		return false
	}
	for item := range strings.SplitSeq(csvList, ",") {
		p := strings.ToLower(strings.TrimSpace(item))
		if p == "" {
			continue
		}
		if p == cand {
			return true
		}
		if wildcardHost && strings.HasPrefix(p, "*.") && len(p) > 2 {
			suffix := p[1:] // ".example.com"
			if strings.HasSuffix(cand, suffix) && len(cand) > len(suffix) {
				return true
			}
		}
	}
	return false
}
