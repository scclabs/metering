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

package metering

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// LedgerContext carries the meter-level settings needed to render ledger objects.
type LedgerContext struct {
	Meter       string
	ClusterName string
	// ShardIndex stamps metering.scclabs.dev/shard when HasShard is true.
	ShardIndex int
	HasShard   bool
	// TrackExport adds the exported=false label to new records.
	TrackExport bool
	Now         time.Time
}

func (c LedgerContext) labels(extra map[string]string) map[string]string {
	l := map[string]string{meteringv1alpha1.LabelMeterName: SanitizeLabelValue(c.Meter)}
	maps.Copy(l, extra)
	if c.ClusterName != "" {
		l[meteringv1alpha1.LabelClusterName] = SanitizeLabelValue(c.ClusterName)
	}
	if c.HasShard {
		l[meteringv1alpha1.LabelShard] = strconv.Itoa(max(c.ShardIndex, 0))
	}
	if c.TrackExport {
		l[meteringv1alpha1.LabelExported] = "false"
	}
	return l
}

// UsageRecord renders one engine window as a ResourceUsage; final marks a sealed (closed) window,
// otherwise the record is an open checkpoint.
func UsageRecord(c LedgerContext, sd *Sealed, final bool) *meteringv1alpha1.ResourceUsage {
	ws, we := time.Unix(sd.WindowStart, 0).UTC(), time.Unix(sd.WindowEnd, 0).UTC()
	attr := sd.Attr
	if attr == nil {
		attr = NewAttribution(sd.ID.Ref(), nil, nil)
	}
	now := metav1.NewTime(c.Now)
	last := metav1.NewTime(time.Unix(sd.Last, 0).UTC())
	ar := &meteringv1alpha1.ActiveTimeRange{StartTime: metav1.NewTime(time.Unix(sd.First, 0).UTC()), LastSampleTime: last}
	reason, ready := meteringv1alpha1.ReasonWindowOpen, metav1.ConditionFalse
	if final {
		ar.EndTime, reason, ready = &last, meteringv1alpha1.ReasonWindowClosed, metav1.ConditionTrue
		if sd.Ended {
			reason = meteringv1alpha1.ReasonResourceTerminated
		}
	}
	u := &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      WindowRecordName(c.Meter, sd.ID.Kind, sd.ID.Name, sd.ID.UID, ws),
			Namespace: sd.ID.Namespace,
			Labels: c.labels(map[string]string{
				meteringv1alpha1.LabelResourceKind: string(sd.ID.Kind),
				meteringv1alpha1.LabelWorkloadKind: SanitizeLabelValue(attr.Workload.Kind),
				meteringv1alpha1.LabelWorkloadName: SanitizeLabelValue(attr.Workload.Name),
				meteringv1alpha1.LabelWindowStart:  WindowStamp(ws),
				meteringv1alpha1.LabelWindowEnd:    WindowStamp(we),
				meteringv1alpha1.LabelWindowClosed: strconv.FormatBool(final),
			}),
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef: c.Meter, ClusterName: c.ClusterName,
			ResourceRef: sd.ID.Ref(), WorkloadRef: attr.Workload, OwnerChain: attr.OwnerChain,
			WindowStart: metav1.NewTime(ws), WindowEnd: metav1.NewTime(we),
		},
		Status: meteringv1alpha1.ResourceUsageStatus{
			ActiveRange: ar, ActiveSeconds: sd.Active, Requests: sd.Requests(), Usage: sd.UsageQuantities(),
			ObservedPeak:       observedPeakFromSealed(sd),
			Dimensions:         maps.Clone(attr.Dims),
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{WindowClosed: final, LastUpdateTime: &now},
		},
	}
	apimeta.SetStatusCondition(&u.Status.Conditions, metav1.Condition{
		Type: meteringv1alpha1.ConditionReady, Status: ready, Reason: reason, LastTransitionTime: now,
	})
	if final {
		expStatus, expReason := metav1.ConditionTrue, meteringv1alpha1.ReasonExportNotRequired
		if c.TrackExport {
			expStatus, expReason = metav1.ConditionFalse, meteringv1alpha1.ReasonExportPending
		}
		apimeta.SetStatusCondition(&u.Status.Conditions, metav1.Condition{
			Type: meteringv1alpha1.ConditionExported, Status: expStatus, Reason: expReason, LastTransitionTime: now,
		})
	}
	return u
}

// DetectMeterOverlaps returns sorted names of other active meters that overlap self on at least
// one non-protected Namespace and one enabled ResourceType.
func DetectMeterOverlaps(
	self *meteringv1alpha1.ResourceMeter, all []meteringv1alpha1.ResourceMeter,
	namespaces []corev1.Namespace, protected []string,
) []string {
	if self == nil || self.Spec.Paused || !self.DeletionTimestamp.IsZero() {
		return nil
	}
	selfNS := namespaceSelectorFor(self.Spec.Selector)
	var overlaps []string
	for i := range all {
		other := &all[i]
		if other.Name == self.Name || other.Spec.Paused || !other.DeletionTimestamp.IsZero() {
			continue
		}
		if !sharesResourceKind(&self.Spec, &other.Spec) {
			continue
		}
		otherNS := namespaceSelectorFor(other.Spec.Selector)
		for j := range namespaces {
			ns := &namespaces[j]
			if !ns.DeletionTimestamp.IsZero() || ns.Status.Phase == corev1.NamespaceTerminating ||
				slices.Contains(protected, ns.Name) {
				continue
			}
			if selectorMatchesNS(self.Spec.Selector, selfNS, ns) &&
				selectorMatchesNS(other.Spec.Selector, otherNS, ns) {
				overlaps = append(overlaps, other.Name)
				break
			}
		}
	}
	slices.Sort(overlaps)
	return overlaps
}

func namespaceSelectorFor(sel meteringv1alpha1.ResourceSelector) labels.Selector {
	if sel.NamespaceSelector == nil {
		return labels.Everything()
	}
	s, err := metav1.LabelSelectorAsSelector(sel.NamespaceSelector)
	if err != nil {
		return labels.Nothing()
	}
	return s
}

func selectorMatchesNS(sel meteringv1alpha1.ResourceSelector, compiled labels.Selector, ns *corev1.Namespace) bool {
	if len(sel.Namespaces) > 0 && !slices.Contains(sel.Namespaces, ns.Name) {
		return false
	}
	if slices.Contains(sel.ExcludeNamespaces, ns.Name) {
		return false
	}
	return compiled.Matches(labels.Set(ns.Labels))
}

func sharesResourceKind(a, b *meteringv1alpha1.ResourceMeterSpec) bool {
	for _, k := range meteringv1alpha1.AllMeteredResourceKinds {
		if a.MetersKind(k) && b.MetersKind(k) {
			return true
		}
	}
	return false
}

// RollupContribution is one sealed ResourceUsage window waiting to be folded into its summary.
type RollupContribution struct {
	Summary           string
	Namespace         string
	ShardSuffix       string
	WindowEnd         time.Time
	Bucket            time.Time
	BucketEnd         time.Time
	GroupBy           []meteringv1alpha1.RollupGroupBy
	Workload          *meteringv1alpha1.ObjectReference
	Kind              meteringv1alpha1.MeteredResourceKind
	GroupByDimensions map[string]string
	Dims              map[string]string
	Overflowed        bool
	Usage             meteringv1alpha1.UsageQuantities
	Active            int64
}

// OverflowDimensionValue is the sentinel value used when a Namespace exceeds maxSummaryGroupsPerNS.
const OverflowDimensionValue = "_overflow"

func observedPeakFromSealed(sd *Sealed) *meteringv1alpha1.ObservedPeakUsage {
	if sd == nil || sd.PeakSamples <= 0 {
		return nil
	}
	return &meteringv1alpha1.ObservedPeakUsage{
		CPUMillicores: sd.PeakCPU,
		MemoryBytes:   sd.PeakMem,
		SampleCount:   sd.PeakSamples,
	}
}

// NewRollupContribution derives the summary bucket and group key of a sealed ResourceUsage.
func NewRollupContribution(
	meter *meteringv1alpha1.ResourceMeter, u *meteringv1alpha1.ResourceUsage,
) RollupContribution {
	return NewRollupContributionWithShard(meter, u, "")
}

// NewRollupContributionWithShard derives the summary bucket and group key, optionally scoping the
// summary name by shardSuffix (e.g. "s1") when the tenant Namespace uses object-level sub-sharding.
func NewRollupContributionWithShard(
	meter *meteringv1alpha1.ResourceMeter, u *meteringv1alpha1.ResourceUsage, shardSuffix string,
) RollupContribution {
	r := meter.Spec.Rollup
	step := r.EffectiveWindowDuration()
	ws := u.Spec.WindowStart.Unix()
	bucket := time.Unix(ws-ws%int64(step/time.Second), 0).UTC()
	c := RollupContribution{
		Namespace: u.Namespace, ShardSuffix: shardSuffix,
		WindowEnd: u.Spec.WindowEnd.UTC(), Bucket: bucket, BucketEnd: bucket.Add(step),
		GroupBy: r.EffectiveGroupBy(), Usage: u.Status.Usage, Active: u.Status.ActiveSeconds,
	}
	if slices.Contains(c.GroupBy, meteringv1alpha1.RollupGroupByWorkload) {
		w := u.Spec.WorkloadRef
		c.Workload = &w
	}
	if slices.Contains(c.GroupBy, meteringv1alpha1.RollupGroupByResourceKind) {
		c.Kind = meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind)
	}
	var groupDimKeys []string
	for _, k := range r.GroupByDimensions {
		if k = strings.TrimSpace(k); k != "" {
			groupDimKeys = append(groupDimKeys, k)
		}
	}
	slices.Sort(groupDimKeys)
	groupDimKeys = slices.Compact(groupDimKeys)
	if len(groupDimKeys) > 0 {
		c.GroupByDimensions = make(map[string]string, len(groupDimKeys))
		for _, k := range groupDimKeys {
			c.GroupByDimensions[k] = u.Status.Dimensions[k]
		}
	}
	var keys []string
	for _, k := range r.DimensionKeys {
		if k = strings.TrimSpace(k); k != "" {
			keys = append(keys, k)
		}
	}
	keys = append(keys, groupDimKeys...)
	slices.Sort(keys)
	for _, k := range slices.Compact(keys) {
		if c.Dims == nil {
			c.Dims = map[string]string{}
		}
		if v, ok := u.Status.Dimensions[k]; ok {
			c.Dims[k] = v
		}
	}
	c.Summary = computeSummaryName(meter.Name, &c)
	return c
}

// CollapseToOverflow re-keys a contribution into the per-namespace/window overflow bucket when
// groupByDimensions cardinality exceeds the configured cap, preserving total usage conservation.
// Non-grouping dimensions are dropped from the overflow key so all overflowed contributions merge
// into a single deterministic _overflow summary per (namespace, workload?, kind?, bucket).
func (r *RollupContribution) CollapseToOverflow(meterName string) {
	if len(r.GroupByDimensions) == 0 {
		return
	}
	r.Overflowed = true
	r.Dims = make(map[string]string, len(r.GroupByDimensions))
	for k := range r.GroupByDimensions {
		r.GroupByDimensions[k] = OverflowDimensionValue
		r.Dims[k] = OverflowDimensionValue
	}
	r.Summary = computeSummaryName(meterName, r)
}

func computeSummaryName(meterName string, c *RollupContribution) string {
	h := sha256.New()
	part := func(k, v string) { _, _ = h.Write([]byte(k + "\x00" + v + "\n")) }
	part("ns", c.Namespace)
	if c.Workload != nil {
		part("wl.apiVersion", c.Workload.APIVersion)
		part("wl.kind", c.Workload.Kind)
		part("wl.name", c.Workload.Name)
		part("wl.uid", c.Workload.UID)
	}
	if c.Kind != "" {
		part("kind", string(c.Kind))
	}
	if len(c.GroupByDimensions) > 0 {
		gkeys := make([]string, 0, len(c.GroupByDimensions))
		for k := range c.GroupByDimensions {
			gkeys = append(gkeys, k)
		}
		slices.Sort(gkeys)
		for _, k := range gkeys {
			part("gdim."+k, c.GroupByDimensions[k])
		}
	}
	if !c.Overflowed && len(c.Dims) > 0 {
		dkeys := make([]string, 0, len(c.Dims))
		for k := range c.Dims {
			dkeys = append(dkeys, k)
		}
		slices.Sort(dkeys)
		for _, k := range dkeys {
			part("dim."+k, c.Dims[k])
		}
	}
	if c.ShardSuffix != "" {
		part("shard", c.ShardSuffix)
	}
	hashHex := hex.EncodeToString(h.Sum(nil)[:6])
	if c.ShardSuffix != "" {
		hashHex += "-" + c.ShardSuffix
	}
	return SummaryRecordName(meterName, c.Bucket, hashHex)
}

// NewSummary renders the empty ResourceUsageSummary the contribution folds into.
func (r *RollupContribution) NewSummary(c LedgerContext) *meteringv1alpha1.ResourceUsageSummary {
	extra := map[string]string{
		meteringv1alpha1.LabelWindowStart:  WindowStamp(r.Bucket),
		meteringv1alpha1.LabelWindowEnd:    WindowStamp(r.BucketEnd),
		meteringv1alpha1.LabelWindowClosed: "false",
	}
	if r.Workload != nil {
		extra[meteringv1alpha1.LabelWorkloadKind] = SanitizeLabelValue(r.Workload.Kind)
		extra[meteringv1alpha1.LabelWorkloadName] = SanitizeLabelValue(r.Workload.Name)
	}
	if r.Kind != "" {
		extra[meteringv1alpha1.LabelResourceKind] = string(r.Kind)
	}
	return &meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{Name: r.Summary, Namespace: r.Namespace, Labels: c.labels(extra)},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef: c.Meter, ClusterName: c.ClusterName,
			WindowStart: metav1.NewTime(r.Bucket), WindowEnd: metav1.NewTime(r.BucketEnd),
			GroupBy: r.GroupBy, WorkloadRef: r.Workload, ResourceKind: r.Kind,
			GroupByDimensions: maps.Clone(r.GroupByDimensions), Dimensions: maps.Clone(r.Dims),
		},
	}
}

// Parallel runs fn over items with at most n concurrent workers and returns the first error.
func Parallel[T any](n int, items []T, fn func(T) error) error {
	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
		first error
		next  atomic.Int64
	)
	for range min(max(n, 1), len(items)) {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < len(items); i = int(next.Add(1)) - 1 {
				if err := fn(items[i]); err != nil {
					errMu.Lock()
					first = cmp.Or(first, err)
					errMu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	return first
}
