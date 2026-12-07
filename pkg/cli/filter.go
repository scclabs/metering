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

package cli

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	// SourceUsage queries or exports ResourceUsage records.
	SourceUsage = "usage"
	// SourceSummary queries or exports ResourceUsageSummary rollup records.
	SourceSummary = "summary"

	hoursPerDay  = 24 * time.Hour
	hoursPerWeek = 7 * hoursPerDay
)

// SelectionFlags captures common namespace, policy, time-window, and source filters
// shared by the query and export subcommands.
type SelectionFlags struct {
	Namespace     string
	AllNamespaces bool
	Meter         string
	Workload      string
	Kind          string
	From          string
	To            string
	Source        string
	ClosedOnly    bool
}

func addSelectionFlags(cmd *cobra.Command, sf *SelectionFlags) {
	flags := cmd.Flags()
	flags.StringVarP(&sf.Namespace, "namespace", "n", "", "Target Kubernetes namespace")
	flags.BoolVarP(&sf.AllNamespaces, "all-namespaces", "A", false,
		"Query across all namespaces (ignores --namespace and kubeconfig context namespace)")
	flags.StringVar(&sf.Meter, "meter", "", "Filter by ResourceMeter name (spec.meterRef)")
	flags.StringVar(&sf.Workload, "workload", "",
		"Filter by root workload name or <kind>/<name> (spec.workloadRef)")
	flags.StringVar(&sf.Kind, "kind", "", "Filter by metered resource kind (e.g. Pod, PersistentVolumeClaim)")
	flags.StringVar(&sf.From, "from", "",
		"Window overlap start (inclusive) in RFC3339 or relative duration (e.g. 1h, 24h, 7d)")
	flags.StringVar(&sf.To, "to", "",
		"Window overlap end (exclusive) in RFC3339 or relative duration (e.g. 1h, 24h, 7d)")
	flags.StringVar(&sf.Source, "source", SourceUsage, "Source record CRD: usage or summary")
	flags.BoolVar(&sf.ClosedOnly, "closed-only", false, "Include only sealed/closed metering windows")
}

// FilterCriteria represents validated, parsed selection parameters.
type FilterCriteria struct {
	Meter      string
	Workload   string
	Kind       string
	From       time.Time
	To         time.Time
	Source     string
	ClosedOnly bool
}

// ValidateAndResolve validates selection flags, resolves the target namespace (falling back
// to defaultNS unless --all-namespaces is set), and parses --from/--to relative to now.
func (sf SelectionFlags) ValidateAndResolve(
	now time.Time,
	defaultNS string,
) (string, FilterCriteria, error) {
	if sf.AllNamespaces && strings.TrimSpace(sf.Namespace) != "" {
		return "", FilterCriteria{}, fmt.Errorf("cannot specify both --namespace and --all-namespaces")
	}

	source, err := normalizeSource(sf.Source)
	if err != nil {
		return "", FilterCriteria{}, err
	}

	fromTime, err := ParseTimeOrDuration(sf.From, now)
	if err != nil {
		return "", FilterCriteria{}, fmt.Errorf("invalid --from value: %w", err)
	}
	toTime, err := ParseTimeOrDuration(sf.To, now)
	if err != nil {
		return "", FilterCriteria{}, fmt.Errorf("invalid --to value: %w", err)
	}
	if !fromTime.IsZero() && !toTime.IsZero() && fromTime.After(toTime) {
		return "", FilterCriteria{}, fmt.Errorf(
			"--from (%s) must not be after --to (%s)",
			fromTime.Format(time.RFC3339),
			toTime.Format(time.RFC3339),
		)
	}

	targetNS := strings.TrimSpace(sf.Namespace)
	if !sf.AllNamespaces && targetNS == "" {
		targetNS = strings.TrimSpace(defaultNS)
	}

	criteria := FilterCriteria{
		Meter:      strings.TrimSpace(sf.Meter),
		Workload:   strings.TrimSpace(sf.Workload),
		Kind:       strings.TrimSpace(sf.Kind),
		From:       fromTime,
		To:         toTime,
		Source:     source,
		ClosedOnly: sf.ClosedOnly,
	}
	return targetNS, criteria, nil
}

func normalizeSource(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", SourceUsage:
		return SourceUsage, nil
	case SourceSummary:
		return SourceSummary, nil
	default:
		return "", fmt.Errorf("unsupported --source %q: must be %q or %q", raw, SourceUsage, SourceSummary)
	}
}

// ParseTimeOrDuration parses an RFC3339/RFC3339Nano timestamp or relative lookback duration
// (such as "1h", "24h", "7d", "2w") relative to now.
func ParseTimeOrDuration(raw string, now time.Time) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, nil
	}
	nowUTC := now.UTC()
	if strings.EqualFold(trimmed, "now") {
		return nowUTC, nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return parsed.UTC(), nil
	}

	forward := false
	durInput := trimmed
	if rest, ok := strings.CutPrefix(durInput, "+"); ok {
		forward = true
		durInput = rest
	} else if rest, ok := strings.CutPrefix(durInput, "-"); ok {
		durInput = rest
	}

	dur, err := parseExtendedDuration(durInput)
	if err != nil {
		return time.Time{}, fmt.Errorf("expected RFC3339 timestamp or duration (e.g. 24h, 7d), got %q", raw)
	}
	if forward {
		return nowUTC.Add(dur), nil
	}
	return nowUTC.Add(-dur), nil
}

func parseExtendedDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
		return d, nil
	}

	var total time.Duration
	for i := 0; i < len(raw); {
		numStr, nextIdx, ok := scanDurationNumber(raw, i)
		if !ok || nextIdx >= len(raw) {
			return 0, fmt.Errorf("invalid duration %q", raw)
		}
		unitStart := nextIdx
		for nextIdx < len(raw) && !isDigitOrDot(raw[nextIdx]) {
			nextIdx++
		}
		unitStr := raw[unitStart:nextIdx]
		seg, err := parseDurationSegment(numStr, unitStr)
		if err != nil {
			return 0, err
		}
		total += seg
		i = nextIdx
	}
	return total, nil
}

func scanDurationNumber(s string, start int) (string, int, bool) {
	hasDigit := false
	hasDot := false
	i := start
	for i < len(s) {
		c := s[i]
		if c >= '0' && c <= '9' {
			hasDigit = true
			i++
			continue
		}
		if c == '.' && !hasDot {
			hasDot = true
			i++
			continue
		}
		break
	}
	return s[start:i], i, hasDigit
}

func isDigitOrDot(c byte) bool {
	return (c >= '0' && c <= '9') || c == '.'
}

func parseDurationSegment(numStr, unitStr string) (time.Duration, error) {
	switch unitStr {
	case "d", "w":
		val, err := strconv.ParseFloat(numStr, 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
			return 0, fmt.Errorf("invalid numeric value %q", numStr)
		}
		unit := hoursPerDay
		if unitStr == "w" {
			unit = hoursPerWeek
		}
		return time.Duration(val * float64(unit)), nil
	default:
		d, err := time.ParseDuration(numStr + unitStr)
		if err != nil || d < 0 {
			return 0, fmt.Errorf("invalid duration unit %q", unitStr)
		}
		return d, nil
	}
}

// UsageRecord wraps a normalized ExportRecord together with window-closed state.
type UsageRecord struct {
	Export       exporter.ExportRecord
	WindowClosed bool
}

// EffectiveNamespace returns SourceNamespace when present (central archive mode) or Namespace.
func (r UsageRecord) EffectiveNamespace() string {
	if ns := strings.TrimSpace(r.Export.SourceNamespace); ns != "" {
		return ns
	}
	return strings.TrimSpace(r.Export.Namespace)
}

// EffectiveRecordCount returns the number of underlying ResourceUsage records represented.
func (r UsageRecord) EffectiveRecordCount() int64 {
	if r.Export.RecordType == exporter.RecordTypeSummary && r.Export.RecordCount > 0 {
		return int64(r.Export.RecordCount)
	}
	return 1
}

// MatchesFilter reports whether rec satisfies all filter criteria, including half-open
// [From, To) window overlap.
func MatchesFilter(rec UsageRecord, criteria FilterCriteria) bool {
	if criteria.ClosedOnly && !rec.WindowClosed {
		return false
	}
	if criteria.Meter != "" && rec.Export.MeterRef != criteria.Meter {
		return false
	}
	if !matchesWorkload(rec.Export.WorkloadRef, criteria.Workload) {
		return false
	}
	if !matchesKind(rec.Export.ResourceRef.Kind, criteria.Kind) {
		return false
	}

	winStart := rec.Export.WindowStart.UTC()
	winEnd := rec.Export.WindowEnd.UTC()
	if winEnd.IsZero() {
		winEnd = winStart
	}
	if !criteria.From.IsZero() && !winEnd.After(criteria.From) {
		return false
	}
	if !criteria.To.IsZero() && !winStart.Before(criteria.To) {
		return false
	}
	return true
}

func matchesWorkload(ref exporter.ObjectReference, filter string) bool {
	if filter == "" {
		return true
	}
	if kindPart, namePart, hasSlash := strings.Cut(filter, "/"); hasSlash {
		return strings.EqualFold(ref.Kind, strings.TrimSpace(kindPart)) &&
			ref.Name == strings.TrimSpace(namePart)
	}
	return ref.Name == filter
}

func matchesKind(recKind, filter string) bool {
	if filter == "" {
		return true
	}
	if strings.EqualFold(recKind, filter) {
		return true
	}
	if strings.EqualFold(filter, "pvc") &&
		strings.EqualFold(recKind, string(meteringv1alpha1.MeteredKindPVC)) {
		return true
	}
	if strings.EqualFold(filter, "vs") &&
		strings.EqualFold(recKind, string(meteringv1alpha1.MeteredKindVolumeSnapshot)) {
		return true
	}
	return false
}

func loadFilteredRecords(
	ctx context.Context,
	rc *rootContext,
	sf SelectionFlags,
) ([]UsageRecord, error) {
	kubeClient, defaultNS, err := rc.buildClient()
	if err != nil {
		return nil, err
	}
	targetNS, criteria, err := sf.ValidateAndResolve(rc.opts.Now(), defaultNS)
	if err != nil {
		return nil, err
	}
	return fetchAndFilterRecords(ctx, kubeClient, targetNS, sf.AllNamespaces, criteria)
}

func fetchAndFilterRecords(
	ctx context.Context,
	kubeClient client.Client,
	targetNS string,
	allNS bool,
	criteria FilterCriteria,
) ([]UsageRecord, error) {
	var listOpts []client.ListOption
	if !allNS && targetNS != "" {
		listOpts = append(listOpts, client.InNamespace(targetNS))
	}

	var records []UsageRecord
	switch criteria.Source {
	case SourceUsage:
		var list meteringv1alpha1.ResourceUsageList
		if err := kubeClient.List(ctx, &list, listOpts...); err != nil {
			return nil, fmt.Errorf("list ResourceUsages: %w", err)
		}
		records = make([]UsageRecord, 0, len(list.Items))
		for i := range list.Items {
			rec := usageCRToRecord(&list.Items[i])
			if MatchesFilter(rec, criteria) {
				records = append(records, rec)
			}
		}
	case SourceSummary:
		var list meteringv1alpha1.ResourceUsageSummaryList
		if err := kubeClient.List(ctx, &list, listOpts...); err != nil {
			return nil, fmt.Errorf("list ResourceUsageSummaries: %w", err)
		}
		records = make([]UsageRecord, 0, len(list.Items))
		for i := range list.Items {
			rec := summaryCRToRecord(&list.Items[i])
			if MatchesFilter(rec, criteria) {
				records = append(records, rec)
			}
		}
	default:
		return nil, fmt.Errorf("unsupported source %q", criteria.Source)
	}

	slices.SortFunc(records, func(a, b UsageRecord) int {
		if c := a.Export.WindowStart.Compare(b.Export.WindowStart); c != 0 {
			return c
		}
		if c := cmp.Compare(a.EffectiveNamespace(), b.EffectiveNamespace()); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Export.MeterRef, b.Export.MeterRef); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Export.Name, b.Export.Name); c != 0 {
			return c
		}
		return cmp.Compare(a.Export.UID, b.Export.UID)
	})
	return records, nil
}

func usageCRToRecord(u *meteringv1alpha1.ResourceUsage) UsageRecord {
	var activeStart, activeEnd *time.Time
	if u.Status.ActiveRange != nil {
		if !u.Status.ActiveRange.StartTime.IsZero() {
			t := u.Status.ActiveRange.StartTime.UTC()
			activeStart = &t
		}
		if u.Status.ActiveRange.EndTime != nil && !u.Status.ActiveRange.EndTime.IsZero() {
			t := u.Status.ActiveRange.EndTime.UTC()
			activeEnd = &t
		}
	}

	var exportedAt time.Time
	if u.Status.ExportedAt != nil && !u.Status.ExportedAt.IsZero() {
		exportedAt = u.Status.ExportedAt.UTC()
	}

	return UsageRecord{
		WindowClosed: u.Status.WindowClosed,
		Export: exporter.ExportRecord{
			RecordType:      exporter.RecordTypeUsage,
			UID:             string(u.UID),
			Name:            u.Name,
			Namespace:       u.Namespace,
			SourceNamespace: u.Spec.SourceNamespace,
			ClusterName:     u.Spec.ClusterName,
			MeterRef:        u.Spec.MeterRef,
			ResourceRef:     toExporterObjectRef(u.Spec.ResourceRef),
			WorkloadRef:     toExporterObjectRef(u.Spec.WorkloadRef),
			OwnerChain:      toExporterObjectRefs(u.Spec.OwnerChain),
			WindowStart:     u.Spec.WindowStart.UTC(),
			WindowEnd:       u.Spec.WindowEnd.UTC(),
			ActiveStart:     activeStart,
			ActiveEnd:       activeEnd,
			ActiveSeconds:   u.Status.ActiveSeconds,
			Requests:        stringifyResourceList(u.Status.Requests),
			Usage:           toExporterUsage(u.Status.Usage),
			Dimensions:      maps.Clone(u.Status.Dimensions),
			ExportedAt:      exportedAt,
		},
	}
}

func summaryCRToRecord(s *meteringv1alpha1.ResourceUsageSummary) UsageRecord {
	var resRef exporter.ObjectReference
	if s.Spec.ResourceKind != "" {
		resRef.Kind = string(s.Spec.ResourceKind)
	}
	var wlRef exporter.ObjectReference
	if s.Spec.WorkloadRef != nil {
		wlRef = toExporterObjectRef(*s.Spec.WorkloadRef)
	}
	var exportedAt time.Time
	if s.Status.ExportedAt != nil && !s.Status.ExportedAt.IsZero() {
		exportedAt = s.Status.ExportedAt.UTC()
	}

	return UsageRecord{
		WindowClosed: s.Status.WindowClosed,
		Export: exporter.ExportRecord{
			RecordType:    exporter.RecordTypeSummary,
			UID:           string(s.UID),
			Name:          s.Name,
			Namespace:     s.Namespace,
			ClusterName:   s.Spec.ClusterName,
			MeterRef:      s.Spec.MeterRef,
			ResourceRef:   resRef,
			WorkloadRef:   wlRef,
			WindowStart:   s.Spec.WindowStart.UTC(),
			WindowEnd:     s.Spec.WindowEnd.UTC(),
			ActiveSeconds: s.Status.ActiveSeconds,
			RecordCount:   s.Status.RecordCount,
			Usage:         toExporterUsage(s.Status.Usage),
			Dimensions:    maps.Clone(s.Spec.Dimensions),
			ExportedAt:    exportedAt,
		},
	}
}

func toExporterObjectRef(ref meteringv1alpha1.ObjectReference) exporter.ObjectReference {
	return exporter.ObjectReference{
		APIVersion: ref.APIVersion,
		Kind:       ref.Kind,
		Name:       ref.Name,
		UID:        ref.UID,
	}
}

func toExporterObjectRefs(refs []meteringv1alpha1.ObjectReference) []exporter.ObjectReference {
	if len(refs) == 0 {
		return nil
	}
	out := make([]exporter.ObjectReference, len(refs))
	for i := range refs {
		out[i] = toExporterObjectRef(refs[i])
	}
	return out
}

func toExporterUsage(u meteringv1alpha1.UsageQuantities) exporter.UsageQuantities {
	return exporter.UsageQuantities{
		CPUMilliCoreSeconds:         u.CPUMilliCoreSeconds,
		MemoryByteSeconds:           u.MemoryByteSeconds,
		EphemeralStorageByteSeconds: u.EphemeralStorageByteSeconds,
		StorageByteSeconds:          u.StorageByteSeconds,
		SnapshotStorageByteSeconds:  u.SnapshotStorageByteSeconds,
		ExtendedSeconds:             maps.Clone(u.ExtendedSeconds),
	}
}

func stringifyResourceList(reqs corev1.ResourceList) map[string]string {
	if len(reqs) == 0 {
		return nil
	}
	out := make(map[string]string, len(reqs))
	for name, qty := range reqs {
		out[string(name)] = qty.String()
	}
	return out
}
