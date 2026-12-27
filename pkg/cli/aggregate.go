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
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	// GroupNamespace groups rows by tenant namespace.
	GroupNamespace = "namespace"
	// GroupWorkload groups rows by root workload kind/name.
	GroupWorkload = "workload"
	// GroupKind groups rows by metered resource kind.
	GroupKind = "kind"
	// GroupDimensionPrefix prefixes dimension grouping keys (dimension:<key>).
	GroupDimensionPrefix = "dimension:"
)

// GroupBySpec is one grouping key: namespace, workload, kind, or dimension:<key>.
type GroupBySpec struct {
	Field        string
	DimensionKey string
}

// Column returns the canonical column name used by table, csv and json outputs.
func (g GroupBySpec) Column() string {
	if g.DimensionKey != "" {
		return GroupDimensionPrefix + g.DimensionKey
	}
	return g.Field
}

func (g GroupBySpec) value(rec exporter.ExportRecord) string {
	switch {
	case g.DimensionKey != "":
		return rec.Dimensions[g.DimensionKey]
	case g.Field == GroupNamespace:
		return rec.Namespace
	case g.Field == GroupWorkload:
		return workloadDisplay(rec.WorkloadRef)
	default:
		return rec.ResourceRef.Kind
	}
}

// ParseGroupBy parses comma-separated or repeated --group-by values, dropping duplicates.
// An empty input yields the default namespace,workload grouping.
func ParseGroupBy(raw []string) ([]GroupBySpec, error) {
	if len(raw) == 0 {
		return []GroupBySpec{{Field: GroupNamespace}, {Field: GroupWorkload}}, nil
	}
	var out []GroupBySpec
	seen := map[string]bool{}
	for _, entry := range raw {
		for token := range strings.SplitSeq(entry, ",") {
			spec, err := parseGroupByToken(token)
			if err != nil {
				return nil, err
			}
			if !seen[spec.Column()] {
				seen[spec.Column()] = true
				out = append(out, spec)
			}
		}
	}
	return out, nil
}

func parseGroupByToken(token string) (GroupBySpec, error) {
	trimmed := strings.TrimSpace(token)
	lower := strings.ToLower(trimmed)
	switch lower {
	case GroupNamespace, GroupWorkload, GroupKind:
		return GroupBySpec{Field: lower}, nil
	case "":
		return GroupBySpec{}, fmt.Errorf("--group-by cannot contain an empty key")
	}
	if strings.HasPrefix(lower, GroupDimensionPrefix) {
		key := strings.TrimSpace(trimmed[len(GroupDimensionPrefix):])
		if key == "" {
			return GroupBySpec{}, fmt.Errorf("invalid --group-by %q: missing dimension key", token)
		}
		return GroupBySpec{Field: "dimension", DimensionKey: key}, nil
	}
	return GroupBySpec{}, fmt.Errorf(
		"unsupported --group-by %q: expected namespace, workload, kind, or dimension:<key>", token)
}

// AggregateRow is one aggregated group. Records counts the underlying ResourceUsage windows
// (a summary contributes its recordCount). ActiveHours is only set when grouping by kind,
// because active time of different kinds (e.g. Pods and PVCs) is not additive.
type AggregateRow struct {
	Group       map[string]string `json:"group"`
	Records     int64             `json:"records"`
	ActiveHours *float64          `json:"activeHours,omitempty"`
	UsageHours
	Usage exporter.UsageQuantities `json:"usage"`

	values        []string
	activeSeconds int64
	exactCPU      big.Int
	exactMem      big.Int
	exactEph      big.Int
	exactStorage  big.Int
	exactSnap     big.Int
	exactExt      map[string]*big.Int
}

// Aggregator incrementally groups streamed records with saturating integer sums and zero-alloc
// hot-path bucket lookups.
type Aggregator struct {
	groupBy    []GroupBySpec
	byKind     bool
	buckets    map[string]*AggregateRow
	keyScratch []byte
	valScratch []string
}

// NewAggregator returns an Aggregator for the given grouping keys.
func NewAggregator(groupBy []GroupBySpec) *Aggregator {
	return &Aggregator{
		groupBy:    groupBy,
		byKind:     hasKindGroup(groupBy),
		buckets:    map[string]*AggregateRow{},
		keyScratch: make([]byte, 0, 128),
		valScratch: make([]string, len(groupBy)),
	}
}

// Add folds one record into its group.
func (a *Aggregator) Add(rec exporter.ExportRecord) {
	a.keyScratch = a.keyScratch[:0]
	for i, g := range a.groupBy {
		v := g.value(rec)
		a.valScratch[i] = v
		a.keyScratch = strconv.AppendInt(a.keyScratch, int64(len(v)), 10)
		a.keyScratch = append(a.keyScratch, ':')
		a.keyScratch = append(a.keyScratch, v...)
	}
	row, ok := a.buckets[string(a.keyScratch)]
	if !ok {
		vals := slices.Clone(a.valScratch)
		row = &AggregateRow{values: vals, Group: make(map[string]string, len(vals))}
		for i, g := range a.groupBy {
			row.Group[g.Column()] = vals[i]
		}
		a.buckets[string(a.keyScratch)] = row
	}
	row.Records = SatAdd(row.Records, recordCount(rec))
	row.activeSeconds = SatAdd(row.activeSeconds, rec.ActiveSeconds)
	addUsage(&row.Usage, rec.Usage)
	addExactUsage(row, rec.Usage)
}

func addBigPositive(dst *big.Int, v int64) {
	if v > 0 {
		var tmp big.Int
		tmp.SetInt64(v)
		dst.Add(dst, &tmp)
	}
}

func addExactUsage(row *AggregateRow, u exporter.UsageQuantities) {
	addBigPositive(&row.exactCPU, u.CPUMilliCoreSeconds)
	addBigPositive(&row.exactMem, u.MemoryByteSeconds)
	addBigPositive(&row.exactEph, u.EphemeralStorageByteSeconds)
	addBigPositive(&row.exactStorage, u.StorageByteSeconds)
	addBigPositive(&row.exactSnap, u.SnapshotStorageByteSeconds)
	for k, sec := range u.ExtendedSeconds {
		if sec <= 0 {
			continue
		}
		if row.exactExt == nil {
			row.exactExt = make(map[string]*big.Int, len(u.ExtendedSeconds))
		}
		acc := row.exactExt[k]
		if acc == nil {
			acc = new(big.Int)
			row.exactExt[k] = acc
		}
		addBigPositive(acc, sec)
	}
}

func bigIntDivFloat(v *big.Int, divisor float64) float64 {
	if v == nil || v.Sign() <= 0 {
		return 0
	}
	f, _ := new(big.Float).SetInt(v).Float64()
	return f / divisor
}

func exactUsageHours(row *AggregateRow) UsageHours {
	pvcH := bigIntDivFloat(&row.exactStorage, byteSecondsPerGiBHour)
	snapH := bigIntDivFloat(&row.exactSnap, byteSecondsPerGiBHour)
	h := UsageHours{
		CPUCoreHours:         bigIntDivFloat(&row.exactCPU, milliCoreSecondsPerCoreHour),
		MemoryGiBHours:       bigIntDivFloat(&row.exactMem, byteSecondsPerGiBHour),
		EphemeralGiBHours:    bigIntDivFloat(&row.exactEph, byteSecondsPerGiBHour),
		PVCStorageGiBHours:   pvcH,
		SnapshotGiBHours:     snapH,
		TotalStorageGiBHours: pvcH + snapH,
	}
	if len(row.exactExt) > 0 {
		h.ExtendedUnitsHours = make(map[string]float64, len(row.exactExt))
		for k, acc := range row.exactExt {
			if acc.Sign() > 0 {
				h.ExtendedUnitsHours[k] = bigIntDivFloat(acc, secondsPerHour)
			}
		}
	}
	return h
}

// Rows returns the aggregated rows sorted by group values.
func (a *Aggregator) Rows() []AggregateRow {
	rows := make([]AggregateRow, 0, len(a.buckets))
	for _, row := range a.buckets {
		row.UsageHours = exactUsageHours(row)
		if a.byKind && row.Group[GroupKind] != "" {
			hours := float64(row.activeSeconds) / secondsPerHour
			row.ActiveHours = &hours
		}
		rows = append(rows, *row)
	}
	slices.SortFunc(rows, func(x, y AggregateRow) int { return slices.Compare(x.values, y.values) })
	return rows
}

// recordCount is the number of ResourceUsage windows a record represents: 1 for a usage
// record, recordCount for a summary (at least 1).
func recordCount(rec exporter.ExportRecord) int64 {
	if rec.RecordType == exporter.RecordTypeSummary && rec.RecordCount > 0 {
		return int64(rec.RecordCount)
	}
	return 1
}

func workloadDisplay(ref exporter.ObjectReference) string {
	kind, name := strings.TrimSpace(ref.Kind), strings.TrimSpace(ref.Name)
	if kind != "" && name != "" {
		return kind + "/" + name
	}
	if name != "" {
		return name
	}
	return kind
}
