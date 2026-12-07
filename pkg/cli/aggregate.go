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
	"slices"
	"strconv"
	"strings"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	// GroupNamespace groups metering rows by effective tenant namespace.
	GroupNamespace = "namespace"
	// GroupWorkload groups metering rows by root workload kind and name.
	GroupWorkload = "workload"
	// GroupKind groups metering rows by metered Kubernetes resource kind.
	GroupKind = "kind"
	// GroupDimensionPrefix prefixes dynamic dimension grouping keys (dimension:<key>).
	GroupDimensionPrefix = "dimension:"

	groupDimensionField = "dimension"

	milliCoreSecondsPerCoreHour = 3_600_000.0
	byteSecondsPerGiBHour       = 1024.0 * 1024.0 * 1024.0 * 3600.0
	secondsPerHour              = 3600.0
)

// GroupBySpec defines one grouping key used to aggregate metering records.
type GroupBySpec struct {
	Field        string
	DimensionKey string
}

// Header returns the uppercase table column heading for this grouping field.
func (g GroupBySpec) Header() string {
	switch g.Field {
	case GroupNamespace:
		return "NAMESPACE"
	case GroupWorkload:
		return "WORKLOAD"
	case GroupKind:
		return "KIND"
	case groupDimensionField:
		return "DIM:" + g.DimensionKey
	default:
		return strings.ToUpper(g.Field)
	}
}

// CSVHeader returns the canonical CSV column heading for this grouping field.
func (g GroupBySpec) CSVHeader() string {
	if g.Field == groupDimensionField {
		return GroupDimensionPrefix + g.DimensionKey
	}
	return g.Field
}

// RowValue extracts the grouping field value from an AggregateRow.
func (g GroupBySpec) RowValue(row AggregateRow) string {
	switch g.Field {
	case GroupNamespace:
		return row.Namespace
	case GroupWorkload:
		return row.Workload
	case GroupKind:
		return row.Kind
	case groupDimensionField:
		return row.Dimensions[g.DimensionKey]
	default:
		return ""
	}
}

func (g GroupBySpec) extractFromRecord(rec UsageRecord) string {
	switch g.Field {
	case GroupNamespace:
		return rec.EffectiveNamespace()
	case GroupWorkload:
		return workloadDisplay(rec.Export.WorkloadRef)
	case GroupKind:
		return rec.Export.ResourceRef.Kind
	case groupDimensionField:
		return rec.Export.Dimensions[g.DimensionKey]
	default:
		return ""
	}
}

// DefaultGroupBy returns the default grouping dimensions: namespace and workload.
func DefaultGroupBy() []GroupBySpec {
	return []GroupBySpec{
		{Field: GroupNamespace},
		{Field: GroupWorkload},
	}
}

// ParseGroupBy parses and deduplicates comma-separated or repeated --group-by specifications.
func ParseGroupBy(raw []string) ([]GroupBySpec, error) {
	if len(raw) == 0 {
		return DefaultGroupBy(), nil
	}

	out := make([]GroupBySpec, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		for token := range strings.SplitSeq(entry, ",") {
			spec, err := parseSingleGroupBy(token)
			if err != nil {
				return nil, err
			}
			key := spec.CSVHeader()
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, spec)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("--group-by cannot be empty")
	}
	return out, nil
}

func parseSingleGroupBy(rawToken string) (GroupBySpec, error) {
	trimmed := strings.TrimSpace(rawToken)
	if trimmed == "" {
		return GroupBySpec{}, fmt.Errorf("--group-by cannot contain an empty key")
	}

	lower := strings.ToLower(trimmed)
	switch lower {
	case GroupNamespace:
		return GroupBySpec{Field: GroupNamespace}, nil
	case GroupWorkload:
		return GroupBySpec{Field: GroupWorkload}, nil
	case GroupKind:
		return GroupBySpec{Field: GroupKind}, nil
	default:
		if strings.HasPrefix(lower, GroupDimensionPrefix) {
			dimKey := strings.TrimSpace(trimmed[len(GroupDimensionPrefix):])
			if dimKey == "" {
				return GroupBySpec{}, fmt.Errorf("invalid --group-by %q: missing dimension key", rawToken)
			}
			return GroupBySpec{Field: groupDimensionField, DimensionKey: dimKey}, nil
		}
		return GroupBySpec{}, fmt.Errorf(
			"unsupported --group-by %q: expected namespace, workload, kind, or dimension:<key>",
			rawToken,
		)
	}
}

// AggregateRow represents one deterministic aggregated group of metering usage.
type AggregateRow struct {
	Namespace           string             `json:"namespace,omitempty"`
	Workload            string             `json:"workload,omitempty"`
	WorkloadKind        string             `json:"workloadKind,omitempty"`
	WorkloadName        string             `json:"workloadName,omitempty"`
	Kind                string             `json:"kind,omitempty"`
	Dimensions          map[string]string  `json:"dimensions,omitempty"`
	Records             int64              `json:"records"`
	ActiveSeconds       int64              `json:"activeSeconds"`
	ActiveHours         float64            `json:"activeHours"`
	CPUMilliCoreSeconds int64              `json:"cpuMilliCoreSeconds"`
	CPUCoreHours        float64            `json:"cpuCoreHours"`
	MemoryByteSeconds   int64              `json:"memoryByteSeconds"`
	MemoryGiBHours      float64            `json:"memoryGiBHours"`
	StorageGiBHours     float64            `json:"storageGiBHours"`
	PVCStorageGiBHours  float64            `json:"pvcStorageGiBHours"`
	EphemeralGiBHours   float64            `json:"ephemeralGiBHours"`
	SnapshotGiBHours    float64            `json:"snapshotGiBHours"`
	ExtendedSeconds     map[string]int64   `json:"extendedSeconds,omitempty"`
	ExtendedUnitsHours  map[string]float64 `json:"extendedUnitsHours,omitempty"`
}

type aggregateBucket struct {
	groupValues      []string
	row              AggregateRow
	pvcByteSec       int64
	ephemeralByteSec int64
	snapshotByteSec  int64
}

// Aggregate groups records according to groupBy, sums lossless resource-time quantities,
// converts to human-readable hour units, and returns rows sorted deterministically.
func Aggregate(records []UsageRecord, groupBy []GroupBySpec) []AggregateRow {
	if len(groupBy) == 0 {
		groupBy = DefaultGroupBy()
	}

	buckets := make(map[string]*aggregateBucket, len(records))
	ordered := make([]*aggregateBucket, 0, len(records))

	for i := range records {
		rec := records[i]
		groupVals := make([]string, len(groupBy))
		for j, g := range groupBy {
			groupVals[j] = g.extractFromRecord(rec)
		}
		key := encodeGroupKey(groupVals)

		bucket, exists := buckets[key]
		if !exists {
			bucket = &aggregateBucket{
				groupValues: groupVals,
				row:         initAggregateRow(rec, groupBy),
			}
			buckets[key] = bucket
			ordered = append(ordered, bucket)
		}
		accumulateIntoBucket(bucket, rec)
	}

	slices.SortFunc(ordered, func(a, b *aggregateBucket) int {
		return slices.Compare(a.groupValues, b.groupValues)
	})

	rows := make([]AggregateRow, 0, len(ordered))
	for _, bucket := range ordered {
		finalizeBucketUnits(bucket)
		rows = append(rows, bucket.row)
	}
	return rows
}

func encodeGroupKey(vals []string) string {
	var b strings.Builder
	for _, v := range vals {
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
		b.WriteByte('|')
	}
	return b.String()
}

func initAggregateRow(rec UsageRecord, groupBy []GroupBySpec) AggregateRow {
	var row AggregateRow
	for _, g := range groupBy {
		switch g.Field {
		case GroupNamespace:
			row.Namespace = rec.EffectiveNamespace()
		case GroupWorkload:
			row.Workload = workloadDisplay(rec.Export.WorkloadRef)
			row.WorkloadKind = rec.Export.WorkloadRef.Kind
			row.WorkloadName = rec.Export.WorkloadRef.Name
		case GroupKind:
			row.Kind = rec.Export.ResourceRef.Kind
		case groupDimensionField:
			if val, ok := rec.Export.Dimensions[g.DimensionKey]; ok && val != "" {
				if row.Dimensions == nil {
					row.Dimensions = make(map[string]string)
				}
				row.Dimensions[g.DimensionKey] = val
			}
		}
	}
	return row
}

func accumulateIntoBucket(bucket *aggregateBucket, rec UsageRecord) {
	bucket.row.Records += rec.EffectiveRecordCount()
	bucket.row.ActiveSeconds += rec.Export.ActiveSeconds
	bucket.row.CPUMilliCoreSeconds += rec.Export.Usage.CPUMilliCoreSeconds
	bucket.row.MemoryByteSeconds += rec.Export.Usage.MemoryByteSeconds
	bucket.pvcByteSec += rec.Export.Usage.StorageByteSeconds
	bucket.ephemeralByteSec += rec.Export.Usage.EphemeralStorageByteSeconds
	bucket.snapshotByteSec += rec.Export.Usage.SnapshotStorageByteSeconds

	for k, sec := range rec.Export.Usage.ExtendedSeconds {
		if sec <= 0 {
			continue
		}
		if bucket.row.ExtendedSeconds == nil {
			bucket.row.ExtendedSeconds = make(map[string]int64, len(rec.Export.Usage.ExtendedSeconds))
		}
		bucket.row.ExtendedSeconds[k] += sec
	}
}

func finalizeBucketUnits(bucket *aggregateBucket) {
	bucket.row.ActiveHours = float64(bucket.row.ActiveSeconds) / secondsPerHour
	bucket.row.CPUCoreHours = float64(bucket.row.CPUMilliCoreSeconds) / milliCoreSecondsPerCoreHour
	bucket.row.MemoryGiBHours = float64(bucket.row.MemoryByteSeconds) / byteSecondsPerGiBHour
	bucket.row.PVCStorageGiBHours = float64(bucket.pvcByteSec) / byteSecondsPerGiBHour
	bucket.row.EphemeralGiBHours = float64(bucket.ephemeralByteSec) / byteSecondsPerGiBHour
	bucket.row.SnapshotGiBHours = float64(bucket.snapshotByteSec) / byteSecondsPerGiBHour
	totalStorageBytes := bucket.pvcByteSec + bucket.ephemeralByteSec + bucket.snapshotByteSec
	bucket.row.StorageGiBHours = float64(totalStorageBytes) / byteSecondsPerGiBHour

	if len(bucket.row.ExtendedSeconds) > 0 {
		extHours := make(map[string]float64, len(bucket.row.ExtendedSeconds))
		for k, sec := range bucket.row.ExtendedSeconds {
			if sec > 0 {
				extHours[k] = float64(sec) / secondsPerHour
			}
		}
		if len(extHours) > 0 {
			bucket.row.ExtendedUnitsHours = extHours
		}
	}
}

func workloadDisplay(ref exporter.ObjectReference) string {
	kind := strings.TrimSpace(ref.Kind)
	name := strings.TrimSpace(ref.Name)
	if kind != "" && name != "" {
		return kind + "/" + name
	}
	if name != "" {
		return name
	}
	return kind
}

// FormatExtendedUnitsHours formats extended resource unit-seconds in sorted key=value
// form (for example "nvidia.com/gpu=4.50").
func FormatExtendedUnitsHours(ext map[string]int64) string {
	if len(ext) == 0 {
		return ""
	}
	keys := make([]string, 0, len(ext))
	for k, sec := range ext {
		if sec > 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return ""
	}
	slices.Sort(keys)

	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%.2f", k, float64(ext[k])/secondsPerHour)
	}
	return strings.Join(parts, ", ")
}

func formatFloat(val float64) string {
	return strconv.FormatFloat(val, 'f', -1, 64)
}
