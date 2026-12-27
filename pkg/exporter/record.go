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

// Package exporter provides pure Go standard-library metering record schemas, deterministic
// reflection-free encoders (JSON, CloudEvents v1.0, FOCUS, CSV, Parquet plugin hook), and
// window reconciliation manifest accumulators with zero third-party or Kubernetes dependencies.
package exporter

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// FormatJSON exports records as canonical metering JSON objects or arrays/JSONL.
	FormatJSON = "json"
	// FormatCloudEvents exports records wrapped in CloudEvents v1.0 JSON envelopes.
	FormatCloudEvents = "cloudevents"
	// FormatFOCUS exports vendor-neutral FOCUS-aligned usage rows (no pricing fields).
	FormatFOCUS = "focus"

	// RecordTypeUsage identifies a per-resource sealed ResourceUsage record.
	RecordTypeUsage = "ResourceUsage"
	// RecordTypeSummary identifies an aggregated sealed ResourceUsageSummary record.
	RecordTypeSummary = "ResourceUsageSummary"

	// ContentTypeJSON is the HTTP MIME type for standard JSON and FOCUS payloads.
	ContentTypeJSON = "application/json"
	// ContentTypeNDJSON is the HTTP MIME type for newline-delimited JSON payloads.
	ContentTypeNDJSON = "application/x-ndjson"
	// ContentTypeCloudEvents is the HTTP MIME type for a single structured CloudEvents v1.0 event.
	ContentTypeCloudEvents = "application/cloudevents+json"
	// ContentTypeCloudEventsBatch is the HTTP MIME type for a CloudEvents v1.0 JSON batch (array).
	ContentTypeCloudEventsBatch = "application/cloudevents-batch+json"

	// CloudEventSpecVersion is the CloudEvents specification version emitted in envelopes.
	CloudEventSpecVersion = "1.0"
	cloudEventTypeUsage   = "dev.scclabs.metering.usage.v1"
	cloudEventTypeSummary = "dev.scclabs.metering.summary.v1"

	focusUnitCoreHours = "Core-Hours"
	focusUnitGiBHours  = "GiB-Hours"
	focusUnitHours     = "Unit-Hours"

	milliCoreSecondsPerCoreHour = 3600000.0
	byteSecondsPerGiBHour       = 1073741824.0 * 3600.0
	secondsPerHour              = 3600.0

	// DefaultUnknownValue is used when an optional grouping attribute such as ClusterName is empty.
	DefaultUnknownValue = "unknown"
	// WindowStampFormat is the compact UTC timestamp layout used in partition keys and file names.
	WindowStampFormat = "20060102T150405Z"

	// maxKeyComponentLength keeps every sanitized path/key segment well below NAME_MAX (255).
	maxKeyComponentLength = 200

	// maxPooledChunkBufferCap prevents oversized transient buffers from being pinned in sync.Pool.
	maxPooledChunkBufferCap = 1 << 20
)

var chunkBufferPool = sync.Pool{
	New: func() any { return bytes.NewBuffer(make([]byte, 0, 8<<10)) },
}

// GetChunkBuffer borrows a reset bytes.Buffer from the bounded pool.
func GetChunkBuffer() *bytes.Buffer {
	buf := chunkBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

// PutChunkBuffer returns buf to the pool unless its capacity exceeds 1 MiB.
func PutChunkBuffer(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxPooledChunkBufferCap {
		return
	}
	buf.Reset()
	chunkBufferPool.Put(buf)
}

// ObjectReference identifies a Kubernetes resource or workload object.
type ObjectReference struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Name       string `json:"name,omitempty"`
	UID        string `json:"uid,omitempty"`
}

// UsageQuantities holds lossless cumulative resource-time integrals in integer base units.
type UsageQuantities struct {
	CPUMilliCoreSeconds         int64            `json:"cpuMilliCoreSeconds,omitempty"`
	MemoryByteSeconds           int64            `json:"memoryByteSeconds,omitempty"`
	EphemeralStorageByteSeconds int64            `json:"ephemeralStorageByteSeconds,omitempty"`
	StorageByteSeconds          int64            `json:"storageByteSeconds,omitempty"`
	SnapshotStorageByteSeconds  int64            `json:"snapshotStorageByteSeconds,omitempty"`
	ExtendedSeconds             map[string]int64 `json:"extendedSeconds,omitempty"`
}

// ObservedPeakUsage holds optional observed actual CPU/Memory utilization peaks within a window.
type ObservedPeakUsage struct {
	CPUMillicores int64 `json:"cpuMillicores,omitempty"`
	MemoryBytes   int64 `json:"memoryBytes,omitempty"`
	SampleCount   int32 `json:"sampleCount,omitempty"`
}

// ExportRecord represents a sealed ResourceUsage or ResourceUsageSummary record ready for export.
type ExportRecord struct {
	RecordType    string             `json:"recordType"`
	UID           string             `json:"uid,omitempty"`
	Name          string             `json:"name"`
	Namespace     string             `json:"namespace"`
	ClusterName   string             `json:"clusterName,omitempty"`
	MeterRef      string             `json:"meterRef"`
	ResourceRef   ObjectReference    `json:"resourceRef,omitzero"`
	WorkloadRef   ObjectReference    `json:"workloadRef,omitzero"`
	OwnerChain    []ObjectReference  `json:"ownerChain,omitempty"`
	WindowStart   time.Time          `json:"windowStart"`
	WindowEnd     time.Time          `json:"windowEnd"`
	ActiveStart   *time.Time         `json:"activeStart,omitempty"`
	ActiveEnd     *time.Time         `json:"activeEnd,omitempty"`
	ActiveSeconds int64              `json:"activeSeconds"`
	Requests      map[string]string  `json:"requests,omitempty"`
	RecordCount   int32              `json:"recordCount,omitempty"`
	Usage         UsageQuantities    `json:"usage"`
	ObservedPeak  *ObservedPeakUsage `json:"observedPeak,omitempty"`
	Dimensions    map[string]string  `json:"dimensions,omitempty"`
	ExportedAt    time.Time          `json:"exportedAt"`
}

// CloudEvent models a CloudEvents v1.0 structured JSON envelope wrapping an ExportRecord.
type CloudEvent struct {
	SpecVersion     string       `json:"specversion"`
	Type            string       `json:"type"`
	Source          string       `json:"source"`
	Subject         string       `json:"subject,omitempty"`
	ID              string       `json:"id"`
	Time            time.Time    `json:"time"`
	DataContentType string       `json:"datacontenttype"`
	Data            ExportRecord `json:"data"`
}

// FOCUSRow represents one vendor-neutral FOCUS-aligned usage row without pricing or currency fields.
type FOCUSRow struct {
	ChargePeriodStart time.Time         `json:"ChargePeriodStart"`
	ChargePeriodEnd   time.Time         `json:"ChargePeriodEnd"`
	ResourceId        string            `json:"ResourceId"`
	ResourceName      string            `json:"ResourceName"`
	ResourceType      string            `json:"ResourceType"`
	SubAccountId      string            `json:"SubAccountId"`
	SubAccountName    string            `json:"SubAccountName"`
	ConsumedQuantity  float64           `json:"ConsumedQuantity"`
	ConsumedUnit      string            `json:"ConsumedUnit"`
	Tags              map[string]string `json:"Tags,omitempty"`
	XClusterName      string            `json:"x_ClusterName,omitempty"`
	XMeterRef         string            `json:"x_MeterRef,omitempty"`
	XWorkloadKind     string            `json:"x_WorkloadKind,omitempty"`
	XWorkloadName     string            `json:"x_WorkloadName,omitempty"`
}

// NormalizeFormat validates an export format string, defaulting empty strings to FormatJSON.
func NormalizeFormat(format string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", FormatJSON:
		return FormatJSON, nil
	case FormatCloudEvents:
		return FormatCloudEvents, nil
	case FormatFOCUS:
		return FormatFOCUS, nil
	case FormatParquet:
		return FormatParquet, nil
	case FormatCSV:
		return FormatCSV, nil
	default:
		return "", unsupportedFormatError(format)
	}
}

func unsupportedFormatError(format string) error {
	return fmt.Errorf("unsupported export format %q", format)
}

// FormatRecord serializes a single ExportRecord in the requested JSON-based format and returns its Content-Type.
//
// FOCUS semantics are identical across single records and JSONL: a record without any non-zero
// usage yields zero rows (FormatRecord emits "[]", FormatJSONL emits nothing), and sinks skip
// payloads that contain zero rows.
func FormatRecord(format string, rec ExportRecord) ([]byte, string, error) {
	norm, err := NormalizeFormat(format)
	if err != nil {
		return nil, "", err
	}

	switch norm {
	case FormatJSON:
		return rec.AppendJSON(make([]byte, 0, 384)), ContentTypeJSON, nil
	case FormatCloudEvents:
		return BuildCloudEvent(rec).AppendJSON(make([]byte, 0, 512)), ContentTypeCloudEvents, nil
	case FormatFOCUS:
		rows := BuildFOCUSRows(rec)
		dst := make([]byte, 0, max(2, len(rows)*256))
		dst = append(dst, '[')
		for i := range rows {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = rows[i].AppendJSON(dst)
		}
		dst = append(dst, ']')
		return dst, ContentTypeJSON, nil
	default:
		return nil, "", unsupportedFormatError(format)
	}
}

// FormatJSONL serializes records as newline-delimited JSON lines (one JSON object per line,
// or one FOCUSRow per line when format is FormatFOCUS). Non-JSONL formats return an error.
func FormatJSONL(format string, recs []ExportRecord) ([]byte, error) {
	norm, err := NormalizeFormat(format)
	if err != nil {
		return nil, err
	}
	if norm != FormatJSON && norm != FormatCloudEvents && norm != FormatFOCUS {
		return nil, unsupportedFormatError(format)
	}

	dst := make([]byte, 0, len(recs)*384)
	switch norm {
	case FormatJSON:
		for i := range recs {
			dst = recs[i].AppendJSON(dst)
			dst = append(dst, '\n')
		}
	case FormatCloudEvents:
		for i := range recs {
			dst = BuildCloudEvent(recs[i]).AppendJSON(dst)
			dst = append(dst, '\n')
		}
	case FormatFOCUS:
		for i := range recs {
			for _, row := range BuildFOCUSRows(recs[i]) {
				dst = row.AppendJSON(dst)
				dst = append(dst, '\n')
			}
		}
	}
	return dst, nil
}

// AppendJSONL appends one record's newline-delimited JSON line(s) in norm format to dst,
// returning the updated slice and number of lines emitted.
func AppendJSONL(dst []byte, norm string, rec ExportRecord) ([]byte, int, error) {
	switch norm {
	case FormatJSON:
		dst = rec.AppendJSON(dst)
		return append(dst, '\n'), 1, nil
	case FormatCloudEvents:
		dst = BuildCloudEvent(rec).AppendJSON(dst)
		return append(dst, '\n'), 1, nil
	case FormatFOCUS:
		rows := BuildFOCUSRows(rec)
		for i := range rows {
			dst = rows[i].AppendJSON(dst)
			dst = append(dst, '\n')
		}
		return dst, len(rows), nil
	default:
		return dst, 0, unsupportedFormatError(norm)
	}
}

// RecordIdentity returns a deterministic identity string for rec that is invariant across initial
// creation and GC retries (independent of whether Kubernetes has assigned metadata.uid yet).
func RecordIdentity(rec ExportRecord) string {
	var b strings.Builder
	b.Grow(len(rec.RecordType) + len(rec.MeterRef) + len(rec.Namespace) + len(rec.Name) + 24)
	b.WriteString(rec.RecordType)
	b.WriteByte('/')
	b.WriteString(rec.MeterRef)
	b.WriteByte('/')
	b.WriteString(rec.Namespace)
	b.WriteByte('/')
	b.WriteString(rec.Name)
	b.WriteByte('/')
	var num [24]byte
	b.Write(strconv.AppendInt(num[:0], rec.WindowStart.UTC().Unix(), 10))
	return b.String()
}

// CompareRecords orders ExportRecords deterministically with zero heap allocations.
func CompareRecords(a, b ExportRecord) int {
	return cmp.Or(
		cmp.Compare(a.RecordType, b.RecordType),
		cmp.Compare(a.MeterRef, b.MeterRef),
		cmp.Compare(a.Namespace, b.Namespace),
		cmp.Compare(a.Name, b.Name),
		cmp.Compare(a.WindowStart.UnixNano(), b.WindowStart.UnixNano()),
		cmp.Compare(a.UID, b.UID),
	)
}

// BuildCloudEvent wraps an ExportRecord in a CloudEvents v1.0 envelope.
func BuildCloudEvent(rec ExportRecord) CloudEvent {
	eventType := cloudEventTypeUsage
	if rec.RecordType == RecordTypeSummary {
		eventType = cloudEventTypeSummary
	}

	cluster := EffectiveClusterName(rec)
	tenantNS := strings.TrimSpace(rec.Namespace)
	if tenantNS == "" {
		tenantNS = DefaultUnknownValue
	}

	eventID := strings.TrimSpace(rec.UID)
	if eventID == "" {
		eventID = RecordIdentity(rec)
	}

	eventTime := rec.ExportedAt.UTC()
	if eventTime.IsZero() {
		eventTime = rec.WindowEnd.UTC()
	}
	if eventTime.IsZero() {
		eventTime = time.Now().UTC()
	}

	return CloudEvent{
		SpecVersion:     CloudEventSpecVersion,
		Type:            eventType,
		Source:          fmt.Sprintf("urn:k8s:cluster:%s/%s", url.PathEscape(cluster), url.PathEscape(tenantNS)),
		Subject:         rec.Name,
		ID:              eventID,
		Time:            eventTime,
		DataContentType: ContentTypeJSON,
		Data:            rec,
	}
}

// BuildFOCUSRows converts an ExportRecord into vendor-neutral FOCUS-aligned usage rows,
// emitting one row per non-zero resource metric. Tags shares rec.Dimensions read-only to avoid
// redundant per-row map allocations.
func BuildFOCUSRows(rec ExportRecord) []FOCUSRow {
	capHint := len(rec.Usage.ExtendedSeconds)
	if rec.Usage.CPUMilliCoreSeconds > 0 {
		capHint++
	}
	if rec.Usage.MemoryByteSeconds > 0 {
		capHint++
	}
	if rec.Usage.EphemeralStorageByteSeconds > 0 {
		capHint++
	}
	if rec.Usage.StorageByteSeconds > 0 {
		capHint++
	}
	if rec.Usage.SnapshotStorageByteSeconds > 0 {
		capHint++
	}
	if capHint == 0 {
		return nil
	}
	rows := make([]FOCUSRow, 0, capHint)

	resID, resName, baseKind := focusResourceIdentity(rec)
	subAccount := strings.TrimSpace(rec.Namespace)
	tags := rec.Dimensions
	periodStart := rec.WindowStart.UTC()
	periodEnd := rec.WindowEnd.UTC()

	makeRow := func(metricName string, qty float64, unit string) FOCUSRow {
		resType := metricName
		if baseKind != "" {
			resType = baseKind + "/" + metricName
		}
		return FOCUSRow{
			ChargePeriodStart: periodStart,
			ChargePeriodEnd:   periodEnd,
			ResourceId:        resID,
			ResourceName:      resName,
			ResourceType:      resType,
			SubAccountId:      subAccount,
			SubAccountName:    subAccount,
			ConsumedQuantity:  qty,
			ConsumedUnit:      unit,
			Tags:              tags,
			XClusterName:      rec.ClusterName,
			XMeterRef:         rec.MeterRef,
			XWorkloadKind:     rec.WorkloadRef.Kind,
			XWorkloadName:     rec.WorkloadRef.Name,
		}
	}

	if rec.Usage.CPUMilliCoreSeconds > 0 {
		rows = append(rows, makeRow(
			"cpu",
			float64(rec.Usage.CPUMilliCoreSeconds)/milliCoreSecondsPerCoreHour,
			focusUnitCoreHours,
		))
	}

	byteMetrics := [4]struct {
		name  string
		bytes int64
	}{
		{name: "memory", bytes: rec.Usage.MemoryByteSeconds},
		{name: "ephemeral-storage", bytes: rec.Usage.EphemeralStorageByteSeconds},
		{name: "storage", bytes: rec.Usage.StorageByteSeconds},
		{name: "snapshot-storage", bytes: rec.Usage.SnapshotStorageByteSeconds},
	}
	for _, bm := range byteMetrics {
		if bm.bytes > 0 {
			rows = append(rows, makeRow(
				bm.name,
				float64(bm.bytes)/byteSecondsPerGiBHour,
				focusUnitGiBHours,
			))
		}
	}

	if len(rec.Usage.ExtendedSeconds) > 0 {
		var stack [8]string
		extKeys := stack[:0]
		for k, sec := range rec.Usage.ExtendedSeconds {
			if sec > 0 {
				extKeys = append(extKeys, k)
			}
		}
		slices.Sort(extKeys)
		for _, k := range extKeys {
			rows = append(rows, makeRow(
				k,
				float64(rec.Usage.ExtendedSeconds[k])/secondsPerHour,
				focusUnitHours,
			))
		}
	}

	return rows
}

func focusResourceIdentity(rec ExportRecord) (resID, resName, baseKind string) {
	resName = strings.TrimSpace(rec.ResourceRef.Name)
	if resName == "" {
		resName = strings.TrimSpace(rec.WorkloadRef.Name)
	}
	if resName == "" {
		resName = strings.TrimSpace(rec.Name)
	}

	baseKind = strings.TrimSpace(rec.ResourceRef.Kind)
	if baseKind == "" {
		baseKind = strings.TrimSpace(rec.WorkloadRef.Kind)
	}
	if baseKind == "" {
		baseKind = strings.TrimSpace(rec.RecordType)
	}

	resID = strings.TrimSpace(rec.ResourceRef.UID)
	if resID == "" {
		resID = strings.TrimSpace(rec.WorkloadRef.UID)
	}
	if resID == "" {
		resID = strings.TrimSpace(rec.UID)
	}
	if resID == "" {
		ns := strings.TrimSpace(rec.Namespace)
		switch {
		case ns != "" && baseKind != "" && resName != "":
			resID = ns + "/" + baseKind + "/" + resName
		case ns != "" && resName != "":
			resID = ns + "/" + resName
		default:
			resID = resName
		}
	}
	return resID, resName, baseKind
}

// EffectiveClusterName returns the trimmed ClusterName or DefaultUnknownValue.
func EffectiveClusterName(rec ExportRecord) string {
	if c := strings.TrimSpace(rec.ClusterName); c != "" {
		return c
	}
	return DefaultUnknownValue
}

// EffectiveRecordTimestamp returns WindowStart, falling back to ExportedAt or current UTC time.
func EffectiveRecordTimestamp(rec ExportRecord) time.Time {
	if !rec.WindowStart.IsZero() {
		return rec.WindowStart.UTC()
	}
	if !rec.ExportedAt.IsZero() {
		return rec.ExportedAt.UTC()
	}
	return time.Now().UTC()
}

// SanitizeKeyComponent sanitizes a storage path or object key segment to [A-Za-z0-9._-] bounded by 200 bytes.
func SanitizeKeyComponent(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return DefaultUnknownValue
	}

	var b strings.Builder
	b.Grow(min(len(val), maxKeyComponentLength))
	for i := range len(val) {
		c := val[i]
		isValid := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.'
		if isValid {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	cleaned := b.String()
	if len(cleaned) > maxKeyComponentLength {
		cleaned = cleaned[:maxKeyComponentLength]
	}
	cleaned = strings.Trim(cleaned, ".-")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.Contains(cleaned, "..") {
		return DefaultUnknownValue
	}
	return cleaned
}

// RecordKind returns the sanitized lower-case record type used in object keys and file paths
// ("resourceusage" or "resourceusagesummary"), keeping usage and summary records apart.
func RecordKind(rec ExportRecord) string {
	return strings.ToLower(SanitizeKeyComponent(rec.RecordType))
}

// WindowStamp renders the record window start as a compact UTC timestamp.
func WindowStamp(rec ExportRecord) string {
	return EffectiveRecordTimestamp(rec).Format(WindowStampFormat)
}

// UID16 returns the first 16 hex characters of the record UID (dashes removed), or a stable
// FNV-64a fingerprint of RecordIdentity when the UID is empty or not hexadecimal.
func UID16(rec ExportRecord) string {
	hexUID := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(rec.UID), "-", ""))
	if len(hexUID) >= 16 && isHex(hexUID[:16]) {
		return hexUID[:16]
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(RecordIdentity(rec)))
	return fmt.Sprintf("%016x", binary.BigEndian.Uint64(h.Sum(nil)))
}

func isHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// AppendElements appends the JSON elements produced by rec in format into buf, separated by commas.
// It returns the number of elements written with zero reflection allocations.
func AppendElements(buf *bytes.Buffer, format string, rec ExportRecord) int {
	switch format {
	case FormatCloudEvents:
		raw := BuildCloudEvent(rec).AppendJSON(buf.AvailableBuffer())
		_, _ = buf.Write(raw)
		return 1
	case FormatFOCUS:
		rows := BuildFOCUSRows(rec)
		for i := range rows {
			if i > 0 {
				buf.WriteByte(',')
			}
			raw := rows[i].AppendJSON(buf.AvailableBuffer())
			_, _ = buf.Write(raw)
		}
		return len(rows)
	default:
		raw := rec.AppendJSON(buf.AvailableBuffer())
		_, _ = buf.Write(raw)
		return 1
	}
}
