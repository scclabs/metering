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

// Package exporter provides pure-metering record formatting and sink implementations
// (Webhook, S3 SigV4, and atomic File) for sealed usage and summary records.
package exporter

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// ExportFormat identifies a supported serialization format for exported records.
type ExportFormat = string

const (
	// FormatJSON exports records as canonical metering JSON objects or arrays/JSONL.
	FormatJSON = "json"
	// FormatCloudEvents exports records wrapped in CloudEvents v1.0 JSON envelopes.
	FormatCloudEvents = "cloudevents"
	// FormatFOCUS exports objective, billing-neutral FinOps FOCUS-aligned usage rows.
	FormatFOCUS = "focus"

	// RecordTypeUsage identifies a per-resource sealed ResourceUsage record.
	RecordTypeUsage = "ResourceUsage"
	// RecordTypeSummary identifies an aggregated sealed ResourceUsageSummary record.
	RecordTypeSummary = "ResourceUsageSummary"

	// ContentTypeJSON is the HTTP MIME type for standard JSON and FOCUS payloads.
	ContentTypeJSON = "application/json"
	// ContentTypeNDJSON is the MIME type for newline-delimited JSON payloads.
	ContentTypeNDJSON = "application/x-ndjson"
	// ContentTypeCloudEvents is the HTTP MIME type for CloudEvents v1.0 JSON payloads.
	ContentTypeCloudEvents = "application/cloudevents+json"

	cloudEventSpecVersion = "1.0"
	cloudEventTypeUsage   = "dev.scclabs.metering.usage.v1"
	cloudEventTypeSummary = "dev.scclabs.metering.summary.v1"

	focusUnitCoreHours = "Core-Hours"
	focusUnitGiBHours  = "GiB-Hours"
	focusUnitHours     = "Unit-Hours"

	milliCoreSecondsPerCoreHour = 3600000.0
	byteSecondsPerGiBHour       = 1073741824.0 * 3600.0
	secondsPerHour              = 3600.0

	defaultUnknownValue = "unknown"
	jsonlExtension      = ".jsonl"
	maxKeyStemLength    = 160
)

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

// ExportRecord represents a sealed ResourceUsage or ResourceUsageSummary record ready for export.
type ExportRecord struct {
	RecordType      string            `json:"recordType"`
	UID             string            `json:"uid,omitempty"`
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace"`
	SourceNamespace string            `json:"sourceNamespace,omitempty"`
	ClusterName     string            `json:"clusterName,omitempty"`
	MeterRef        string            `json:"meterRef"`
	ResourceRef     ObjectReference   `json:"resourceRef,omitzero"`
	WorkloadRef     ObjectReference   `json:"workloadRef,omitzero"`
	OwnerChain      []ObjectReference `json:"ownerChain,omitempty"`
	WindowStart     time.Time         `json:"windowStart"`
	WindowEnd       time.Time         `json:"windowEnd"`
	ActiveStart     *time.Time        `json:"activeStart,omitempty"`
	ActiveEnd       *time.Time        `json:"activeEnd,omitempty"`
	ActiveSeconds   int64             `json:"activeSeconds"`
	Requests        map[string]string `json:"requests,omitempty"`
	RecordCount     int32             `json:"recordCount,omitempty"`
	Usage           UsageQuantities   `json:"usage"`
	Dimensions      map[string]string `json:"dimensions,omitempty"`
	ExportedAt      time.Time         `json:"exportedAt"`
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

// FOCUSRow represents one FinOps FOCUS-aligned objective usage row without pricing or currency fields.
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
	default:
		return "", unsupportedFormatError(format)
	}
}

func unsupportedFormatError(format string) error {
	return fmt.Errorf("unsupported export format %q", format)
}

// FormatRecord serializes a single ExportRecord in the requested format and returns its Content-Type.
func FormatRecord(format string, rec ExportRecord) ([]byte, string, error) {
	norm, err := NormalizeFormat(format)
	if err != nil {
		return nil, "", err
	}

	switch norm {
	case FormatJSON:
		raw, err := json.Marshal(rec)
		if err != nil {
			return nil, "", fmt.Errorf("marshal json record: %w", err)
		}
		return raw, ContentTypeJSON, nil
	case FormatCloudEvents:
		raw, err := json.Marshal(BuildCloudEvent(rec))
		if err != nil {
			return nil, "", fmt.Errorf("marshal cloudevent record: %w", err)
		}
		return raw, ContentTypeCloudEvents, nil
	case FormatFOCUS:
		rows := BuildFOCUSRows(rec)
		raw, err := json.Marshal(rows)
		if err != nil {
			return nil, "", fmt.Errorf("marshal focus rows: %w", err)
		}
		return raw, ContentTypeJSON, nil
	default:
		return nil, "", unsupportedFormatError(format)
	}
}

// FormatBatch serializes a slice of ExportRecords in the requested format and returns its Content-Type.
func FormatBatch(format string, recs []ExportRecord) ([]byte, string, error) {
	norm, err := NormalizeFormat(format)
	if err != nil {
		return nil, "", err
	}

	switch norm {
	case FormatJSON:
		if len(recs) == 0 {
			return []byte("[]"), ContentTypeJSON, nil
		}
		raw, err := json.Marshal(recs)
		if err != nil {
			return nil, "", fmt.Errorf("marshal json batch: %w", err)
		}
		return raw, ContentTypeJSON, nil
	case FormatCloudEvents:
		events := make([]CloudEvent, 0, len(recs))
		for _, rec := range recs {
			events = append(events, BuildCloudEvent(rec))
		}
		raw, err := json.Marshal(events)
		if err != nil {
			return nil, "", fmt.Errorf("marshal cloudevents batch: %w", err)
		}
		return raw, ContentTypeCloudEvents, nil
	case FormatFOCUS:
		rows := make([]FOCUSRow, 0, len(recs))
		for _, rec := range recs {
			rows = append(rows, BuildFOCUSRows(rec)...)
		}
		raw, err := json.Marshal(rows)
		if err != nil {
			return nil, "", fmt.Errorf("marshal focus batch: %w", err)
		}
		return raw, ContentTypeJSON, nil
	default:
		return nil, "", unsupportedFormatError(format)
	}
}

// FormatJSONL serializes records as newline-delimited JSON lines (one JSON object per line,
// or one FOCUSRow per line when format is FormatFOCUS).
func FormatJSONL(format string, recs []ExportRecord) ([]byte, error) {
	norm, err := NormalizeFormat(format)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	switch norm {
	case FormatJSON:
		for _, rec := range recs {
			if err := appendJSONLine(&buf, rec); err != nil {
				return nil, err
			}
		}
	case FormatCloudEvents:
		for _, rec := range recs {
			if err := appendJSONLine(&buf, BuildCloudEvent(rec)); err != nil {
				return nil, err
			}
		}
	case FormatFOCUS:
		for _, rec := range recs {
			for _, row := range BuildFOCUSRows(rec) {
				if err := appendJSONLine(&buf, row); err != nil {
					return nil, err
				}
			}
		}
	}
	return buf.Bytes(), nil
}

func appendJSONLine(buf *bytes.Buffer, item any) error {
	raw, err := json.Marshal(item)
	if err != nil {
		return fmt.Errorf("marshal jsonl item: %w", err)
	}
	buf.Write(raw)
	buf.WriteByte('\n')
	return nil
}

// BuildCloudEvent wraps an ExportRecord in a CloudEvents v1.0 envelope.
func BuildCloudEvent(rec ExportRecord) CloudEvent {
	eventType := cloudEventTypeUsage
	if rec.RecordType == RecordTypeSummary {
		eventType = cloudEventTypeSummary
	}

	cluster := effectiveClusterName(rec)
	tenantNS := effectiveTenantNamespace(rec)
	if tenantNS == "" {
		tenantNS = defaultUnknownValue
	}

	eventID := strings.TrimSpace(rec.UID)
	if eventID == "" {
		eventID = fmt.Sprintf("%s/%s/%s/%d", rec.MeterRef, tenantNS, rec.Name, rec.WindowStart.UTC().Unix())
	}

	eventTime := rec.ExportedAt.UTC()
	if eventTime.IsZero() {
		eventTime = rec.WindowEnd.UTC()
	}
	if eventTime.IsZero() {
		eventTime = time.Now().UTC()
	}

	return CloudEvent{
		SpecVersion:     cloudEventSpecVersion,
		Type:            eventType,
		Source:          fmt.Sprintf("urn:k8s:cluster:%s/%s", cluster, tenantNS),
		Subject:         rec.Name,
		ID:              eventID,
		Time:            eventTime,
		DataContentType: ContentTypeJSON,
		Data:            rec,
	}
}

// BuildFOCUSRows converts an ExportRecord into objective FinOps FOCUS-aligned usage rows,
// emitting one row per non-zero resource metric.
func BuildFOCUSRows(rec ExportRecord) []FOCUSRow {
	rows := make([]FOCUSRow, 0, 5+len(rec.Usage.ExtendedSeconds))

	resID, resName, baseKind := focusResourceIdentity(rec)
	subAccount := effectiveTenantNamespace(rec)
	tags := maps.Clone(rec.Dimensions)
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
			Tags:              maps.Clone(tags),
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

	byteMetrics := []struct {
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
		extKeys := make([]string, 0, len(rec.Usage.ExtendedSeconds))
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
		ns := effectiveTenantNamespace(rec)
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

func effectiveTenantNamespace(rec ExportRecord) string {
	if ns := strings.TrimSpace(rec.SourceNamespace); ns != "" {
		return ns
	}
	return strings.TrimSpace(rec.Namespace)
}

func effectiveClusterName(rec ExportRecord) string {
	if c := strings.TrimSpace(rec.ClusterName); c != "" {
		return c
	}
	return defaultUnknownValue
}

func effectiveRecordTimestamp(rec ExportRecord) time.Time {
	if !rec.WindowStart.IsZero() {
		return rec.WindowStart.UTC()
	}
	if !rec.ExportedAt.IsZero() {
		return rec.ExportedAt.UTC()
	}
	return time.Now().UTC()
}

func sanitizeKeyComponent(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return defaultUnknownValue
	}

	var b strings.Builder
	b.Grow(len(val))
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
	cleaned := strings.Trim(b.String(), ".-")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.Contains(cleaned, "..") {
		return defaultUnknownValue
	}
	return cleaned
}

func hasUnsafePathComponent(val string) bool {
	return strings.Contains(val, "..") || strings.ContainsAny(val, "/\\\x00")
}

func buildPartitionFileStem(recs []ExportRecord) string {
	if len(recs) == 1 {
		rec := recs[0]
		parts := make([]string, 0, 2)
		if ns := strings.TrimSpace(rec.Namespace); ns != "" {
			parts = append(parts, sanitizeKeyComponent(ns))
		}
		namePart := strings.TrimSpace(rec.Name)
		if namePart == "" {
			namePart = strings.TrimSpace(rec.UID)
		}
		parts = append(parts, sanitizeKeyComponent(namePart))
		stem := strings.Join(parts, "-")
		if len(stem) <= maxKeyStemLength {
			return stem
		}
		sum := sha256.Sum256([]byte(rec.Namespace + "/" + rec.Name + "/" + rec.UID))
		suffix := "-" + hex.EncodeToString(sum[:4])
		return stem[:maxKeyStemLength-len(suffix)] + suffix
	}

	h := sha256.New()
	for _, rec := range recs {
		_, _ = h.Write([]byte(rec.Namespace))
		_, _ = h.Write([]byte{'/'})
		_, _ = h.Write([]byte(rec.Name))
		_, _ = h.Write([]byte{'/'})
		_, _ = h.Write([]byte(rec.UID))
		_, _ = h.Write([]byte{'/'})
		_, _ = h.Write([]byte(rec.WindowStart.UTC().Format(time.RFC3339)))
		_, _ = h.Write([]byte{'\n'})
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return fmt.Sprintf("batch-%d-%s", len(recs), hex.EncodeToString(sum[:6]))
}
