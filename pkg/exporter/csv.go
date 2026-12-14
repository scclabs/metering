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

package exporter

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// FormatParquet exports flattened pure-usage rows as Apache Parquet columnar files.
	FormatParquet = "parquet"
	// FormatCSV exports flattened pure-usage rows as RFC 4180 CSV with formula-injection protection.
	FormatCSV = "csv"

	// ContentTypeParquet is the MIME type for Apache Parquet files.
	ContentTypeParquet = "application/vnd.apache.parquet"
	// ContentTypeCSV is the MIME type for CSV payloads.
	ContentTypeCSV = "text/csv; charset=utf-8"

	parquetExtension = ".parquet"
	csvExtension     = ".csv"
	unitByteSeconds  = "byte-seconds"
)

// ParquetEncoderFunc encodes ExportRecords into a Parquet byte slice using compression.
// Registered by importing pkg/exporter/parquet so pkg/exporter stays free of third-party deps.
type ParquetEncoderFunc func(recs []ExportRecord, compression string) ([]byte, error)

var (
	parquetEncMu sync.RWMutex
	parquetEnc   ParquetEncoderFunc
)

// RegisterParquetEncoder registers the optional Apache Parquet encoder plugin.
func RegisterParquetEncoder(fn ParquetEncoderFunc) {
	parquetEncMu.Lock()
	parquetEnc = fn
	parquetEncMu.Unlock()
}

// EncodeParquet serializes ExportRecords via the registered Parquet plugin.
func EncodeParquet(recs []ExportRecord, compression string) ([]byte, error) {
	parquetEncMu.RLock()
	fn := parquetEnc
	parquetEncMu.RUnlock()
	if fn == nil {
		return nil, errors.New("parquet encoder plugin is not registered in this binary")
	}
	return fn(recs, compression)
}

// FlattenedRow is the strongly typed, flattened pure-usage row schema shared by CSV and Parquet
// data-lake exports (no pricing or currency fields).
type FlattenedRow struct {
	RecordType      string
	RecordUID       string
	ClusterName     string
	MeterRef        string
	Namespace       string
	RecordName      string
	WindowStartMS   int64
	WindowEndMS     int64
	ResourceKind    string
	ResourceName    string
	WorkloadKind    string
	WorkloadName    string
	ResourceNameKey string
	Unit            string
	QuantitySeconds int64
	ActiveSeconds   int64
	DimensionsJSON  string
	ExportedAtMS    int64
}

type usageEntry struct {
	name string
	unit string
	qty  int64
}

// BuildFlattenedRows flattens one ExportRecord into one FlattenedRow per non-zero resource quantity.
func BuildFlattenedRows(rec ExportRecord) []FlattenedRow {
	var entries []usageEntry
	if rec.Usage.CPUMilliCoreSeconds > 0 {
		entries = append(entries, usageEntry{
			name: "cpu", unit: "millicore-seconds", qty: rec.Usage.CPUMilliCoreSeconds,
		})
	}
	if rec.Usage.MemoryByteSeconds > 0 {
		entries = append(entries, usageEntry{
			name: "memory", unit: unitByteSeconds, qty: rec.Usage.MemoryByteSeconds,
		})
	}
	if rec.Usage.EphemeralStorageByteSeconds > 0 {
		entries = append(entries, usageEntry{
			name: "ephemeral-storage", unit: unitByteSeconds, qty: rec.Usage.EphemeralStorageByteSeconds,
		})
	}
	if rec.Usage.StorageByteSeconds > 0 {
		entries = append(entries, usageEntry{
			name: "storage", unit: unitByteSeconds, qty: rec.Usage.StorageByteSeconds,
		})
	}
	if rec.Usage.SnapshotStorageByteSeconds > 0 {
		entries = append(entries, usageEntry{
			name: "snapshot-storage", unit: unitByteSeconds, qty: rec.Usage.SnapshotStorageByteSeconds,
		})
	}
	if len(rec.Usage.ExtendedSeconds) > 0 {
		keys := make([]string, 0, len(rec.Usage.ExtendedSeconds))
		for k := range rec.Usage.ExtendedSeconds {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			if q := rec.Usage.ExtendedSeconds[k]; q > 0 {
				entries = append(entries, usageEntry{name: k, unit: "unit-seconds", qty: q})
			}
		}
	}
	if len(entries) == 0 {
		return nil
	}

	dimsJSON := "{}"
	if len(rec.Dimensions) > 0 {
		dimsJSON = string(appendStringMapJSON(nil, rec.Dimensions))
	}

	out := make([]FlattenedRow, 0, len(entries))
	wsMS := rec.WindowStart.UTC().UnixMilli()
	weMS := rec.WindowEnd.UTC().UnixMilli()
	expMS := rec.ExportedAt.UTC().UnixMilli()
	cluster := effectiveClusterName(rec)
	for _, e := range entries {
		out = append(out, FlattenedRow{
			RecordType:      rec.RecordType,
			RecordUID:       rec.UID,
			ClusterName:     cluster,
			MeterRef:        rec.MeterRef,
			Namespace:       rec.Namespace,
			RecordName:      rec.Name,
			WindowStartMS:   wsMS,
			WindowEndMS:     weMS,
			ResourceKind:    rec.ResourceRef.Kind,
			ResourceName:    rec.ResourceRef.Name,
			WorkloadKind:    rec.WorkloadRef.Kind,
			WorkloadName:    rec.WorkloadRef.Name,
			ResourceNameKey: e.name,
			Unit:            e.unit,
			QuantitySeconds: e.qty,
			ActiveSeconds:   rec.ActiveSeconds,
			DimensionsJSON:  dimsJSON,
			ExportedAtMS:    expMS,
		})
	}
	return out
}

// EscapeCSVCell defends against spreadsheet formula injection (CSV injection / SEC-01) by prefixing
// a single quote to cells starting with '=', '+', '-', '@', TAB, CR, LF, or leading whitespace
// followed by a formula trigger character.
func EscapeCSVCell(s string) string {
	if s == "" {
		return s
	}
	if strings.ContainsRune("=+-@\t\r\n", rune(s[0])) {
		return "'" + s
	}
	trimmed := strings.TrimLeft(s, " \t\r\n")
	if trimmed != "" && strings.ContainsRune("=+-@", rune(trimmed[0])) {
		return "'" + s
	}
	return s
}

// SafeCSVWriter writes RFC 4180 CSV with every cell passed through EscapeCSVCell.
type SafeCSVWriter struct {
	w   *csv.Writer
	buf []string
}

// NewSafeCSVWriter constructs a formula-injection-safe CSV writer over w.
func NewSafeCSVWriter(w io.Writer) *SafeCSVWriter {
	return &SafeCSVWriter{w: csv.NewWriter(w)}
}

// Write escapes every cell in cells and writes one CSV row.
func (s *SafeCSVWriter) Write(cells []string) error {
	s.buf = s.buf[:0]
	for _, c := range cells {
		s.buf = append(s.buf, EscapeCSVCell(c))
	}
	if err := s.w.Write(s.buf); err != nil {
		return fmt.Errorf("write csv: %w", err)
	}
	return nil
}

// Flush flushes buffered CSV output and returns any underlying writer error.
func (s *SafeCSVWriter) Flush() error {
	s.w.Flush()
	return s.w.Error()
}

var flattenedCSVHeader = []string{
	"record_type", "record_uid", "cluster_name", "meter_ref", "namespace", "record_name",
	"window_start", "window_end", "resource_kind", "resource_name", "workload_kind", "workload_name",
	"resource_name_key", "unit", "quantity_seconds", "active_seconds", "dimensions_json", "exported_at",
}

// EncodeCSV serializes ExportRecords as RFC 4180 CSV with one flattened usage row per resource
// and mandatory EscapeCSVCell protection on every field (SEC-01).
func EncodeCSV(recs []ExportRecord) ([]byte, error) {
	rows := make([]FlattenedRow, 0, len(recs)*2)
	for _, rec := range recs {
		rows = append(rows, BuildFlattenedRows(rec)...)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	w := NewSafeCSVWriter(&buf)
	if err := w.Write(flattenedCSVHeader); err != nil {
		return nil, err
	}
	for _, r := range rows {
		line := []string{
			r.RecordType, r.RecordUID, r.ClusterName, r.MeterRef, r.Namespace, r.RecordName,
			strconv.FormatInt(r.WindowStartMS, 10), strconv.FormatInt(r.WindowEndMS, 10),
			r.ResourceKind, r.ResourceName, r.WorkloadKind, r.WorkloadName,
			r.ResourceNameKey, r.Unit, strconv.FormatInt(r.QuantitySeconds, 10),
			strconv.FormatInt(r.ActiveSeconds, 10), r.DimensionsJSON, strconv.FormatInt(r.ExportedAtMS, 10),
		}
		if err := w.Write(line); err != nil {
			return nil, err
		}
	}
	if err := w.Flush(); err != nil {
		return nil, fmt.Errorf("flush csv: %w", err)
	}
	return buf.Bytes(), nil
}
