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
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
)

const (
	// FormatParquet exports flattened pure-usage rows as Apache Parquet columnar files.
	FormatParquet = "parquet"
	// FormatCSV exports flattened pure-usage rows as RFC 4180 CSV.
	FormatCSV = "csv"

	// ContentTypeParquet is the MIME type for Apache Parquet files.
	ContentTypeParquet = "application/vnd.apache.parquet"
	// ContentTypeCSV is the MIME type for CSV payloads.
	ContentTypeCSV = "text/csv; charset=utf-8"

	parquetExtension = ".parquet"
	csvExtension     = ".csv"
	unitByteSeconds  = "byte-seconds"
	codecGzip        = "gzip"
)

// ParquetRow is the strongly typed, flattened pure-usage columnar schema (no pricing fields).
type ParquetRow struct {
	RecordType      string `parquet:"record_type"`
	RecordUID       string `parquet:"record_uid"`
	ClusterName     string `parquet:"cluster_name"`
	MeterRef        string `parquet:"meter_ref"`
	Namespace       string `parquet:"namespace"`
	RecordName      string `parquet:"record_name"`
	WindowStartMS   int64  `parquet:"window_start,timestamp(millisecond)"`
	WindowEndMS     int64  `parquet:"window_end,timestamp(millisecond)"`
	ResourceKind    string `parquet:"resource_kind"`
	ResourceName    string `parquet:"resource_name"`
	WorkloadKind    string `parquet:"workload_kind"`
	WorkloadName    string `parquet:"workload_name"`
	ResourceNameKey string `parquet:"resource_name_key"`
	Unit            string `parquet:"unit"`
	QuantitySeconds int64  `parquet:"quantity_seconds"`
	ActiveSeconds   int64  `parquet:"active_seconds"`
	DimensionsJSON  string `parquet:"dimensions_json"`
	ExportedAtMS    int64  `parquet:"exported_at,timestamp(millisecond)"`
}

// BuildParquetRows flattens one ExportRecord into one ParquetRow per non-zero resource quantity.
func BuildParquetRows(rec ExportRecord) []ParquetRow {
	var entries []usageEntry
	if rec.Usage.CPUMilliCoreSeconds > 0 {
		entries = append(entries, usageEntry{name: "cpu", unit: "millicore-seconds", qty: rec.Usage.CPUMilliCoreSeconds})
	}
	if rec.Usage.MemoryByteSeconds > 0 {
		entries = append(entries, usageEntry{name: "memory", unit: unitByteSeconds, qty: rec.Usage.MemoryByteSeconds})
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
		if b, err := json.Marshal(rec.Dimensions); err == nil {
			dimsJSON = string(b)
		}
	}

	resKind := rec.ResourceRef.Kind
	resName := rec.ResourceRef.Name
	wlKind := rec.WorkloadRef.Kind
	wlName := rec.WorkloadRef.Name

	out := make([]ParquetRow, 0, len(entries))
	for _, e := range entries {
		out = append(out, ParquetRow{
			RecordType:      rec.RecordType,
			RecordUID:       rec.UID,
			ClusterName:     effectiveClusterName(rec),
			MeterRef:        rec.MeterRef,
			Namespace:       rec.Namespace,
			RecordName:      rec.Name,
			WindowStartMS:   rec.WindowStart.UTC().UnixMilli(),
			WindowEndMS:     rec.WindowEnd.UTC().UnixMilli(),
			ResourceKind:    resKind,
			ResourceName:    resName,
			WorkloadKind:    wlKind,
			WorkloadName:    wlName,
			ResourceNameKey: e.name,
			Unit:            e.unit,
			QuantitySeconds: e.qty,
			ActiveSeconds:   rec.ActiveSeconds,
			DimensionsJSON:  dimsJSON,
			ExportedAtMS:    rec.ExportedAt.UTC().UnixMilli(),
		})
	}
	return out
}

type usageEntry struct {
	name string
	unit string
	qty  int64
}

func parquetCodecFor(compression string) compress.Codec {
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "none":
		return &parquet.Uncompressed
	case "gzip":
		return &parquet.Gzip
	case "snappy":
		return &parquet.Snappy
	default:
		// zstd is the default columnar codec for compact data-lake files.
		return &parquet.Zstd
	}
}

const defaultParquetRowGroupSize = 2048

// ParquetStreamWriter writes ExportRecords incrementally to an io.Writer in bounded RowGroups
// so large exports (millions of records) run in O(1) memory without buffering all records.
type ParquetStreamWriter struct {
	w       *parquet.GenericWriter[ParquetRow]
	buf     []ParquetRow
	written bool
}

// NewParquetStreamWriter creates a streaming Parquet writer using the given compression codec.
func NewParquetStreamWriter(w io.Writer, compression string) *ParquetStreamWriter {
	return &ParquetStreamWriter{
		w:   parquet.NewGenericWriter[ParquetRow](w, parquet.Compression(parquetCodecFor(compression))),
		buf: make([]ParquetRow, 0, defaultParquetRowGroupSize),
	}
}

// WriteRecord flattens rec into Parquet rows and flushes a RowGroup once the buffer is full.
func (p *ParquetStreamWriter) WriteRecord(rec ExportRecord) error {
	rows := BuildParquetRows(rec)
	if len(rows) == 0 {
		return nil
	}
	p.buf = append(p.buf, rows...)
	if len(p.buf) >= defaultParquetRowGroupSize {
		return p.flushGroup()
	}
	return nil
}

func (p *ParquetStreamWriter) flushGroup() error {
	if len(p.buf) == 0 {
		return nil
	}
	if _, err := p.w.Write(p.buf); err != nil {
		return fmt.Errorf("write parquet row group: %w", err)
	}
	if err := p.w.Flush(); err != nil {
		return fmt.Errorf("flush parquet row group: %w", err)
	}
	p.written = true
	p.buf = p.buf[:0]
	return nil
}

// Close flushes any remaining buffered rows and finalizes the Parquet footer.
func (p *ParquetStreamWriter) Close() error {
	if err := p.flushGroup(); err != nil {
		_ = p.w.Close()
		return err
	}
	if !p.written {
		// Still write a valid empty Parquet file with schema footer so readers succeed cleanly.
		return p.w.Close()
	}
	return p.w.Close()
}

// EncodeParquet serializes ExportRecords into a Parquet file buffer using the chosen compression codec.
func EncodeParquet(recs []ExportRecord, compression string) ([]byte, error) {
	rows := make([]ParquetRow, 0, len(recs)*2)
	for _, rec := range recs {
		rows = append(rows, BuildParquetRows(rec)...)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[ParquetRow](&buf, parquet.Compression(parquetCodecFor(compression)))
	if _, err := w.Write(rows); err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("write parquet rows: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("close parquet writer: %w", err)
	}
	return buf.Bytes(), nil
}

// EncodeCSV serializes ExportRecords as RFC 4180 CSV with one flattened usage row per resource.
func EncodeCSV(recs []ExportRecord) ([]byte, error) {
	rows := make([]ParquetRow, 0, len(recs)*2)
	for _, rec := range recs {
		rows = append(rows, BuildParquetRows(rec)...)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	header := []string{
		"record_type", "record_uid", "cluster_name", "meter_ref", "namespace", "record_name",
		"window_start", "window_end", "resource_kind", "resource_name", "workload_kind", "workload_name",
		"resource_name_key", "unit", "quantity_seconds", "active_seconds", "dimensions_json", "exported_at",
	}
	if err := w.Write(header); err != nil {
		return nil, fmt.Errorf("write csv header: %w", err)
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
			return nil, fmt.Errorf("write csv row: %w", err)
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, fmt.Errorf("flush csv: %w", err)
	}
	return buf.Bytes(), nil
}
