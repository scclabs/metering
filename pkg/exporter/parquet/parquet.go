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

// Package parquet implements the optional Apache Parquet columnar export plugin.
// Keeping parquet-go in this subpackage ensures pkg/exporter remains 100% pure Go stdlib.
package parquet

import (
	"bytes"
	"fmt"
	"io"
	"strings"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"

	"github.com/scclabs/metering/pkg/exporter"
)

func init() {
	exporter.RegisterParquetEncoder(Encode)
}

// Row is the strongly typed, flattened pure-usage columnar schema (no pricing fields).
type Row struct {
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

// BuildRows converts one ExportRecord into columnar Parquet rows.
func BuildRows(rec exporter.ExportRecord) []Row {
	var stack [8]exporter.UsageMetricEntry
	rows, _, _ := appendRows(nil, rec, stack[:0], nil)
	return rows
}

func appendRows(
	dst []Row, rec exporter.ExportRecord, entries []exporter.UsageMetricEntry, dimsScratch []byte,
) ([]Row, []exporter.UsageMetricEntry, []byte) {
	entries = exporter.AppendUsageEntries(entries[:0], rec)
	if len(entries) == 0 {
		return dst, entries, dimsScratch
	}
	dimsJSON := "{}"
	if len(rec.Dimensions) > 0 {
		dimsScratch = exporter.AppendStringMapJSON(dimsScratch[:0], rec.Dimensions)
		dimsJSON = string(dimsScratch)
	}
	wsMS := rec.WindowStart.UTC().UnixMilli()
	weMS := rec.WindowEnd.UTC().UnixMilli()
	var expMS int64
	if !rec.ExportedAt.IsZero() {
		expMS = rec.ExportedAt.UTC().UnixMilli()
	}
	cluster := exporter.EffectiveClusterName(rec)
	for _, e := range entries {
		dst = append(dst, Row{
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
			ResourceNameKey: e.Name,
			Unit:            e.Unit,
			QuantitySeconds: e.Qty,
			ActiveSeconds:   rec.ActiveSeconds,
			DimensionsJSON:  dimsJSON,
			ExportedAtMS:    expMS,
		})
	}
	return dst, entries, dimsScratch
}

// ValidateCompression verifies that compression is a supported Parquet codec name.
func ValidateCompression(compression string) error {
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "", "zstd", "snappy", "gzip", "none":
		return nil
	default:
		return fmt.Errorf("unsupported parquet compression %q (expected zstd, snappy, gzip, or none)", compression)
	}
}

func codecFor(compression string) compress.Codec {
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "none":
		return &parquetgo.Uncompressed
	case "gzip":
		return &parquetgo.Gzip
	case "snappy":
		return &parquetgo.Snappy
	default:
		return &parquetgo.Zstd
	}
}

const defaultRowGroupSize = 16384

// StreamWriter writes ExportRecords incrementally to an io.Writer in bounded RowGroups
// so large exports (millions of records) run in O(1) memory without buffering all records.
type StreamWriter struct {
	w           *parquetgo.GenericWriter[Row]
	buf         []Row
	entries     []exporter.UsageMetricEntry
	dimsScratch []byte
	rowsWritten int
}

// NewStreamWriter creates a streaming Parquet writer using the given compression codec.
func NewStreamWriter(w io.Writer, compression string) *StreamWriter {
	return &StreamWriter{
		w:       parquetgo.NewGenericWriter[Row](w, parquetgo.Compression(codecFor(compression))),
		buf:     make([]Row, 0, defaultRowGroupSize),
		entries: make([]exporter.UsageMetricEntry, 0, 8),
	}
}

// RowsWritten returns the total number of flattened Parquet rows written so far.
func (p *StreamWriter) RowsWritten() int { return p.rowsWritten }

// WriteRecord flattens rec directly into the row group buffer and flushes when full.
func (p *StreamWriter) WriteRecord(rec exporter.ExportRecord) error {
	before := len(p.buf)
	p.buf, p.entries, p.dimsScratch = appendRows(p.buf, rec, p.entries, p.dimsScratch)
	added := len(p.buf) - before
	if added == 0 {
		return nil
	}
	p.rowsWritten += added
	if len(p.buf) >= defaultRowGroupSize {
		return p.flushGroup()
	}
	return nil
}

func (p *StreamWriter) flushGroup() error {
	if len(p.buf) == 0 {
		return nil
	}
	if _, err := p.w.Write(p.buf); err != nil {
		return fmt.Errorf("write parquet row group: %w", err)
	}
	if err := p.w.Flush(); err != nil {
		return fmt.Errorf("flush parquet row group: %w", err)
	}
	p.buf = p.buf[:0]
	return nil
}

// Close flushes any remaining buffered rows and finalizes the Parquet footer.
func (p *StreamWriter) Close() error {
	if err := p.flushGroup(); err != nil {
		_ = p.w.Close()
		return err
	}
	return p.w.Close()
}

// Encode serializes ExportRecords into a Parquet file buffer in bounded row groups.
func Encode(recs []exporter.ExportRecord, compression string) ([]byte, error) {
	if err := ValidateCompression(compression); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	sw := NewStreamWriter(&buf, compression)
	for i := range recs {
		if err := sw.WriteRecord(recs[i]); err != nil {
			return nil, err
		}
	}
	if sw.RowsWritten() == 0 {
		return nil, nil
	}
	if err := sw.Close(); err != nil {
		return nil, fmt.Errorf("close parquet writer: %w", err)
	}
	return buf.Bytes(), nil
}
