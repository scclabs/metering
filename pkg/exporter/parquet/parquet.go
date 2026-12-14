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
	flat := exporter.BuildFlattenedRows(rec)
	if len(flat) == 0 {
		return nil
	}
	out := make([]Row, len(flat))
	for i := range flat {
		out[i] = Row(flat[i])
	}
	return out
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

const defaultRowGroupSize = 2048

// StreamWriter writes ExportRecords incrementally to an io.Writer in bounded RowGroups
// so large exports (millions of records) run in O(1) memory without buffering all records.
type StreamWriter struct {
	w       *parquetgo.GenericWriter[Row]
	buf     []Row
	written bool
}

// NewStreamWriter creates a streaming Parquet writer using the given compression codec.
func NewStreamWriter(w io.Writer, compression string) *StreamWriter {
	return &StreamWriter{
		w:   parquetgo.NewGenericWriter[Row](w, parquetgo.Compression(codecFor(compression))),
		buf: make([]Row, 0, defaultRowGroupSize),
	}
}

// WriteRecord flattens rec into Parquet rows and flushes a RowGroup once the buffer is full.
func (p *StreamWriter) WriteRecord(rec exporter.ExportRecord) error {
	rows := BuildRows(rec)
	if len(rows) == 0 {
		return nil
	}
	p.buf = append(p.buf, rows...)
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
	p.written = true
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

// Encode serializes ExportRecords into a Parquet file buffer using the chosen compression codec.
func Encode(recs []exporter.ExportRecord, compression string) ([]byte, error) {
	rows := make([]Row, 0, len(recs)*2)
	for _, rec := range recs {
		rows = append(rows, BuildRows(rec)...)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	w := parquetgo.NewGenericWriter[Row](&buf, parquetgo.Compression(codecFor(compression)))
	if _, err := w.Write(rows); err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("write parquet rows: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("close parquet writer: %w", err)
	}
	return buf.Bytes(), nil
}
