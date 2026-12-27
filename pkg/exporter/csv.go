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
	"time"
	"unicode"
	"unicode/utf8"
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

	unitByteSeconds = "byte-seconds"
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

// HasParquetEncoder reports whether a Parquet encoder plugin has been registered in this binary.
func HasParquetEncoder() bool {
	parquetEncMu.RLock()
	ok := parquetEnc != nil
	parquetEncMu.RUnlock()
	return ok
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

// UsageMetricEntry represents a single non-zero resource quantity inside an ExportRecord.
type UsageMetricEntry struct {
	Name string
	Unit string
	Qty  int64
}

// AppendUsageEntries appends all non-zero resource quantities of rec to dst in deterministic order.
func AppendUsageEntries(dst []UsageMetricEntry, rec ExportRecord) []UsageMetricEntry {
	if rec.Usage.CPUMilliCoreSeconds > 0 {
		dst = append(dst, UsageMetricEntry{
			Name: "cpu", Unit: "millicore-seconds", Qty: rec.Usage.CPUMilliCoreSeconds,
		})
	}
	if rec.Usage.MemoryByteSeconds > 0 {
		dst = append(dst, UsageMetricEntry{
			Name: "memory", Unit: unitByteSeconds, Qty: rec.Usage.MemoryByteSeconds,
		})
	}
	if rec.Usage.EphemeralStorageByteSeconds > 0 {
		dst = append(dst, UsageMetricEntry{
			Name: "ephemeral-storage", Unit: unitByteSeconds, Qty: rec.Usage.EphemeralStorageByteSeconds,
		})
	}
	if rec.Usage.StorageByteSeconds > 0 {
		dst = append(dst, UsageMetricEntry{
			Name: "storage", Unit: unitByteSeconds, Qty: rec.Usage.StorageByteSeconds,
		})
	}
	if rec.Usage.SnapshotStorageByteSeconds > 0 {
		dst = append(dst, UsageMetricEntry{
			Name: "snapshot-storage", Unit: unitByteSeconds, Qty: rec.Usage.SnapshotStorageByteSeconds,
		})
	}
	if len(rec.Usage.ExtendedSeconds) > 0 {
		var stack [8]string
		keys := stack[:0]
		for k, q := range rec.Usage.ExtendedSeconds {
			if q > 0 {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			dst = append(dst, UsageMetricEntry{Name: k, Unit: "unit-seconds", Qty: rec.Usage.ExtendedSeconds[k]})
		}
	}
	return dst
}

// BuildFlattenedRows flattens one ExportRecord into one FlattenedRow per non-zero resource quantity.
func BuildFlattenedRows(rec ExportRecord) []FlattenedRow {
	var stack [8]UsageMetricEntry
	entries := AppendUsageEntries(stack[:0], rec)
	if len(entries) == 0 {
		return nil
	}

	dimsJSON := "{}"
	if len(rec.Dimensions) > 0 {
		dimsJSON = string(AppendStringMapJSON(nil, rec.Dimensions))
	}

	out := make([]FlattenedRow, 0, len(entries))
	wsMS := rec.WindowStart.UTC().UnixMilli()
	weMS := rec.WindowEnd.UTC().UnixMilli()
	var expMS int64
	if !rec.ExportedAt.IsZero() {
		expMS = rec.ExportedAt.UTC().UnixMilli()
	}
	cluster := EffectiveClusterName(rec)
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
			ResourceNameKey: e.Name,
			Unit:            e.Unit,
			QuantitySeconds: e.Qty,
			ActiveSeconds:   rec.ActiveSeconds,
			DimensionsJSON:  dimsJSON,
			ExportedAtMS:    expMS,
		})
	}
	return out
}

// EscapeCSVCell defends against spreadsheet formula injection (CSV injection / SEC-01 / VULN-05)
// by prefixing a single quote to cells starting with '=', '+', '-', '@', TAB, CR, LF, or leading
// ASCII/Unicode whitespace (including \v, \f, NBSP) or UTF-8 BOM (\ufeff) followed by a formula trigger.
func EscapeCSVCell(s string) string {
	if s == "" {
		return s
	}
	b0 := s[0]
	if b0 < utf8.RuneSelf {
		switch {
		case b0 == '=' || b0 == '+' || b0 == '-' || b0 == '@' || b0 < 0x20:
			return "'" + s
		case b0 == ' ':
			// fall through to whitespace scan
		default:
			return s
		}
	}
	trimmed := strings.TrimLeftFunc(s, func(r rune) bool {
		return r == '\ufeff' || r < 0x20 || unicode.IsSpace(r)
	})
	if trimmed != "" {
		switch trimmed[0] {
		case '=', '+', '-', '@':
			return "'" + s
		}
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

// FlattenedCSVHeader lists the canonical 18-column lossless long CSV schema shared by S3/File sinks
// and `kubectl-metering export --format csv`.
var FlattenedCSVHeader = []string{
	"record_type", "record_uid", "cluster_name", "meter_ref", "namespace", "record_name",
	"window_start", "window_end", "resource_kind", "resource_name", "workload_kind", "workload_name",
	"resource_name_key", "unit", "quantity_seconds", "active_seconds", "dimensions_json", "exported_at",
}

// CSVStreamWriter streams ExportRecords row-by-row in the canonical flattened lossless RFC 4180 CSV
// schema (RFC3339 timestamps, integer quantity_seconds, formula-injection protection) in O(1) memory.
// Header writing is deferred until the first non-zero row is emitted unless WriteHeader is called explicitly.
type CSVStreamWriter struct {
	sw          *SafeCSVWriter
	headerWrote bool
	rowsWritten int
	entries     []UsageMetricEntry
	dimsScratch []byte
	row         [18]string
}

// NewCSVStreamWriter creates a streaming CSV writer over w.
func NewCSVStreamWriter(w io.Writer) *CSVStreamWriter {
	return &CSVStreamWriter{
		sw:      NewSafeCSVWriter(w),
		entries: make([]UsageMetricEntry, 0, 8),
	}
}

// WriteHeader explicitly writes the CSV header if it has not been written yet.
func (c *CSVStreamWriter) WriteHeader() error {
	if c.headerWrote {
		return nil
	}
	if err := c.sw.Write(FlattenedCSVHeader); err != nil {
		return err
	}
	c.headerWrote = true
	return nil
}

// WriteRecord flattens rec and writes one CSV row per non-zero resource quantity.
func (c *CSVStreamWriter) WriteRecord(rec ExportRecord) error {
	c.entries = AppendUsageEntries(c.entries[:0], rec)
	if len(c.entries) == 0 {
		return nil
	}
	if !c.headerWrote {
		if err := c.WriteHeader(); err != nil {
			return err
		}
	}
	dimsJSON := "{}"
	if len(rec.Dimensions) > 0 {
		c.dimsScratch = AppendStringMapJSON(c.dimsScratch[:0], rec.Dimensions)
		dimsJSON = string(c.dimsScratch)
	}
	ws := formatCSVTime(rec.WindowStart)
	we := formatCSVTime(rec.WindowEnd)
	exp := formatCSVTime(rec.ExportedAt)
	cluster := EffectiveClusterName(rec)
	activeStr := strconv.FormatInt(rec.ActiveSeconds, 10)

	c.row[0] = rec.RecordType
	c.row[1] = rec.UID
	c.row[2] = cluster
	c.row[3] = rec.MeterRef
	c.row[4] = rec.Namespace
	c.row[5] = rec.Name
	c.row[6] = ws
	c.row[7] = we
	c.row[8] = rec.ResourceRef.Kind
	c.row[9] = rec.ResourceRef.Name
	c.row[10] = rec.WorkloadRef.Kind
	c.row[11] = rec.WorkloadRef.Name
	c.row[15] = activeStr
	c.row[16] = dimsJSON
	c.row[17] = exp

	for _, e := range c.entries {
		c.row[12] = e.Name
		c.row[13] = e.Unit
		c.row[14] = strconv.FormatInt(e.Qty, 10)
		if err := c.sw.Write(c.row[:]); err != nil {
			return err
		}
		c.rowsWritten++
	}
	return nil
}

// RowsWritten returns the number of data rows emitted (excluding header).
func (c *CSVStreamWriter) RowsWritten() int { return c.rowsWritten }

// Flush flushes buffered CSV output.
func (c *CSVStreamWriter) Flush() error {
	if err := c.sw.Flush(); err != nil {
		return fmt.Errorf("flush csv: %w", err)
	}
	return nil
}

func formatCSVTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// EncodeCSV serializes ExportRecords as RFC 4180 CSV in the canonical flattened lossless schema
// with mandatory EscapeCSVCell protection on every field (SEC-01 / VULN-05).
func EncodeCSV(recs []ExportRecord) ([]byte, error) {
	var buf bytes.Buffer
	sw := NewCSVStreamWriter(&buf)
	for i := range recs {
		if err := sw.WriteRecord(recs[i]); err != nil {
			return nil, err
		}
	}
	if sw.RowsWritten() == 0 {
		return nil, nil
	}
	if err := sw.Flush(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
