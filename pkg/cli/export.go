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
	"bufio"
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	formatJSONL   = "jsonl"
	formatCSV     = "csv"
	formatCSVWide = "csv-wide"
	formatParquet = "parquet"

	exportBufSize = 64 << 10
)

const exportUsage = `Stream metering records in a machine-readable format (API list order, one page at a time).

Usage:
  kubectl-metering export [flags]

Export flags:
      --format FORMAT       json        JSON array of ExportRecord objects
                            jsonl       one ExportRecord per line (default)
                            cloudevents one CloudEvents v1.0 envelope per line
                            focus       one vendor-neutral FOCUS-style usage row per line
                            parquet     Apache Parquet columnar file (flattened usage rows)
                            csv         canonical flattened lossless long CSV (18 snake_case columns,
                                        identical to S3/File sink CSV, RFC3339 timestamps, integer quantity_seconds)
                            csv-wide    one wide human-unit row per record matching "query -o csv" columns
                                        (totalStorageGiBHours = pvc + snapshot)
      --compression CODEC   Parquet codec: zstd (default), snappy, gzip, none

` + selectionUsage

func exportWideCSVHeader() []string {
	cols := []string{
		"recordType", "cluster", "namespace", "name", "meter", "kind", "resourceName",
		"workloadKind", "workloadName", "windowStart", "windowEnd", "activeSeconds", "records",
	}
	cols = append(cols, usageColumns...)
	return append(cols, "dimensions")
}

func validateCompressionCodec(codec string) error {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "", "zstd", "snappy", "gzip", "none":
		return nil
	default:
		return fmt.Errorf("unsupported --compression %q: must be zstd, snappy, gzip or none", codec)
	}
}

func runExport(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var sf SelectionFlags
	format := formatJSONL
	compression := "zstd"
	fs := newFlagSet("export")
	g.register(fs)
	sf.register(fs)
	fs.StringVar(&format, "format", formatJSONL, "export format")
	fs.StringVar(&compression, "compression", "zstd", "parquet compression codec (zstd, snappy, gzip, none)")
	if err := parseSubcommand(fs, args); err != nil {
		return helpOrErr(err, opts.Out, exportUsage)
	}
	if err := validateCompressionCodec(compression); err != nil {
		return err
	}

	bw := bufio.NewWriterSize(opts.Out, exportBufSize)
	rw, err := newRecordWriter(bw, format, compression)
	if err != nil {
		return err
	}
	// Do not flush buffered partial output when streaming fails (ROB-07).
	if err := forEachRecord(ctx, opts, g, sf, rw.write); err != nil {
		return err
	}
	if err := rw.close(); err != nil {
		return err
	}
	return bw.Flush()
}

// recordWriter serializes streamed records one at a time.
type recordWriter interface {
	write(rec exporter.ExportRecord) error
	close() error
}

func newRecordWriter(w io.Writer, format, compression string) (recordWriter, error) {
	switch norm := strings.ToLower(strings.TrimSpace(format)); norm {
	case formatJSONL:
		return &jsonlWriter{w: w, format: exporter.FormatJSON, buf: make([]byte, 0, 1024)}, nil
	case exporter.FormatCloudEvents, exporter.FormatFOCUS:
		return &jsonlWriter{w: w, format: norm, buf: make([]byte, 0, 1024)}, nil
	case exporter.FormatJSON:
		return &jsonArrayWriter{w: w, buf: make([]byte, 0, 1024)}, nil
	case formatParquet:
		return newParquetRecordWriter(w, compression)
	case formatCSV:
		return &csvFlattenedWriter{sw: exporter.NewCSVStreamWriter(w)}, nil
	case formatCSVWide:
		return &csvWideRecordWriter{cw: newSafeCSVWriter(w), row: make([]string, 0, 21)}, nil
	default:
		return nil, fmt.Errorf(
			"unsupported --format %q: must be json, jsonl, cloudevents, focus, parquet, csv or csv-wide", format)
	}
}

type jsonlWriter struct {
	w      io.Writer
	format string
	buf    []byte
}

func (j *jsonlWriter) write(rec exporter.ExportRecord) error {
	var err error
	j.buf, _, err = exporter.AppendJSONL(j.buf[:0], j.format, rec)
	if err != nil {
		return err
	}
	if len(j.buf) == 0 {
		return nil
	}
	_, err = j.w.Write(j.buf)
	return err
}

func (j *jsonlWriter) close() error { return nil }

type jsonArrayWriter struct {
	w     io.Writer
	count int
	buf   []byte
}

func (j *jsonArrayWriter) write(rec exporter.ExportRecord) error {
	j.buf = j.buf[:0]
	if j.count == 0 {
		j.buf = append(j.buf, "[\n"...)
	} else {
		j.buf = append(j.buf, ",\n"...)
	}
	j.count++
	j.buf = rec.AppendJSON(j.buf)
	_, err := j.w.Write(j.buf)
	return err
}

func (j *jsonArrayWriter) close() error {
	end := "\n]\n"
	if j.count == 0 {
		end = "[]\n"
	}
	_, err := io.WriteString(j.w, end)
	return err
}

type csvFlattenedWriter struct {
	sw *exporter.CSVStreamWriter
}

func (c *csvFlattenedWriter) write(rec exporter.ExportRecord) error {
	return c.sw.WriteRecord(rec)
}

func (c *csvFlattenedWriter) close() error {
	if err := c.sw.WriteHeader(); err != nil {
		return err
	}
	return c.sw.Flush()
}

type csvWideRecordWriter struct {
	cw          *safeCSVWriter
	headerWrote bool
	dimsBuf     []byte
	row         []string
}

func (c *csvWideRecordWriter) writeHeader() error {
	if c.headerWrote {
		return nil
	}
	if err := c.cw.Write(exportWideCSVHeader()); err != nil {
		return err
	}
	c.headerWrote = true
	return nil
}

func (c *csvWideRecordWriter) write(rec exporter.ExportRecord) error {
	if err := c.writeHeader(); err != nil {
		return err
	}
	dims := "{}"
	if len(rec.Dimensions) > 0 {
		c.dimsBuf = exporter.AppendStringMapJSON(c.dimsBuf[:0], rec.Dimensions)
		dims = string(c.dimsBuf)
	}
	c.row = append(c.row[:0],
		rec.RecordType,
		rec.ClusterName,
		rec.Namespace,
		rec.Name,
		rec.MeterRef,
		rec.ResourceRef.Kind,
		rec.ResourceRef.Name,
		rec.WorkloadRef.Kind,
		rec.WorkloadRef.Name,
		rec.WindowStart.UTC().Format(time.RFC3339),
		rec.WindowEnd.UTC().Format(time.RFC3339),
		strconv.FormatInt(rec.ActiveSeconds, 10),
		strconv.FormatInt(recordCount(rec), 10),
	)
	c.row = append(c.row, ToUsageHours(rec.Usage).cells(-1, ";")...)
	c.row = append(c.row, dims)
	return c.cw.Write(c.row)
}

func (c *csvWideRecordWriter) close() error {
	if err := c.writeHeader(); err != nil {
		return err
	}
	return c.cw.Flush()
}
