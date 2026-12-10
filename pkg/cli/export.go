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
	"encoding/json"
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
	formatParquet = "parquet"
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
                            csv         one flat row per record with the same usage columns as
                                        "query -o csv" (totalStorageGiBHours = pvc + snapshot)
      --compression CODEC   Parquet codec: zstd (default), snappy, gzip, none

CSV columns:
  recordType, cluster, namespace, name, meter, kind, resourceName, workloadKind, workloadName,
  windowStart, windowEnd, activeSeconds, records, cpuCoreHours, memoryGiBHours,
  ephemeralGiBHours, pvcStorageGiBHours, snapshotGiBHours, totalStorageGiBHours,
  extendedUnitsHours, dimensions

` + selectionUsage

func exportCSVHeader() []string {
	cols := []string{
		"recordType", "cluster", "namespace", "name", "meter", "kind", "resourceName",
		"workloadKind", "workloadName", "windowStart", "windowEnd", "activeSeconds", "records",
	}
	cols = append(cols, usageColumns...)
	return append(cols, "dimensions")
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

	bw := bufio.NewWriter(opts.Out)
	rw, err := newRecordWriter(bw, format, compression)
	if err != nil {
		return err
	}
	if err := forEachRecord(ctx, opts, g, sf, rw.write); err != nil {
		_ = bw.Flush()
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
		return &jsonlWriter{w: w, format: exporter.FormatJSON}, nil
	case exporter.FormatCloudEvents, exporter.FormatFOCUS:
		return &jsonlWriter{w: w, format: norm}, nil
	case exporter.FormatJSON:
		return &jsonArrayWriter{w: w}, nil
	case formatParquet:
		return &parquetRecordWriter{w: w, compression: compression}, nil
	case formatCSV:
		cw := newSafeCSVWriter(w)
		if err := cw.Write(exportCSVHeader()); err != nil {
			return nil, err
		}
		return &csvRecordWriter{cw: cw}, nil
	default:
		return nil, fmt.Errorf(
			"unsupported --format %q: must be json, jsonl, cloudevents, focus, parquet or csv", format)
	}
}

type parquetRecordWriter struct {
	w           io.Writer
	compression string
	recs        []exporter.ExportRecord
}

func (p *parquetRecordWriter) write(rec exporter.ExportRecord) error {
	p.recs = append(p.recs, rec)
	return nil
}

func (p *parquetRecordWriter) close() error {
	if len(p.recs) == 0 {
		return nil
	}
	raw, err := exporter.EncodeParquet(p.recs, p.compression)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil
	}
	_, err = p.w.Write(raw)
	return err
}

type jsonlWriter struct {
	w      io.Writer
	format string
}

func (j *jsonlWriter) write(rec exporter.ExportRecord) error {
	payload, err := exporter.FormatJSONL(j.format, []exporter.ExportRecord{rec})
	if err != nil {
		return err
	}
	_, err = j.w.Write(payload)
	return err
}

func (j *jsonlWriter) close() error { return nil }

type jsonArrayWriter struct {
	w     io.Writer
	count int
}

func (j *jsonArrayWriter) write(rec exporter.ExportRecord) error {
	payload, _, err := exporter.FormatRecord(exporter.FormatJSON, rec)
	if err != nil {
		return err
	}
	sep := ",\n"
	if j.count == 0 {
		sep = "[\n"
	}
	j.count++
	if _, err := io.WriteString(j.w, sep); err != nil {
		return err
	}
	_, err = j.w.Write(payload)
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

type csvRecordWriter struct {
	cw *safeCSVWriter
}

func (c *csvRecordWriter) write(rec exporter.ExportRecord) error {
	dims := "{}"
	if len(rec.Dimensions) > 0 {
		raw, err := json.Marshal(rec.Dimensions)
		if err != nil {
			return fmt.Errorf("marshal dimensions: %w", err)
		}
		dims = string(raw)
	}
	row := []string{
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
	}
	row = append(row, ToUsageHours(rec.Usage).cells(-1, ";")...)
	return c.cw.Write(append(row, dims))
}

func (c *csvRecordWriter) close() error { return c.cw.Flush() }
