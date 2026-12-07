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
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	formatJSONL = "jsonl"
	formatCSV   = "csv"
	formatFOCUS = exporter.FormatFOCUS
)

type exportOptions struct {
	selection SelectionFlags
	format    string
}

func newExportCommand(rc *rootContext) *cobra.Command {
	opts := &exportOptions{
		format: formatJSONL,
	}

	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export resource metering records in JSONL, CSV, or FinOps FOCUS format",
		Long: "Export filtered ResourceUsage or ResourceUsageSummary records as newline-delimited " +
			"normalized JSONL, flat CSV, or billing-neutral FinOps FOCUS JSONL usage rows.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cmd.SilenceUsage = true
			return runExport(cmd, rc, opts)
		},
	}

	addSelectionFlags(cmd, &opts.selection)
	cmd.Flags().StringVar(
		&opts.format,
		"format",
		formatJSONL,
		"Export format: jsonl, csv, or focus",
	)
	return cmd
}

func runExport(cmd *cobra.Command, rc *rootContext, opts *exportOptions) error {
	exportFmt, err := normalizeExportFormat(opts.format)
	if err != nil {
		return err
	}

	records, err := loadFilteredRecords(cmd.Context(), rc, opts.selection)
	if err != nil {
		return err
	}

	return renderExportOutput(cmd.OutOrStdout(), exportFmt, records)
}

func normalizeExportFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", formatJSONL:
		return formatJSONL, nil
	case formatCSV:
		return formatCSV, nil
	case formatFOCUS:
		return formatFOCUS, nil
	default:
		return "", fmt.Errorf(
			"unsupported --format %q: must be %q, %q, or %q",
			raw,
			formatJSONL,
			formatCSV,
			formatFOCUS,
		)
	}
}

func renderExportOutput(w io.Writer, format string, records []UsageRecord) error {
	exportRecs := make([]exporter.ExportRecord, len(records))
	for i := range records {
		exportRecs[i] = records[i].Export
	}

	switch format {
	case formatJSONL:
		return writeExportJSONL(w, exporter.FormatJSON, exportRecs)
	case formatFOCUS:
		return writeExportJSONL(w, exporter.FormatFOCUS, exportRecs)
	case formatCSV:
		return renderExportCSV(w, exportRecs)
	default:
		return fmt.Errorf("unsupported export format %q", format)
	}
}

func writeExportJSONL(w io.Writer, exporterFormat string, recs []exporter.ExportRecord) error {
	payload, err := exporter.FormatJSONL(exporterFormat, recs)
	if err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	_, err = w.Write(payload)
	return err
}

func renderExportCSV(w io.Writer, recs []exporter.ExportRecord) error {
	cw := csv.NewWriter(w)
	headers := []string{
		"namespace",
		"name",
		"meter",
		"kind",
		"workloadKind",
		"workloadName",
		"windowStart",
		"windowEnd",
		"activeSeconds",
		"cpuCoreHours",
		"memGiBHours",
		"storageGiBHours",
		"snapshotGiBHours",
		"extendedUnitsHours",
		"dimensions",
	}
	if err := cw.Write(headers); err != nil {
		return err
	}

	for i := range recs {
		rec := recs[i]
		dimsJSON, err := marshalDimensionsJSON(rec.Dimensions)
		if err != nil {
			return err
		}
		storageBytes := rec.Usage.StorageByteSeconds + rec.Usage.EphemeralStorageByteSeconds
		row := []string{
			rec.Namespace,
			rec.Name,
			rec.MeterRef,
			rec.ResourceRef.Kind,
			rec.WorkloadRef.Kind,
			rec.WorkloadRef.Name,
			rec.WindowStart.UTC().Format(time.RFC3339),
			rec.WindowEnd.UTC().Format(time.RFC3339),
			strconv.FormatInt(rec.ActiveSeconds, 10),
			formatFloat(float64(rec.Usage.CPUMilliCoreSeconds) / milliCoreSecondsPerCoreHour),
			formatFloat(float64(rec.Usage.MemoryByteSeconds) / byteSecondsPerGiBHour),
			formatFloat(float64(storageBytes) / byteSecondsPerGiBHour),
			formatFloat(float64(rec.Usage.SnapshotStorageByteSeconds) / byteSecondsPerGiBHour),
			FormatExtendedUnitsHours(rec.Usage.ExtendedSeconds),
			dimsJSON,
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

func marshalDimensionsJSON(dims map[string]string) (string, error) {
	if len(dims) == 0 {
		return "{}", nil
	}
	raw, err := json.Marshal(dims)
	if err != nil {
		return "", fmt.Errorf("marshal dimensions JSON: %w", err)
	}
	return string(raw), nil
}
