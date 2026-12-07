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
	"text/tabwriter"

	"github.com/spf13/cobra"
)

const (
	outputTable = "table"
	outputJSON  = "json"
	outputCSV   = "csv"
	emptyCell   = "-"
)

type queryOptions struct {
	selection SelectionFlags
	groupBy   []string
	output    string
}

func newQueryCommand(rc *rootContext) *cobra.Command {
	opts := &queryOptions{
		output: outputTable,
	}

	cmd := &cobra.Command{
		Use:     "query",
		Aliases: []string{"summary"},
		Short:   "Query and aggregate Kubernetes resource metering records",
		Long: "List ResourceUsage or ResourceUsageSummary records, filter by policy, " +
			"workload, kind, or time window overlap, and aggregate into Core·h, GiB·h, and Unit·h.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cmd.SilenceUsage = true
			return runQuery(cmd, rc, opts)
		},
	}

	addSelectionFlags(cmd, &opts.selection)
	flags := cmd.Flags()
	flags.StringSliceVar(
		&opts.groupBy,
		"group-by",
		[]string{GroupNamespace, GroupWorkload},
		"Grouping keys (comma-separated or repeated: namespace, workload, kind, dimension:<key>)",
	)
	flags.StringVarP(&opts.output, "output", "o", outputTable, "Output format: table, json, or csv")
	return cmd
}

func runQuery(cmd *cobra.Command, rc *rootContext, opts *queryOptions) error {
	outputFmt, err := normalizeQueryOutput(opts.output)
	if err != nil {
		return err
	}
	groupBy, err := ParseGroupBy(opts.groupBy)
	if err != nil {
		return err
	}

	records, err := loadFilteredRecords(cmd.Context(), rc, opts.selection)
	if err != nil {
		return err
	}

	rows := Aggregate(records, groupBy)
	return renderQueryOutput(cmd.OutOrStdout(), outputFmt, groupBy, rows)
}

func normalizeQueryOutput(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", outputTable:
		return outputTable, nil
	case outputJSON:
		return outputJSON, nil
	case outputCSV:
		return outputCSV, nil
	default:
		return "", fmt.Errorf(
			"unsupported --output %q: must be %q, %q, or %q",
			raw,
			outputTable,
			outputJSON,
			outputCSV,
		)
	}
}

func renderQueryOutput(
	w io.Writer,
	format string,
	groupBy []GroupBySpec,
	rows []AggregateRow,
) error {
	switch format {
	case outputTable:
		return renderQueryTable(w, groupBy, rows)
	case outputJSON:
		return renderQueryJSON(w, rows)
	case outputCSV:
		return renderQueryCSV(w, groupBy, rows)
	default:
		return fmt.Errorf("unsupported output format %q", format)
	}
}

func renderQueryTable(w io.Writer, groupBy []GroupBySpec, rows []AggregateRow) error {
	if len(rows) == 0 {
		_, err := fmt.Fprintln(w, "No metering records found.")
		return err
	}

	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	headers := make([]string, 0, len(groupBy)+6)
	for _, g := range groupBy {
		headers = append(headers, g.Header())
	}
	headers = append(
		headers,
		"RECORDS",
		"ACTIVE (h)",
		"CPU (Core·h)",
		"MEMORY (GiB·h)",
		"STORAGE (GiB·h)",
		"EXTENDED (Unit·h)",
	)
	if _, err := fmt.Fprintln(tw, strings.Join(headers, "\t")); err != nil {
		return err
	}

	cols := make([]string, len(groupBy)+6)
	for i := range rows {
		row := rows[i]
		for j, g := range groupBy {
			val := g.RowValue(row)
			if val == "" {
				val = emptyCell
			}
			cols[j] = val
		}
		offset := len(groupBy)
		cols[offset] = strconv.FormatInt(row.Records, 10)
		cols[offset+1] = formatTableFloat(row.ActiveHours)
		cols[offset+2] = formatTableFloat(row.CPUCoreHours)
		cols[offset+3] = formatTableFloat(row.MemoryGiBHours)
		cols[offset+4] = formatTableFloat(row.StorageGiBHours)
		ext := FormatExtendedUnitsHours(row.ExtendedSeconds)
		if ext == "" {
			ext = emptyCell
		}
		cols[offset+5] = ext
		if _, err := fmt.Fprintln(tw, strings.Join(cols, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func formatTableFloat(val float64) string {
	return fmt.Sprintf("%.2f", val)
}

func renderQueryJSON(w io.Writer, rows []AggregateRow) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(rows)
}

func renderQueryCSV(w io.Writer, groupBy []GroupBySpec, rows []AggregateRow) error {
	cw := csv.NewWriter(w)
	headers := make([]string, 0, len(groupBy)+9)
	for _, g := range groupBy {
		headers = append(headers, g.CSVHeader())
	}
	headers = append(
		headers,
		"records",
		"activeHours",
		"cpuCoreHours",
		"memoryGiBHours",
		"storageGiBHours",
		"pvcStorageGiBHours",
		"ephemeralGiBHours",
		"snapshotGiBHours",
		"extendedUnitsHours",
	)
	if err := cw.Write(headers); err != nil {
		return err
	}

	line := make([]string, len(groupBy)+9)
	for i := range rows {
		row := rows[i]
		for j, g := range groupBy {
			line[j] = g.RowValue(row)
		}
		offset := len(groupBy)
		line[offset] = strconv.FormatInt(row.Records, 10)
		line[offset+1] = formatFloat(row.ActiveHours)
		line[offset+2] = formatFloat(row.CPUCoreHours)
		line[offset+3] = formatFloat(row.MemoryGiBHours)
		line[offset+4] = formatFloat(row.StorageGiBHours)
		line[offset+5] = formatFloat(row.PVCStorageGiBHours)
		line[offset+6] = formatFloat(row.EphemeralGiBHours)
		line[offset+7] = formatFloat(row.SnapshotGiBHours)
		line[offset+8] = FormatExtendedUnitsHours(row.ExtendedSeconds)
		if err := cw.Write(line); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}
