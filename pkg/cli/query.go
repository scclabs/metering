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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	outputTable = "table"
	outputJSON  = "json"
	outputCSV   = "csv"
	emptyCell   = "-"
)

const queryUsage = `Aggregate metering records into Core·h, GiB·h and Unit·h.

Usage:
  kubectl-metering query [flags]      (alias: summary)

Query flags:
      --group-by KEYS     Grouping keys, comma-separated or repeated:
                          namespace, workload, kind, dimension:<key> (default namespace,workload)
  -o, --output FORMAT     table, json or csv (default table)

Columns (identical names in table, csv and json):
  <group keys>, records, [activeHours], cpuCoreHours, memoryGiBHours, ephemeralGiBHours,
  pvcStorageGiBHours, snapshotGiBHours, totalStorageGiBHours, extendedUnitsHours
  records               number of underlying ResourceUsage windows (summaries count recordCount)
  activeHours           summed active hours; only emitted with --group-by kind, since active
                        time of different kinds (Pods, PVCs, ...) cannot be added together
  totalStorageGiBHours  pvcStorageGiBHours + snapshotGiBHours (ephemeral is reported separately)

` + selectionUsage

// stringList is a flag.Value collecting repeated (and comma-separated) values.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func runQuery(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var (
		sf      SelectionFlags
		groupBy stringList
		output  = outputTable
	)
	fs := newFlagSet("query")
	g.register(fs)
	sf.register(fs)
	fs.Var(&groupBy, "group-by", "grouping keys")
	fs.StringVar(&output, "output", outputTable, "output format")
	fs.StringVar(&output, "o", outputTable, "shorthand for --output")
	if err := parseSubcommand(fs, args); err != nil {
		return helpOrErr(err, opts.Out, queryUsage)
	}

	output = strings.ToLower(strings.TrimSpace(output))
	if output != outputTable && output != outputJSON && output != outputCSV {
		return fmt.Errorf("unsupported --output %q: must be table, json or csv", output)
	}
	specs, err := ParseGroupBy(groupBy)
	if err != nil {
		return err
	}

	agg := NewAggregator(specs)
	err = forEachRecord(ctx, opts, g, sf, func(rec exporter.ExportRecord) error {
		agg.Add(rec)
		return nil
	})
	if err != nil {
		return err
	}
	return renderQuery(opts.Out, output, specs, agg.Rows())
}

func renderQuery(w io.Writer, format string, groupBy []GroupBySpec, rows []AggregateRow) error {
	switch format {
	case outputJSON:
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	case outputCSV:
		cw := newSafeCSVWriter(w)
		if err := cw.Write(queryHeader(groupBy)); err != nil {
			return err
		}
		for i := range rows {
			if err := cw.Write(queryCells(groupBy, rows[i], -1, ";", "")); err != nil {
				return err
			}
		}
		return cw.Flush()
	default:
		if len(rows) == 0 {
			_, err := fmt.Fprintln(w, "No metering records found.")
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, strings.Join(queryHeader(groupBy), "\t")); err != nil {
			return err
		}
		for i := range rows {
			if _, err := fmt.Fprintln(tw, strings.Join(queryCells(groupBy, rows[i], 2, ",", emptyCell), "\t")); err != nil {
				return err
			}
		}
		return tw.Flush()
	}
}

func hasKindGroup(groupBy []GroupBySpec) bool {
	return slices.ContainsFunc(groupBy, func(g GroupBySpec) bool { return g.Field == GroupKind })
}

func queryHeader(groupBy []GroupBySpec) []string {
	cols := make([]string, 0, len(groupBy)+2+len(usageColumns))
	for _, g := range groupBy {
		cols = append(cols, g.Column())
	}
	cols = append(cols, "records")
	if hasKindGroup(groupBy) {
		cols = append(cols, "activeHours")
	}
	return append(cols, usageColumns...)
}

// queryCells renders one row; empty cells are replaced with blank (e.g. "-" for tables).
func queryCells(groupBy []GroupBySpec, row AggregateRow, prec int, extSep, blank string) []string {
	cells := make([]string, 0, len(groupBy)+2+len(usageColumns))
	for _, g := range groupBy {
		cells = append(cells, row.Group[g.Column()])
	}
	cells = append(cells, strconv.FormatInt(row.Records, 10))
	if hasKindGroup(groupBy) {
		active := ""
		if row.ActiveHours != nil {
			active = formatFloat(*row.ActiveHours, prec)
		}
		cells = append(cells, active)
	}
	cells = append(cells, row.cells(prec, extSep)...)
	for i := range cells {
		if cells[i] == "" {
			cells[i] = blank
		}
	}
	return cells
}
