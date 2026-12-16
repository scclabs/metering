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
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	testNSAlpha   = "team-alpha"
	testNSBeta    = "team-beta"
	testMeter     = "cluster-meter"
	testCluster   = "prod-west"
	testKindPod   = "Pod"
	testKindPVC   = "PersistentVolumeClaim"
	testDeploy    = "Deployment"
	testGPU       = "nvidia.com/gpu"
	gibSec        = int64(1 << 30)
	gibHourSecs   = gibSec * 3600
	testCmdQuery  = "query"
	testCmdExport = "export"
	flagFrom      = "--from"
	flagFormat    = "--format"
	flagGroupBy   = "--group-by"
	testResData   = "data"
	testBadYAML   = "yaml"
)

func TestPaginationStreamsAllPagesWithServerSideSelector(t *testing.T) {
	srv := &fakeAPIServer{}
	for i := range 1100 {
		srv.usages = append(srv.usages, usageFixture{
			ns: testNSAlpha, name: fmt.Sprintf("pod-%04d", i), meter: testMeter, kind: testKindPod,
			wlKind: testDeploy, wlName: "web", cluster: testCluster, closed: true, active: 3600,
			usage: meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3_600_000},
		}.build())
	}
	// Filtered out server-side: other meter, open window, PVC kind, other namespace.
	srv.usages = append(srv.usages,
		usageFixture{ns: testNSAlpha, name: "other-meter", meter: "other", kind: testKindPod,
			cluster: testCluster, closed: true}.build(),
		usageFixture{ns: testNSAlpha, name: "open", meter: testMeter, kind: testKindPod,
			cluster: testCluster}.build(),
		usageFixture{ns: testNSAlpha, name: "pvc", meter: testMeter, kind: testKindPVC,
			cluster: testCluster, closed: true}.build(),
		usageFixture{ns: testNSBeta, name: "beta", meter: testMeter, kind: testKindPod,
			cluster: testCluster, closed: true}.build(),
	)
	opts := newTestServer(t, srv)

	out, err := runCLI(t, opts, testCmdQuery, "--meter", testMeter, "--kind=pod", "--closed-only",
		"--cluster", testCluster, "-o", "json")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if len(rows) != 1 || rows[0]["records"] != float64(1100) || rows[0]["cpuCoreHours"] != float64(1100) {
		t.Fatalf("rows = %v", rows)
	}

	reqs := srv.requestLog()
	if len(reqs) != 3 {
		t.Fatalf("expected 3 paginated requests, got %d", len(reqs))
	}
	wantSelector := "metering.scclabs.dev/cluster=prod-west,metering.scclabs.dev/meter=cluster-meter," +
		"metering.scclabs.dev/resource-kind=Pod,metering.scclabs.dev/window-closed=true"
	for i, u := range reqs {
		q := u.Query()
		if u.Path != apiPrefix+"namespaces/"+testNSAlpha+"/resourceusages" {
			t.Errorf("request %d path = %s", i, u.Path)
		}
		if q.Get("limit") != "500" || q.Get("labelSelector") != wantSelector {
			t.Errorf("request %d query = %v", i, q)
		}
		if wantCont := []string{"", "500", "1000"}[i]; q.Get("continue") != wantCont {
			t.Errorf("request %d continue = %q, want %q", i, q.Get("continue"), wantCont)
		}
	}
}

func TestNamespaceScopingAndClientSideFallback(t *testing.T) {
	longMeter := strings.Repeat("m", 70)
	srv := &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{
		usageFixture{ns: testNSAlpha, name: "a", meter: longMeter, kind: testKindPod, wlKind: testDeploy,
			wlName: "web"}.build(),
		usageFixture{ns: testNSBeta, name: "b", meter: longMeter, kind: testKindPod, wlKind: testDeploy,
			wlName: "api"}.build(),
		usageFixture{ns: testNSBeta, name: "c", meter: testMeter, kind: testKindPod, wlKind: testDeploy,
			wlName: "api"}.build(),
	}}
	opts := newTestServer(t, srv)

	out, err := runCLI(t, opts, testCmdExport, "-A", "--meter", longMeter, "--workload", "deployment/api")
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if lines := strings.Split(strings.TrimSpace(out), "\n"); len(lines) != 1 || !strings.Contains(lines[0], `"name":"b"`) {
		t.Fatalf("unexpected export output:\n%s", out)
	}
	req := srv.requestLog()[0]
	if req.Path != apiPrefix+"resourceusages" || req.Query().Get("labelSelector") != "" {
		t.Fatalf("-A request = %s?%s (long meter must not be pushed down)", req.Path, req.RawQuery)
	}

	if _, err := runCLI(t, opts, testCmdQuery, "--namespace="+testNSBeta, "--source", "summary"); err != nil {
		t.Fatalf("summary query: %v", err)
	}
	req = srv.requestLog()[1]
	if req.Path != apiPrefix+"namespaces/"+testNSBeta+"/resourceusagesummaries" {
		t.Fatalf("summary path = %s", req.Path)
	}
}

func storageFixture() usageFixture {
	return usageFixture{
		ns: testNSAlpha, name: "dataset", meter: testMeter, kind: testKindPVC, resName: testResData,
		wlKind: "StatefulSet", wlName: "db", closed: true, active: 7200,
		usage: meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds:         7_200_000,
			MemoryByteSeconds:           2 * gibHourSecs,
			EphemeralStorageByteSeconds: gibHourSecs,
			StorageByteSeconds:          10 * gibHourSecs,
			SnapshotStorageByteSeconds:  5 * gibHourSecs,
			ExtendedSeconds:             map[string]int64{testGPU: 5400},
		},
	}
}

func readCSV(t *testing.T, out string) []map[string]string {
	t.Helper()
	records, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v\n%s", err, out)
	}
	rows := make([]map[string]string, 0, len(records)-1)
	for _, rec := range records[1:] {
		row := map[string]string{}
		for i, col := range records[0] {
			row[col] = rec[i]
		}
		rows = append(rows, row)
	}
	return rows
}

func TestQueryAndExportCSVShareColumnsAndStorageMath(t *testing.T) {
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{storageFixture().build()}})

	queryOut, err := runCLI(t, opts, testCmdQuery, "-o", "csv")
	if err != nil {
		t.Fatalf("query csv: %v", err)
	}
	exportOut, err := runCLI(t, opts, testCmdExport, flagFormat, "csv-wide")
	if err != nil {
		t.Fatalf("export csv-wide: %v", err)
	}
	q, e := readCSV(t, queryOut), readCSV(t, exportOut)
	if len(q) != 1 || len(e) != 1 {
		t.Fatalf("rows: query=%d export=%d", len(q), len(e))
	}
	want := map[string]string{
		"cpuCoreHours": "2", "memoryGiBHours": "2", "ephemeralGiBHours": "1", "pvcStorageGiBHours": "10",
		"snapshotGiBHours": "5", "totalStorageGiBHours": "15", "extendedUnitsHours": testGPU + "=1.5",
	}
	for col, val := range want {
		if q[0][col] != val || e[0][col] != val {
			t.Errorf("%s: query=%q export=%q want %q", col, q[0][col], e[0][col], val)
		}
	}
	if _, ok := q[0]["activeHours"]; ok {
		t.Errorf("activeHours must only appear when grouping by kind")
	}
	if e[0]["records"] != "1" || e[0]["resourceName"] != testResData || e[0]["dimensions"] != "{}" {
		t.Errorf("export row = %v", e[0])
	}

	// Canonical --format csv emits flattened lossless long rows matching S3/File sinks.
	flatOut, err := runCLI(t, opts, testCmdExport, flagFormat, "csv")
	if err != nil {
		t.Fatalf("export csv (canonical flattened): %v", err)
	}
	flat := readCSV(t, flatOut)
	if len(flat) != 6 {
		t.Fatalf("expected 6 flattened lossless rows, got %d:\n%s", len(flat), flatOut)
	}
	if flat[0]["resource_name_key"] != "cpu" || flat[0]["quantity_seconds"] != "7200000" ||
		flat[0]["unit"] != "millicore-seconds" || flat[0]["resource_name"] != testResData {
		t.Errorf("unexpected flattened csv first row: %v", flat[0])
	}

	tableOut, err := runCLI(t, opts, testCmdQuery, flagGroupBy, "kind")
	if err != nil {
		t.Fatalf("query table: %v", err)
	}
	header := strings.Fields(strings.SplitN(tableOut, "\n", 2)[0])
	wantHeader := append([]string{"kind", "records", "activeHours"}, usageColumns...)
	if !slices.Equal(header, wantHeader) {
		t.Fatalf("table header = %v, want %v", header, wantHeader)
	}
	if !strings.Contains(tableOut, "2.00") {
		t.Fatalf("table missing activeHours 2.00:\n%s", tableOut)
	}
}

func TestQueryJSONGroupingWithActiveHoursByKind(t *testing.T) {
	pod := storageFixture()
	pod.name, pod.kind, pod.active = "pod", testKindPod, 3600
	pod.dims = map[string]string{"team": "ml"}
	pvc := storageFixture()
	pvc.dims = map[string]string{"team": "ml"}
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{pod.build(), pvc.build()}})

	out, err := runCLI(t, opts, testCmdQuery, flagGroupBy, "dimension:team", flagGroupBy, "kind,namespace",
		"-o", "json")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var rows []AggregateRow
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	for _, row := range rows {
		if row.Group["dimension:team"] != "ml" || row.Group["namespace"] != testNSAlpha || row.ActiveHours == nil {
			t.Fatalf("row = %+v", row)
		}
	}
	if rows[0].Group["kind"] != testKindPVC || *rows[0].ActiveHours != 2 || *rows[1].ActiveHours != 1 {
		t.Fatalf("rows sorted/active wrong: %+v / %+v", rows[0], rows[1])
	}

	out, err = runCLI(t, opts, testCmdQuery, flagGroupBy, "namespace", "-o", "json")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if strings.Contains(out, "activeHours") || !strings.Contains(out, `"records": 2`) {
		t.Fatalf("heterogeneous kinds must not sum activeHours:\n%s", out)
	}
}

func TestCSVFormulaInjectionEscaped(t *testing.T) {
	for in, want := range map[string]string{
		"=HYPERLINK()": "'=HYPERLINK()", "+1": "'+1", "-1": "'-1", "@SUM": "'@SUM",
		"\tx": "'\tx", "\rx": "'\rx", "safe": "safe", "": "", "a=b": "a=b",
	} {
		if got := EscapeCSVCell(in); got != want {
			t.Errorf("EscapeCSVCell(%q) = %q, want %q", in, got, want)
		}
	}

	evil := storageFixture()
	evil.wlName = "=cmd|' /C calc'!A0"
	evil.dims = map[string]string{"x": "y"}
	evil.wlKind = "@evil"
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{evil.build()}})

	exportOut, err := runCLI(t, opts, testCmdExport, flagFormat, "csv-wide")
	if err != nil {
		t.Fatalf("export csv-wide: %v", err)
	}
	row := readCSV(t, exportOut)[0]
	if row["workloadName"] != "'"+evil.wlName || row["workloadKind"] != "'@evil" {
		t.Fatalf("export csv-wide not escaped: %v", row)
	}
	flatOut, err := runCLI(t, opts, testCmdExport, flagFormat, "csv")
	if err != nil {
		t.Fatalf("export csv: %v", err)
	}
	flatRow := readCSV(t, flatOut)[0]
	if flatRow["workload_name"] != "'"+evil.wlName || flatRow["workload_kind"] != "'@evil" {
		t.Fatalf("export csv not escaped: %v", flatRow)
	}
	queryOut, err := runCLI(t, opts, testCmdQuery, "-o", "csv")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if got := readCSV(t, queryOut)[0]["workload"]; got != "'@evil/"+evil.wlName {
		t.Fatalf("query csv workload = %q", got)
	}
}

func TestExportFormats(t *testing.T) {
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{
		storageFixture().build(),
		func() meteringv1alpha1.ResourceUsage {
			u := storageFixture()
			u.name = "second"
			return u.build()
		}(),
	}})

	out, err := runCLI(t, opts, testCmdExport, flagFormat, "json")
	if err != nil {
		t.Fatalf("json: %v", err)
	}
	var arr []exporter.ExportRecord
	if err := json.Unmarshal([]byte(out), &arr); err != nil || len(arr) != 2 || arr[1].Name != "second" {
		t.Fatalf("json array = %v (%v)\n%s", arr, err, out)
	}

	for format, check := range map[string]func(map[string]any) bool{
		"jsonl":       func(m map[string]any) bool { return m["recordType"] == exporter.RecordTypeUsage },
		"cloudevents": func(m map[string]any) bool { return m["specversion"] == "1.0" },
		"focus":       func(m map[string]any) bool { return m["ConsumedUnit"] != nil },
	} {
		out, err := runCLI(t, opts, testCmdExport, "--format="+format)
		if err != nil {
			t.Fatalf("%s: %v", format, err)
		}
		lines := 0
		sc := bufio.NewScanner(strings.NewReader(out))
		for sc.Scan() {
			var m map[string]any
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil || !check(m) {
				t.Fatalf("%s line %q invalid (%v)", format, sc.Text(), err)
			}
			lines++
		}
		if lines < 2 {
			t.Fatalf("%s produced %d lines", format, lines)
		}
	}

	empty := newTestServer(t, &fakeAPIServer{})
	if out, err := runCLI(t, empty, testCmdExport, flagFormat, "json"); err != nil || out != "[]\n" {
		t.Fatalf("empty json = %q, %v", out, err)
	}
	if out, err := runCLI(t, empty, testCmdQuery, "-o", "json"); err != nil || strings.TrimSpace(out) != "[]" {
		t.Fatalf("empty query json = %q, %v", out, err)
	}
	if out, err := runCLI(t, empty, testCmdQuery); err != nil || !strings.Contains(out, "No metering records found.") {
		t.Fatalf("empty table = %q, %v", out, err)
	}
}

func TestSummarySourceRecordsAndTimeWindow(t *testing.T) {
	now := fixedTestNow()
	mk := func(name string, start time.Time, count int32) meteringv1alpha1.ResourceUsageSummary {
		return meteringv1alpha1.ResourceUsageSummary{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNSAlpha, Name: name},
			Spec: meteringv1alpha1.ResourceUsageSummarySpec{
				MeterRef:    testMeter,
				WindowStart: metav1.NewTime(start),
				WindowEnd:   metav1.NewTime(start.Add(24 * time.Hour)),
			},
			Status: meteringv1alpha1.ResourceUsageSummaryStatus{
				RecordCount: count,
				Usage:       meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3_600_000},
			},
		}
	}
	opts := newTestServer(t, &fakeAPIServer{summaries: []meteringv1alpha1.ResourceUsageSummary{
		mk("recent", now.Add(-24*time.Hour), 7),
		mk("old", now.Add(-10*24*time.Hour), 3),
	}})
	out, err := runCLI(t, opts, "summary", "--source", "summary", flagFrom, "2d", "--to", "now", "-o", "csv")
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	rows := readCSV(t, out)
	if len(rows) != 1 || rows[0]["records"] != "7" || rows[0]["cpuCoreHours"] != "1" {
		t.Fatalf("rows = %v", rows)
	}
}

func TestParseRelativeDurationBounds(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"36h": 36 * time.Hour, "7d": 7 * 24 * time.Hour, "2w": 14 * 24 * time.Hour,
		"1d12h30m": 36*time.Hour + 30*time.Minute, "3650d": MaxRelativeDuration, "90s": 90 * time.Second,
	} {
		got, err := ParseRelativeDuration(in)
		if err != nil || got != want {
			t.Errorf("ParseRelativeDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{
		"", "3651d", "521w4d", "99999999999999999999d", "9223372036854775807s", "3650d1s",
		"1.5h", "7x", "d", "-1d", "1e9d",
	} {
		if got, err := ParseRelativeDuration(in); err == nil {
			t.Errorf("ParseRelativeDuration(%q) = %v, want error", in, got)
		}
	}

	now := fixedTestNow()
	cases := map[string]time.Time{
		"7d":                   now.Add(-7 * 24 * time.Hour),
		"-36h":                 now.Add(-36 * time.Hour),
		"+1h":                  now.Add(time.Hour),
		"now":                  now,
		"2026-12-01T00:00:00Z": time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	}
	for in, want := range cases {
		got, err := ParseTimeOrDuration(in, now)
		if err != nil || !got.Equal(want) {
			t.Errorf("ParseTimeOrDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseTimeOrDuration("100000000d", now); err == nil {
		t.Errorf("huge --from must be rejected, not wrap negative")
	}
}

func TestSaturatingAggregation(t *testing.T) {
	cases := []struct{ a, b, want int64 }{
		{math.MaxInt64, 1, math.MaxInt64},
		{math.MaxInt64 - 5, 10, math.MaxInt64},
		{math.MinInt64, -1, math.MinInt64},
		{40, 2, 42},
		{math.MaxInt64, math.MinInt64, -1},
	}
	for _, c := range cases {
		if got := SatAdd(c.a, c.b); got != c.want {
			t.Errorf("SatAdd(%d, %d) = %d, want %d", c.a, c.b, got, c.want)
		}
	}

	big := exporter.ExportRecord{
		RecordType: exporter.RecordTypeUsage, Namespace: testNSAlpha,
		Usage: exporter.UsageQuantities{
			MemoryByteSeconds:  math.MaxInt64 - 1,
			StorageByteSeconds: math.MaxInt64 / 2, SnapshotStorageByteSeconds: math.MaxInt64/2 + 10,
			ExtendedSeconds: map[string]int64{testGPU: math.MaxInt64},
		},
	}
	agg := NewAggregator([]GroupBySpec{{Field: GroupNamespace}})
	for range 3 {
		agg.Add(big)
	}
	rows := agg.Rows()
	if len(rows) != 1 {
		t.Fatalf("rows = %d", len(rows))
	}
	u := rows[0].Usage
	if u.MemoryByteSeconds != math.MaxInt64 || u.StorageByteSeconds != math.MaxInt64 ||
		u.ExtendedSeconds[testGPU] != math.MaxInt64 || rows[0].Records != 3 {
		t.Fatalf("aggregate wrapped: %+v", rows[0])
	}
	if rows[0].MemoryGiBHours <= 0 || rows[0].TotalStorageGiBHours <= 0 {
		t.Fatalf("hours must stay positive: %+v", rows[0].UsageHours)
	}
}

func TestFlagParsingAndDispatch(t *testing.T) {
	opts := newTestServer(t, &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{storageFixture().build()}})

	for _, args := range [][]string{
		{"--context", "x", testCmdQuery, "-n", testNSAlpha, "--group-by=kind", "-o=csv"},
		{testCmdQuery, "--namespace", testNSAlpha, flagFrom, "7d", "--to=now", "--kubeconfig=/dev/null"},
		{testCmdExport, "-A", "--kind", "pvc", "--closed-only=true", flagFormat, "jsonl"},
		{"summary", "--all-namespaces", "--source=usage", "--workload", "db"},
	} {
		if out, err := runCLI(t, opts, args...); err != nil || out == "" {
			t.Errorf("args %v: out=%q err=%v", args, out, err)
		}
	}

	helps := map[string][]string{
		"Usage:\n  kubectl-metering query":  {testCmdQuery, "-h"},
		"Usage:\n  kubectl-metering export": {testCmdExport, "--help"},
		"--group-by KEYS":                   {"help", testCmdQuery},
		"Commands:":                         {},
		"query    Aggregate":                {"--help"},
	}
	for want, args := range helps {
		out, err := runCLI(t, opts, args...)
		if err != nil || !strings.Contains(out, want) {
			t.Errorf("help %v: err=%v, missing %q in:\n%s", args, err, want, out)
		}
	}
	if out, err := runCLI(t, opts, "version"); err != nil || !strings.HasPrefix(out, "kubectl-metering ") {
		t.Errorf("version = %q, %v", out, err)
	}

	for _, args := range [][]string{
		{"bogus"},
		{"help", "bogus"},
		{testCmdQuery, "-n", testNSAlpha, "-A"},
		{testCmdQuery, "-o", testBadYAML},
		{testCmdQuery, "--source", "pod"},
		{testCmdQuery, flagGroupBy, "unknown"},
		{testCmdQuery, flagGroupBy, "dimension:"},
		{testCmdQuery, flagGroupBy, "namespace,,kind"},
		{testCmdQuery, flagFrom, "1h", "--to", "24h"},
		{testCmdQuery, flagFrom, "5000d"},
		{testCmdQuery, "--unknown-flag"},
		{testCmdQuery, "stray-arg"},
		{testCmdExport, flagFormat, "avro"},
		{testCmdExport, flagFormat},
		{testCmdExport, "--compression", "lz4"},
		{"status", "-o", testBadYAML},
		{"explain", "pod/x", "-o", testBadYAML},
		{"audit", "-o", testBadYAML},
	} {
		if _, err := runCLI(t, opts, args...); err == nil {
			t.Errorf("args %v: expected error", args)
		}
	}
}

func TestGlobalFlagsBeforeSubcommandAndKindAliases(t *testing.T) {
	srv := &fakeAPIServer{usages: []meteringv1alpha1.ResourceUsage{
		usageFixture{ns: testNSAlpha, name: "gw-1", meter: testMeter, kind: "Gateway", resName: "edge"}.build(),
		usageFixture{ns: testNSAlpha, name: "rq-1", meter: testMeter, kind: "ResourceQuota", resName: "q"}.build(),
	}}
	baseOpts := newTestServer(t, srv)
	var gotKC, gotCtx string
	origLoad := baseOpts.LoadConfig
	baseOpts.LoadConfig = func(kc, ctxName string) (*rest.Config, string, error) {
		gotKC, gotCtx = kc, ctxName
		return origLoad(kc, ctxName)
	}

	out, err := runCLI(t, baseOpts, "--kubeconfig", "/tmp/kc.yaml", "--context", "prod-ctx",
		testCmdExport, "--kind", "gw", "--format", "jsonl")
	if err != nil {
		t.Fatalf("export with pre-subcommand globals and --kind gw: %v", err)
	}
	if gotKC != "/tmp/kc.yaml" || gotCtx != "prod-ctx" {
		t.Fatalf("pre-subcommand global flags were lost: kubeconfig=%q context=%q", gotKC, gotCtx)
	}
	if !strings.Contains(out, `"name":"gw-1"`) || strings.Contains(out, `"name":"rq-1"`) {
		t.Fatalf("unexpected --kind gw filter output:\n%s", out)
	}
	req := srv.requestLog()[0]
	if got := req.Query().Get("labelSelector"); !strings.Contains(got, "metering.scclabs.dev/resource-kind=Gateway") {
		t.Fatalf("expected Gateway server-side labelSelector, got %q", got)
	}

	out, err = runCLI(t, baseOpts, testCmdExport, "--kind", "rq", "--format", "jsonl")
	if err != nil {
		t.Fatalf("export --kind rq: %v", err)
	}
	if !strings.Contains(out, `"name":"rq-1"`) || strings.Contains(out, `"name":"gw-1"`) {
		t.Fatalf("unexpected --kind rq filter output:\n%s", out)
	}
}

func TestKubeconfigContextNamespaceResolution(t *testing.T) {
	kubeconfigYAML := `apiVersion: v1
kind: Config
clusters:
- name: dev
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: alpha-ctx
  context: {cluster: dev, user: dev-user, namespace: ` + testNSAlpha + `}
- name: beta-ctx
  context: {cluster: dev, user: dev-user, namespace: ` + testNSBeta + `}
- name: none-ctx
  context: {cluster: dev, user: dev-user}
current-context: alpha-ctx
users:
- name: dev-user
  user: {token: test-token}
`
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	cfg, ns, err := ResolveKubeClientConfig(path, "")
	if err != nil || ns != testNSAlpha || cfg.Host != "https://127.0.0.1:6443" {
		t.Fatalf("explicit = (%v, %q, %v)", cfg, ns, err)
	}
	if _, ns, err = ResolveKubeClientConfig(path, "beta-ctx"); err != nil || ns != testNSBeta {
		t.Fatalf("context override = (%q, %v)", ns, err)
	}
	if _, ns, err = ResolveKubeClientConfig(path, "none-ctx"); err != nil || ns != defaultKubeNamespace {
		t.Fatalf("default ns = (%q, %v)", ns, err)
	}
	t.Setenv("KUBECONFIG", path)
	if _, ns, err = ResolveKubeClientConfig("", ""); err != nil || ns != testNSAlpha {
		t.Fatalf("KUBECONFIG env = (%q, %v)", ns, err)
	}
}
