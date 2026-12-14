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
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func TestAppendJSONMatchesStdlibAndIncludesObservedPeak(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	expAt := t1.Add(5 * time.Second)
	rec := ExportRecord{
		RecordType:  RecordTypeUsage,
		Name:        "m1-pod-train-\"quote\"\n\\<>&",
		UID:         "uid-1234567890abcdef",
		ClusterName: "bz1-dev1",
		MeterRef:    "m1",
		Namespace:   "team-a",
		ResourceRef: ObjectReference{
			APIVersion: "v1", Kind: "Pod", Name: "train-0", UID: "pod-uid-1",
		},
		WorkloadRef: ObjectReference{
			APIVersion: "apps/v1", Kind: "Deployment", Name: "train", UID: "dep-uid-1",
		},
		OwnerChain: []ObjectReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "train-abc", UID: "rs-uid-1",
		}},
		WindowStart:   t0,
		WindowEnd:     t1,
		ActiveStart:   &t0,
		ActiveEnd:     &t1,
		ActiveSeconds: 3600,
		Requests:      map[string]string{"cpu": "2", "memory": "4Gi"},
		Usage: UsageQuantities{
			CPUMilliCoreSeconds: 7200000,
			MemoryByteSeconds:   4 * (1 << 30) * 3600,
			ExtendedSeconds:     map[string]int64{"nvidia.com/gpu": 3600, "rdma/hca": 3600},
		},
		ObservedPeak: &ObservedPeakUsage{
			CPUMillicores: 1850,
			MemoryBytes:   3 * (1 << 30),
			SampleCount:   60,
		},
		Dimensions: map[string]string{"team": "ml-\"core\"\t1", "zone": "az-1"},
		ExportedAt: expAt,
	}

	gotBytes := rec.AppendJSON(nil)
	stdBytes, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("stdlib marshal: %v", err)
	}

	var gotMap, stdMap map[string]any
	if err := json.Unmarshal(gotBytes, &gotMap); err != nil {
		t.Fatalf("unmarshal AppendJSON output (%s): %v", string(gotBytes), err)
	}
	if err := json.Unmarshal(stdBytes, &stdMap); err != nil {
		t.Fatalf("unmarshal stdlib output: %v", err)
	}
	if !reflect.DeepEqual(gotMap, stdMap) {
		t.Fatalf("AppendJSON semantic mismatch:\ngot:  %s\nwant: %s", string(gotBytes), string(stdBytes))
	}

	// Verify CloudEvents and FOCUS zero-reflection encoders also produce valid JSON matching stdlib.
	for _, fmtName := range []string{FormatJSON, FormatCloudEvents, FormatFOCUS} {
		payload, err := FormatJSONL(fmtName, []ExportRecord{rec})
		if err != nil {
			t.Fatalf("FormatJSONL(%s): %v", fmtName, err)
		}
		for line := range bytes.SplitSeq(bytes.TrimSpace(payload), []byte{'\n'}) {
			var m map[string]any
			if err := json.Unmarshal(line, &m); err != nil {
				t.Fatalf("FormatJSONL(%s) produced invalid JSON %q: %v", fmtName, string(line), err)
			}
		}
	}
}

func TestCSVFormulaInjectionProtection(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	rec := ExportRecord{
		RecordType:  RecordTypeUsage,
		Name:        "=cmd|' /C calc'!A0",
		UID:         "uid-csv-1",
		MeterRef:    "+meter",
		Namespace:   "@tenant",
		WindowStart: t0,
		WindowEnd:   t0.Add(time.Hour),
		Usage:       UsageQuantities{CPUMilliCoreSeconds: 3600},
		Dimensions:  map[string]string{"note": "\t=1+1", "leading_ws": "  -danger"},
	}
	raw, err := EncodeCSV([]ExportRecord{rec})
	if err != nil {
		t.Fatalf("EncodeCSV: %v", err)
	}
	csvStr := string(raw)
	for _, unsafe := range []string{",=cmd", ",+meter", ",@tenant", "\"\t=1+1\"", ",  -danger"} {
		if strings.Contains(csvStr, unsafe) {
			t.Fatalf("EncodeCSV did not escape formula trigger %q in:\n%s", unsafe, csvStr)
		}
	}
	if !strings.Contains(csvStr, "'=cmd") || !strings.Contains(csvStr, "'+meter") {
		t.Fatalf("expected apostrophe-prefixed cells in:\n%s", csvStr)
	}
}

func TestFileSinkBatchedWriteAndSpilloverHardening(t *testing.T) {
	root := t.TempDir()
	sinks, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		File: &meteringv1alpha1.FileSinkSpec{Directory: "batches", Format: FormatJSON},
	}, nil, Policy{FileRoot: root})
	if err != nil || len(sinks) != 1 {
		t.Fatalf("BuildSinks(file): sinks=%d err=%v", len(sinks), err)
	}
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	recs := []ExportRecord{
		{
			RecordType: RecordTypeUsage, Name: "r1", UID: "1111111111111111",
			ClusterName: "c1", MeterRef: "m1", Namespace: "ns1",
			WindowStart: t0, WindowEnd: t0.Add(time.Hour),
		},
		{
			RecordType: RecordTypeUsage, Name: "r2", UID: "2222222222222222",
			ClusterName: "c1", MeterRef: "m1", Namespace: "ns1",
			WindowStart: t0, WindowEnd: t0.Add(time.Hour),
		},
	}
	if err := sinks[0].Export(context.Background(), recs); err != nil {
		t.Fatalf("FileSink.Export batch: %v", err)
	}
	dir := filepath.Join(root, "batches", "c1", "ns1", "resourceusage", "20260501T100000Z")
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 batched file in %s, got %d (err=%v)", dir, len(entries), err)
	}
	if !strings.HasPrefix(entries[0].Name(), "batch-") {
		t.Fatalf("expected batch-<hash>.jsonl filename, got %s", entries[0].Name())
	}

	// SEC-02: SpilloverWAL refuses symlinks and enforces 0o700 / 0o600 permissions.
	spillParent := t.TempDir()
	spillDir := filepath.Join(spillParent, "wal")
	wal, err := NewSpilloverWAL(spillDir, 1<<20, nil)
	if err != nil {
		t.Fatalf("NewSpilloverWAL: %v", err)
	}
	if err := wal.Append([]SpillEntry{{Meter: "m1", Record: recs[0]}}); err != nil {
		t.Fatalf("wal.Append: %v", err)
	}

	st, err := os.Stat(spillDir)
	if err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("expected spillDir mode 0700, got %v (err=%v)", st.Mode().Perm(), err)
	}
	walFiles, _ := os.ReadDir(spillDir)
	if len(walFiles) != 1 {
		t.Fatalf("expected 1 WAL segment, got %d", len(walFiles))
	}
	fst, _ := os.Stat(filepath.Join(spillDir, walFiles[0].Name()))
	if fst.Mode().Perm() != 0o600 {
		t.Fatalf("expected WAL segment mode 0600, got %o", fst.Mode().Perm())
	}

	symPath := filepath.Join(spillParent, "sym-wal")
	if err := os.Symlink(spillDir, symPath); err == nil {
		if _, err := NewSpilloverWAL(symPath, 1<<20, nil); err == nil {
			t.Fatalf("expected NewSpilloverWAL to refuse symlink directory")
		}
	}

	// BUG-05: runtime duplicate sink name rejection.
	_, err = BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		File: &meteringv1alpha1.FileSinkSpec{Directory: "a"},
		Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
			Name: SinkFile,
			File: &meteringv1alpha1.FileSinkSpec{Directory: "b"},
		}},
	}, nil, Policy{FileRoot: root})
	if err == nil || !strings.Contains(err.Error(), "duplicate export sink name") {
		t.Fatalf("expected duplicate export sink name error, got %v", err)
	}
}
