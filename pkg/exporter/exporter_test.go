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
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	testClusterName = "prod-cluster"
	testNamespace   = "team-a"
	testMeterRef    = "cluster-meter"
	testKindPod     = "Pod"
	testKindDeploy  = "Deployment"
	testAppsV1      = "apps/v1"
	testCoreV1      = "v1"
	testPodName     = "trainer-0"
	testDeployName  = "llm-trainer"
	testGPUKey      = "nvidia.com/gpu"
	testRDMAKey     = "rdma/hca"
)

func sampleUsageRecord() ExportRecord {
	wStart := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	wEnd := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	aStart := wStart
	aEnd := wEnd
	return ExportRecord{
		RecordType:  RecordTypeUsage,
		UID:         "uid-rusage-001",
		Name:        "cluster-meter-pod-trainer-0-abc123-202612071000",
		Namespace:   testNamespace,
		ClusterName: testClusterName,
		MeterRef:    testMeterRef,
		ResourceRef: ObjectReference{
			APIVersion: testCoreV1, Kind: testKindPod, Name: testPodName, UID: "uid-pod-001",
		},
		WorkloadRef: ObjectReference{
			APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: "uid-deploy-001",
		},
		OwnerChain: []ObjectReference{
			{APIVersion: testAppsV1, Kind: "ReplicaSet", Name: "llm-trainer-7f8d9", UID: "uid-rs-001"},
			{APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: "uid-deploy-001"},
		},
		WindowStart:   wStart,
		WindowEnd:     wEnd,
		ActiveStart:   &aStart,
		ActiveEnd:     &aEnd,
		ActiveSeconds: 3600,
		Requests:      map[string]string{"cpu": "1", "memory": "2Gi"},
		Usage: UsageQuantities{
			CPUMilliCoreSeconds:         3600000,
			MemoryByteSeconds:           2 * 1073741824 * 3600,
			EphemeralStorageByteSeconds: 1073741824 * 1800,
			StorageByteSeconds:          10 * 1073741824 * 3600,
			SnapshotStorageByteSeconds:  5 * 1073741824 * 3600,
			ExtendedSeconds: map[string]int64{
				testGPUKey:  7200,
				testRDMAKey: 3600,
				"zero/res":  0,
			},
		},
		Dimensions: map[string]string{"org": "ai-lab", "tier": "gpu"},
		ExportedAt: wEnd.Add(5 * time.Second),
	}
}

func assertNoPricingKeys(t *testing.T, rawJSON []byte) {
	t.Helper()
	var decoded any
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal payload for pure-metering check: %v", err)
	}
	forbidden := []string{"cost", "currency", "price", "pricing", "unitprice"}
	var walk func(v any)
	walk = func(v any) {
		switch typed := v.(type) {
		case map[string]any:
			for k, sub := range typed {
				lower := strings.ToLower(k)
				for _, bad := range forbidden {
					if strings.Contains(lower, bad) {
						t.Fatalf("forbidden billing/pricing key %q found in payload", k)
					}
				}
				walk(sub)
			}
		case []any:
			for _, item := range typed {
				walk(item)
			}
		}
	}
	walk(decoded)
}

func TestFormatRecordAndJSONLAllFormats(t *testing.T) {
	rec := sampleUsageRecord()

	rawJSON, ct, err := FormatRecord(FormatJSON, rec)
	if err != nil {
		t.Fatalf("FormatRecord(json): %v", err)
	}
	if ct != ContentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeJSON)
	}
	var gotRec ExportRecord
	if err := json.Unmarshal(rawJSON, &gotRec); err != nil {
		t.Fatalf("unmarshal json record: %v", err)
	}
	if gotRec.Name != rec.Name || gotRec.Usage.CPUMilliCoreSeconds != 3600000 {
		t.Fatalf("unexpected decoded ExportRecord: %+v", gotRec)
	}
	assertNoPricingKeys(t, rawJSON)

	if _, ctEmpty, err := FormatRecord("", rec); err != nil || ctEmpty != ContentTypeJSON {
		t.Fatalf("FormatRecord(\"\") = (%q, %v), want %q", ctEmpty, err, ContentTypeJSON)
	}
	if _, _, err := FormatRecord("csv", rec); err == nil {
		t.Fatal("expected error for FormatRecord(csv)")
	}
	for _, bad := range []string{"avro", FormatCSV, FormatParquet} {
		if _, err := FormatJSONL(bad, []ExportRecord{rec}); err == nil {
			t.Fatalf("expected FormatJSONL(%q) to return error", bad)
		}
	}

	summaryRec := rec
	summaryRec.RecordType = RecordTypeSummary
	summaryRec.ResourceRef = ObjectReference{}
	summaryRec.RecordCount = 12

	for _, tc := range []struct {
		name     string
		input    ExportRecord
		wantType string
	}{
		{name: "usage", input: rec, wantType: cloudEventTypeUsage},
		{name: "summary", input: summaryRec, wantType: cloudEventTypeSummary},
	} {
		t.Run("cloudevents-"+tc.name, func(t *testing.T) {
			rawCE, ceCT, ceErr := FormatRecord(FormatCloudEvents, tc.input)
			if ceErr != nil {
				t.Fatalf("FormatRecord(cloudevents): %v", ceErr)
			}
			if ceCT != ContentTypeCloudEvents {
				t.Errorf("Content-Type = %q, want %q", ceCT, ContentTypeCloudEvents)
			}
			var evt CloudEvent
			if err := json.Unmarshal(rawCE, &evt); err != nil {
				t.Fatalf("unmarshal cloudevent: %v", err)
			}
			if evt.SpecVersion != CloudEventSpecVersion || evt.Type != tc.wantType {
				t.Fatalf("unexpected cloudevent header: %+v", evt)
			}
			wantSource := "urn:k8s:cluster:" + testClusterName + "/" + testNamespace
			if evt.Source != wantSource || evt.DataContentType != ContentTypeJSON {
				t.Fatalf("unexpected source/datacontenttype: %+v", evt)
			}
			if evt.ID != tc.input.UID {
				t.Errorf("evt.ID = %q, want %q", evt.ID, tc.input.UID)
			}
		})
	}
}

func TestFormatFOCUSObjectiveUsageOnly(t *testing.T) {
	rec := sampleUsageRecord()
	raw, ct, err := FormatRecord(FormatFOCUS, rec)
	if err != nil {
		t.Fatalf("FormatRecord(focus): %v", err)
	}
	if ct != ContentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeJSON)
	}
	assertNoPricingKeys(t, raw)

	var rows []FOCUSRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("unmarshal focus rows: %v", err)
	}
	if len(rows) != 7 {
		t.Fatalf("len(rows) = %d, want 7: %+v", len(rows), rows)
	}
	byType := make(map[string]FOCUSRow, len(rows))
	for _, r := range rows {
		byType[r.ResourceType] = r
		if r.SubAccountId != testNamespace || r.SubAccountName != testNamespace {
			t.Errorf("unexpected subaccount on row %+v", r)
		}
		if r.XClusterName != testClusterName || r.XMeterRef != testMeterRef ||
			r.XWorkloadKind != testKindDeploy || r.XWorkloadName != testDeployName {
			t.Errorf("unexpected x_ metadata on row %+v", r)
		}
	}
	assertFloatEqual := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s ConsumedQuantity = %v, want %v", name, got, want)
		}
	}
	assertFloatEqual("cpu", byType["Pod/cpu"].ConsumedQuantity, 1.0)
	assertFloatEqual("memory", byType["Pod/memory"].ConsumedQuantity, 2.0)
	assertFloatEqual("ephemeral-storage", byType["Pod/ephemeral-storage"].ConsumedQuantity, 0.5)
	assertFloatEqual("storage", byType["Pod/storage"].ConsumedQuantity, 10.0)
	assertFloatEqual("snapshot-storage", byType["Pod/snapshot-storage"].ConsumedQuantity, 5.0)
	assertFloatEqual(testGPUKey, byType["Pod/"+testGPUKey].ConsumedQuantity, 2.0)
	assertFloatEqual(testRDMAKey, byType["Pod/"+testRDMAKey].ConsumedQuantity, 1.0)

	emptyRec := ExportRecord{Name: "empty-rec", Namespace: testNamespace, MeterRef: testMeterRef}
	emptyRaw, _, err := FormatRecord(FormatFOCUS, emptyRec)
	if err != nil || string(emptyRaw) != "[]" {
		t.Fatalf("empty focus payload = (%q, %v), want []", string(emptyRaw), err)
	}
}

func TestAppendJSONMatchesStdlibAndIncludesObservedPeak(t *testing.T) {
	rec := sampleUsageRecord()
	rec.Name = "m1-pod-train-\"quote\"\n\\<>&"
	rec.Dimensions = map[string]string{"team": "ml-\"core\"\t1", "zone": "az-1"}
	rec.ObservedPeak = &ObservedPeakUsage{CPUMillicores: 1850, MemoryBytes: 3 * (1 << 30), SampleCount: 60}

	gotBytes := rec.AppendJSON(nil)
	stdBytes, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("stdlib marshal: %v", err)
	}
	var gotMap, stdMap map[string]any
	if err := json.Unmarshal(gotBytes, &gotMap); err != nil {
		t.Fatalf("unmarshal AppendJSON: %v", err)
	}
	if err := json.Unmarshal(stdBytes, &stdMap); err != nil {
		t.Fatalf("unmarshal stdlib: %v", err)
	}
	if !reflect.DeepEqual(gotMap, stdMap) {
		t.Fatalf("AppendJSON semantic mismatch:\ngot:  %s\nwant: %s", string(gotBytes), string(stdBytes))
	}
	for _, fmtName := range []string{FormatJSON, FormatCloudEvents, FormatFOCUS} {
		payload, err := FormatJSONL(fmtName, []ExportRecord{rec})
		if err != nil {
			t.Fatalf("FormatJSONL(%s): %v", fmtName, err)
		}
		for line := range bytes.SplitSeq(bytes.TrimSpace(payload), []byte{'\n'}) {
			var m map[string]any
			if err := json.Unmarshal(line, &m); err != nil {
				t.Fatalf("FormatJSONL(%s) invalid JSON %q: %v", fmtName, string(line), err)
			}
		}
	}
}

func TestCSVFormulaInjectionProtectionAndRFC3339Schema(t *testing.T) {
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
	if !strings.Contains(csvStr, "2026-05-01T10:00:00Z,2026-05-01T11:00:00Z") {
		t.Fatalf("expected RFC3339 timestamps in unified CSV schema, got:\n%s", csvStr)
	}

	// VULN-05: Unicode spaces (NBSP), vertical tab, form feed, and UTF-8 BOM before formula trigger.
	for _, nasty := range []string{"\u00a0=1+1", "\ufeff=cmd", "\v+1", "\f-1", "\ufeff\u00a0@SUM(A1)"} {
		escaped := EscapeCSVCell(nasty)
		if !strings.HasPrefix(escaped, "'") {
			t.Fatalf("EscapeCSVCell(%q) = %q, want leading single quote", nasty, escaped)
		}
	}
}

func TestManifestAccumulatorOrderIndependentAndSaturationCount(t *testing.T) {
	r1 := sampleUsageRecord()
	r1.UID, r1.Name = "u1", "rec-1"
	r2 := sampleUsageRecord()
	r2.UID, r2.Name = "u2", "rec-2"
	r2.Usage.CPUMilliCoreSeconds = math.MaxInt64

	ws, we := r1.WindowStart, r1.WindowEnd
	now := we.Add(time.Second)

	accA := NewManifestAccumulator(ws, we)
	accA.Add(r1)
	accA.Add(r2)
	accA.Add(r1) // duplicate must be ignored
	mA := accA.Build("prod-east", "cluster-meter", 0, 2, now)

	accB := NewManifestAccumulator(ws, we)
	accB.Add(r2)
	accB.Add(r1)
	mB := accB.Build("prod-east", "cluster-meter", 0, 2, now)

	if mA.RecordCount != 2 || mB.RecordCount != 2 {
		t.Fatalf("RecordCount = (%d, %d), want (2, 2)", mA.RecordCount, mB.RecordCount)
	}
	if mA.SaturatedCount != 1 || mB.SaturatedCount != 1 {
		t.Fatalf("SaturatedCount = (%d, %d), want (1, 1)", mA.SaturatedCount, mB.SaturatedCount)
	}
	if len(mA.BatchHashes) != 1 || !strings.HasPrefix(mA.BatchHashes[0], "sha256:") ||
		mA.BatchHashes[0] != mB.BatchHashes[0] {
		t.Fatalf("order-independent BatchHashes mismatch: %v vs %v", mA.BatchHashes, mB.BatchHashes)
	}
	if mA.Totals["cpu"] != math.MaxInt64 {
		t.Fatalf("expected saturated cpu total, got %d", mA.Totals["cpu"])
	}
}
