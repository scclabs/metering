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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testClusterName   = "prod-cluster"
	testNamespace     = "team-a"
	testMeterRef      = "cluster-meter"
	testKindPod       = "Pod"
	testKindDeploy    = "Deployment"
	testAppsV1        = "apps/v1"
	testCoreV1        = "v1"
	testPodName       = "trainer-0"
	testDeployName    = "llm-trainer"
	testGPUKey        = "nvidia.com/gpu"
	testRDMAKey       = "rdma/hca"
	testBucket        = "metering-archive"
	testAccessKey     = "AKIAIOSFODNN7EXAMPLE"
	testSecretKey     = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	testHourPartition = "2026120710"
	testEscapeRel     = "../escape"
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
			APIVersion: testCoreV1,
			Kind:       testKindPod,
			Name:       testPodName,
			UID:        "uid-pod-001",
		},
		WorkloadRef: ObjectReference{
			APIVersion: testAppsV1,
			Kind:       testKindDeploy,
			Name:       testDeployName,
			UID:        "uid-deploy-001",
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
		Dimensions: map[string]string{
			"org":  "ai-lab",
			"tier": "gpu",
		},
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

func TestFormatRecordAndBatchAllFormats(t *testing.T) {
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

	// Default empty format resolves to FormatJSON.
	if _, ctEmpty, err := FormatRecord("", rec); err != nil || ctEmpty != ContentTypeJSON {
		t.Fatalf("FormatRecord(\"\") = (%q, %v), want %q", ctEmpty, err, ContentTypeJSON)
	}

	// Unsupported format fails cleanly.
	if _, _, err := FormatRecord("csv", rec); err == nil {
		t.Fatal("expected error for unsupported format")
	}
	if _, _, err := FormatBatch("parquet", []ExportRecord{rec}); err == nil {
		t.Fatal("expected error for unsupported batch format")
	}

	// CloudEvents formatting for both ResourceUsage and ResourceUsageSummary.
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
			if evt.SpecVersion != cloudEventSpecVersion || evt.Type != tc.wantType {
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

	// Batch formatting returns JSON arrays.
	batchCE, ceBatchCT, err := FormatBatch(FormatCloudEvents, []ExportRecord{rec, summaryRec})
	if err != nil || ceBatchCT != ContentTypeCloudEventsBatch {
		t.Fatalf("FormatBatch(cloudevents) = (%q, %v)", ceBatchCT, err)
	}
	var events []CloudEvent
	if err := json.Unmarshal(batchCE, &events); err != nil || len(events) != 2 {
		t.Fatalf("expected 2 cloudevents in batch, got len=%d err=%v", len(events), err)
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
	// Expect 7 rows: cpu, memory, ephemeral-storage, storage, snapshot-storage, nvidia.com/gpu, rdma/hca.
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

	cpuRow := byType["Pod/cpu"]
	assertFloatEqual("cpu", cpuRow.ConsumedQuantity, 1.0)
	if cpuRow.ConsumedUnit != focusUnitCoreHours {
		t.Errorf("cpu unit = %q, want %q", cpuRow.ConsumedUnit, focusUnitCoreHours)
	}

	memRow := byType["Pod/memory"]
	assertFloatEqual("memory", memRow.ConsumedQuantity, 2.0)
	if memRow.ConsumedUnit != focusUnitGiBHours {
		t.Errorf("memory unit = %q, want %q", memRow.ConsumedUnit, focusUnitGiBHours)
	}

	assertFloatEqual("ephemeral-storage", byType["Pod/ephemeral-storage"].ConsumedQuantity, 0.5)
	assertFloatEqual("storage", byType["Pod/storage"].ConsumedQuantity, 10.0)
	assertFloatEqual("snapshot-storage", byType["Pod/snapshot-storage"].ConsumedQuantity, 5.0)

	gpuRow := byType["Pod/"+testGPUKey]
	assertFloatEqual(testGPUKey, gpuRow.ConsumedQuantity, 2.0)
	if gpuRow.ConsumedUnit != focusUnitHours {
		t.Errorf("gpu unit = %q, want %q", gpuRow.ConsumedUnit, focusUnitHours)
	}
	assertFloatEqual(testRDMAKey, byType["Pod/"+testRDMAKey].ConsumedQuantity, 1.0)

	// Zero usage record emits empty JSON array rather than null.
	emptyRec := ExportRecord{Name: "empty-rec", Namespace: testNamespace, MeterRef: testMeterRef}
	emptyRaw, _, err := FormatRecord(FormatFOCUS, emptyRec)
	if err != nil {
		t.Fatalf("FormatRecord(focus empty): %v", err)
	}
	if string(emptyRaw) != "[]" {
		t.Errorf("empty focus payload = %q, want []", string(emptyRaw))
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func verifySigV4Request(
	t *testing.T,
	req *http.Request,
	body []byte,
	wantAccessKey, secretKey, wantRegion string,
) {
	t.Helper()

	auth := req.Header.Get(headerAuthorization)
	rest, ok := strings.CutPrefix(auth, sigV4Algorithm+" ")
	if !ok {
		t.Fatalf("Authorization missing %s prefix: %q", sigV4Algorithm, auth)
	}

	parts := strings.Split(rest, ", ")
	if len(parts) != 3 {
		t.Fatalf("malformed Authorization header: %q", auth)
	}
	credVal, okCred := strings.CutPrefix(parts[0], "Credential=")
	signedVal, okSigned := strings.CutPrefix(parts[1], "SignedHeaders=")
	sigVal, okSig := strings.CutPrefix(parts[2], "Signature=")
	if !okCred || !okSigned || !okSig {
		t.Fatalf("malformed Authorization parts: %v", parts)
	}

	amzDate := req.Header.Get(headerAmzDate)
	if len(amzDate) != 16 {
		t.Fatalf("invalid X-Amz-Date: %q", amzDate)
	}
	dateStamp := amzDate[:8]
	scope := dateStamp + "/" + wantRegion + "/" + s3ServiceName + "/" + sigV4Terminator
	wantCred := wantAccessKey + "/" + scope
	if credVal != wantCred {
		t.Fatalf("Credential = %q, want %q", credVal, wantCred)
	}

	sum := sha256.Sum256(body)
	wantHash := hex.EncodeToString(sum[:])
	if gotHash := req.Header.Get(headerAmzContentSHA256); gotHash != wantHash {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", gotHash, wantHash)
	}

	signedList := strings.Split(signedVal, ";")
	for _, required := range []string{headerHostLower, "x-amz-content-sha256", "x-amz-date"} {
		if !slices.Contains(signedList, required) {
			t.Fatalf("SignedHeaders %q missing required header %q", signedVal, required)
		}
	}

	filteredHeaders := make(http.Header, len(signedList))
	for k, vals := range req.Header {
		if slices.Contains(signedList, strings.ToLower(k)) {
			filteredHeaders[k] = vals
		}
	}
	filteredReq := req.Clone(context.Background())
	filteredReq.Header = filteredHeaders

	canonicalReq, canonicalSignedHeaders := buildCanonicalRequest(filteredReq, req.Host, wantHash)
	if signedVal != canonicalSignedHeaders {
		t.Fatalf("SignedHeaders = %q, want %q", signedVal, canonicalSignedHeaders)
	}
	cHash := sha256.Sum256([]byte(canonicalReq))
	sts := sigV4Algorithm + "\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(cHash[:])
	signingKey := deriveSigV4Key(secretKey, dateStamp, wantRegion, s3ServiceName)
	wantSig := hex.EncodeToString(hmacSHA256(signingKey, []byte(sts)))
	if sigVal != wantSig {
		t.Fatalf("SigV4 signature = %q, want %q", sigVal, wantSig)
	}
}
