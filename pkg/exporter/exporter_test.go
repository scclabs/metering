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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
		RecordType:      RecordTypeUsage,
		UID:             "uid-rusage-001",
		Name:            "cluster-meter-pod-trainer-0-abc123-202612071000",
		Namespace:       testNamespace,
		SourceNamespace: testNamespace,
		ClusterName:     testClusterName,
		MeterRef:        testMeterRef,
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
	if err != nil || ceBatchCT != ContentTypeCloudEvents {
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

func TestWebhookSinkFormatsAuthAndErrors(t *testing.T) {
	rec := sampleUsageRecord()
	const (
		bearerToken = "tok-secret-123"
		hmacSecret  = "hmac-signing-key"
	)

	for _, tc := range []struct {
		name            string
		format          string
		records         []ExportRecord
		wantContentType string
		checkPayload    func(t *testing.T, body []byte)
	}{
		{
			name:            "json-single",
			format:          FormatJSON,
			records:         []ExportRecord{rec},
			wantContentType: ContentTypeJSON,
			checkPayload: func(t *testing.T, body []byte) {
				var got ExportRecord
				if err := json.Unmarshal(body, &got); err != nil {
					t.Fatalf("unmarshal webhook json: %v", err)
				}
				if got.UID != rec.UID {
					t.Errorf("got.UID = %q, want %q", got.UID, rec.UID)
				}
			},
		},
		{
			name:            "cloudevents-single",
			format:          FormatCloudEvents,
			records:         []ExportRecord{rec},
			wantContentType: ContentTypeCloudEvents,
			checkPayload: func(t *testing.T, body []byte) {
				var evt CloudEvent
				if err := json.Unmarshal(body, &evt); err != nil {
					t.Fatalf("unmarshal webhook cloudevent: %v", err)
				}
				if evt.SpecVersion != cloudEventSpecVersion || evt.Type != cloudEventTypeUsage {
					t.Errorf("unexpected cloudevent: %+v", evt)
				}
			},
		},
		{
			name:            "focus-batch",
			format:          FormatFOCUS,
			records:         []ExportRecord{rec, rec},
			wantContentType: ContentTypeJSON,
			checkPayload: func(t *testing.T, body []byte) {
				assertNoPricingKeys(t, body)
				var rows []FOCUSRow
				if err := json.Unmarshal(body, &rows); err != nil {
					t.Fatalf("unmarshal webhook focus rows: %v", err)
				}
				if len(rows) != 14 {
					t.Errorf("len(rows) = %d, want 14", len(rows))
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				gotMethod, gotAuth, gotSig, gotCT, gotCustom string
				gotBody                                      []byte
				readErr                                      error
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotMethod = r.Method
				gotAuth = r.Header.Get(headerAuthorization)
				gotSig = r.Header.Get(headerMeteringSig)
				gotCT = r.Header.Get(headerContentType)
				gotCustom = r.Header.Get("X-Tenant-Env")
				gotBody, readErr = io.ReadAll(r.Body)
				w.WriteHeader(http.StatusAccepted)
			}))
			defer srv.Close()

			sink := &WebhookSink{
				URL:     srv.URL,
				Format:  tc.format,
				Headers: map[string]string{"X-Tenant-Env": "staging"},
				Credentials: Credentials{
					BearerToken: bearerToken,
					HMACSecret:  hmacSecret,
				},
			}
			if err := sink.Export(context.Background(), tc.records); err != nil {
				t.Fatalf("WebhookSink.Export: %v", err)
			}
			if readErr != nil {
				t.Fatalf("server read body: %v", readErr)
			}
			if gotMethod != http.MethodPost {
				t.Errorf("method = %s, want POST", gotMethod)
			}
			if gotCT != tc.wantContentType {
				t.Errorf("Content-Type = %q, want %q", gotCT, tc.wantContentType)
			}
			if gotAuth != "Bearer "+bearerToken {
				t.Errorf("Authorization = %q, want Bearer token", gotAuth)
			}
			if gotCustom != "staging" {
				t.Errorf("X-Tenant-Env = %q, want staging", gotCustom)
			}

			mac := hmac.New(sha256.New, []byte(hmacSecret))
			_, _ = mac.Write(gotBody)
			wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
			if gotSig != wantSig {
				t.Errorf("X-Metering-Signature = %q, want %q", gotSig, wantSig)
			}
			tc.checkPayload(t, gotBody)
		})
	}

	// Verify 5xx error handling includes status code and truncated response body.
	longBody := strings.Repeat("upstream-overload-", 50)
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(longBody))
	}))
	defer errSrv.Close()

	errSink := &WebhookSink{URL: errSrv.URL}
	err := errSink.Export(context.Background(), []ExportRecord{rec})
	if err == nil {
		t.Fatal("expected error for 503 response")
	}
	if !strings.Contains(err.Error(), "503") || !strings.HasSuffix(err.Error(), "...") {
		t.Errorf("unexpected truncated error message: %v", err)
	}

	// Verify TLS InsecureSkipVerify behavior.
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer tlsSrv.Close()

	strictSink := &WebhookSink{URL: tlsSrv.URL, InsecureSkipVerify: false}
	if err := strictSink.Export(context.Background(), []ExportRecord{rec}); err == nil {
		t.Fatal("expected TLS verification error with InsecureSkipVerify=false")
	}
	insecureSink := &WebhookSink{URL: tlsSrv.URL, InsecureSkipVerify: true}
	if err := insecureSink.Export(context.Background(), []ExportRecord{rec}); err != nil {
		t.Fatalf("expected TLS success with InsecureSkipVerify=true, got %v", err)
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

func TestS3SinkSigV4PathAndVirtualHostedStyles(t *testing.T) {
	rec := sampleUsageRecord()
	fixedNow := time.Date(2026, 12, 7, 11, 15, 30, 0, time.UTC)

	t.Run("path-style-with-session-token", func(t *testing.T) {
		var (
			capturedReq *http.Request
			gotBody     []byte
			readErr     error
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cloned := r.Clone(context.Background())
			capturedReq = cloned
			gotBody, readErr = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		sink := &S3Sink{
			Endpoint:     srv.URL,
			Bucket:       testBucket,
			Prefix:       "/exports/v1/",
			UsePathStyle: true,
			Format:       FormatJSON,
			Credentials: Credentials{
				AccessKeyID:     testAccessKey,
				SecretAccessKey: testSecretKey,
				SessionToken:    "sts-session-token",
			},
			Now: func() time.Time { return fixedNow },
		}
		if err := sink.Export(context.Background(), []ExportRecord{rec}); err != nil {
			t.Fatalf("S3Sink.Export path-style: %v", err)
		}
		if readErr != nil || capturedReq == nil {
			t.Fatalf("server capture failed: req=%v err=%v", capturedReq, readErr)
		}
		verifySigV4Request(t, capturedReq, gotBody, testAccessKey, testSecretKey, defaultS3Region)

		if capturedReq.Method != http.MethodPut {
			t.Errorf("method = %s, want PUT", capturedReq.Method)
		}
		if gotTok := capturedReq.Header.Get(headerAmzSecurityToken); gotTok != "sts-session-token" {
			t.Errorf("X-Amz-Security-Token = %q, want sts-session-token", gotTok)
		}
		wantPathPrefix := "/" + testBucket + "/exports/v1/" + testClusterName + "/2026/12/07/10/"
		gotPath := capturedReq.URL.Path
		if !strings.HasPrefix(gotPath, wantPathPrefix) || !strings.HasSuffix(gotPath, jsonlExtension) {
			t.Errorf("path = %q, want prefix %q and suffix %q", gotPath, wantPathPrefix, jsonlExtension)
		}

		var decoded ExportRecord
		lines := strings.Split(strings.TrimSpace(string(gotBody)), "\n")
		if len(lines) != 1 {
			t.Fatalf("expected 1 JSONL line, got %d", len(lines))
		}
		if err := json.Unmarshal([]byte(lines[0]), &decoded); err != nil {
			t.Fatalf("unmarshal s3 jsonl line: %v", err)
		}
		if decoded.UID != rec.UID {
			t.Errorf("decoded UID = %q, want %q", decoded.UID, rec.UID)
		}
	})

	t.Run("virtual-hosted-style-focus", func(t *testing.T) {
		var (
			capturedReq  *http.Request
			capturedBody []byte
		)

		client := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				capturedReq = r.Clone(context.Background())
				var err error
				capturedBody, err = io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(nil)),
					Header:     make(http.Header),
				}, nil
			}),
		}

		sink := &S3Sink{
			Endpoint:     "https://s3.us-west-2.example.com",
			Region:       "us-west-2",
			Bucket:       testBucket,
			Prefix:       "focus-rows",
			UsePathStyle: false,
			Format:       FormatFOCUS,
			Credentials: Credentials{
				AccessKeyID:     testAccessKey,
				SecretAccessKey: testSecretKey,
			},
			HTTPClient: client,
			Now:        func() time.Time { return fixedNow },
		}
		if err := sink.Export(context.Background(), []ExportRecord{rec}); err != nil {
			t.Fatalf("S3Sink.Export virtual-hosted: %v", err)
		}
		if capturedReq == nil {
			t.Fatal("expected request to be captured")
		}
		verifySigV4Request(t, capturedReq, capturedBody, testAccessKey, testSecretKey, "us-west-2")

		wantHost := testBucket + ".s3.us-west-2.example.com"
		if capturedReq.Host != wantHost {
			t.Errorf("Host = %q, want %q", capturedReq.Host, wantHost)
		}
		wantPathPrefix := "/focus-rows/" + testClusterName + "/2026/12/07/10/"
		capturedPath := capturedReq.URL.Path
		if !strings.HasPrefix(capturedPath, wantPathPrefix) || strings.Contains(capturedPath, testBucket) {
			t.Errorf("virtual-hosted path = %q, want prefix %q without bucket", capturedPath, wantPathPrefix)
		}
		lines := strings.Split(strings.TrimSpace(string(capturedBody)), "\n")
		if len(lines) != 7 {
			t.Fatalf("expected 7 FOCUS JSONL lines, got %d", len(lines))
		}
		assertNoPricingKeys(t, []byte(lines[0]))
	})

	t.Run("sigv4-sensitivity-and-validation", func(t *testing.T) {
		reqA, _ := http.NewRequest(http.MethodPut, "https://s3.example.com/b/k", nil)
		reqB, _ := http.NewRequest(http.MethodPut, "https://s3.example.com/b/k", nil)
		creds := Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey}
		signS3Request(reqA, []byte("payload-a"), defaultS3Region, creds, fixedNow)
		signS3Request(reqB, []byte("payload-b"), defaultS3Region, creds, fixedNow)
		if reqA.Header.Get(headerAuthorization) == reqB.Header.Get(headerAuthorization) {
			t.Fatal("expected SigV4 Authorization to differ for distinct payloads")
		}

		badPrefixSink := &S3Sink{
			Endpoint:    "http://127.0.0.1:9000",
			Bucket:      testBucket,
			Prefix:      testEscapeRel,
			Credentials: creds,
		}
		if err := badPrefixSink.Export(context.Background(), []ExportRecord{rec}); err == nil {
			t.Fatal("expected error for unsafe S3 prefix")
		}
	})
}

func TestFileSinkAtomicWritesAndPathTraversalDefense(t *testing.T) {
	dir := t.TempDir()
	rec1 := sampleUsageRecord()
	rec2 := sampleUsageRecord()
	rec2.Name = "second-pod-record"
	rec2.WindowStart = time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)

	sink := &FileSink{Directory: dir, Format: FormatJSON}
	if err := sink.Export(context.Background(), []ExportRecord{rec1, rec2}); err != nil {
		t.Fatalf("FileSink.Export: %v", err)
	}

	for _, hour := range []string{testHourPartition, "2026120711"} {
		subDir := filepath.Join(dir, hour)
		entries, err := os.ReadDir(subDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", subDir, err)
		}
		if len(entries) != 1 {
			t.Fatalf("expected 1 file in %s, got %d", subDir, len(entries))
		}
		name := entries[0].Name()
		if !strings.HasSuffix(name, jsonlExtension) || strings.HasPrefix(name, ".") {
			t.Errorf("unexpected file or leftover temp file %q in %s", name, subDir)
		}
		raw, err := os.ReadFile(filepath.Join(subDir, name))
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		var decoded ExportRecord
		if err := json.Unmarshal(bytes.TrimSpace(raw), &decoded); err != nil {
			t.Fatalf("unmarshal written jsonl: %v", err)
		}
	}

	// Reject path traversal attempts in records and SafeFilePath helper.
	for _, malicious := range []ExportRecord{
		{Name: "../../etc/passwd", Namespace: testNamespace, WindowStart: rec1.WindowStart},
		{Name: "ok", Namespace: testEscapeRel, WindowStart: rec1.WindowStart},
		{Name: "ok", Namespace: testNamespace, ClusterName: "../../evil", WindowStart: rec1.WindowStart},
	} {
		if err := sink.Export(context.Background(), []ExportRecord{malicious}); err == nil {
			t.Fatalf("expected path traversal error for record %+v", malicious)
		}
	}

	for _, tc := range []struct {
		subDir   string
		fileName string
	}{
		{subDir: testHourPartition, fileName: "../../etc/passwd"},
		{subDir: testEscapeRel, fileName: "out.jsonl"},
		{subDir: "/etc", fileName: "passwd"},
		{subDir: testHourPartition, fileName: "../exports-evil/out.jsonl"},
	} {
		if _, err := SafeFilePath(dir, tc.subDir, tc.fileName); err == nil {
			t.Fatalf("SafeFilePath(%q, %q) should fail containment", tc.subDir, tc.fileName)
		}
	}

	// Verify sibling prefix escape is caught even directly by ensureContainedPath.
	siblingEscape := filepath.Join(filepath.Dir(dir), filepath.Base(dir)+"-sibling", "file.jsonl")
	if err := ensureContainedPath(dir, siblingEscape); err == nil {
		t.Fatalf("expected sibling prefix escape %q to be rejected for base %q", siblingEscape, dir)
	}

	// Verify canceled context fails before writing.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := sink.Export(canceledCtx, []ExportRecord{rec1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestMultiSinkAndCredentialsRedaction(t *testing.T) {
	creds := Credentials{
		BearerToken:     "secret-bearer",
		HMACSecret:      "secret-hmac",
		AccessKeyID:     "secret-ak",
		SecretAccessKey: "secret-sk",
		SessionToken:    "secret-st",
	}
	redacted := creds.String()
	for _, secret := range []string{
		creds.BearerToken,
		creds.HMACSecret,
		creds.AccessKeyID,
		creds.SecretAccessKey,
		creds.SessionToken,
	} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("Credentials.String leaked secret %q: %s", secret, redacted)
		}
	}

	dir := t.TempDir()
	badWebhook := &WebhookSink{URL: "://bad-url"}
	goodFile := &FileSink{Directory: dir, Format: FormatJSON}
	multi := NewMultiSink(nil, badWebhook, goodFile)

	err := multi.Export(context.Background(), []ExportRecord{sampleUsageRecord()})
	if err == nil {
		t.Fatal("expected MultiSink error when webhook sink fails")
	}
	if !strings.Contains(err.Error(), "sink webhook:") {
		t.Errorf("expected detailed sink error, got %v", err)
	}

	// Healthy FileSink should still have received and persisted the record despite badWebhook failing.
	entries, readErr := os.ReadDir(filepath.Join(dir, testHourPartition))
	if readErr != nil || len(entries) != 1 {
		t.Fatalf("expected healthy FileSink output despite MultiSink partial error, got len=%d err=%v",
			len(entries), readErr)
	}
}
