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
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	testBearer     = "bearer-value-for-tests"
	testHMAC       = "hmac-value-for-tests"
	testSecretName = "sink-credentials"
)

// loopbackPolicy re-allows the httptest loopback listeners explicitly.
var loopbackPolicy = Policy{AllowInsecureHTTP: true, AllowCIDRs: mustCIDRs("127.0.0.0/8, ::1/128")}

func mustCIDRs(raw string) []netip.Prefix {
	p, err := ParseCIDRList(raw)
	if err != nil {
		panic(err)
	}
	return p
}

func webhookRef() *meteringv1alpha1.SecretRef {
	ref := meteringv1alpha1.SecretRef{Name: testSecretName}
	return &ref
}

func webhookSecretData() map[string][]byte {
	return map[string][]byte{secretKeyBearerToken: []byte(testBearer), secretKeyHMACSecret: []byte(testHMAC)}
}

func staticResolver(data map[string][]byte) SecretResolverFunc {
	return func(context.Context, meteringv1alpha1.SecretRef) (Credentials, error) {
		return CredentialsFromSecretData(data), nil
	}
}

func buildSingleSink(t testing.TB, spec *meteringv1alpha1.ExportSpec, resolve SecretResolverFunc, p Policy) Sink {
	t.Helper()
	sinks, err := BuildSinksFromExportSpec(context.Background(), spec, resolve, p)
	if err != nil {
		t.Fatalf("BuildSinksFromExportSpec: %v", err)
	}
	if len(sinks) != 1 {
		t.Fatalf("got %d sinks, want 1", len(sinks))
	}
	return sinks[0]
}

func recordsN(n int) []ExportRecord {
	out := make([]ExportRecord, n)
	base := sampleUsageRecord()
	for i := range out {
		rec := base
		rec.UID = fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
		rec.Name = fmt.Sprintf("usage-%d", i)
		out[i] = rec
	}
	return out
}

type capturedRequest struct {
	header http.Header
	host   string
	path   string
	body   []byte
}

type captureServer struct {
	mu   sync.Mutex
	reqs []capturedRequest
}

func (c *captureServer) handler(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.reqs = append(c.reqs, capturedRequest{
			header: r.Header.Clone(), host: r.Host, path: r.URL.EscapedPath(), body: body,
		})
		c.mu.Unlock()
		w.WriteHeader(status)
	}
}

func (c *captureServer) requests() []capturedRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]capturedRequest(nil), c.reqs...)
}

func TestWebhookSinkSingleBatchContentTypesAndAuth(t *testing.T) {
	cap := &captureServer{}
	srv := httptest.NewTLSServer(cap.handler(http.StatusAccepted))
	defer srv.Close()

	resolve := staticResolver(webhookSecretData())
	build := func(format meteringv1alpha1.ExportFormat) Sink {
		return buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:                srv.URL + "/ingest",
			Format:             format,
			Headers:            map[string]string{"X-Env": "prod"},
			SecretRef:          webhookRef(),
			InsecureSkipVerify: true,
		}}, resolve, loopbackPolicy)
	}

	rec := sampleUsageRecord()
	zero := ExportRecord{RecordType: RecordTypeUsage, Name: "zero", Namespace: testNamespace}
	cases := []struct {
		name     string
		format   meteringv1alpha1.ExportFormat
		records  []ExportRecord
		wantCT   string
		wantPost bool
		array    bool
	}{
		{"json-single", meteringv1alpha1.ExportFormatJSON, []ExportRecord{rec}, ContentTypeJSON, true, false},
		{"json-batch", meteringv1alpha1.ExportFormatJSON, recordsN(3), ContentTypeJSON, true, true},
		{"ce-single", meteringv1alpha1.ExportFormatCloudEvents, []ExportRecord{rec}, ContentTypeCloudEvents, true, false},
		{"ce-batch", meteringv1alpha1.ExportFormatCloudEvents, recordsN(2), ContentTypeCloudEventsBatch, true, true},
		{"focus-single", meteringv1alpha1.ExportFormatFOCUS, []ExportRecord{rec}, ContentTypeJSON, true, true},
		{"focus-zero-single", meteringv1alpha1.ExportFormatFOCUS, []ExportRecord{zero}, "", false, true},
		{"focus-zero-batch", meteringv1alpha1.ExportFormatFOCUS, []ExportRecord{zero, zero}, "", false, true},
		{"empty", meteringv1alpha1.ExportFormatJSON, nil, "", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(cap.requests())
			if err := build(tc.format).Export(context.Background(), tc.records); err != nil {
				t.Fatalf("Export: %v", err)
			}
			reqs := cap.requests()[before:]
			if !tc.wantPost {
				if len(reqs) != 0 {
					t.Fatalf("expected no request, got %d", len(reqs))
				}
				return
			}
			if len(reqs) != 1 {
				t.Fatalf("got %d requests, want 1", len(reqs))
			}
			got := reqs[0]
			if ct := got.header.Get(headerContentType); ct != tc.wantCT {
				t.Errorf("Content-Type = %q, want %q", ct, tc.wantCT)
			}
			if got.header.Get(headerAuthorization) != "Bearer "+testBearer {
				t.Errorf("missing bearer token")
			}
			if got.header.Get(headerMeteringSig) != computeHMACSignature(got.body, testHMAC) {
				t.Errorf("HMAC signature mismatch")
			}
			if got.header.Get("X-Env") != "prod" {
				t.Errorf("custom header missing")
			}
			if isArray := bytes.HasPrefix(got.body, []byte("[")); isArray != tc.array {
				t.Errorf("array payload = %v, want %v: %s", isArray, tc.array, got.body)
			}
			if !json.Valid(got.body) {
				t.Errorf("invalid JSON payload: %s", got.body)
			}
		})
	}
}

func TestWebhookSinkChunksLargeBatches(t *testing.T) {
	cap := &captureServer{}
	srv := httptest.NewServer(cap.handler(http.StatusOK))
	defer srv.Close()
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL}},
		nil, loopbackPolicy)

	t.Run("record-limit", func(t *testing.T) {
		before := len(cap.requests())
		tiny := make([]ExportRecord, maxBatchRecords+1)
		for i := range tiny {
			tiny[i] = ExportRecord{RecordType: RecordTypeUsage, Name: strconv.Itoa(i)}
		}
		if err := sink.Export(context.Background(), tiny); err != nil {
			t.Fatalf("Export: %v", err)
		}
		reqs := cap.requests()[before:]
		if len(reqs) != 2 {
			t.Fatalf("got %d POSTs, want 2", len(reqs))
		}
		var first []ExportRecord
		if err := json.Unmarshal(reqs[0].body, &first); err != nil || len(first) != maxBatchRecords {
			t.Fatalf("first chunk len=%d err=%v", len(first), err)
		}
		var last ExportRecord
		if err := json.Unmarshal(reqs[1].body, &last); err != nil || last.Name != strconv.Itoa(maxBatchRecords) {
			t.Fatalf("second chunk = %q err=%v", last.Name, err)
		}
	})

	t.Run("byte-limit", func(t *testing.T) {
		before := len(cap.requests())
		if err := sink.Export(context.Background(), recordsN(maxBatchRecords)); err != nil {
			t.Fatalf("Export: %v", err)
		}
		reqs := cap.requests()[before:]
		total := 0
		for _, r := range reqs {
			if len(r.body) > maxBatchBytes {
				t.Fatalf("chunk exceeds %d bytes: %d", maxBatchBytes, len(r.body))
			}
			var chunk []ExportRecord
			if err := json.Unmarshal(r.body, &chunk); err != nil {
				t.Fatalf("chunk decode: %v", err)
			}
			total += len(chunk)
		}
		if len(reqs) < 2 || total != maxBatchRecords {
			t.Fatalf("got %d chunks carrying %d records", len(reqs), total)
		}
	})
}

func TestWebhookSinkStatusErrorIsSanitized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "UPSTREAM-SECRET-BODY")
	}))
	defer srv.Close()

	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
		URL: srv.URL + "/hook?sig=QUERY-SECRET",
	}}, nil, loopbackPolicy)
	err := sink.Export(context.Background(), []ExportRecord{sampleUsageRecord()})
	if err == nil {
		t.Fatal("expected error")
	}
	for _, leak := range []string{"UPSTREAM-SECRET-BODY", "QUERY-SECRET", "sig="} {
		if strings.Contains(err.Error(), leak) {
			t.Fatalf("operator error leaks %q: %v", leak, err)
		}
	}
	if got := SanitizeError(sink.Name(), err); got != "webhook export failed: status 502" {
		t.Fatalf("SanitizeError = %q", got)
	}
}

var s3KeyPattern = regexp.MustCompile(
	`^/metering-archive/exports/v1/cluster=prod-cluster/date=2026-12-07/hour=10/` +
		`resourceusage-20261207T100000Z-[0-9a-f]{16}\.jsonl(\.gz)?$`)

func TestS3SinkIPEndpointForcesPathStyleAndSigns(t *testing.T) {
	for _, compression := range []meteringv1alpha1.ExportCompression{"", meteringv1alpha1.ExportCompressionGzip} {
		t.Run("compression="+string(compression), func(t *testing.T) {
			cap := &captureServer{}
			srv := httptest.NewServer(cap.handler(http.StatusOK))
			defer srv.Close()

			resolve := staticResolver(map[string][]byte{
				secretKeyAccessKeyID: []byte(testAccessKey), secretKeySecretAccessKey: []byte(testSecretKey),
				secretKeySessionToken: []byte("session-value"),
			})
			sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
				Endpoint:    srv.URL,
				Bucket:      testBucket,
				Prefix:      "/exports/v1/",
				SecretRef:   meteringv1alpha1.SecretRef{Name: testSecretName},
				Compression: compression,
			}}, resolve, loopbackPolicy)

			recs := recordsN(3)
			reversed := []ExportRecord{recs[2], recs[1], recs[0]}
			for _, batch := range [][]ExportRecord{recs, reversed} {
				if err := sink.Export(context.Background(), batch); err != nil {
					t.Fatalf("Export: %v", err)
				}
			}
			reqs := cap.requests()
			if len(reqs) != 2 {
				t.Fatalf("got %d PUTs, want 2 (one per batch)", len(reqs))
			}
			if reqs[0].path != reqs[1].path {
				t.Fatalf("retry of same batch must hit the same key: %q vs %q", reqs[0].path, reqs[1].path)
			}
			if key, _ := url.PathUnescape(reqs[0].path); !s3KeyPattern.MatchString(key) {
				t.Fatalf("object key %q does not match layout", reqs[0].path)
			}
			got := reqs[0]
			body := got.body
			if compression == meteringv1alpha1.ExportCompressionGzip {
				if !strings.HasSuffix(got.path, ".jsonl.gz") || got.header.Get(headerContentEncoding) != "gzip" {
					t.Fatalf("gzip object must use .gz suffix and Content-Encoding: %q %v", got.path, got.header)
				}
				zr, err := gzip.NewReader(bytes.NewReader(body))
				if err != nil {
					t.Fatalf("gzip reader: %v", err)
				}
				if body, err = io.ReadAll(zr); err != nil {
					t.Fatalf("gunzip: %v", err)
				}
			}
			if lines := strings.Count(string(body), "\n"); lines != 3 {
				t.Fatalf("got %d JSONL lines, want 3", lines)
			}
			req, _ := http.NewRequest(http.MethodPut, "http://"+got.host+got.path, nil)
			req.Header = got.header
			req.Host = got.host
			verifySigV4Request(t, req, got.body, testAccessKey, testSecretKey, defaultS3Region)
		})
	}
}

func TestS3SinkVirtualHostedStyleAndRegionalEndpoint(t *testing.T) {
	resolve := staticResolver(map[string][]byte{
		secretKeyAccessKeyID: []byte(testAccessKey), secretKeySecretAccessKey: []byte(testSecretKey),
	})
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
		Region:    "eu-west-1",
		Bucket:    testBucket,
		SecretRef: meteringv1alpha1.SecretRef{Name: testSecretName},
	}}, resolve, Policy{}).(*S3Sink)

	var got *http.Request
	sink.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got = r
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	sink.now = func() time.Time { return time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC) }
	if err := sink.Export(context.Background(), []ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if want := testBucket + ".s3.eu-west-1.amazonaws.com"; got.Host != want || got.URL.Scheme != schemeHTTPS {
		t.Fatalf("host = %q scheme=%q, want %q https", got.Host, got.URL.Scheme, want)
	}
	if !strings.Contains(got.Header.Get(headerAuthorization), "/eu-west-1/s3/aws4_request") {
		t.Fatalf("signing region not eu-west-1: %q", got.Header.Get(headerAuthorization))
	}

	_, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
		Bucket: testBucket, SecretRef: meteringv1alpha1.SecretRef{Name: testSecretName},
	}}, resolve, Policy{})
	if err == nil || !strings.Contains(err.Error(), "region is required") {
		t.Fatalf("expected region-required error, got %v", err)
	}
}

func TestS3SinkEndpointAddressing(t *testing.T) {
	for _, tc := range []struct {
		endpoint  string
		wantForce bool
	}{
		{"https://10.0.0.1:9000", true},
		{"https://[fd00::1]:9000", true},
		{"10.0.0.1:9000", true},
		{"https://minio.example.com", false},
	} {
		_, region, force, err := resolveS3Endpoint(tc.endpoint, "", Policy{})
		if err != nil || force != tc.wantForce || region != defaultS3Region {
			t.Errorf("resolveS3Endpoint(%q) = region %q force %v err %v", tc.endpoint, region, force, err)
		}
	}
}

func TestS3SinkRequiresDedicatedCredentials(t *testing.T) {
	for _, data := range []map[string][]byte{
		{},
		{saKeyToken: []byte("x"), secretKeySecretAccessKey: []byte("y")},
		{"accessKeyID": []byte("x"), secretKeySecretAccessKey: []byte("y")},
		{secretKeyAccessKeyID: []byte("x")},
	} {
		_, err := BuildSinksFromExportSpec(context.Background(),
			&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
				Endpoint: "https://s3.example.com", Bucket: testBucket, SecretRef: meteringv1alpha1.SecretRef{Name: testSecretName},
			}}, staticResolver(data), Policy{})
		if err == nil || SanitizeError(SinkS3, err) != "s3 export failed: credentials unavailable" {
			t.Errorf("data %v: expected credentials error, got %v", keysOf(data), err)
		}
	}
}

func keysOf(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func buildFileSinkForTest(t testing.TB, root, dir string, format meteringv1alpha1.ExportFormat) (Sink, error) {
	t.Helper()
	sinks, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		File: &meteringv1alpha1.FileSinkSpec{Directory: dir, Format: format},
	}, nil, Policy{FileRoot: root})
	if err != nil {
		return nil, err
	}
	return sinks[0], nil
}

func listFiles(t testing.TB, root string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(root, p)
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	return out
}

func TestFileSinkLayoutNoCrossTenantCollisionAndIdempotent(t *testing.T) {
	root := t.TempDir()
	sink, err := buildFileSinkForTest(t, root, "exports", meteringv1alpha1.ExportFormatJSON)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	a := sampleUsageRecord()
	a.Namespace, a.Name, a.UID = "team", "a-foo", "6f1c2b3a-9d8e-4f00-a1b2-c3d4e5f60718"
	b := sampleUsageRecord()
	b.Namespace, b.Name, b.UID = "team-a", "foo", ""
	for range 2 {
		if err := sink.Export(context.Background(), []ExportRecord{a, b}); err != nil {
			t.Fatalf("Export: %v", err)
		}
	}
	files := listFiles(t, root)
	want := []string{
		"exports/prod-cluster/team/resourceusage/20261207T100000Z/a-foo-6f1c2b3a9d8e4f00.jsonl",
	}
	const otherTenant = "exports/prod-cluster/team-a/resourceusage/20261207T100000Z/foo-"
	if len(files) != 2 || files[0] != want[0] || !strings.HasPrefix(files[1], otherTenant) {
		t.Fatalf("unexpected files: %v", files)
	}
	raw, err := os.ReadFile(filepath.Join(root, files[0]))
	if err != nil || strings.Count(string(raw), "\n") != 1 {
		t.Fatalf("file content: %q err=%v", raw, err)
	}

	focus, err := buildFileSinkForTest(t, root, "focus", meteringv1alpha1.ExportFormatFOCUS)
	if err != nil {
		t.Fatalf("build focus: %v", err)
	}
	if err := focus.Export(context.Background(), []ExportRecord{{RecordType: RecordTypeUsage, Name: "zero"}}); err != nil {
		t.Fatalf("focus export: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "focus")); !os.IsNotExist(err) {
		t.Fatalf("zero-usage FOCUS record must not create files (stat err=%v)", err)
	}
}
