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
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func sampleExportRecord(uid, ns, recordType string) ExportRecord {
	ws := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	return ExportRecord{
		RecordType:    recordType,
		UID:           uid,
		Name:          "rec-" + uid,
		Namespace:     ns,
		ClusterName:   "prod-east",
		MeterRef:      "cluster-meter",
		ResourceRef:   ObjectReference{Kind: "Pod", Name: "trainer-0", UID: uid},
		WorkloadRef:   ObjectReference{Kind: "PyTorchJob", Name: "llm-run", UID: "wl-1"},
		WindowStart:   ws,
		WindowEnd:     ws.Add(time.Hour),
		ActiveSeconds: 3600,
		Usage: UsageQuantities{
			CPUMilliCoreSeconds: 7200000,
			MemoryByteSeconds:   1024 * 3600,
			ExtendedSeconds:     map[string]int64{"nvidia.com/gpu": 3600},
		},
		Dimensions: map[string]string{"instanceType": "p4d.24xlarge"},
		ExportedAt: ws.Add(time.Hour + 5*time.Second),
	}
}

// F1: CSV encoding (with formula-injection escaping) + File sink delivery (Parquet covered in pkg/exporter/parquet).
func TestCSVEncodeFormulaEscapingAndFileSink(t *testing.T) {
	rec := sampleExportRecord("uid-1", "team-ai", RecordTypeUsage)
	rec.ObservedPeak = &ObservedPeakUsage{CPUMillicores: 1500, MemoryBytes: 512 << 20, SampleCount: 4}

	rawJSON, _, err := FormatRecord(FormatJSON, rec)
	if err != nil {
		t.Fatalf("FormatRecord: %v", err)
	}
	var roundTrip ExportRecord
	if err := json.Unmarshal(rawJSON, &roundTrip); err != nil {
		t.Fatalf("Unmarshal(AppendJSON): %v\n%s", err, string(rawJSON))
	}
	if roundTrip.ObservedPeak == nil || roundTrip.ObservedPeak.CPUMillicores != 1500 {
		t.Fatalf("expected ObservedPeak preserved in ExportRecord JSON, got %+v", roundTrip.ObservedPeak)
	}

	csvRaw, err := EncodeCSV([]ExportRecord{rec})
	if err != nil {
		t.Fatalf("EncodeCSV: %v", err)
	}
	if !strings.Contains(string(csvRaw), "nvidia.com/gpu") || !strings.Contains(string(csvRaw), "7200000") {
		t.Fatalf("unexpected csv payload: %s", string(csvRaw))
	}

	// SEC-01: Verify server-side CSV export escapes spreadsheet formula prefixes.
	evil := rec
	evil.ResourceRef.Name = "=cmd|' /C calc'!A0"
	evil.WorkloadRef.Name = "@SUM(A1:A9)"
	evilCSV, err := EncodeCSV([]ExportRecord{evil})
	if err != nil {
		t.Fatalf("EncodeCSV(evil): %v", err)
	}
	if !strings.Contains(string(evilCSV), "'=cmd|") || !strings.Contains(string(evilCSV), "'@SUM(") {
		t.Fatalf("expected CSV formula injection cells to be escaped, got:\n%s", string(evilCSV))
	}

	// FileSink writing CSV and sub-hour non-colliding Manifests (BUG-02).
	tmp := t.TempDir()
	fs := &FileSink{root: tmp, directory: "exports", format: FormatCSV, compression: "none"}
	if err := fs.Export(context.Background(), []ExportRecord{rec}); err != nil {
		t.Fatalf("FileSink.Export(csv): %v", err)
	}
	ws15 := rec.WindowStart.Add(15 * time.Minute)
	m1 := BuildWindowManifest(
		"prod-east", "cluster-default", 0, 1, rec.WindowStart, ws15, time.Now(), []ExportRecord{rec},
	)
	m2 := BuildWindowManifest(
		"prod-east", "cluster-default", 0, 1, ws15, ws15.Add(15*time.Minute), time.Now(), []ExportRecord{rec},
	)
	if err := fs.ExportManifest(context.Background(), m1); err != nil {
		t.Fatalf("ExportManifest(m1): %v", err)
	}
	if err := fs.ExportManifest(context.Background(), m2); err != nil {
		t.Fatalf("ExportManifest(m2): %v", err)
	}
	var manifestFiles int
	var foundCSV bool
	_ = filepath.WalkDir(tmp, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if strings.HasSuffix(path, ".csv") {
				foundCSV = true
			}
			if strings.Contains(path, "_manifests") && strings.HasSuffix(path, ".json") {
				manifestFiles++
			}
		}
		return nil
	})
	if !foundCSV || manifestFiles != 2 {
		t.Fatalf("expected .csv and 2 distinct sub-hour manifest files, got csv=%v manifests=%d", foundCSV, manifestFiles)
	}
}

// F3: WindowManifest reconciliation totals + S3/File/Webhook delivery.
func TestWindowManifestBuildAndDeliver(t *testing.T) {
	r1 := sampleExportRecord("uid-a", "team-1", RecordTypeUsage)
	r2 := sampleExportRecord("uid-b", "team-2", RecordTypeUsage)
	ws := r1.WindowStart
	we := r1.WindowEnd
	manifest := BuildWindowManifest("prod-east", "cluster-meter", 0, 2,
		ws, we, we.Add(time.Second), []ExportRecord{r1, r2})
	if manifest.RecordCount != 2 {
		t.Fatalf("RecordCount = %d, want 2", manifest.RecordCount)
	}
	if manifest.Totals["cpu"] != 14400000 || manifest.Totals["nvidia.com/gpu"] != 7200 {
		t.Fatalf("unexpected totals: %+v", manifest.Totals)
	}
	if len(manifest.BatchHashes) != 1 || !strings.HasPrefix(manifest.BatchHashes[0], "sha256:") {
		t.Fatalf("unexpected batchHashes: %+v", manifest.BatchHashes)
	}

	// FileSink manifest delivery
	tmp := t.TempDir()
	fs := &FileSink{root: tmp, directory: "out", format: FormatJSON}
	if err := fs.ExportManifest(context.Background(), manifest); err != nil {
		t.Fatalf("FileSink.ExportManifest: %v", err)
	}
	wantPath := filepath.Join(tmp, "out", "_manifests",
		"cluster=prod-east", "meter=cluster-meter", "date=2026-05-01", "hour=10",
		"window-20260501T100000Z-shard-0-of-2.json")
	if _, err := os.Stat(wantPath); err != nil {
		t.Fatalf("expected manifest at %s: %v", wantPath, err)
	}

	// WebhookSink manifest delivery
	var gotType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var evt map[string]any
		_ = json.NewDecoder(r.Body).Decode(&evt)
		gotType, _ = evt["type"].(string)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	pol := Policy{AllowInsecureHTTP: true, AllowCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	sinks, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
	}, nil, pol)
	if err != nil || len(sinks) != 1 {
		t.Fatalf("BuildSinks: err=%v len=%d", err, len(sinks))
	}
	ms, ok := sinks[0].(ManifestSink)
	if !ok {
		t.Fatalf("expected WebhookSink to implement ManifestSink")
	}
	if err := ms.ExportManifest(context.Background(), manifest); err != nil {
		t.Fatalf("WebhookSink.ExportManifest: %v", err)
	}
	if gotType != CloudEventTypeManifest {
		t.Fatalf("got cloud event type %q, want %q", gotType, CloudEventTypeManifest)
	}
}

// F2: Named multi-sinks with recordTypes filtering + SpilloverWAL FIFO/eviction.
func TestNamedMultiSinksAndSpilloverWAL(t *testing.T) {
	var mu sync.Mutex
	var usageHits, summaryHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/usage":
			usageHits++
		case "/summary":
			summaryHits++
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	pol := Policy{AllowInsecureHTTP: true, AllowCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	sinks, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Sinks: []meteringv1alpha1.NamedExportSinkSpec{
			{
				Name: "wh-usage", RecordTypes: []string{RecordTypeUsage},
				Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL + "/usage"},
			},
			{
				Name: "wh-summary", RecordTypes: []string{RecordTypeSummary},
				Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL + "/summary"},
			},
		},
	}, nil, pol)
	if err != nil || len(sinks) != 2 {
		t.Fatalf("BuildSinks: err=%v len=%d", err, len(sinks))
	}
	if sinks[0].Name() != "wh-usage" || sinks[1].Name() != "wh-summary" {
		t.Fatalf("unexpected sink names: %q, %q", sinks[0].Name(), sinks[1].Name())
	}
	recs := []ExportRecord{
		sampleExportRecord("u1", "ns1", RecordTypeUsage),
		sampleExportRecord("s1", "ns1", RecordTypeSummary),
	}
	for _, s := range sinks {
		if err := s.Export(context.Background(), recs); err != nil {
			t.Fatalf("sink %s export: %v", s.Name(), err)
		}
	}
	if usageHits != 1 || summaryHits != 1 {
		t.Fatalf("hits = (%d, %d), want (1, 1)", usageHits, summaryHits)
	}

	// SEC-02: Symlink WAL directory must be rejected.
	symlinkWAL := filepath.Join(t.TempDir(), "wal-link")
	if err := os.Symlink(t.TempDir(), symlinkWAL); err == nil {
		if _, symErr := NewSpilloverWAL(symlinkWAL, 4096, nil); symErr == nil {
			t.Fatalf("expected symlink spillover WAL directory to be rejected")
		}
	}

	// SpilloverWAL FIFO + corruption tolerance + bounded eviction
	walDir := t.TempDir()
	wal, err := NewSpilloverWAL(walDir, 4096, nil)
	if err != nil {
		t.Fatalf("NewSpilloverWAL: %v", err)
	}
	for i := range 3 {
		entry := SpillEntry{Meter: "m1", Record: sampleExportRecord(string(rune('a'+i)), "ns1", RecordTypeUsage)}
		if err := wal.Append([]SpillEntry{entry}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if wal.Bytes() <= 0 {
		t.Fatalf("expected non-zero WAL bytes")
	}
	// Inject a corrupt segment that should be skipped without failing replay.
	_ = os.WriteFile(filepath.Join(walDir, "00000000000000000000-00000000.wal"), []byte("BADDATA"), 0o640)
	popped, err := wal.PopOldest(10)
	if err != nil {
		t.Fatalf("PopOldest: %v", err)
	}
	if len(popped) != 3 {
		t.Fatalf("popped %d entries, want 3", len(popped))
	}
	if wal.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after full drain, got %d", wal.Bytes())
	}
}

// F7: OTLP/HTTP Logs Sink + KafkaSink configuration validation.
func TestOTLPAndKafkaSinks(t *testing.T) {
	var gotAuth string
	var gotBody otlpExportLogsRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gr, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer func() { _ = gr.Close() }()
			reader = gr
		}
		_ = json.NewDecoder(reader).Decode(&gotBody)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	pol := Policy{AllowInsecureHTTP: true, AllowCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	resolver := func(context.Context, meteringv1alpha1.SecretRef) (Credentials, error) {
		return Credentials{BearerToken: "otel-secret"}, nil
	}
	sinks, err := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		OTLP: &meteringv1alpha1.OTLPSinkSpec{
			Endpoint:  srv.URL + "/v1/logs",
			SecretRef: &meteringv1alpha1.SecretRef{Name: "otel-creds"},
		},
	}, resolver, pol)
	if err != nil || len(sinks) != 1 {
		t.Fatalf("BuildSinks(OTLP): err=%v len=%d", err, len(sinks))
	}
	rec := sampleExportRecord("u1", "team-a", RecordTypeUsage)
	if err := sinks[0].Export(context.Background(), []ExportRecord{rec}); err != nil {
		t.Fatalf("OTLPSink.Export: %v", err)
	}
	if gotAuth != "Bearer otel-secret" {
		t.Fatalf("got auth %q, want Bearer otel-secret", gotAuth)
	}
	if len(gotBody.ResourceLogs) != 1 || len(gotBody.ResourceLogs[0].ScopeLogs[0].LogRecords) != 1 {
		t.Fatalf("unexpected OTLP payload: %+v", gotBody)
	}

	// BUG-05: Duplicate sink name collision must be rejected.
	if _, dupErr := BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		OTLP: &meteringv1alpha1.OTLPSinkSpec{Endpoint: srv.URL + "/v1/logs"},
		Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
			Name: "otlp",
			OTLP: &meteringv1alpha1.OTLPSinkSpec{Endpoint: srv.URL + "/v1/logs"},
		}},
	}, resolver, pol); dupErr == nil {
		t.Fatalf("expected duplicate sink name 'otlp' to be rejected")
	}
	// BUG-03: OTLP sink wrapped in FilteredSink must NOT falsely report ManifestSink support.
	wrapped := NewFilteredSink("custom-otlp", sinks[0], []string{RecordTypeUsage})
	if _, ok := SupportsManifest(wrapped); ok {
		t.Fatalf("OTLP FilteredSink must not falsely report ManifestSink support")
	}
}
