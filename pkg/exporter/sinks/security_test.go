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

package sinks

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	relOutside    = "../outside"
	missingSecret = "missing"
)

func TestSecretRefCannotCrossNamespaces(t *testing.T) {
	typ := reflect.TypeFor[meteringv1alpha1.SecretRef]()
	if typ.NumField() != 1 || typ.Field(0).Name != "Name" {
		t.Fatalf("SecretRef must only carry Name (controller namespace implied), got %d fields", typ.NumField())
	}
}

func TestCredentialsOnlyDedicatedKeys(t *testing.T) {
	creds := CredentialsFromSecretData(map[string][]byte{
		saKeyToken:    []byte("generic-token"),
		"accessKeyID": []byte("alias"),
	})
	if creds != (Credentials{}) {
		t.Fatalf("generic token/alias keys must be ignored, got %v", creds)
	}
	creds = CredentialsFromSecretData(map[string][]byte{
		secretKeyBearerToken: []byte(" b \n"), secretKeyHMACSecret: []byte("h"), secretKeyAccessKeyID: []byte("a"),
		secretKeySecretAccessKey: []byte("s"), secretKeySessionToken: []byte("t"),
	})
	want := Credentials{BearerToken: "b", HMACSecret: "h", AccessKeyID: "a", SecretAccessKey: "s", SessionToken: "t"}
	if creds != want {
		t.Fatalf("CredentialsFromSecretData = %#v", creds)
	}
	if s := fmt.Sprintf("%v %#v %+v", creds, creds, creds); strings.Contains(s, "b\"") || strings.Contains(s, "=s") {
		t.Fatalf("credentials leak through formatting: %s", s)
	}
	saToken := map[string][]byte{
		saKeyCACert: []byte("ca"), saKeyNamespace: []byte("kube-system"),
		saKeyToken: []byte("sa"), secretKeyBearerToken: []byte("x"),
	}
	if CredentialsFromSecretData(saToken) != (Credentials{}) {
		t.Fatal("service-account token secret data must yield no credentials")
	}
}

func TestCachingSecretResolverSingleflightAndScopeIsolation(t *testing.T) {
	var calls atomic.Int32
	gate := make(chan struct{})
	data := map[string]map[string][]byte{
		"ok":          {secretKeyBearerToken: []byte("tok")},
		"sa":          {saKeyCACert: []byte("c"), saKeyNamespace: []byte("n"), saKeyToken: []byte("t")},
		missingSecret: nil,
	}
	fetch := func(_ context.Context, req SecretRequest) (map[string][]byte, error) {
		n := calls.Add(1)
		if req.Name == "sf" && n == 1 {
			<-gate
		}
		if req.Name == missingSecret {
			return nil, errors.New("not found")
		}
		if req.Name == "sf" {
			return map[string][]byte{secretKeyBearerToken: []byte("sf-tok")}, nil
		}
		return data[req.Name], nil
	}
	resolve := NewCachingSecretResolver(fetch, time.Minute)
	ctx := context.Background()

	// Singleflight collapses concurrent misses for the same key into 1 fetch.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			c, err := resolve(ctx, SecretRequest{Name: "sf", MeterName: "m1", TargetHosts: []string{"a.example.com"}})
			if err != nil || c.BearerToken != "sf-tok" {
				t.Errorf("singleflight resolve = (%v, %v)", c, err)
			}
		})
	}
	time.Sleep(10 * time.Millisecond)
	close(gate)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("expected 1 singleflight fetch, got %d", calls.Load())
	}

	// Different meterName uses a separate cache key so AUTH-02 per-meter authorization is never bypassed.
	if _, err := resolve(ctx, SecretRequest{
		Name: "sf", MeterName: "m2", TargetHosts: []string{"a.example.com"},
	}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected separate cache entry for meter m2, got %d calls", calls.Load())
	}

	if _, err := resolve(ctx, SecretRequest{Name: "sa"}); err == nil || !strings.Contains(err.Error(), "service-account") {
		t.Fatalf("service-account token secret must be refused, got %v", err)
	}
	for range 2 {
		if _, err := resolve(ctx, SecretRequest{Name: missingSecret}); err == nil {
			t.Fatal("expected error")
		}
	}
	if _, err := resolve(ctx, SecretRequest{}); err == nil {
		t.Fatal("empty name must fail")
	}

	// Bounded cache size & TTL expiry.
	c := newRawSecretCache(fetch, time.Second)
	for i := range maxSecretCacheEntries * 2 {
		_, _ = c.get(ctx, SecretRequest{Name: fmt.Sprintf("s-%d", i)})
	}
	if len(c.entries) > maxSecretCacheEntries {
		t.Fatalf("cache grew to %d entries", len(c.entries))
	}
	now := time.Now()
	c.now = func() time.Time { return now }
	before := calls.Load()
	_, _ = c.get(ctx, SecretRequest{Name: "ok"})
	c.now = func() time.Time { return now.Add(2 * time.Second) }
	_, _ = c.get(ctx, SecretRequest{Name: "ok"})
	if calls.Load()-before != 2 {
		t.Fatalf("expired entry must be refetched, calls delta = %d", calls.Load()-before)
	}
}

func TestBuildRejectsUnsafeConfiguration(t *testing.T) {
	ctx := context.Background()
	webhook := func(u string, headers map[string]string) *meteringv1alpha1.ExportSpec {
		return &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: u, Headers: headers}}
	}
	cases := map[string]struct {
		spec   *meteringv1alpha1.ExportSpec
		policy Policy
	}{
		"http-default": {webhook("http://ingest.example.com/", nil), Policy{}},
		"userinfo":     {webhook("https://user:pass@ingest.example.com/", nil), Policy{}},
		"ftp":          {webhook("ftp://ingest.example.com/", nil), Policy{}},
		"s3-http-endpoint": {&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint: "http://minio:9000", Bucket: testBucket, SecretRef: &meteringv1alpha1.SecretRef{Name: "x"},
		}}, Policy{}},
		"s3-bucket-injection": {&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint: testS3Endpoint, Bucket: "evil.com#", SecretRef: &meteringv1alpha1.SecretRef{Name: "x"},
		}}, Policy{}},
		"s3-missing-auth": {&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint: testS3Endpoint, Bucket: testBucket,
		}}, Policy{}},
		"file-disabled": {&meteringv1alpha1.ExportSpec{File: &meteringv1alpha1.FileSinkSpec{Directory: "out"}}, Policy{}},
		"file-abs": {&meteringv1alpha1.ExportSpec{File: &meteringv1alpha1.FileSinkSpec{Directory: "/etc"}},
			Policy{FileRoot: t.TempDir()}},
		"file-dotdot": {&meteringv1alpha1.ExportSpec{File: &meteringv1alpha1.FileSinkSpec{Directory: "a/../../b"}},
			Policy{FileRoot: t.TempDir()}},
	}
	for _, h := range []string{
		"Authorization", "proxy-authorization", "COOKIE", "Set-Cookie", "Host",
		"x-metering-signature", "X-Metering-Timestamp",
		"True-Client-IP", "CF-Connecting-IP", "Proxy-Connection", "X-Azure-FDID",
		"X-Forwarded-For", "x-forwarded-host", "Metadata", "Metadata-Flavor", "X-Amz-Security-Token",
		"x-aws-ec2-metadata-token", "X-Google-Metadata-Request", "Bad Header", "X-Ok\r\nInjected",
	} {
		cases["header-"+h] = struct {
			spec   *meteringv1alpha1.ExportSpec
			policy Policy
		}{webhook("https://ingest.example.com/", map[string]string{h: "v"}), Policy{}}
	}
	cases["header-value-crlf"] = struct {
		spec   *meteringv1alpha1.ExportSpec
		policy Policy
	}{webhook("https://ingest.example.com/", map[string]string{"X-Ok": "a\r\nB: c"}), Policy{}}

	for name, tc := range cases {
		_, err := BuildSinksFromExportSpec(ctx, testMeterRef, tc.spec, staticResolver(nil), nil, tc.policy)
		var ee *ExportError
		if !errors.As(err, &ee) || (ee.Class != ClassConfig && ee.Class != ClassCredentials) {
			t.Errorf("%s: expected config/credentials error, got %v", name, err)
		}
	}

	ok, err := BuildSinksFromExportSpec(ctx, testMeterRef,
		webhook("http://ingest.example.com/", map[string]string{"X-Env": "a"}),
		nil, nil, Policy{AllowInsecureHTTP: true})
	if err != nil || len(ok) != 1 {
		t.Fatalf("http allowed by policy: %v", err)
	}
}

func TestTransportsArePooled(t *testing.T) {
	spec := &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: "https://a.example.com"}}
	a := buildSingleSink(t, spec, nil, loopbackPolicy).(*WebhookSink)
	b := buildSingleSink(t, spec, nil, loopbackPolicy).(*WebhookSink)
	if a.client.Transport != b.client.Transport {
		t.Fatal("sinks with the same policy must share one transport")
	}
	spec.Webhook.InsecureSkipVerify = true
	c := buildSingleSink(t, spec, nil, loopbackPolicy).(*WebhookSink)
	if c.client.Transport == a.client.Transport {
		t.Fatal("insecureSkipVerify must use a distinct transport")
	}
	tr := a.client.Transport.(*http.Transport)
	if tr.Proxy != nil || tr.TLSClientConfig.MinVersion < 0x0303 {
		t.Fatal("transport must disable env proxies and require TLS >= 1.2")
	}
}

func TestEgressBlocksInternalDestinations(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)

	targets := []string{
		"http://127.0.0.1:" + port + "/",
		"http://localhost:" + port + "/",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::ffff:169.254.169.254]/",
		"http://[fd00:ec2::254]/",
		"http://[::1]:" + port + "/",
		"http://0.0.0.0:" + port + "/",
		"http://10.0.0.1/",
		"http://192.168.1.1/",
		"http://100.100.100.200/",
		"http://[64:ff9b::a9fe:a9fe]/",
	}
	for _, target := range targets {
		sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL: target,
		}}, nil, Policy{AllowInsecureHTTP: true})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := sink.Export(ctx, []exporter.ExportRecord{sampleUsageRecord()})
		cancel()
		if got := SanitizeError(SinkWebhook, err); got != "webhook export failed: destination blocked by egress policy" {
			t.Errorf("%s: SanitizeError = %q (err=%v)", target, got, err)
		}
	}
}

func TestEgressAllowCIDRsReallowsAndRedirectBlocked(t *testing.T) {
	cap := &captureServer{}
	srv := httptest.NewServer(cap.handler())
	defer srv.Close()
	spec := &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL}}

	blocked := buildSingleSink(t, spec, nil, Policy{AllowInsecureHTTP: true})
	if err := blocked.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err == nil {
		t.Fatal("loopback must be blocked without AllowCIDRs")
	}
	allowed := buildSingleSink(t, spec, nil, loopbackPolicy)
	if err := allowed.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("AllowCIDRs must re-allow loopback: %v", err)
	}

	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
		URL: redirector.URL, SecretRef: webhookRef(),
	}}, staticResolver(webhookSecretData()), loopbackPolicy)
	err := sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()})
	if got := SanitizeError(SinkWebhook, err); got != "webhook export failed: status 307" || hits.Load() != 0 {
		t.Fatalf("redirect handling failed: sanitized=%q hits=%d", got, hits.Load())
	}
}

func TestSanitizeErrorAndEOFClassification(t *testing.T) {
	secretURL := "https://user:pw@internal.corp.example:8443/path?token=QS"
	u, _ := url.Parse(secretURL)
	if got := ClassifyError(io.EOF); got != ClassNetwork {
		t.Fatalf("ClassifyError(io.EOF) = %q, want %q", got, ClassNetwork)
	}
	if got := ClassifyError(io.ErrUnexpectedEOF); got != ClassNetwork {
		t.Fatalf("ClassifyError(io.ErrUnexpectedEOF) = %q, want %q", got, ClassNetwork)
	}
	errs := []error{
		&ExportError{Sink: SinkWebhook, Class: ClassStatus, StatusCode: 500, Detail: secretURL + " body=SECRET"},
		transportError(SinkWebhook, u, &url.Error{Op: "Post", URL: secretURL, Err: context.DeadlineExceeded}),
		transportError(SinkS3, u, &url.Error{Op: "Put", URL: secretURL,
			Err: &net.DNSError{Err: "no such host", Name: "internal.corp.example"}}),
		fmt.Errorf("wrapped: %w", &net.OpError{Op: "dial", Net: "tcp",
			Addr: &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 80}, Err: errEgressBlocked}),
		errors.New("raw failure mentioning " + secretURL + " and SECRET body"),
	}
	for _, sink := range []string{SinkWebhook, SinkS3, SinkFile, "https://evil.example/?x=1"} {
		for _, err := range errs {
			got := SanitizeError(sink, err)
			for _, leak := range []string{"http", "internal.corp", "10.1.2.3", "token", "QS", "SECRET", "pw", "evil", "8443"} {
				if strings.Contains(got, leak) {
					t.Fatalf("SanitizeError(%q, %v) = %q leaks %q", sink, err, got, leak)
				}
			}
		}
	}
}

func TestFileSinkSymlinkEscapeBlocked(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{root, outside} {
		if err := os.Mkdir(d, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outside, filepath.Join(root, "abs-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(relOutside, filepath.Join(root, "rel-link")); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"abs-link", "rel-link", "rel-link/sub"} {
		sink, err := buildFileSinkForTest(t, root, dir, meteringv1alpha1.ExportFormatJSON)
		if err != nil {
			t.Fatalf("build %s: %v", dir, err)
		}
		if err := sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err == nil {
			t.Errorf("%s: symlink escape must fail", dir)
		}
	}
	if files := listFiles(t, outside); len(files) != 0 {
		t.Fatalf("files escaped the root: %v", files)
	}
}

func FuzzExportURLAndSSRF(f *testing.F) {
	f.Add(uint32(0xA9FEA9FE), []byte{0xfd, 0, 0x0e, 0xc2, 15: 0x54}, "169.254.169.254")
	f.Add(uint32(0x7F000001), []byte{15: 1}, "::ffff:127.0.0.1")
	f.Add(uint32(0x08080808), []byte{0x26, 0x06, 15: 1}, "2852039166")
	f.Add(uint32(0x0A000001), []byte{0xfe, 0x80, 15: 1}, "[fd00:ec2::254]:80")

	reference := mustCIDRs("0.0.0.0/8,10.0.0.0/8,100.64.0.0/10,127.0.0.0/8,169.254.0.0/16,172.16.0.0/12," +
		"192.168.0.0/16,224.0.0.0/4,240.0.0.0/4,::1/128,::/128,fc00::/7,fe80::/10,ff00::/8")
	inReference := func(ip netip.Addr) bool {
		for _, p := range reference {
			if p.Contains(ip.Unmap()) {
				return true
			}
		}
		return false
	}

	f.Fuzz(func(t *testing.T, v4 uint32, raw16 []byte, text string) {
		a4 := netip.AddrFrom4([4]byte{byte(v4 >> 24), byte(v4 >> 16), byte(v4 >> 8), byte(v4)})
		var b16 [16]byte
		copy(b16[10:], []byte{0xff, 0xff})
		b4 := a4.As4()
		copy(b16[12:], b4[:])
		mapped := netip.AddrFrom16(b16)
		nat64 := netip.AddrFrom16([16]byte{0, 0x64, 0xff, 0x9b, 12: b4[0], 13: b4[1], 14: b4[2], 15: b4[3]})

		if isDeniedIP(a4) != isDeniedIP(mapped) || isDeniedIP(a4) != isDeniedIP(nat64) {
			t.Fatalf("inconsistent classification for %s / %s / %s", a4, mapped, nat64)
		}
		if inReference(a4) && (!isDeniedIP(a4) || (Policy{}).allowsIP(mapped)) {
			t.Fatalf("%s is in a denied range but allowed", a4)
		}
		for _, s := range []string{strconv.FormatUint(uint64(v4), 10), text} {
			if ap, err := netip.ParseAddrPort(s); err == nil {
				_ = (Policy{}).dialControl("tcp", ap.String(), nil)
			}
			if ip, err := netip.ParseAddr(strings.Trim(s, "[]")); err == nil && inReference(ip) && !isDeniedIP(ip) {
				t.Fatalf("%q parsed to %s in a denied range but allowed", s, ip)
			}
		}
		if len(raw16) >= 16 {
			ip6 := netip.AddrFrom16([16]byte(raw16[:16]))
			if inReference(ip6) && !isDeniedIP(ip6) {
				t.Fatalf("%s is in a denied range but allowed", ip6)
			}
			err := (Policy{}).dialControl("tcp", netip.AddrPortFrom(ip6, 443).String(), nil)
			if (err == nil) == isDeniedIP(ip6) {
				t.Fatalf("dialControl disagrees with isDeniedIP for %s", ip6)
			}
		}
	})
}

func FuzzFileSinkSandbox(f *testing.F) {
	for _, seed := range [][2]string{
		{"exports", relOutside}, {"link", relOutside}, {"link/sub", "/"}, {relOutside, "x"},
		{"/abs", "x"}, {"a/../../outside", "x"}, {"link/../..", "../../"}, {"./a//b", "link"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, dir, linkTarget string) {
		base := t.TempDir()
		root := filepath.Join(base, "root")
		outside := filepath.Join(base, "outside")
		if err := os.Mkdir(root, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(outside, 0o750); err != nil {
			t.Fatal(err)
		}
		_ = os.Symlink(linkTarget, filepath.Join(root, "link"))
		_ = os.Symlink(outside, filepath.Join(root, "abs"))

		sink, err := buildFileSinkForTest(t, root, dir, meteringv1alpha1.ExportFormatJSON)
		if err != nil {
			return
		}
		fs := sink.(*FileSink)
		if !filepath.IsLocal(fs.directory) {
			t.Fatalf("accepted non-local directory %q", fs.directory)
		}
		_ = sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()})
		if files := listFiles(t, outside); len(files) != 0 {
			t.Fatalf("dir=%q link=%q escaped root: %v", dir, linkTarget, files)
		}
	})
}

func BenchmarkBatchExporter10000Records(b *testing.B) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	resolve := staticResolver(map[string][]byte{secretKeyHMACSecret: []byte(testHMAC)})
	ref := meteringv1alpha1.SecretRef{Name: testSecretName}
	sink := buildSingleSink(b, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
		URL: srv.URL, SecretRef: &ref, InsecureSkipVerify: true,
	}}, resolve, Policy{AllowCIDRs: mustCIDRs("127.0.0.0/8, ::1/128")})
	records := recordsN(10000)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	n := 0
	for b.Loop() {
		if err := sink.Export(ctx, records); err != nil {
			b.Fatal(err)
		}
		n++
	}
	b.ReportMetric(float64(n*len(records))/time.Since(start).Seconds(), "records/s")
}

func BenchmarkOTLPSink1000Records(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sink := buildSingleSink(b, &meteringv1alpha1.ExportSpec{OTLP: &meteringv1alpha1.OTLPSinkSpec{
		Endpoint: srv.URL + "/v1/logs", Compression: meteringv1alpha1.ExportCompressionNone,
	}}, nil, loopbackPolicy)
	records := recordsN(1000)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := sink.Export(ctx, records); err != nil {
			b.Fatal(err)
		}
	}
}
