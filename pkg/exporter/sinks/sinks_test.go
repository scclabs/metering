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
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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
	testClusterName = "prod-cluster"
	testNamespace   = "team-a"
	testMeterRef    = "cluster-meter"
	testBucket      = "metering-archive"
	testAccessKey   = "AKIAIOSFODNN7EXAMPLE"
	testSecretKey   = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	testSecretName  = "export-creds"
	testBearer      = "secret-bearer-token"
	testHMAC        = "secret-hmac-key"
	testGPUKey      = "nvidia.com/gpu"
	testRDMAKey     = "rdma/hca"
	testS3Endpoint  = "https://s3.example.com"
)

var loopbackPolicy = Policy{
	AllowInsecureHTTP: true,
	AllowCIDRs:        mustCIDRs("127.0.0.0/8, ::1/128"),
}

func mustCIDRs(raw string) []netip.Prefix {
	p, err := ParseCIDRList(raw)
	if err != nil {
		panic(err)
	}
	return p
}

func sampleUsageRecord() exporter.ExportRecord {
	wStart := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	wEnd := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	aStart, aEnd := wStart, wEnd
	return exporter.ExportRecord{
		RecordType:  exporter.RecordTypeUsage,
		UID:         "uid-rusage-001",
		Name:        "cluster-meter-pod-trainer-0-abc123-202612071000",
		Namespace:   testNamespace,
		ClusterName: testClusterName,
		MeterRef:    testMeterRef,
		ResourceRef: exporter.ObjectReference{APIVersion: "v1", Kind: "Pod", Name: "trainer-0", UID: "uid-pod-001"},
		WorkloadRef: exporter.ObjectReference{
			APIVersion: "apps/v1", Kind: "Deployment", Name: "llm-trainer", UID: "uid-deploy-001",
		},
		WindowStart:   wStart,
		WindowEnd:     wEnd,
		ActiveStart:   &aStart,
		ActiveEnd:     &aEnd,
		ActiveSeconds: 3600,
		Requests:      map[string]string{"cpu": "1", "memory": "2Gi"},
		Usage: exporter.UsageQuantities{
			CPUMilliCoreSeconds:         3600000,
			MemoryByteSeconds:           2 * 1073741824 * 3600,
			EphemeralStorageByteSeconds: 1073741824 * 1800,
			StorageByteSeconds:          10 * 1073741824 * 3600,
			SnapshotStorageByteSeconds:  5 * 1073741824 * 3600,
			ExtendedSeconds:             map[string]int64{testGPUKey: 7200, testRDMAKey: 3600},
		},
		Dimensions: map[string]string{"org": "ai-lab", "tier": "gpu"},
		ExportedAt: wEnd.Add(5 * time.Second),
	}
}

func recordsN(n int) []exporter.ExportRecord {
	out := make([]exporter.ExportRecord, n)
	base := sampleUsageRecord()
	for i := range out {
		rec := base
		rec.UID = fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
		rec.Name = fmt.Sprintf("usage-%d", i)
		out[i] = rec
	}
	return out
}

func webhookRef() *meteringv1alpha1.SecretRef {
	ref := meteringv1alpha1.SecretRef{Name: testSecretName}
	return &ref
}

func webhookSecretData() map[string][]byte {
	return map[string][]byte{secretKeyBearerToken: []byte(testBearer), secretKeyHMACSecret: []byte(testHMAC)}
}

func staticResolver(data map[string][]byte) SecretResolverFunc {
	return func(context.Context, SecretRequest) (Credentials, error) {
		return CredentialsFromSecretData(data), nil
	}
}

func buildSingleSink(t testing.TB, spec *meteringv1alpha1.ExportSpec, resolve SecretResolverFunc, p Policy) Sink {
	t.Helper()
	built, err := BuildSinksFromExportSpec(context.Background(), testMeterRef, spec, resolve, nil, p)
	if err != nil {
		t.Fatalf("BuildSinksFromExportSpec: %v", err)
	}
	if len(built) != 1 {
		t.Fatalf("got %d sinks, want 1", len(built))
	}
	return built[0]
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

func (c *captureServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.reqs = append(c.reqs, capturedRequest{
			header: r.Header.Clone(), host: r.Host, path: r.URL.EscapedPath(), body: body,
		})
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
}

func (c *captureServer) requests() []capturedRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]capturedRequest(nil), c.reqs...)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func verifySigV4Request(t *testing.T, req *http.Request, body []byte, wantAccessKey, secretKey, wantRegion string) {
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
	dateStamp := amzDate[:8]
	scope := dateStamp + "/" + wantRegion + "/" + s3ServiceName + "/" + sigV4Terminator
	if credVal != wantAccessKey+"/"+scope {
		t.Fatalf("Credential = %q, want %q", credVal, wantAccessKey+"/"+scope)
	}
	sum := sha256.Sum256(body)
	wantHash := hex.EncodeToString(sum[:])
	if gotHash := req.Header.Get(headerAmzContentSHA256); gotHash != wantHash {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", gotHash, wantHash)
	}
	signedList := strings.Split(signedVal, ";")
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

func TestWebhookSinkSingleBatchContentTypesTimestampHMACAndDynamicRotation(t *testing.T) {
	cap := &captureServer{}
	srv := httptest.NewServer(cap.handler())
	defer srv.Close()

	var currentToken atomic.Value
	currentToken.Store(testBearer)
	var dynamicResolve SecretResolverFunc = func(context.Context, SecretRequest) (Credentials, error) {
		return Credentials{BearerToken: currentToken.Load().(string), HMACSecret: testHMAC}, nil
	}

	build := func(format meteringv1alpha1.ExportFormat) Sink {
		return buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:       srv.URL + "/ingest",
			Format:    format,
			Headers:   map[string]string{"X-Env": "prod"},
			SecretRef: webhookRef(),
		}}, dynamicResolve, loopbackPolicy)
	}

	rec := sampleUsageRecord()
	zero := exporter.ExportRecord{RecordType: exporter.RecordTypeUsage, Name: "zero"}
	for _, tc := range []struct {
		name     string
		format   meteringv1alpha1.ExportFormat
		records  []exporter.ExportRecord
		wantCT   string
		wantPost bool
		array    bool
	}{
		{
			"json-single", meteringv1alpha1.ExportFormatJSON,
			[]exporter.ExportRecord{rec}, exporter.ContentTypeJSON, true, false,
		},
		{"json-batch", meteringv1alpha1.ExportFormatJSON, recordsN(3), exporter.ContentTypeJSON, true, true},
		{
			"ce-single", meteringv1alpha1.ExportFormatCloudEvents,
			[]exporter.ExportRecord{rec}, exporter.ContentTypeCloudEvents, true, false,
		},
		{"ce-batch", meteringv1alpha1.ExportFormatCloudEvents, recordsN(2), exporter.ContentTypeCloudEventsBatch, true, true},
		{
			"focus-single", meteringv1alpha1.ExportFormatFOCUS,
			[]exporter.ExportRecord{rec}, exporter.ContentTypeJSON, true, true,
		},
		{"focus-zero-single", meteringv1alpha1.ExportFormatFOCUS, []exporter.ExportRecord{zero}, "", false, true},
		{"empty", meteringv1alpha1.ExportFormatJSON, nil, "", false, false},
	} {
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
			ts := got.header.Get(headerMeteringTS)
			if ts == "" {
				t.Fatalf("missing X-Metering-Timestamp header (VULN-05)")
			}
			if got.header.Get(headerMeteringSig) != ComputeHMACSignature(ts, got.body, testHMAC) {
				t.Errorf("timestamp-bound HMAC signature mismatch")
			}
			if got.header.Get("X-Env") != "prod" {
				t.Errorf("custom header missing")
			}
			if isArray := bytes.HasPrefix(got.body, []byte("[")); isArray != tc.array {
				t.Errorf("array payload = %v, want %v", isArray, tc.array)
			}
			if !json.Valid(got.body) {
				t.Errorf("invalid JSON payload: %s", got.body)
			}
		})
	}

	// ADD-01: Dynamic credential rotation takes effect on the next Export without rebuilding the sink.
	wh := build(meteringv1alpha1.ExportFormatJSON)
	currentToken.Store("rotated-bearer-v2")
	before := len(cap.requests())
	if err := wh.Export(context.Background(), []exporter.ExportRecord{rec}); err != nil {
		t.Fatalf("rotated Export: %v", err)
	}
	if got := cap.requests()[before].header.Get(headerAuthorization); got != "Bearer rotated-bearer-v2" {
		t.Fatalf("dynamic rotation failed: got Authorization=%q", got)
	}
}

func TestWebhookSinkChunksLargeBatchesAndRetryAfter(t *testing.T) {
	cap := &captureServer{}
	srv := httptest.NewServer(cap.handler())
	defer srv.Close()
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL}},
		nil, loopbackPolicy)

	t.Run("record-limit", func(t *testing.T) {
		before := len(cap.requests())
		tiny := make([]exporter.ExportRecord, maxBatchRecords+1)
		for i := range tiny {
			tiny[i] = exporter.ExportRecord{RecordType: exporter.RecordTypeUsage, Name: strconv.Itoa(i)}
		}
		if err := sink.Export(context.Background(), tiny); err != nil {
			t.Fatalf("Export: %v", err)
		}
		reqs := cap.requests()[before:]
		if len(reqs) != 2 {
			t.Fatalf("got %d POSTs, want 2", len(reqs))
		}
	})

	t.Run("retry-after-429", func(t *testing.T) {
		rlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "12")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer rlSrv.Close()
		rlSink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: rlSrv.URL}},
			nil, loopbackPolicy)
		err := rlSink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()})
		if got := RetryAfterFrom(err); got != 12*time.Second {
			t.Fatalf("RetryAfterFrom = %v, want 12s (err=%v)", got, err)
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
	err := sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()})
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
			srv := httptest.NewServer(cap.handler())
			defer srv.Close()

			resolve := staticResolver(map[string][]byte{
				secretKeyAccessKeyID: []byte(testAccessKey), secretKeySecretAccessKey: []byte(testSecretKey),
				secretKeySessionToken: []byte("session-value"),
			})
			sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
				Endpoint:    srv.URL,
				Bucket:      testBucket,
				Prefix:      "/exports/v1/",
				SecretRef:   &meteringv1alpha1.SecretRef{Name: testSecretName},
				Compression: compression,
			}}, resolve, loopbackPolicy)

			recs := recordsN(3)
			reversed := []exporter.ExportRecord{recs[2], recs[1], recs[0]}
			for _, batch := range [][]exporter.ExportRecord{recs, reversed} {
				if err := sink.Export(context.Background(), batch); err != nil {
					t.Fatalf("Export: %v", err)
				}
			}
			reqs := cap.requests()
			if len(reqs) != 2 {
				t.Fatalf("got %d PUTs, want 2", len(reqs))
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

func TestS3SinkWebIdentitySTSExchangeAndCaching(t *testing.T) {
	// ADD-04: Pure-Go STS AssumeRoleWithWebIdentity exchanges projected JWT and caches credentials.
	var stsCalls atomic.Int32
	exp := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stsCalls.Add(1)
		_ = r.ParseForm()
		if r.FormValue("Action") != "AssumeRoleWithWebIdentity" || r.FormValue("WebIdentityToken") != "jwt-token-xyz" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse>
			<AssumeRoleWithWebIdentityResult>
				<Credentials>
					<AccessKeyId>ASIASTSKEY123</AccessKeyId>
					<SecretAccessKey>sts-secret-key-456</SecretAccessKey>
					<SessionToken>sts-session-token-789</SessionToken>
					<Expiration>%s</Expiration>
				</Credentials>
			</AssumeRoleWithWebIdentityResult>
		</AssumeRoleWithWebIdentityResponse>`, exp)
	}))
	defer stsSrv.Close()

	cap := &captureServer{}
	s3Srv := httptest.NewServer(cap.handler())
	defer s3Srv.Close()

	// Build S3Sink with WebIdentity and point provider.tokenRoot to a temp sandbox for unit testing.
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
		Endpoint: s3Srv.URL,
		Bucket:   testBucket,
		WebIdentity: &meteringv1alpha1.S3WebIdentitySpec{
			RoleARN:     "arn:aws:iam::123456789012:role/metering-exporter",
			TokenFile:   "/var/run/secrets/eks.amazonaws.com/serviceaccount/token",
			STSEndpoint: stsSrv.URL,
		},
	}}, nil, loopbackPolicy).(*S3Sink)

	tokenDir := t.TempDir()
	tokenSub := filepath.Join(tokenDir, "eks.amazonaws.com", "serviceaccount")
	if err := os.MkdirAll(tokenSub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tokenSub, "token"), []byte("jwt-token-xyz\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sink.sts.tokenRoot = tokenDir

	for range 2 {
		if err := sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
			t.Fatalf("S3 WebIdentity Export: %v", err)
		}
	}
	if stsCalls.Load() != 1 {
		t.Fatalf("expected STS exchange cached across 2 exports, got %d calls", stsCalls.Load())
	}
	reqs := cap.requests()
	if len(reqs) != 2 || reqs[0].header.Get(headerAmzSecurityToken) != "sts-session-token-789" {
		t.Fatalf("expected STS session token header on S3 PUT, got %v", reqs)
	}
}

func TestCustomCAAndMTLSTLSConfig(t *testing.T) {
	// ADD-01: Custom CA + mTLS via caSecretRef and tlsSecretRef verified end-to-end against TLS server.
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caCert, _ := x509.ParseCertificate(caDER)

	issue := func(sn int64, cn string, ext []x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(sn), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: ext,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		cPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		kDER, _ := x509.MarshalECPrivateKey(k)
		kPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDER})
		tc, err := tls.X509KeyPair(cPEM, kPEM)
		if err != nil {
			t.Fatal(err)
		}
		return tc, cPEM, kPEM
	}

	srvCert, _, _ := issue(2, "server", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	_, cliCertPEM, cliKeyPEM := issue(3, "metering-client", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)
	var gotClientCN string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			gotClientCN = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caPool,
	}
	srv.StartTLS()
	defer srv.Close()

	tlsResolve := func(_ context.Context, req SecretRequest) (TLSMaterial, error) {
		switch req.Name {
		case "ca-bundle":
			return TLSMaterial{CACertPEM: caPEM}, nil
		case "client-mtls":
			return TLSMaterial{ClientCertPEM: cliCertPEM, ClientKeyPEM: cliKeyPEM}, nil
		default:
			return TLSMaterial{}, fmt.Errorf("unexpected secret %q", req.Name)
		}
	}
	built, err := BuildSinksFromExportSpec(context.Background(), testMeterRef, &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:          srv.URL,
			CASecretRef:  &meteringv1alpha1.SecretRef{Name: "ca-bundle"},
			TLSSecretRef: &meteringv1alpha1.SecretRef{Name: "client-mtls"},
		},
	}, nil, tlsResolve, Policy{AllowCIDRs: mustCIDRs("127.0.0.0/8")})
	if err != nil || len(built) != 1 {
		t.Fatalf("BuildSinks(mTLS): %v", err)
	}
	if err := built[0].Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("mTLS Export failed: %v", err)
	}
	if gotClientCN != "metering-client" {
		t.Fatalf("server saw client CN=%q, want metering-client", gotClientCN)
	}
}

func TestS3SinkVirtualHostedStyleAndRegionalEndpoint(t *testing.T) {
	resolve := staticResolver(map[string][]byte{
		secretKeyAccessKeyID: []byte(testAccessKey), secretKeySecretAccessKey: []byte(testSecretKey),
	})
	sink := buildSingleSink(t, &meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
		Region:    "eu-west-1",
		Bucket:    testBucket,
		SecretRef: &meteringv1alpha1.SecretRef{Name: testSecretName},
	}}, resolve, Policy{}).(*S3Sink)

	var got *http.Request
	sink.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got = r
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	sink.now = func() time.Time { return time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC) }
	if err := sink.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if want := testBucket + ".s3.eu-west-1.amazonaws.com"; got.Host != want || got.URL.Scheme != schemeHTTPS {
		t.Fatalf("host = %q scheme=%q, want %q https", got.Host, got.URL.Scheme, want)
	}
	if !strings.Contains(got.Header.Get(headerAuthorization), "/eu-west-1/s3/aws4_request") {
		t.Fatalf("signing region not eu-west-1: %q", got.Header.Get(headerAuthorization))
	}

	_, err := BuildSinksFromExportSpec(context.Background(), testMeterRef,
		&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
			Bucket: testBucket, SecretRef: &meteringv1alpha1.SecretRef{Name: testSecretName},
		}}, resolve, nil, Policy{})
	if err == nil || !strings.Contains(err.Error(), "region is required") {
		t.Fatalf("expected region-required error, got %v", err)
	}
}

func TestS3SinkEndpointAddressingAndNameValidation(t *testing.T) {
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
	// VULN-05: Reject ".", ".foo", "foo.", "-foo", "foo-" bucket names.
	for _, bad := range []string{"", ".", "..", ".leading", "trailing.", "-lead", "trail-", "a..b"} {
		if isS3Name(bad, true) {
			t.Errorf("isS3Name(%q, true) = true, want false", bad)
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
		_, err := BuildSinksFromExportSpec(context.Background(), testMeterRef,
			&meteringv1alpha1.ExportSpec{S3: &meteringv1alpha1.S3SinkSpec{
				Endpoint: testS3Endpoint, Bucket: testBucket, SecretRef: &meteringv1alpha1.SecretRef{Name: testSecretName},
			}}, staticResolver(data), nil, Policy{})
		if err == nil || SanitizeError(SinkS3, err) != "s3 export failed: credentials unavailable" {
			t.Errorf("expected credentials error, got %v", err)
		}
	}
}

func buildFileSinkForTest(t testing.TB, root, dir string, format meteringv1alpha1.ExportFormat) (Sink, error) {
	t.Helper()
	built, err := BuildSinksFromExportSpec(context.Background(), testMeterRef, &meteringv1alpha1.ExportSpec{
		File: &meteringv1alpha1.FileSinkSpec{Directory: dir, Format: format},
	}, nil, nil, Policy{FileRoot: root})
	if err != nil {
		return nil, err
	}
	return built[0], nil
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

func TestFileSinkLayoutCompressionValidationAndManifests(t *testing.T) {
	root := t.TempDir()
	// Non-parquet zstd compression must be rejected at build time.
	if _, err := BuildSinksFromExportSpec(context.Background(), testMeterRef, &meteringv1alpha1.ExportSpec{
		File: &meteringv1alpha1.FileSinkSpec{
			Directory: "bad", Format: meteringv1alpha1.ExportFormatJSON, Compression: meteringv1alpha1.ExportCompressionZstd,
		},
	}, nil, nil, Policy{FileRoot: root}); err == nil {
		t.Fatalf("expected error for zstd compression on json file sink")
	}

	sink, err := buildFileSinkForTest(t, root, "exports", meteringv1alpha1.ExportFormatJSON)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	a := sampleUsageRecord()
	a.Namespace, a.Name, a.UID = "team", "a-foo", "6f1c2b3a-9d8e-4f00-a1b2-c3d4e5f60718"
	b := sampleUsageRecord()
	b.Namespace, b.Name, b.UID = "team-a", "foo", ""
	for range 2 {
		if err := sink.Export(context.Background(), []exporter.ExportRecord{a, b}); err != nil {
			t.Fatalf("Export: %v", err)
		}
	}
	files := listFiles(t, root)
	want := "exports/prod-cluster/team/resourceusage/20261207T100000Z/a-foo-6f1c2b3a9d8e4f00.jsonl"
	const otherTenant = "exports/prod-cluster/team-a/resourceusage/20261207T100000Z/foo-"
	if len(files) != 2 || files[0] != want || !strings.HasPrefix(files[1], otherTenant) {
		t.Fatalf("unexpected files: %v", files)
	}

	// Sub-hour WindowManifest delivery produces non-colliding files.
	fileSink := sink.(*FileSink)
	ws := a.WindowStart
	acc := exporter.NewManifestAccumulator(ws, ws.Add(15*time.Minute))
	acc.Add(a)
	m1 := acc.Build("prod-cluster", "m1", 0, 2, time.Now())
	if err := fileSink.ExportManifest(context.Background(), m1); err != nil {
		t.Fatalf("ExportManifest 1: %v", err)
	}
	acc2 := exporter.NewManifestAccumulator(ws.Add(15*time.Minute), ws.Add(30*time.Minute))
	acc2.Add(a)
	m2 := acc2.Build("prod-cluster", "m1", 0, 2, time.Now())
	if err := fileSink.ExportManifest(context.Background(), m2); err != nil {
		t.Fatalf("ExportManifest 2: %v", err)
	}
	var manifests int
	for _, f := range listFiles(t, root) {
		if strings.Contains(f, "_manifests") {
			manifests++
		}
	}
	if manifests != 2 {
		t.Fatalf("expected 2 distinct sub-hour manifests, got %d", manifests)
	}
}

func TestOTLPSinkRichAttributesAndZeroTimestampGuard(t *testing.T) {
	// ADD-05 + ROB-07: Zero-reflection OTLP emits extended/ephemeral/snapshot/workload/dimensions
	// attributes and never outputs negative UnixNano for zero timestamps.
	var gotAuth string
	var gotRaw []byte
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
		gotRaw, _ = io.ReadAll(reader)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	resolver := func(context.Context, SecretRequest) (Credentials, error) {
		return Credentials{BearerToken: "otel-secret"}, nil
	}
	built, err := BuildSinksFromExportSpec(context.Background(), testMeterRef, &meteringv1alpha1.ExportSpec{
		OTLP: &meteringv1alpha1.OTLPSinkSpec{
			Endpoint:  srv.URL + "/v1/logs",
			SecretRef: &meteringv1alpha1.SecretRef{Name: "otel-creds"},
		},
	}, resolver, nil, loopbackPolicy)
	if err != nil || len(built) != 1 {
		t.Fatalf("BuildSinks(OTLP): %v", err)
	}

	rec := sampleUsageRecord()
	rec.ExportedAt = time.Time{} // verify zero-timestamp guard
	if err := built[0].Export(context.Background(), []exporter.ExportRecord{rec}); err != nil {
		t.Fatalf("OTLPSink.Export: %v", err)
	}
	if gotAuth != "Bearer otel-secret" {
		t.Fatalf("got auth %q", gotAuth)
	}
	if !json.Valid(gotRaw) {
		t.Fatalf("OTLP produced invalid JSON: %s", string(gotRaw))
	}
	payload := string(gotRaw)
	for _, wantAttr := range []string{
		"metering.usage.ephemeral_storage_byte_seconds",
		"metering.usage.snapshot_storage_byte_seconds",
		"metering.usage.extended.nvidia.com/gpu",
		"metering.workload.kind",
		"metering.dimension.org",
	} {
		if !strings.Contains(payload, wantAttr) {
			t.Errorf("OTLP payload missing attribute %q:\n%s", wantAttr, payload)
		}
	}
	if strings.Contains(payload, `"observedTimeUnixNano":"-`) {
		t.Fatalf("OTLP emitted negative observedTimeUnixNano for zero ExportedAt: %s", payload)
	}

	// BUG-03: Nested FilteredSink around OTLP must NOT report ManifestSink support.
	wrapped := NewFilteredSink("outer", NewFilteredSink("inner", built[0], []string{exporter.RecordTypeUsage}), nil)
	if _, ok := SupportsManifest(wrapped); ok {
		t.Fatalf("OTLP nested FilteredSink must not report ManifestSink")
	}
}

func TestSpilloverWALTwoPhasePeekAckAndDonePersistence(t *testing.T) {
	// ADD-03 + ROB-03: PeekOldest must NOT delete segments until Ack; Done sink names survive disk roundtrip;
	// orphan .tmp files cleaned on startup; corrupt segments quarantined cleanly.
	walDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(walDir, ".orphan.1234.tmp"), []byte("junk"), 0o600)

	var droppedCount atomic.Int32
	wal, err := NewSpilloverWAL(walDir, 64<<10, func(n int) { droppedCount.Add(int32(n)) })
	if err != nil {
		t.Fatalf("NewSpilloverWAL: %v", err)
	}
	if _, err := os.Stat(filepath.Join(walDir, ".orphan.1234.tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected orphan .tmp to be cleaned on startup")
	}

	rec := sampleUsageRecord()
	if err := wal.Append([]SpillEntry{{Meter: "m1", Record: rec, Done: []string{"s3"}}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if wal.Bytes() <= 0 {
		t.Fatalf("expected positive WAL bytes")
	}

	// Peek twice without Ack -> segment MUST remain durable!
	b1, err := wal.PeekOldest(5)
	if err != nil || len(b1) != 1 || len(b1[0].Entries) != 1 {
		t.Fatalf("PeekOldest 1 = (%+v, %v)", b1, err)
	}
	if !slices.Equal(b1[0].Entries[0].Done, []string{"s3"}) {
		t.Fatalf("Done slice lost across WAL roundtrip: %+v", b1[0].Entries[0].Done)
	}
	b2, err := wal.PeekOldest(5)
	if err != nil || len(b2) != 1 {
		t.Fatalf("PeekOldest 2 must still see unacked segment, got len=%d err=%v", len(b2), err)
	}

	// Ack deletes the segment and brings Bytes back to 0.
	if err := wal.Ack([]string{b1[0].Segment}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if wal.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after Ack, got %d", wal.Bytes())
	}

	// Reloading WAL continues monotonic sequence numbers after existing segments.
	if err := wal.Append([]SpillEntry{{Meter: "m1", Record: rec}}); err != nil {
		t.Fatal(err)
	}
	walReopened, err := NewSpilloverWAL(walDir, 64<<10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := walReopened.Append([]SpillEntry{{Meter: "m1", Record: rec}}); err != nil {
		t.Fatal(err)
	}
	batches, err := walReopened.PeekOldest(10)
	if err != nil || len(batches) != 2 {
		t.Fatalf("expected 2 segments in FIFO order after reopen, got %d (%v)", len(batches), err)
	}
	if batches[0].Segment >= batches[1].Segment {
		t.Fatalf("expected strictly monotonic segment names: %q vs %q", batches[0].Segment, batches[1].Segment)
	}
}
