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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

func TestWebIdentityForbidsK8sSATokenAndDefaultsTokenFile(t *testing.T) {
	// C-01: Must forbid reading controller's own K8s API SA token mount and default empty tokenFile.
	for _, bad := range []string{
		"/var/run/secrets/kubernetes.io/serviceaccount/token",
		"/var/run/secrets/kubernetes.io/serviceaccount/ca.crt",
		"/var/run/secrets/kubernetes.io/serviceaccount",
	} {
		if _, err := validateWebIdentityTokenPath(bad); err == nil {
			t.Fatalf("expected validateWebIdentityTokenPath(%q) to fail", bad)
		}
	}
	rel, err := validateWebIdentityTokenPath("")
	if err != nil {
		t.Fatalf("empty tokenFile should default cleanly, got err=%v", err)
	}
	if rel != filepath.FromSlash("eks.amazonaws.com/serviceaccount/token") {
		t.Fatalf("default tokenFile rel = %q, want eks.amazonaws.com/serviceaccount/token", rel)
	}
	if defaultSTSSessionName != "metering-controller" {
		t.Fatalf("defaultSTSSessionName = %q, want metering-controller", defaultSTSSessionName)
	}
}

func TestS3WebIdentityCustomSTSEnforcesAllowedHostsAndDefaultSTSIsolation(t *testing.T) {
	// H-03: Custom stsEndpoint must be included in TargetHosts checked by ResolveSinkTLS.
	var seenHosts []string
	tlsResolve := func(_ context.Context, req SecretRequest) (TLSMaterial, error) {
		seenHosts = append([]string(nil), req.TargetHosts...)
		return TLSMaterial{}, errors.New("denied-host-probe")
	}
	_, err := BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint:    "https://minio.internal",
			Bucket:      "bkt",
			CASecretRef: &meteringv1alpha1.SecretRef{Name: "ca-sec"},
			WebIdentity: &meteringv1alpha1.S3WebIdentitySpec{
				RoleARN:     "arn:aws:iam::123456789012:role/test",
				STSEndpoint: "https://untrusted-sts.example.com",
			},
		},
	}, nil, tlsResolve, Policy{})
	if err == nil {
		t.Fatal("expected build error")
	}
	foundSTS := false
	for _, h := range seenHosts {
		if h == "untrusted-sts.example.com" {
			foundSTS = true
		}
	}
	if !foundSTS {
		t.Fatalf("custom stsEndpoint host missing from ResolveSinkTLS TargetHosts: %v", seenHosts)
	}

	// Default public AWS STS must NOT receive S3's private caSecretRef.
	caPEM, _ := generateSelfSignedCAAndCert(t, "s3-ca")
	s3OnlyTLS := func(_ context.Context, _ SecretRequest) (TLSMaterial, error) {
		return TLSMaterial{CACertPEM: caPEM}, nil
	}
	sinksList, err := BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint:    "https://minio.internal",
			Region:      "us-east-1",
			Bucket:      "bkt",
			CASecretRef: &meteringv1alpha1.SecretRef{Name: "ca-sec"},
			WebIdentity: &meteringv1alpha1.S3WebIdentitySpec{
				RoleARN: "arn:aws:iam::123456789012:role/test",
			},
		},
	}, nil, s3OnlyTLS, Policy{})
	if err != nil {
		t.Fatalf("default AWS STS with private S3 CA failed to build: %v", err)
	}
	s3 := sinksList[0].(*S3Sink)
	if s3.sts.httpClient.hasDynamicTLS() {
		t.Fatal("default AWS STS client must use system roots rather than S3 custom CA/mTLS")
	}
}

func TestRevocableBodyDoesNotImplementWriterTo(t *testing.T) {
	// H-04: revocableBody must NOT implement io.WriterTo so b.mu is never held across network writes.
	var body any = newRevocableBody([]byte("payload"))
	if _, ok := body.(io.WriterTo); ok {
		t.Fatal("revocableBody must not implement io.WriterTo")
	}
}

func TestWebhookDynamicCARotation(t *testing.T) {
	// H-05: Rotating CA Secret must take effect on existing WebhookSink without rebuilding the sink.
	ca1PEM, srv1Cert := generateSelfSignedCAAndCert(t, "ca-1")
	ca2PEM, srv2Cert := generateSelfSignedCAAndCert(t, "ca-2")

	var activeCA atomic.Pointer[[]byte]
	activeCA.Store(&ca1PEM)
	var activeSrvCert atomic.Pointer[tls.Certificate]
	activeSrvCert.Store(&srv1Cert)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return &tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{*activeSrvCert.Load()},
			}, nil
		},
	}
	srv.StartTLS()
	defer srv.Close()

	tlsResolve := func(_ context.Context, _ SecretRequest) (TLSMaterial, error) {
		return TLSMaterial{CACertPEM: *activeCA.Load()}, nil
	}
	sinksList, err := BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:         srv.URL,
			CASecretRef: &meteringv1alpha1.SecretRef{Name: "rot-ca"},
		},
	}, nil, tlsResolve, loopbackPolicy)
	if err != nil {
		t.Fatalf("build webhook: %v", err)
	}
	wh := sinksList[0]
	if err := wh.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("Export with CA 1 failed: %v", err)
	}

	// Rotate server cert and CA secret simultaneously.
	activeSrvCert.Store(&srv2Cert)
	activeCA.Store(&ca2PEM)
	if err := wh.Export(context.Background(), []exporter.ExportRecord{sampleUsageRecord()}); err != nil {
		t.Fatalf("Export after CA rotation to CA 2 failed: %v", err)
	}
}

func TestWebhookAndOTLPRejectEmptySecretKeys(t *testing.T) {
	// M-07: Misnamed secretRef keys must fail fast instead of exporting unauthenticated.
	emptyCreds := staticResolver(map[string][]byte{"wrongKey": []byte("val")})
	_, err := BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:       "https://ingest.example.com",
			SecretRef: &meteringv1alpha1.SecretRef{Name: "bad-wh"},
		},
	}, emptyCreds, nil, Policy{})
	if err == nil || !strings.Contains(err.Error(), "bearerToken") {
		t.Fatalf("expected webhook secret validation error, got %v", err)
	}
	_, err = BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		OTLP: &meteringv1alpha1.OTLPSinkSpec{
			Endpoint:  "https://otel.example.com/v1/logs",
			SecretRef: &meteringv1alpha1.SecretRef{Name: "bad-otlp"},
		},
	}, emptyCreds, nil, Policy{})
	if err == nil || !strings.Contains(err.Error(), "bearerToken") {
		t.Fatalf("expected OTLP secret validation error, got %v", err)
	}
}

func TestIsDeniedIPBlocksSIITAndParseRetryAfterNoOverflow(t *testing.T) {
	// M-08 & L-01: SIIT IPv4-translated IPv6 must be denied; huge Retry-After must clamp to maxRetryAfter.
	if !isDeniedIP(netip.MustParseAddr("::ffff:0:169.254.169.254")) {
		t.Fatal("SIIT IPv6 ::ffff:0:169.254.169.254 must be denied")
	}
	if d := parseRetryAfter("999999999999999"); d != maxRetryAfter {
		t.Fatalf("parseRetryAfter(huge) = %v, want %v", d, maxRetryAfter)
	}
}

func TestSTSCacheClampedAtExpirationAndRetryAfter(t *testing.T) {
	// M-08 & L-01: Short-lived STS creds must never be cached past actual Expiration; 429 Retry-After parsed.
	var calls atomic.Int32
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	now := base
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		exp := now.Add(10 * time.Second).Format(time.RFC3339)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w,
			`<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>`+
				`<AccessKeyId>AK-%d</AccessKeyId><SecretAccessKey>SK</SecretAccessKey><SessionToken>ST</SessionToken>`+
				`<Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult>`+
				`</AssumeRoleWithWebIdentityResponse>`, n, exp)
	}))
	defer srv.Close()

	ep, _, err := parseSTSEndpoint(srv.URL, "us-east-1", loopbackPolicy)
	if err != nil {
		t.Fatal(err)
	}
	hc, err := newDynamicHTTPClient(
		context.Background(), "s3", "m1", []string{ep.Hostname()},
		nil, nil, nil, loopbackPolicy, false, 5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	prov, err := newSTSWebIdentityProvider("s3", "arn:aws:iam::123456789012:role/r", "", ep, "", hc, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tokenDir := t.TempDir()
	tokenSub := filepath.Join(tokenDir, "eks.amazonaws.com", "serviceaccount")
	_ = os.MkdirAll(tokenSub, 0o700)
	_ = os.WriteFile(filepath.Join(tokenSub, "token"), []byte("jwt"), 0o600)
	prov.tokenRoot = tokenDir
	prov.now = func() time.Time { return now }

	_, err = prov.Resolve(context.Background())
	if ra := RetryAfterFrom(err); ra != 7*time.Second {
		t.Fatalf("STS 429 RetryAfter = %v, want 7s (err=%v)", ra, err)
	}
	c1, err := prov.Resolve(context.Background())
	if err != nil || c1.AccessKeyID != "AK-2" {
		t.Fatalf("Resolve #2 = (%+v, %v)", c1, err)
	}
	// Advance 11s (past 10s Expiration, still < 30s minSTSCacheTTL): must re-exchange!
	now = now.Add(11 * time.Second)
	c2, err := prov.Resolve(context.Background())
	if err != nil || c2.AccessKeyID != "AK-3" {
		t.Fatalf("expired short-lived STS cred was reused: got (%+v, %v), want AK-3", c2, err)
	}
}

func TestSpilloverWALUpdateSegmentHasMeterCorruptDropAndFilter(t *testing.T) {
	// H-06: Verify UpdateSegment, HasMeter, corrupt drop accounting, and filtered peek.
	const spillMeterA, spillMeterB = "meter-a", "meter-b"
	dir := t.TempDir()
	var dropCount atomic.Int32
	wal, err := NewSpilloverWAL(dir, 1<<20, func(n int) { dropCount.Add(int32(n)) })
	if err != nil {
		t.Fatal(err)
	}

	eA := SpillEntry{Meter: spillMeterA, Record: sampleUsageRecord()}
	eB := SpillEntry{Meter: spillMeterB, Record: sampleUsageRecord()}
	if err := wal.Append([]SpillEntry{eA}); err != nil {
		t.Fatal(err)
	}
	if err := wal.Append([]SpillEntry{eB}); err != nil {
		t.Fatal(err)
	}
	if !wal.HasMeter(spillMeterA) || !wal.HasMeter(spillMeterB) || wal.HasMeter("meter-c") {
		t.Fatalf("HasMeter unexpected: a=%v b=%v c=%v",
			wal.HasMeter(spillMeterA), wal.HasMeter(spillMeterB), wal.HasMeter("meter-c"))
	}

	// Skipping meter-a must still return meter-b without head-of-line blocking.
	filtered, err := wal.PeekOldestFiltered(1, func(m string) bool { return m == spillMeterA })
	if err != nil || len(filtered) != 1 || filtered[0].Entries[0].Meter != spillMeterB {
		t.Fatalf("PeekOldestFiltered = (%+v, %v), want %s", filtered, err, spillMeterB)
	}

	// UpdateSegment persists multi-sink Done progress cleanly.
	batches, err := wal.PeekOldest(1)
	if err != nil || len(batches) != 1 {
		t.Fatalf("PeekOldest = (%+v, %v)", batches, err)
	}
	updated := batches[0].Entries
	updated[0].Done = []string{"sink-a"}
	if err := wal.UpdateSegment(batches[0].Segment, updated); err != nil {
		t.Fatalf("UpdateSegment: %v", err)
	}
	reloaded, err := wal.PeekOldest(1)
	if err != nil || len(reloaded) != 1 ||
		len(reloaded[0].Entries[0].Done) != 1 || reloaded[0].Entries[0].Done[0] != "sink-a" {
		t.Fatalf("reloaded segment lost Done progress: %+v", reloaded)
	}

	// Corrupt oldest segment: PeekOldest must drop it, report dropCount, and return the valid segment behind it.
	if err := os.WriteFile(filepath.Join(dir, reloaded[0].Segment), []byte("corrupt-wal-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	next, err := wal.PeekOldest(1)
	if err != nil || len(next) != 1 || next[0].Entries[0].Meter != spillMeterB {
		t.Fatalf("PeekOldest after corruption = (%+v, %v), want %s", next, err, spillMeterB)
	}
	if wal.Dropped() < 1 || dropCount.Load() < 1 {
		t.Fatalf("corrupt segment drop not accounted: Dropped=%d callback=%d", wal.Dropped(), dropCount.Load())
	}
}

func generateSelfSignedCAAndCert(t *testing.T, cn string) ([]byte, tls.Certificate) {
	t.Helper()
	const pemTypeCert = "CERTIFICATE"
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: pemTypeCert, Bytes: caDER})

	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "127.0.0.1"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	srvCert := tls.Certificate{Certificate: [][]byte{srvDER}, PrivateKey: srvKey}
	return caPEM, srvCert
}
