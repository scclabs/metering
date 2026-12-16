//go:build e2e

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

package e2e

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
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	labelTrue         = "true"
	headerAuth        = "Authorization"
	headerContentEnc  = "Content-Encoding"
	headerTimestamp   = "X-Metering-Timestamp"
	headerSignature   = "X-Metering-Signature"
	headerRetryAfter  = "Retry-After"
	testHMACSecretVal = "e2e-hmac-secret-key"
)

var (
	nsSeq           atomic.Int64
	trackedMgrsMu   sync.Mutex
	trackedManagers []*managerProcess
)

func freeTCPPort() int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// managerProcess manages one live compiled `bin/manager` OS process.
type managerProcess struct {
	podName     string
	cmd         *exec.Cmd
	logs        *syncBuffer
	healthAddr  string
	metricsAddr string
	done        chan error
	stopped     atomic.Bool
}

type managerSpec struct {
	PodName               string
	ShardIndex            int
	ShardTotal            int
	SubshardNamespaces    string
	LeaderElect           bool
	GCInterval            time.Duration
	FlushInterval         time.Duration
	FileRoot              string
	SpillDir              string
	SpillMaxBytes         int64
	AllowCIDRs            string
	AllowInsecureHTTP     bool
	MaxSummaryGroupsPerNS int
	MetricsSecure         bool
	ExtraArgs             []string
}

func startManager(spec managerSpec) *managerProcess {
	healthPort := freeTCPPort()
	metricsPort := freeTCPPort()
	healthAddr := fmt.Sprintf("127.0.0.1:%d", healthPort)
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)

	if spec.ShardTotal <= 0 {
		spec.ShardTotal = 1
	}
	if spec.GCInterval <= 0 {
		spec.GCInterval = 2 * time.Second
	}
	if spec.FlushInterval <= 0 {
		spec.FlushInterval = 250 * time.Millisecond
	}
	if spec.MaxSummaryGroupsPerNS <= 0 {
		spec.MaxSummaryGroupsPerNS = 500
	}
	if spec.PodName == "" {
		spec.PodName = fmt.Sprintf("metering-controller-manager-%d", max(spec.ShardIndex, 0))
	}

	args := []string{
		"--kubeconfig=" + kubeconfigPath,
		"--cluster-name=" + e2eClusterName,
		"--health-probe-bind-address=" + healthAddr,
		"--metrics-bind-address=" + metricsAddr,
		fmt.Sprintf("--metrics-secure=%t", spec.MetricsSecure),
		fmt.Sprintf("--leader-elect=%t", spec.LeaderElect),
		fmt.Sprintf("--shard-index=%d", spec.ShardIndex),
		fmt.Sprintf("--shard-total=%d", spec.ShardTotal),
		"--workers=4",
		"--kube-api-qps=100",
		"--kube-api-burst=200",
		"--gc-interval=" + spec.GCInterval.String(),
		"--export-batch-size=500",
		"--export-flush-interval=" + spec.FlushInterval.String(),
		fmt.Sprintf("--max-summary-groups-per-ns=%d", spec.MaxSummaryGroupsPerNS),
		"--zap-encoder=console",
		"--zap-log-level=info",
	}
	if spec.SubshardNamespaces != "" {
		args = append(args, "--subshard-namespaces="+spec.SubshardNamespaces)
	}
	if spec.FileRoot != "" {
		args = append(args, "--export-file-root="+spec.FileRoot)
	}
	if spec.SpillDir != "" {
		args = append(args, "--export-spill-dir="+spec.SpillDir)
	}
	if spec.SpillMaxBytes > 0 {
		args = append(args, fmt.Sprintf("--export-spill-max-bytes=%d", spec.SpillMaxBytes))
	}
	if spec.AllowCIDRs != "" {
		args = append(args, "--export-allow-cidrs="+spec.AllowCIDRs)
	}
	if spec.AllowInsecureHTTP {
		args = append(args, "--export-allow-insecure-http=true")
	}
	args = append(args, spec.ExtraArgs...)

	logs := &syncBuffer{}
	cmd := exec.Command(managerBin, args...)
	cmd.Dir = repoRootDir
	cmd.Stdout = logs
	cmd.Stderr = logs
	cmd.Env = append(os.Environ(),
		"POD_NAMESPACE="+ctrlNamespace,
		"POD_NAME="+spec.PodName,
		"KUBECONFIG="+kubeconfigPath,
	)

	Expect(cmd.Start()).To(Succeed(), "start manager process")
	mp := &managerProcess{
		podName:     spec.PodName,
		cmd:         cmd,
		logs:        logs,
		healthAddr:  healthAddr,
		metricsAddr: metricsAddr,
		done:        make(chan error, 1),
	}
	trackedMgrsMu.Lock()
	trackedManagers = append(trackedManagers, mp)
	trackedMgrsMu.Unlock()
	go func() {
		mp.done <- cmd.Wait()
	}()

	httpClient := &http.Client{Timeout: time.Second}
	Eventually(func() error {
		select {
		case err := <-mp.done:
			mp.done <- err
			return StopTrying(fmt.Sprintf("manager exited early (%v):\n%s", err, mp.logs.String()))
		default:
		}
		for _, path := range []string{"/healthz", "/readyz"} {
			resp, err := httpClient.Get("http://" + mp.healthAddr + path)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("%s status=%d", path, resp.StatusCode)
			}
		}
		return nil
	}, 25*time.Second, 150*time.Millisecond).Should(Succeed(), "manager did not become ready")
	return mp
}

func stopAllTrackedManagers(dumpLogs bool) {
	trackedMgrsMu.Lock()
	mgrs := trackedManagers
	trackedManagers = nil
	trackedMgrsMu.Unlock()
	for _, mp := range mgrs {
		if dumpLogs {
			_, _ = fmt.Fprintf(GinkgoWriter, "\n--- manager (%s) logs ---\n%s\n", mp.podName, mp.logs.String())
		}
		if !mp.stopped.Load() {
			_ = mp.StopGraceful()
		}
	}
}

// cleanupControlPlaneSpec stops all manager processes FIRST so no background reconciler can race
// with teardown, then deletes all E2E-labeled meters, ledgers, namespaces, secrets, nodes, and leases,
// and asserts zero orphans remain after every control-plane spec.
func cleanupControlPlaneSpec(ctx context.Context) {
	if liveContext != "" || k8sClient == nil {
		return
	}
	stopAllTrackedManagers(CurrentSpecReport().Failed())

	var meters meteringv1alpha1.ResourceMeterList
	if k8sClient.List(ctx, &meters) == nil {
		for i := range meters.Items {
			_ = k8sClient.Delete(ctx, &meters.Items[i])
		}
	}
	Eventually(func() int {
		var cur meteringv1alpha1.ResourceMeterList
		if err := k8sClient.List(ctx, &cur); err != nil {
			return -1
		}
		return len(cur.Items)
	}, 15*time.Second, 100*time.Millisecond).Should(Equal(0))

	// Delete all ResourceUsages and ResourceUsageSummaries cluster-wide (envtest has no namespace GC controller).
	var usages meteringv1alpha1.ResourceUsageList
	if k8sClient.List(ctx, &usages) == nil {
		for i := range usages.Items {
			_ = k8sClient.Delete(ctx, &usages.Items[i])
		}
	}
	var sums meteringv1alpha1.ResourceUsageSummaryList
	if k8sClient.List(ctx, &sums) == nil {
		for i := range sums.Items {
			_ = k8sClient.Delete(ctx, &sums.Items[i])
		}
	}

	var nss corev1.NamespaceList
	if k8sClient.List(ctx, &nss, client.MatchingLabels{e2eLabelKey: suiteRunID}) == nil {
		for i := range nss.Items {
			cleanupTenantNS(ctx, nss.Items[i].Name)
		}
	}

	var secs corev1.SecretList
	if k8sClient.List(ctx, &secs, client.InNamespace(ctrlNamespace),
		client.MatchingLabels{e2eLabelKey: suiteRunID}) == nil {
		for i := range secs.Items {
			_ = k8sClient.Delete(ctx, &secs.Items[i])
		}
	}

	var nodes corev1.NodeList
	if k8sClient.List(ctx, &nodes, client.MatchingLabels{e2eLabelKey: suiteRunID}) == nil {
		for i := range nodes.Items {
			_ = k8sClient.Delete(ctx, &nodes.Items[i])
		}
	}

	verifyZeroControlPlaneOrphans(ctx)
}

func (m *managerProcess) StopGraceful() error {
	if !m.stopped.CompareAndSwap(false, true) {
		return nil
	}
	if m.cmd.Process != nil {
		_ = m.cmd.Process.Signal(syscall.SIGTERM)
	}
	select {
	case err := <-m.done:
		return err
	case <-time.After(20 * time.Second):
		if m.cmd.Process != nil {
			_ = m.cmd.Process.Kill()
		}
		<-m.done
		return errors.New("timed out waiting for graceful manager shutdown")
	}
}

func (m *managerProcess) KillHard() {
	if !m.stopped.CompareAndSwap(false, true) {
		return
	}
	if m.cmd.Process != nil {
		_ = m.cmd.Process.Signal(syscall.SIGKILL)
	}
	<-m.done
}

func (m *managerProcess) ScrapeMetrics() (string, int, error) {
	c := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec
		},
	}
	resp, err := c.Get("http://" + m.metricsAddr + "/metrics")
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return string(body), resp.StatusCode, err
}

// runCLI executes either cliBin or cliMinimalBin against kubeconfigPath.
func runCLI(binary string, args ...string) (stdout, stderr string, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = repoRootDir
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err = cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

// tlsBundle holds a generated test CA, server cert (SAN 127.0.0.1/localhost), and client mTLS cert.
type tlsBundle struct {
	CAPEM         []byte
	ServerCert    tls.Certificate
	ClientCertPEM []byte
	ClientKeyPEM  []byte
	CAPool        *x509.CertPool
}

func generateTLSBundle() tlsBundle {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "metering-e2e-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	Expect(err).NotTo(HaveOccurred())
	caCert, err := x509.ParseCertificate(caDER)
	Expect(err).NotTo(HaveOccurred())
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	issueLeaf := func(serial int64, cn string, eku x509.ExtKeyUsage, ips []net.IP, dns []string) ([]byte, []byte) {
		k, kErr := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		Expect(kErr).NotTo(HaveOccurred())
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
			IPAddresses:  ips,
			DNSNames:     dns,
		}
		der, cErr := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		Expect(cErr).NotTo(HaveOccurred())
		kDER, mErr := x509.MarshalECPrivateKey(k)
		Expect(mErr).NotTo(HaveOccurred())
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kDER})
	}

	srvCertPEM, srvKeyPEM := issueLeaf(
		2, "127.0.0.1", x509.ExtKeyUsageServerAuth,
		[]net.IP{net.ParseIP("127.0.0.1")}, []string{"localhost"},
	)
	srvCert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	Expect(err).NotTo(HaveOccurred())

	cliCertPEM, cliKeyPEM := issueLeaf(3, "metering-e2e-client", x509.ExtKeyUsageClientAuth, nil, nil)

	pool := x509.NewCertPool()
	Expect(pool.AppendCertsFromPEM(caPEM)).To(BeTrue())

	return tlsBundle{
		CAPEM:         caPEM,
		ServerCert:    srvCert,
		ClientCertPEM: cliCertPEM,
		ClientKeyPEM:  cliKeyPEM,
		CAPool:        pool,
	}
}

type webhookDelivery struct {
	Path      string
	Headers   http.Header
	Body      []byte
	ValidHMAC bool
	Records   []exporter.ExportRecord
	Manifest  *exporter.WindowManifest
}

type webhookFaultMode int32

const (
	webhookOK webhookFaultMode = iota
	webhook503RetryAfter
	webhookHang
)

// mockWebhookServer is a real HTTPS (optional mTLS) Webhook endpoint with HMAC & fault injection.
type mockWebhookServer struct {
	srv        *httptest.Server
	hmacSecret string
	mode       atomic.Int32
	mu         sync.Mutex
	deliveries []webhookDelivery
}

func startMockWebhook(bundle tlsBundle, requireMTLS bool, hmacSecret string) *mockWebhookServer {
	mw := &mockWebhookServer{hmacSecret: hmacSecret}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(mw.handle))
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{bundle.ServerCert},
	}
	if requireMTLS {
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		tlsCfg.ClientCAs = bundle.CAPool
	}
	srv.TLS = tlsCfg
	srv.StartTLS()
	mw.srv = srv
	DeferCleanup(srv.Close)
	return mw
}

func (w *mockWebhookServer) URL() string { return w.srv.URL + "/events" }

func (w *mockWebhookServer) SetMode(m webhookFaultMode) { w.mode.Store(int32(m)) }

func (w *mockWebhookServer) Deliveries() []webhookDelivery {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]webhookDelivery(nil), w.deliveries...)
}

func (w *mockWebhookServer) AllRecords() []exporter.ExportRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []exporter.ExportRecord
	for _, d := range w.deliveries {
		out = append(out, d.Records...)
	}
	return out
}

func (w *mockWebhookServer) Manifests() []exporter.WindowManifest {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []exporter.WindowManifest
	for _, d := range w.deliveries {
		if d.Manifest != nil {
			out = append(out, *d.Manifest)
		}
	}
	return out
}

func (w *mockWebhookServer) handle(rw http.ResponseWriter, r *http.Request) {
	switch webhookFaultMode(w.mode.Load()) {
	case webhook503RetryAfter:
		rw.Header().Set(headerRetryAfter, "1")
		rw.WriteHeader(http.StatusServiceUnavailable)
		return
	case webhookHang:
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
		return
	}
	body, _ := io.ReadAll(r.Body)
	validHMAC := true
	if w.hmacSecret != "" {
		ts := r.Header.Get(headerTimestamp)
		sig := r.Header.Get(headerSignature)
		want := sinks.ComputeHMACSignature(ts, body, w.hmacSecret)
		validHMAC = ts != "" && sig == want
	}
	del := webhookDelivery{
		Path:      r.URL.Path,
		Headers:   r.Header.Clone(),
		Body:      body,
		ValidHMAC: validHMAC,
	}
	if strings.Contains(string(body), `"manifestVersion"`) {
		var ce struct {
			Type string                  `json:"type"`
			Data exporter.WindowManifest `json:"data"`
		}
		if json.Unmarshal(body, &ce) == nil && ce.Data.MeterRef != "" {
			del.Manifest = &ce.Data
		} else {
			var m exporter.WindowManifest
			if json.Unmarshal(body, &m) == nil && m.MeterRef != "" {
				del.Manifest = &m
			}
		}
	} else {
		var batch []exporter.ExportRecord
		if json.Unmarshal(body, &batch) == nil && len(batch) > 0 {
			del.Records = batch
		} else {
			var single exporter.ExportRecord
			if json.Unmarshal(body, &single) == nil && single.RecordType != "" {
				del.Records = []exporter.ExportRecord{single}
			}
		}
	}
	w.mu.Lock()
	w.deliveries = append(w.deliveries, del)
	w.mu.Unlock()
	rw.WriteHeader(http.StatusOK)
}

// mockS3Server verifies SigV4 headers & payload SHA-256 and stores uploaded objects in memory.
type mockS3Server struct {
	srv     *httptest.Server
	mu      sync.Mutex
	objects map[string][]byte
	headers map[string]http.Header
}

func startMockS3(bundle tlsBundle) *mockS3Server {
	ms := &mockS3Server{
		objects: map[string][]byte{},
		headers: map[string]http.Header{},
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, _ := io.ReadAll(r.Body)
		auth := r.Header.Get(headerAuth)
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		sum := sha256.Sum256(body)
		if got := r.Header.Get("X-Amz-Content-Sha256"); got != hex.EncodeToString(sum[:]) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ms.mu.Lock()
		ms.objects[r.URL.Path] = body
		ms.headers[r.URL.Path] = r.Header.Clone()
		ms.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{bundle.ServerCert},
	}
	srv.StartTLS()
	ms.srv = srv
	DeferCleanup(srv.Close)
	return ms
}

func (s *mockS3Server) Endpoint() string { return s.srv.URL }

func (s *mockS3Server) Objects() map[string][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string][]byte, len(s.objects))
	for k, v := range s.objects {
		out[k] = append([]byte(nil), v...)
	}
	return out
}

// mockOTLPServer receives OTLP/HTTP JSON Logs (gzip or plain) and records decoded payloads.
type mockOTLPServer struct {
	srv      *httptest.Server
	mu       sync.Mutex
	payloads []string
}

func startMockOTLP(bundle tlsBundle) *mockOTLPServer {
	mo := &mockOTLPServer{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if strings.EqualFold(r.Header.Get(headerContentEnc), "gzip") {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer func() { _ = gz.Close() }()
			reader = gz
		}
		raw, _ := io.ReadAll(reader)
		mo.mu.Lock()
		mo.payloads = append(mo.payloads, string(raw))
		mo.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{bundle.ServerCert},
	}
	srv.StartTLS()
	mo.srv = srv
	DeferCleanup(srv.Close)
	return mo
}

func (o *mockOTLPServer) Endpoint() string { return o.srv.URL + "/v1/logs" }

func (o *mockOTLPServer) Payloads() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.payloads...)
}

// createTenantNS creates a uniquely named tenant Namespace and registers guaranteed cleanup
// (including stripping the kubernetes finalizer under envtest so deletion always completes).
func createTenantNS(ctx context.Context, prefix string, labels, annotations map[string]string) string {
	name := fmt.Sprintf("e2e-%s-%d", prefix, nsSeq.Add(1))
	lbls := map[string]string{e2eLabelKey: suiteRunID}
	maps.Copy(lbls, labels)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls, Annotations: annotations},
	}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	return name
}

func cleanupTenantNS(ctx context.Context, name string) {
	// First delete ledgers and workload objects inside the namespace (admin client is exempt from VAP).
	var usages meteringv1alpha1.ResourceUsageList
	if k8sClient.List(ctx, &usages, client.InNamespace(name)) == nil {
		for i := range usages.Items {
			_ = k8sClient.Delete(ctx, &usages.Items[i])
		}
	}
	var sums meteringv1alpha1.ResourceUsageSummaryList
	if k8sClient.List(ctx, &sums, client.InNamespace(name)) == nil {
		for i := range sums.Items {
			_ = k8sClient.Delete(ctx, &sums.Items[i])
		}
	}
	var pods corev1.PodList
	if k8sClient.List(ctx, &pods, client.InNamespace(name)) == nil {
		for i := range pods.Items {
			_ = k8sClient.Delete(ctx, &pods.Items[i], client.GracePeriodSeconds(0))
		}
	}
	var ns corev1.Namespace
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name}, &ns); err != nil {
		return
	}
	_ = k8sClient.Delete(ctx, &ns)
	finalizeNamespaceInEnvtest(ctx, name)
	Eventually(func() bool {
		var check corev1.Namespace
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name}, &check))
	}, 15*time.Second, 100*time.Millisecond).Should(BeTrue(), "namespace %s failed to delete", name)
}

func finalizeNamespaceInEnvtest(ctx context.Context, name string) {
	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return
	}
	ns, err := cs.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
	if err != nil || len(ns.Spec.Finalizers) == 0 {
		return
	}
	ns.Spec.Finalizers = nil
	_, _ = cs.CoreV1().Namespaces().Finalize(ctx, ns, metav1.UpdateOptions{})
}

func createExportSecret(
	ctx context.Context,
	name string,
	secType corev1.SecretType,
	data map[string][]byte,
	authorized bool,
	annotations map[string]string,
) *corev1.Secret {
	lbls := map[string]string{e2eLabelKey: suiteRunID}
	if authorized {
		lbls[meteringv1alpha1.LabelExportSecret] = labelTrue
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ctrlNamespace,
			Labels:      lbls,
			Annotations: annotations,
		},
		Type: secType,
		Data: data,
	}
	Expect(k8sClient.Create(ctx, sec)).To(Succeed())
	return sec
}

func createResourceMeter(ctx context.Context, m *meteringv1alpha1.ResourceMeter) {
	if m.Labels == nil {
		m.Labels = map[string]string{}
	}
	m.Labels[e2eLabelKey] = suiteRunID
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
}

func createNode(ctx context.Context, name string, labels map[string]string, cpu, mem string) *corev1.Node {
	lbls := map[string]string{e2eLabelKey: suiteRunID}
	maps.Copy(lbls, labels)
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls},
	}
	Expect(k8sClient.Create(ctx, n)).To(Succeed())
	n.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(mem),
	}
	Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
	return n
}

func createDeploymentOwnedPod(
	ctx context.Context,
	ns, depName, podName, nodeName, cpuReq, memReq string,
	depLabels, podLabels map[string]string,
) *corev1.Pod {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: depName, Namespace: ns, Labels: depLabels},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{labelKeyApp: depName}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelKeyApp: depName}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: labelKeyApp, Image: testPauseImage}},
				},
			},
		},
	}
	Expect(k8sClient.Create(ctx, dep)).To(Succeed())
	ctrlTrue := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: depName + "-rs", Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: appsV1APIVersion, Kind: "Deployment", Name: dep.Name, UID: dep.UID, Controller: &ctrlTrue,
			}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{labelKeyApp: depName}},
			Template: dep.Spec.Template,
		},
	}
	Expect(k8sClient.Create(ctx, rs)).To(Succeed())

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: podName, Namespace: ns, Labels: podLabels,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: appsV1APIVersion, Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &ctrlTrue,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:      nodeName,
			SchedulerName: "default-scheduler",
			Containers: []corev1.Container{{
				Name:  labelKeyApp,
				Image: testPauseImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(cpuReq),
						corev1.ResourceMemory: resource.MustParse(memReq),
					},
				},
			}},
		},
	}
	Expect(k8sClient.Create(ctx, pod)).To(Succeed())
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(time.Now().UTC()),
	}}
	Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	return pod
}

func createScheduledPod(ctx context.Context, ns, name, nodeName, cpuReq, memReq string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name:  "worker",
				Image: testPauseImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(cpuReq),
						corev1.ResourceMemory: resource.MustParse(memReq),
					},
				},
			}},
		},
	}
	Expect(k8sClient.Create(ctx, pod)).To(Succeed())
	pod.Status.Phase = corev1.PodRunning
	Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	return pod
}

func createBoundPVC(ctx context.Context, ns, name, storageClass, size string) *corev1.PersistentVolumeClaim {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &storageClass,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		},
	}
	Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
	pvc.Status.Phase = corev1.ClaimBound
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)}
	Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
	return pvc
}

func createLoadBalancerService(ctx context.Context, ns, name, lbClass string) *corev1.Service {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.ServiceSpec{
			Type:              corev1.ServiceTypeLoadBalancer,
			LoadBalancerClass: &lbClass,
			Ports:             []corev1.ServicePort{{Port: 80}},
		},
	}
	Expect(k8sClient.Create(ctx, svc)).To(Succeed())
	svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	Expect(k8sClient.Status().Update(ctx, svc)).To(Succeed())
	return svc
}

func createResourceQuota(ctx context.Context, ns, name, cpu, mem string) *corev1.ResourceQuota {
	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceRequestsCPU:    resource.MustParse(cpu),
				corev1.ResourceRequestsMemory: resource.MustParse(mem),
			},
		},
	}
	Expect(k8sClient.Create(ctx, rq)).To(Succeed())
	rq.Status.Hard = rq.Spec.Hard.DeepCopy()
	Expect(k8sClient.Status().Update(ctx, rq)).To(Succeed())
	return rq
}

func createReadyVolumeSnapshot(ctx context.Context, ns, name, className, size string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": metering.VolumeSnapshotAPIVersion,
			"kind":       "VolumeSnapshot",
			"metadata":   map[string]any{"name": name, "namespace": ns},
			"spec":       map[string]any{"volumeSnapshotClassName": className},
			unstructuredStatus: map[string]any{
				"readyToUse":  true,
				"restoreSize": size,
			},
		},
	}
	u.SetGroupVersionKind(metering.VolumeSnapshotGVK)
	Expect(k8sClient.Create(ctx, u)).To(Succeed())
	return u
}

func createProvisionedGateway(ctx context.Context, ns, name, className string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": metering.GatewayAPIVersion,
			"kind":       "Gateway",
			"metadata":   map[string]any{"name": name, "namespace": ns},
			"spec":       map[string]any{"gatewayClassName": className},
			unstructuredStatus: map[string]any{
				"addresses": []any{map[string]any{"type": "IPAddress", "value": "203.0.113.20"}},
				"conditions": []any{map[string]any{
					"type":               "Programmed",
					"status":             "True",
					"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
				}},
			},
		},
	}
	u.SetGroupVersionKind(metering.GatewayGVK)
	Expect(k8sClient.Create(ctx, u)).To(Succeed())
	return u
}

func impersonatedClient(user string, groups []string) client.Client {
	cfg := rest.CopyConfig(restCfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: groups}
	cl, err := client.New(cfg, client.Options{Scheme: k8sScheme})
	Expect(err).NotTo(HaveOccurred())
	return cl
}

func waitMeterCondition(ctx context.Context, meterName, condType string, status metav1.ConditionStatus) {
	Eventually(func() metav1.ConditionStatus {
		var m meteringv1alpha1.ResourceMeter
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &m); err != nil {
			return ""
		}
		for _, c := range m.Status.Conditions {
			if c.Type == condType {
				return c.Status
			}
		}
		return ""
	}, 20*time.Second, 200*time.Millisecond).Should(Equal(status),
		"meter %s condition %s did not become %s", meterName, condType, status)
}

func waitClosedUsage(
	ctx context.Context, ns, meterName, kind, resName string,
) *meteringv1alpha1.ResourceUsage {
	var found *meteringv1alpha1.ResourceUsage
	Eventually(func() bool {
		var list meteringv1alpha1.ResourceUsageList
		if err := k8sClient.List(ctx, &list, client.InNamespace(ns)); err != nil {
			return false
		}
		for i := range list.Items {
			u := &list.Items[i]
			if u.Spec.MeterRef == meterName &&
				u.Spec.ResourceRef.Kind == kind &&
				u.Spec.ResourceRef.Name == resName &&
				u.Status.WindowClosed {
				found = u.DeepCopy()
				return true
			}
		}
		return false
	}, 30*time.Second, 250*time.Millisecond).Should(BeTrue(),
		"closed ResourceUsage for %s %s/%s (meter=%s) not found", kind, ns, resName, meterName)
	return found
}

func waitMetricPositive(mp *managerProcess, metricSubstring string) {
	Eventually(func() bool {
		body, status, err := mp.ScrapeMetrics()
		if err != nil || status != http.StatusOK {
			return false
		}
		for line := range strings.SplitSeq(body, "\n") {
			if strings.HasPrefix(line, "#") || !strings.Contains(line, metricSubstring) {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if v, pErr := strconv.ParseFloat(fields[len(fields)-1], 64); pErr == nil && v > 0 {
					return true
				}
			}
		}
		return false
	}, 25*time.Second, 250*time.Millisecond).Should(BeTrue(),
		"metric containing %q did not become positive", metricSubstring)
}

func listAllUsages(ctx context.Context, ns string) []meteringv1alpha1.ResourceUsage {
	var list meteringv1alpha1.ResourceUsageList
	Expect(k8sClient.List(ctx, &list, client.InNamespace(ns))).To(Succeed())
	return list.Items
}

// suppressUnusedGVK keeps schema import intentionally used when testing unstructured resources.
var _ = schema.GroupVersionKind{}
