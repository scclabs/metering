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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
)

func TestFetchSecretAuthorizationAndTypes(t *testing.T) {
	const (
		ctrlNS         = "metering-system"
		keyBearerToken = "bearerToken"
		nameMetricsTLS = "metrics-tls"
		nameSinkCreds  = "sink-creds"
	)
	authLabel := map[string]string{meteringv1alpha1.LabelExportSecret: "true"}

	unlabeledSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ctrlNS, Name: "unlabeled-creds"},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{keyBearerToken: []byte("nope")},
	}
	tlsSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ctrlNS, Name: nameMetricsTLS, Labels: authLabel},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{"tls.crt": []byte("cert"), "tls.key": []byte("private"), keyBearerToken: []byte("tok")},
	}
	saSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ctrlNS, Name: "sa-token", Labels: authLabel},
		Type:       corev1.SecretTypeServiceAccountToken,
		Data:       map[string][]byte{"token": []byte("jwt")},
	}
	scopedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ctrlNS, Name: nameSinkCreds, Labels: authLabel,
			Annotations: map[string]string{
				meteringv1alpha1.AnnotationAllowedMeters: "meter-a, meter-b",
				meteringv1alpha1.AnnotationAllowedHosts:  "ingest.example.com, *.internal.corp",
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{keyBearerToken: []byte("secret-ok")},
	}
	cl := fake.NewClientBuilder().WithObjects(unlabeledSec, tlsSec, saSec, scopedSec).Build()
	rt := &Metering{
		reader: cl,
		opts:   Options{ControllerNamespace: ctrlNS, Clock: time.Now},
	}

	// AUTH-02: Secrets without metering.scclabs.dev/export-secret=true are always refused.
	if _, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{Name: "unlabeled-creds", RequireOpaque: true}); err == nil ||
		!strings.Contains(err.Error(), meteringv1alpha1.LabelExportSecret) {
		t.Fatalf("expected unlabeled secret to be rejected, got err=%v", err)
	}
	// Credentials require Opaque type (TLS secret rejected for credentials, accepted for mTLS).
	if _, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{Name: nameMetricsTLS, RequireOpaque: true}); err == nil ||
		!strings.Contains(err.Error(), "Opaque") {
		t.Fatalf("expected TLS secret to be rejected for credentials, got err=%v", err)
	}
	if data, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{Name: nameMetricsTLS, RequireOpaque: false}); err != nil ||
		string(data["tls.crt"]) != "cert" {
		t.Fatalf("expected labeled TLS secret to succeed for mTLS lookup, got data=%v err=%v", data, err)
	}
	if _, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{Name: "sa-token", RequireOpaque: true}); err == nil ||
		!strings.Contains(err.Error(), "Opaque") {
		t.Fatalf("expected SA token secret to be rejected, got err=%v", err)
	}
	// AUTH-02: allowed-meters & allowed-hosts enforcement.
	if _, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{
		Name: nameSinkCreds, MeterName: "evil-meter", TargetHosts: []string{"ingest.example.com"}, RequireOpaque: true,
	}); err == nil {
		t.Fatalf("expected disallowed meter to be rejected")
	}
	if _, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{
		Name: nameSinkCreds, MeterName: "meter-a", TargetHosts: []string{"attacker.invalid"}, RequireOpaque: true,
	}); err == nil {
		t.Fatalf("expected disallowed target host to be rejected")
	}
	data, err := rt.fetchSecret(context.Background(), sinks.SecretRequest{
		Name: nameSinkCreds, MeterName: "meter-a", TargetHosts: []string{"minio.internal.corp"}, RequireOpaque: true,
	})
	if err != nil || string(data[keyBearerToken]) != "secret-ok" {
		t.Fatalf("expected authorized secret lookup to succeed, got data=%v err=%v", data, err)
	}
}

func TestGenerationalAttributionCacheEviction(t *testing.T) {
	st := &meterState{
		attrsCurr: make(map[string]*metering.Attribution),
	}
	// Insert beyond maxAttrGenEntries to trigger generational rotation instead of full-map wipe.
	for i := range maxAttrGenEntries + 10 {
		st.intern(&metering.Attribution{
			Workload: meteringv1alpha1.ObjectReference{Kind: "Deployment", Name: fmt.Sprintf("app-%d", i)},
		})
	}
	// Recent entry from previous generation remains warm and promotes on lookup.
	probe := &metering.Attribution{
		Workload: meteringv1alpha1.ObjectReference{Kind: "Deployment", Name: fmt.Sprintf("app-%d", maxAttrGenEntries-1)},
	}
	got := st.intern(probe)
	if got == probe {
		t.Fatalf("expected recent entry from previous generation to stay cached and return interned pointer")
	}
	st.mu.Lock()
	total := len(st.attrsCurr) + len(st.attrsPrev)
	st.mu.Unlock()
	if total > maxAttrGenEntries+20 {
		t.Fatalf("expected bounded attribution cache size, got %d", total)
	}
}

func TestGatewayOverlapAndSubshardOwnership(t *testing.T) {
	m1 := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: "gw-a"},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Selector: meteringv1alpha1.ResourceSelector{
				ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindGateway},
			},
		},
	}
	m2 := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: "gw-b"},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Selector: meteringv1alpha1.ResourceSelector{
				ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindGateway},
			},
		},
	}
	nsList := []corev1.Namespace{{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}}
	overlaps := metering.DetectMeterOverlaps(m1, []meteringv1alpha1.ResourceMeter{*m1, *m2}, nsList, nil)
	if len(overlaps) != 1 || overlaps[0] != "gw-b" {
		t.Fatalf("expected Gateway overlap with gw-b, got %v", overlaps)
	}

	sub := metering.ParseSubshardNamespaces("mega-ns")
	shards := []*Metering{
		{opts: Options{ShardTotal: 2, ShardIndex: 0}, subshard: sub, protected: meteringv1alpha1.ProtectedSystemNamespaces},
		{opts: Options{ShardTotal: 2, ShardIndex: 1}, subshard: sub, protected: meteringv1alpha1.ProtectedSystemNamespaces},
	}
	for i := range 50 {
		name := fmt.Sprintf("pod-%d", i)
		owners := 0
		for _, sh := range shards {
			if !sh.participatesInNamespace("mega-ns") {
				t.Fatalf("all shards must participate in subsharded namespace")
			}
			if sh.ownsObject(meteringv1alpha1.MeteredKindPod, "mega-ns", name) {
				owners++
			}
		}
		if owners != 1 {
			t.Fatalf("pod %s owned by %d shards, want 1", name, owners)
		}
	}
}

var _ = Describe("Conservation invariant & WindowManifest mid-window accuracy (BUG-01, BUG-02, BUG-03)", func() {
	It("conserves Usage == Summary == WindowManifest across mid-window Pod deletion and boundary seal", func() {
		fileRoot, err := os.MkdirTemp("", "metering-manifest-*")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { _ = os.RemoveAll(fileRoot) })

		var mu sync.Mutex
		var manifests []exporter.WindowManifest
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
				if strings.Contains(line, exporter.CloudEventTypeManifest) {
					var ce struct {
						Data exporter.WindowManifest `json:"data"`
					}
					if json.Unmarshal([]byte(line), &ce) == nil && ce.Data.MeterRef != "" {
						mu.Lock()
						manifests = append(manifests, ce.Data)
						mu.Unlock()
					}
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		DeferCleanup(srv.Close)

		h := newHarness()
		h.opts.ClusterName = "bz1-dev1"
		h.opts.ExportPolicy = sinks.Policy{
			AllowInsecureHTTP: true,
			AllowCIDRs:        []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
			FileRoot:          fileRoot,
		}
		h.at(10)
		h.start()
		DeferCleanup(func() { h.shutdown() })

		ns := newNamespace("conserve")
		meter := newMeter("conserve-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Rollup = &meteringv1alpha1.RollupSpec{
				Enabled:        true,
				WindowDuration: &metav1.Duration{Duration: time.Minute},
				GroupBy:        []meteringv1alpha1.RollupGroupBy{},
			}
			s.Export = &meteringv1alpha1.ExportSpec{
				EmitWindowManifest: true,
				Sinks: []meteringv1alpha1.NamedExportSinkSpec{
					{
						Name:    "wh",
						Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
					},
					{
						Name: "local",
						File: &meteringv1alpha1.FileSinkSpec{Directory: "out", Format: exporter.FormatJSON},
					},
				},
			}
		}, ns)
		st := h.waitReady(meter.Name)

		// Pod A runs [15, 35) -> deleted mid-window (20s * 500m = 10,000 mCPU*s).
		// Pod B runs [15, 60) -> sealed at boundary (45s * 1000m = 45,000 mCPU*s).
		h.at(15)
		podA := newPod(ns, "pod-mid-del", "500m")
		podB := newPod(ns, "pod-boundary", "1000m")
		Eventually(tracked(st, string(podA.UID))).Should(BeTrue())
		Eventually(tracked(st, string(podB.UID))).Should(BeTrue())

		h.at(35)
		podA.Status.Phase = corev1.PodSucceeded
		podA.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "c",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(h.base.Add(35 * time.Second))},
			},
		}}
		Expect(k8sClient.Status().Update(ctx, podA)).To(Succeed())
		h.sync(meteringv1alpha1.MeteredKindPod, podA)
		Eventually(h.usageAt(ns, meter.Name, "pod-mid-del", 0)).Should(closedWith(20, meteringv1alpha1.ReasonResourceTerminated))

		// Advance past window boundary (+65s) and seal.
		h.at(65)
		h.rt.Tick(ctx)
		Eventually(h.usageAt(ns, meter.Name, "pod-boundary", 0)).Should(closedWith(45, meteringv1alpha1.ReasonWindowClosed))

		// Verify ResourceUsage sum.
		allUsages := usages(ns, meter.Name)
		Expect(allUsages).To(HaveLen(2))
		var sumUsageCPU, sumUsageMem int64
		for _, u := range allUsages {
			Expect(u.Labels[meteringv1alpha1.LabelShard]).To(Equal("0"))
			sumUsageCPU += u.Status.Usage.CPUMilliCoreSeconds
			sumUsageMem += u.Status.Usage.MemoryByteSeconds
		}
		Expect(sumUsageCPU).To(Equal(int64(500*20 + 1000*45)))

		// Verify ResourceUsageSummary equals sum(ResourceUsage).
		var sumList meteringv1alpha1.ResourceUsageSummaryList
		Expect(k8sClient.List(ctx, &sumList, client.InNamespace(ns))).To(Succeed())
		Expect(sumList.Items).To(HaveLen(1))
		Expect(sumList.Items[0].Status.RecordCount).To(Equal(int32(2)))
		Expect(sumList.Items[0].Status.Usage.CPUMilliCoreSeconds).To(Equal(sumUsageCPU))
		Expect(sumList.Items[0].Status.Usage.MemoryByteSeconds).To(Equal(sumUsageMem))

		// Verify WindowManifest includes BOTH mid-window deleted podA AND boundary-sealed podB!
		Eventually(func() int {
			mu.Lock()
			defer mu.Unlock()
			return len(manifests)
		}, 10*time.Second, 50*time.Millisecond).Should(Equal(1))

		mu.Lock()
		wm := manifests[0]
		mu.Unlock()
		Expect(wm.RecordCount).To(Equal(2))
		Expect(wm.Totals["cpu"]).To(Equal(sumUsageCPU))
		Expect(wm.Totals["memory"]).To(Equal(sumUsageMem))

		// BUG-02: Verify FileSink wrote non-colliding window-<stamp>-shard-0-of-1.json manifest file.
		ws := h.base.UTC()
		manifestPath := filepath.Join(
			fileRoot, "out", "_manifests",
			"cluster=bz1-dev1",
			fmt.Sprintf("meter=%s", meter.Name),
			fmt.Sprintf("date=%s", ws.Format("2006-01-02")),
			fmt.Sprintf("hour=%s", ws.Format("15")),
			fmt.Sprintf("window-%s-shard-0-of-1.json", ws.Format("20060102T150405Z")),
		)
		Eventually(func() error {
			_, err := os.Stat(manifestPath)
			return err
		}, 10*time.Second, 50*time.Millisecond).Should(Succeed())

		// Verify real-time lazy Prometheus UsageCollector reports accurate cumulative CPU millicore-seconds.
		totals, _ := st.engine.CollectWorkloadTotals(h.clk.Now().Unix())
		var engineTotalCPU int64
		for _, wt := range totals {
			engineTotalCPU += wt.Totals.CPU
		}
		// At t=+65s: closed windows (55,000) + podB active [60, 65) (5s * 1000m = 5,000) = 60,000 mCPU*s.
		Expect(engineTotalCPU).To(Equal(sumUsageCPU + 5000))
	})

	It("captures pre-existing Namespace annotations on hot whitelist widen and drains rollups for deleted Namespaces", func() {
		metering.SetAnnotationWhitelist(nil)
		ns := fmt.Sprintf("hotann-%d", nsSeq.Add(1))
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:        ns,
				Annotations: map[string]string{"metering.example.org/cost-center": "cc-preexisting"},
			},
		})).To(Succeed())

		h := newHarness()
		h.at(10)
		h.start()
		DeferCleanup(func() { h.shutdown() })

		h.at(15)
		pod := newPod(ns, "pre-pod", "250m")
		meter := newMeter("hotann-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Dimensions = meteringv1alpha1.DimensionExtractorSpec{
				NamespaceAnnotations: []string{"metering.example.org/cost-center"},
			}
			s.Rollup = &meteringv1alpha1.RollupSpec{
				Enabled:        true,
				WindowDuration: &metav1.Duration{Duration: time.Minute},
			}
		}, ns)
		st := h.waitReady(meter.Name)
		Eventually(tracked(st, string(pod.UID))).Should(BeTrue())

		h.at(65)
		h.rt.Tick(ctx)
		u := h.usageAt(ns, meter.Name, "pre-pod", 0)()
		Expect(u).NotTo(BeNil())
		Expect(u.Status.Dimensions["metering.example.org/cost-center"]).To(Equal("cc-preexisting"))

		// Queue a rollup contribution for a non-existent/deleted namespace: foldRollup must drain cleanly without error.
		st.addPendingWithCap("gone-u1", metering.RollupContribution{
			Summary: "gone-sum-1", Namespace: "deleted-ns-nonexistent",
			Bucket: h.base, BucketEnd: h.base.Add(time.Minute),
			WindowEnd: h.base.Add(time.Minute),
			Active:    30,
		}, meter.Name, 500)
		Expect(h.rt.foldRollup(ctx, st, h.base.Add(time.Minute), false)).To(Succeed())
	})
})
