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
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

var _ = Describe("Negative, Security, Fault-Injection, Crash-Recovery & Cleanup E2E", Ordered, func() {
	BeforeAll(func() {
		requireControlPlaneMode()
	})

	AfterEach(func() {
		cleanupControlPlaneSpec(context.Background())
	})

	It("enforces CRD CEL, ValidatingAdmissionPolicies, Secret auth, SSRF, saturation & /metrics DoS", func() {
		ctx := context.Background()
		bundle := generateTLSBundle()
		wh := startMockWebhook(bundle, false, "")
		fileRoot := GinkgoT().TempDir()
		// Start manager WITHOUT AllowCIDRs so SSRF guard blocks 127.0.0.1!
		mp := startManager(managerSpec{
			PodName:  "mgr-neg-sec-0",
			FileRoot: fileRoot,
		})

		ns := createTenantNS(ctx, "sec", nil, nil)
		nodeName := "e2e-node-sec-1"
		node := createNode(ctx, nodeName, map[string]string{
			meteringv1alpha1.DefaultTenantNamespaceLabel: ns,
		}, "8", "32Gi")

		// 1. CRD CEL invalid input rejections.
		invalidMeters := []*meteringv1alpha1.ResourceMeter{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-subsec"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					WindowDuration: &metav1.Duration{Duration: time.Minute + 500*time.Millisecond},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-nondivisor"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					WindowDuration: &metav1.Duration{Duration: 7 * time.Minute},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-stream-nosink"},
				Spec:       meteringv1alpha1.ResourceMeterSpec{LedgerMode: meteringv1alpha1.LedgerModeStreamOnly},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-sum-norollup"},
				Spec:       meteringv1alpha1.ResourceMeterSpec{LedgerMode: meteringv1alpha1.LedgerModeSummaryOnly},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-s3-dual-auth"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Export: &meteringv1alpha1.ExportSpec{
						S3: &meteringv1alpha1.S3SinkSpec{
							Bucket:      "valid-bucket",
							Region:      "us-east-1",
							SecretRef:   &meteringv1alpha1.SecretRef{Name: "s"},
							WebIdentity: &meteringv1alpha1.S3WebIdentitySpec{RoleARN: "arn:aws:iam::123:role/r"},
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-header-ws"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Export: &meteringv1alpha1.ExportSpec{
						Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
							Name: "w",
							Webhook: &meteringv1alpha1.WebhookSinkSpec{
								URL:     "https://ingest.example.com/v1",
								Headers: map[string]string{"  Authorization": "Bearer stolen"},
							},
						}},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-header-ts"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Export: &meteringv1alpha1.ExportSpec{
						Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
							Name: "w",
							Webhook: &meteringv1alpha1.WebhookSinkSpec{
								URL:     "https://ingest.example.com/v1",
								Headers: map[string]string{"X-Metering-Timestamp": "123"},
							},
						}},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-recordtype"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Export: &meteringv1alpha1.ExportSpec{
						Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
							Name:        "f",
							RecordTypes: []string{"ResourceUsages"},
							File:        &meteringv1alpha1.FileSinkSpec{Directory: "out"},
						}},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "bad-file-zstd"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Export: &meteringv1alpha1.ExportSpec{
						File: &meteringv1alpha1.FileSinkSpec{
							Directory:   "out",
							Format:      meteringv1alpha1.ExportFormatJSON,
							Compression: meteringv1alpha1.ExportCompressionZstd,
						},
					},
				},
			},
		}
		for _, bad := range invalidMeters {
			Expect(k8sClient.Create(ctx, bad)).NotTo(Succeed(), "expected CEL to reject %s", bad.Name)
		}

		// 2. Real ValidatingAdmissionPolicy enforcement:
		// (a) Non-controller tenant SA cannot CREATE ResourceUsage (protect-usage-records).
		tenantCl := impersonatedClient("system:serviceaccount:"+ns+":default", []string{"system:serviceaccounts"})
		forged := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: "forged-rusage", Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    "any",
				ResourceRef: meteringv1alpha1.ObjectReference{Kind: kindPod, Name: "p", UID: "u"},
				WindowStart: metav1.NewTime(time.Now().UTC().Truncate(time.Hour)),
				WindowEnd:   metav1.NewTime(time.Now().UTC().Truncate(time.Hour).Add(time.Hour)),
			},
		}
		err := tenantCl.Create(ctx, forged)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "VAP must forbid tenant ResourceUsage write, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("immutable metering ledgers"),
			"must be rejected specifically by protect-usage-records VAP, not RBAC: %v", err)

		// (b) Kubelet (system:nodes) cannot alter metering.scclabs.dev/tenant-namespace on Node (AUTH-03).
		nodeCl := impersonatedClient("system:node:"+nodeName, []string{"system:nodes"})
		var liveNode corev1.Node
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: node.Name}, &liveNode)).To(Succeed())
		tampered := liveNode.DeepCopy()
		tampered.Labels[meteringv1alpha1.DefaultTenantNamespaceLabel] = "kube-system"
		err = nodeCl.Update(ctx, tampered)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "VAP must forbid kubelet tenant-label mutation, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("tenant-namespace"),
			"must be rejected specifically by protect-node-tenant-label VAP, not RBAC: %v", err)

		// Kubelet updating an unrelated Node label IS still allowed.
		okNode := liveNode.DeepCopy()
		okNode.Labels["example.io/health"] = "ok"
		Expect(nodeCl.Update(ctx, okNode)).To(Succeed())

		// 3. Confused-Deputy Secret rejections (AUTH-02) & SSRF block.
		createExportSecret(ctx, "unlabeled-sec", corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyBearer: []byte("nope")}, false, nil)
		createExportSecret(ctx, "scoped-sec", corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyBearer: []byte("only-other")}, true,
			map[string]string{meteringv1alpha1.AnnotationAllowedMeters: "other-meter"})

		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-unlabeled-sec"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{ns}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "wh",
						Webhook: &meteringv1alpha1.WebhookSinkSpec{
							URL:       wh.URL(),
							SecretRef: &meteringv1alpha1.SecretRef{Name: "unlabeled-sec"},
						},
					}},
				},
			},
		})
		waitMeterCondition(ctx, "e2e-unlabeled-sec", meteringv1alpha1.ConditionExportConfigured, metav1.ConditionFalse)

		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "e2e-disallowed-meter-sec"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{ns}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "wh",
						Webhook: &meteringv1alpha1.WebhookSinkSpec{
							URL:       wh.URL(),
							SecretRef: &meteringv1alpha1.SecretRef{Name: "scoped-sec"},
						},
					}},
				},
			},
		})
		waitMeterCondition(ctx, "e2e-disallowed-meter-sec", meteringv1alpha1.ConditionExportConfigured, metav1.ConditionFalse)

		// 4. Protected namespace exclusion + VULN-01 int64 overflow saturation + VULN-02 /metrics collision resilience.
		secMeter := "e2e-sec-runtime"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: secMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{ns, "kube-system", ctrlNamespace}},
				PodPolicy: meteringv1alpha1.PodMeteringPolicy{
					ResourcePolicy: meteringv1alpha1.ResourceCalculationPolicyMaxRequestsLimits,
				},
			},
		})
		waitMeterCondition(ctx, secMeter, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Pod in kube-system must NEVER be metered even though listed in selector.namespaces.
		ksPod := createScheduledPod(ctx, "kube-system", "e2e-sys-probe", nodeName, "1", "1Gi")
		DeferCleanup(func() {
			_ = k8sClient.Delete(context.Background(), ksPod, client.GracePeriodSeconds(0))
		})

		// VULN-01: Two containers with huge limits (~5e18 bytes each) must saturate to MaxInt64, NOT wrap to 0!
		hugePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "overflow-pod", Namespace: ns},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				Containers: []corev1.Container{
					{
						Name: "c1", Image: testPauseImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
							Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("5000000000000000000")},
						},
					},
					{
						Name: "c2", Image: testPauseImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
							Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("5000000000000000000")},
						},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, hugePod)).To(Succeed())
		hugePod.Status.Phase = corev1.PodRunning
		Expect(k8sClient.Status().Update(ctx, hugePod)).To(Succeed())

		// VULN-02: Two pods with ownerNames that sanitize identically ("foo:bar" vs "foo-bar") must NOT break /metrics!
		ctrlTrue := true
		for i, ownerName := range []string{"foo:bar", "foo-bar"} {
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("collide-%d", i), Namespace: ns,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: appsV1APIVersion, Kind: "Deployment", Name: ownerName,
						UID: types.UID(fmt.Sprintf("uid-col-%d", i)), Controller: &ctrlTrue,
					}},
				},
				Spec: corev1.PodSpec{
					NodeName: nodeName,
					Containers: []corev1.Container{{
						Name: "c", Image: testPauseImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, p)).To(Succeed())
			p.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
		}

		time.Sleep(2200 * time.Millisecond)
		// /metrics MUST return HTTP 200 (never 500 from duplicate Prometheus label sets).
		_, code, err := mp.ScrapeMetrics()
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusOK))

		Expect(k8sClient.Delete(ctx, hugePod, client.GracePeriodSeconds(0))).To(Succeed())
		Expect(k8sClient.Delete(ctx, ksPod, client.GracePeriodSeconds(0))).To(Succeed())

		uHuge := waitClosedUsage(ctx, ns, secMeter, "Pod", hugePod.Name)
		Expect(uHuge.Status.Usage.MemoryByteSeconds).To(Equal(int64(math.MaxInt64)),
			"VULN-01: huge limits must saturate to MaxInt64, never wrap to zero")

		// Verify post-seal status immutability via CEL even for admin.
		tamperedUsage := uHuge.DeepCopy()
		tamperedUsage.Status.Dimensions = map[string]string{"tampered": "yes"}
		Expect(k8sClient.Status().Update(ctx, tamperedUsage)).NotTo(Succeed(), "post-seal dimensions must be frozen by CEL")

		// Verify kube-system produced zero ResourceUsage records.
		Expect(listAllUsages(ctx, "kube-system")).To(BeEmpty(), "kube-system must never be metered")
	})

	It("isolates failing/hanging sinks, spills to WAL without duplication, and holds unexported CRs", func() {
		ctx := context.Background()
		bundle := generateTLSBundle()
		flakyWH := startMockWebhook(bundle, false, "")
		flakyWH.SetMode(webhook503RetryAfter)
		hangWH := startMockWebhook(bundle, false, "")
		hangWH.SetMode(webhookHang)

		fileRoot := GinkgoT().TempDir()
		spillDir := GinkgoT().TempDir()
		mp := startManager(managerSpec{
			PodName:       "mgr-fault-wal-0",
			FileRoot:      fileRoot,
			SpillDir:      spillDir,
			SpillMaxBytes: 16 << 20,
			AllowCIDRs:    e2eLoopbackCIDRs,
			GCInterval:    2 * time.Second,
			FlushInterval: 200 * time.Millisecond,
		})

		nsStream := createTenantNS(ctx, "wal-stream", nil, nil)
		nsHold := createTenantNS(ctx, "hold-gc", nil, nil)
		nodeName := "e2e-node-wal-1"
		createNode(ctx, nodeName, nil, "8", "32Gi")

		createExportSecret(ctx, e2eWALCASecret, corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyCA: bundle.CAPEM}, true, nil)

		// 1. StreamOnly meter with healthy File sink + failing 503 Webhook + hanging/timing-out Webhook.
		streamMeter := "e2e-wal-isolation"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: streamMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				LedgerMode:     meteringv1alpha1.LedgerModeStreamOnly,
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{nsStream}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{
						{
							Name: "healthy-file",
							File: &meteringv1alpha1.FileSinkSpec{Directory: "healthy", Format: meteringv1alpha1.ExportFormatJSON},
						},
						{
							Name: "flaky-wh",
							Webhook: &meteringv1alpha1.WebhookSinkSpec{
								URL:         flakyWH.URL(),
								CASecretRef: &meteringv1alpha1.SecretRef{Name: e2eWALCASecret},
								Timeout:     &metav1.Duration{Duration: 2 * time.Second},
							},
						},
						{
							Name: "hanging-wh",
							Webhook: &meteringv1alpha1.WebhookSinkSpec{
								URL:         hangWH.URL(),
								CASecretRef: &meteringv1alpha1.SecretRef{Name: e2eWALCASecret},
								Timeout:     &metav1.Duration{Duration: 500 * time.Millisecond},
							},
						},
					},
				},
			},
		})
		waitMeterCondition(ctx, streamMeter, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// 2. PerResourceOnSeal meter with requireExportBeforeDelete=true and 1s retentionPeriod.
		holdTrue := true
		holdMeter := "e2e-hold-ttl"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: holdMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration:  &metav1.Duration{Duration: time.Hour},
				RetentionPeriod: &metav1.Duration{Duration: time.Second},
				Selector:        meteringv1alpha1.ResourceSelector{Namespaces: []string{nsHold}},
				Export: &meteringv1alpha1.ExportSpec{
					RequireExportBeforeDelete: &holdTrue,
					ExportMaxHoldPeriod:       &metav1.Duration{Duration: 24 * time.Hour},
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "flaky-wh-hold",
						Webhook: &meteringv1alpha1.WebhookSinkSpec{
							URL:         flakyWH.URL(),
							CASecretRef: &meteringv1alpha1.SecretRef{Name: e2eWALCASecret},
							Timeout:     &metav1.Duration{Duration: 2 * time.Second},
						},
					}},
				},
			},
		})
		waitMeterCondition(ctx, holdMeter, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Inject an already-expired (windowEnd = now - 1h) closed unexported ResourceUsage so GC immediately
		// evaluates retentionPeriod=1s and MUST hold it until flaky-wh recovers and marks it exported.
		pastStart := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour)
		pastEnd := pastStart.Add(time.Hour)
		expiredHeld := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "expired-unexported-held",
				Namespace: nsHold,
				Labels: map[string]string{
					meteringv1alpha1.LabelMeterName:    holdMeter,
					meteringv1alpha1.LabelWindowClosed: labelTrue,
					meteringv1alpha1.LabelExported:     "false",
					meteringv1alpha1.LabelShard:        "0",
				},
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    holdMeter,
				ResourceRef: meteringv1alpha1.ObjectReference{Kind: kindPod, Name: "expired-held-pod", UID: "uid-expired-held"},
				WindowStart: metav1.NewTime(pastStart),
				WindowEnd:   metav1.NewTime(pastEnd),
			},
		}
		Expect(k8sClient.Create(ctx, expiredHeld)).To(Succeed())
		expiredHeld.Status.WindowClosed = true
		expiredHeld.Status.Exported = false
		expiredHeld.Status.Usage.CPUMilliCoreSeconds = 1000
		Expect(k8sClient.Status().Update(ctx, expiredHeld)).To(Succeed())

		pStream := createScheduledPod(ctx, nsStream, "wal-pod", nodeName, "1", "512Mi")
		pHold := createScheduledPod(ctx, nsHold, "hold-pod", nodeName, "500m", "256Mi")
		time.Sleep(2200 * time.Millisecond)
		Expect(k8sClient.Delete(ctx, pStream, client.GracePeriodSeconds(0))).To(Succeed())
		Expect(k8sClient.Delete(ctx, pHold, client.GracePeriodSeconds(0))).To(Succeed())

		// ADD-02: healthy-file receives record immediately even while flaky-wh returns 503 AND hanging-wh times out!
		countHealthyFiles := func() int {
			var n int
			_ = filepath.WalkDir(filepath.Join(fileRoot, "healthy"), func(_ string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					n++
				}
				return nil
			})
			return n
		}
		Eventually(countHealthyFiles, 15*time.Second, 200*time.Millisecond).Should(Equal(1))

		// ROB-03: failing/hanging sinks exhaust in-memory retries and spill to WAL on disk while staying unacked.
		waitMetricPositive(mp, "metering_export_spill_bytes")
		Eventually(func() int {
			entries, _ := os.ReadDir(spillDir)
			return len(entries)
		}, 35*time.Second, 250*time.Millisecond).Should(BeNumerically(">=", 1))

		// Hold test: live pHold is closed/unexported AND expiredHeld is past retentionPeriod=1s, yet GC MUST hold it.
		uHold := waitClosedUsage(ctx, nsHold, holdMeter, "Pod", pHold.Name)
		Expect(uHold.Status.Exported).To(BeFalse())
		Consistently(func() error {
			var cur meteringv1alpha1.ResourceUsage
			return k8sClient.Get(ctx, types.NamespacedName{Namespace: nsHold, Name: expiredHeld.Name}, &cur)
		}, 5*time.Second, 500*time.Millisecond).Should(Succeed(), "requireExportBeforeDelete must hold expired unexported CR")

		// Now recover BOTH flaky-wh and hanging-wh -> WAL replays & acks to 0 bytes, healthy-file NOT duplicated,
		// and expiredHeld is exported AND then garbage-collected on the next 2s GC tick!
		flakyWH.SetMode(webhookOK)
		hangWH.SetMode(webhookOK)
		Eventually(func() bool {
			var sawStream, sawHold, sawExpired bool
			for _, rec := range flakyWH.AllRecords() {
				switch rec.ResourceRef.Name {
				case pStream.Name:
					sawStream = true
				case pHold.Name:
					sawHold = true
				case "expired-held-pod":
					sawExpired = true
				}
			}
			var sawHangStream bool
			for _, rec := range hangWH.AllRecords() {
				if rec.ResourceRef.Name == pStream.Name {
					sawHangStream = true
				}
			}
			return sawStream && sawHold && sawExpired && sawHangStream
		}, 35*time.Second, 300*time.Millisecond).Should(BeTrue(), "expected recovered webhooks to receive WAL + held records")

		Eventually(func() int {
			entries, _ := os.ReadDir(spillDir)
			return len(entries)
		}, 20*time.Second, 250*time.Millisecond).Should(Equal(0), "acked WAL segments must be removed from disk")

		// Once exported, expiredHeld (past retentionPeriod=1s) MUST be deleted by GC.
		heldKey := types.NamespacedName{Namespace: nsHold, Name: expiredHeld.Name}
		Eventually(func() bool {
			var cur meteringv1alpha1.ResourceUsage
			return apierrors.IsNotFound(k8sClient.Get(ctx, heldKey, &cur))
		}, 20*time.Second, 250*time.Millisecond).Should(BeTrue(), "exported expired CR must be garbage-collected once unheld")

		// healthy-file was already recorded in SpillEntry.Done, so replay must NOT write a duplicate file.
		Expect(countHealthyFiles()).To(Equal(1))
	})

	It("recovers from graceful SIGTERM shutdown and hard SIGKILL crash with downtime resize", func() {
		ctx := context.Background()
		bundle := generateTLSBundle()
		wh := startMockWebhook(bundle, false, "")
		wh.SetMode(webhook503RetryAfter)

		spillDir := GinkgoT().TempDir()
		ns := createTenantNS(ctx, "restart", nil, nil)
		nodeName := "e2e-node-restart-1"
		createNode(ctx, nodeName, nil, "8", "32Gi")

		createExportSecret(ctx, "e2e-rst-ca", corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyCA: bundle.CAPEM}, true, nil)

		meterName := "e2e-restart-meter"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{ns}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "rst-wh",
						Webhook: &meteringv1alpha1.WebhookSinkSpec{
							URL:         wh.URL(),
							CASecretRef: &meteringv1alpha1.SecretRef{Name: "e2e-rst-ca"},
							Timeout:     &metav1.Duration{Duration: 2 * time.Second},
						},
					}},
				},
			},
		})

		// Phase A: Start manager #1, create pod, resize once to produce an in-window multi-segment checkpoint.
		mp1 := startManager(managerSpec{
			PodName:       "mgr-restart-1",
			SpillDir:      spillDir,
			SpillMaxBytes: 16 << 20,
			AllowCIDRs:    e2eLoopbackCIDRs,
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		pod := createScheduledPod(ctx, ns, "resize-crash-pod", nodeName, "1", "512Mi")
		time.Sleep(2200 * time.Millisecond)

		var livePod corev1.Pod
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &livePod)).To(Succeed())
		livePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "worker",
			AllocatedResources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		}}
		Expect(k8sClient.Status().Update(ctx, &livePod)).To(Succeed())
		time.Sleep(2200 * time.Millisecond)

		// Graceful SIGTERM flushes multi-segment checkpoint and exits cleanly (code 0).
		Expect(mp1.StopGraceful()).To(Succeed(), "manager must exit 0 on SIGTERM")

		// Verify open multi-segment checkpoint CR was persisted before exit.
		Eventually(func() bool {
			for _, u := range listAllUsages(ctx, ns) {
				if u.Spec.ResourceRef.Name == pod.Name && !u.Status.WindowClosed && u.Status.Usage.CPUMilliCoreSeconds > 0 {
					return true
				}
			}
			return false
		}, 10*time.Second, 200*time.Millisecond).Should(BeTrue(), "graceful SIGTERM must persist open checkpoint")

		// Phase B: Start manager #2, wait for it to restore checkpoint, then SIGKILL it!
		mp2 := startManager(managerSpec{
			PodName:       "mgr-restart-2",
			SpillDir:      spillDir,
			SpillMaxBytes: 16 << 20,
			AllowCIDRs:    e2eLoopbackCIDRs,
		})
		time.Sleep(1500 * time.Millisecond)
		mp2.KillHard()

		// While manager is dead (downtime), resize pod again to 4 CPU (tests ROB-04 restored rate-change path!).
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &livePod)).To(Succeed())
		livePod.Status.ContainerStatuses[0].AllocatedResources[corev1.ResourceCPU] = resource.MustParse("4")
		Expect(k8sClient.Status().Update(ctx, &livePod)).To(Succeed())
		time.Sleep(2200 * time.Millisecond)

		// Phase C: Start manager #3, recover webhook, delete pod -> verify continuous usage + single closed record!
		wh.SetMode(webhookOK)
		_ = startManager(managerSpec{
			PodName:       "mgr-restart-3",
			SpillDir:      spillDir,
			SpillMaxBytes: 16 << 20,
			AllowCIDRs:    e2eLoopbackCIDRs,
		})
		time.Sleep(2200 * time.Millisecond)
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())

		uFinal := waitClosedUsage(ctx, ns, meterName, "Pod", pod.Name)
		// Should include pre-SIGTERM (1*2s + 2*2s) + downtime (2*3s+) + post-restart (4*2s) => well above 10,000 mCore*s!
		Expect(uFinal.Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">=", 10000))
		Eventually(func() bool {
			var cur meteringv1alpha1.ResourceUsage
			return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: uFinal.Name}, &cur) == nil &&
				cur.Status.Exported
		}, 20*time.Second, 250*time.Millisecond).Should(BeTrue())

		// Verify exactly 1 ResourceUsage exists for this pod (no duplicate records after restarts).
		var countForPod int
		for _, u := range listAllUsages(ctx, ns) {
			if u.Spec.ResourceRef.Name == pod.Name {
				countForPod++
			}
		}
		Expect(countForPod).To(Equal(1))
	})

	It("handles 2-shard concurrency, hot sink reconfig, namespace flush, recreate, and orphan GC", func() {
		ctx := context.Background()
		fileRoot := GinkgoT().TempDir()
		nsSub := createTenantNS(ctx, "subshard", nil, nil)
		nsTerm := createTenantNS(ctx, "termflush", nil, nil)
		nsOther := createTenantNS(ctx, "shardother", nil, nil)
		nodeName := "e2e-node-shard-1"
		createNode(ctx, nodeName, nil, "32", "128Gi")

		// Start 2 real concurrent shards with leader election & sub-sharding on nsSub!
		shard0 := startManager(managerSpec{
			PodName:            "metering-controller-manager-0",
			ShardIndex:         0,
			ShardTotal:         2,
			SubshardNamespaces: nsSub,
			LeaderElect:        true,
			FileRoot:           fileRoot,
			GCInterval:         2 * time.Second,
		})
		shard1 := startManager(managerSpec{
			PodName:            "metering-controller-manager-1",
			ShardIndex:         1,
			ShardTotal:         2,
			SubshardNamespaces: nsSub,
			LeaderElect:        true,
			FileRoot:           fileRoot,
			GCInterval:         2 * time.Second,
		})

		// Verify both shard Leases were acquired cleanly.
		for _, leaseName := range []string{"metering.scclabs.dev-shard-0", "metering.scclabs.dev-shard-1"} {
			Eventually(func() string {
				var l coordinationv1.Lease
				if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ctrlNamespace, Name: leaseName}, &l); err != nil {
					return ""
				}
				if l.Spec.HolderIdentity == nil {
					return ""
				}
				return *l.Spec.HolderIdentity
			}, 20*time.Second, 200*time.Millisecond).ShouldNot(BeEmpty(), "lease %s not acquired", leaseName)
		}

		meterName := "e2e-sharded-concurrent"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{nsSub, nsTerm, nsOther}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "f1",
						File: &meteringv1alpha1.FileSinkSpec{Directory: "sharded-v1", Format: meteringv1alpha1.ExportFormatJSON},
					}},
				},
			},
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Concurrently burst 12 Pods in nsSub + pods in nsTerm and nsOther while hot-swapping sink config (RACE-01).
		var wg sync.WaitGroup
		pods := make([]*corev1.Pod, 12)
		for i := range 12 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				pods[idx] = createScheduledPod(ctx, nsSub, fmt.Sprintf("burst-%02d", idx), nodeName, "250m", "128Mi")
			}(i)
		}
		pTerm := createScheduledPod(ctx, nsTerm, "term-pod", nodeName, "500m", "256Mi")
		pOther := createScheduledPod(ctx, nsOther, "other-pod", nodeName, "500m", "256Mi")
		wg.Wait()

		time.Sleep(2200 * time.Millisecond)

		// Hot-swap sink directory on ResourceMeter concurrently with Pod deletions!
		var curMeter meteringv1alpha1.ResourceMeter
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &curMeter)).To(Succeed())
		curMeter.Spec.Export.Sinks[0].File.Directory = "sharded-v2"
		Expect(k8sClient.Update(ctx, &curMeter)).To(Succeed())

		for _, p := range pods {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
		Expect(k8sClient.Delete(ctx, pOther, client.GracePeriodSeconds(0))).To(Succeed())

		// Verify all 12 sub-sharded pods sealed cleanly across BOTH shard=0 and shard=1!
		Eventually(func() int {
			var closed int
			for _, u := range listAllUsages(ctx, nsSub) {
				if u.Spec.MeterRef == meterName && u.Status.WindowClosed {
					closed++
				}
			}
			return closed
		}, 30*time.Second, 300*time.Millisecond).Should(Equal(12))

		seenShards := map[string]bool{}
		for _, u := range listAllUsages(ctx, nsSub) {
			seenShards[u.Labels[meteringv1alpha1.LabelShard]] = true
		}
		Expect(seenShards).To(HaveKey("0"))
		Expect(seenShards).To(HaveKey("1"))

		// Trigger Namespace Terminating flush on nsTerm: Kubernetes NamespaceLifecycle forbids creating
		// brand-new CRs inside a Terminating namespace, so metering must handle that cleanly WITHOUT
		// stalling deletion AND still flush term-pod's sealed usage to the hot-swapped sharded-v2 sink!
		Expect(k8sClient.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsTerm}})).To(Succeed())
		Eventually(func() bool {
			var found bool
			_ = filepath.WalkDir(filepath.Join(fileRoot, "sharded-v2"), func(path string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				raw, rErr := os.ReadFile(path)
				if rErr == nil && strings.Contains(string(raw), pTerm.Name) &&
					strings.Contains(string(raw), `"recordType":"ResourceUsage"`) &&
					strings.Contains(string(raw), `"cpuMilliCoreSeconds":`) {
					found = true
				}
				return nil
			})
			return found
		}, 25*time.Second, 250*time.Millisecond).Should(BeTrue(),
			"Terminating namespace must flush term-pod to hot-swapped sharded-v2 sink without losing usage")

		// Delete and immediately recreate ResourceMeter with same name (UID reset, ROB-07).
		delMeter := &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: meterName}}
		Expect(k8sClient.Delete(ctx, delMeter)).To(Succeed())
		Eventually(func() bool {
			var tmp meteringv1alpha1.ResourceMeter
			return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &tmp))
		}, 15*time.Second, 150*time.Millisecond).Should(BeTrue())

		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration:  &metav1.Duration{Duration: time.Hour},
				RetentionPeriod: &metav1.Duration{Duration: time.Second},
				Selector:        meteringv1alpha1.ResourceSelector{Namespaces: []string{nsSub}},
			},
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Scale down from 2 shards -> 1 shard: stop shard-0 & shard-1, start shard-0 with ShardTotal=1.
		Expect(shard1.StopGraceful()).To(Succeed())
		Expect(shard0.StopGraceful()).To(Succeed())

		// Inject an already-expired closed ResourceUsage labeled shard=1 to verify scale-down orphan GC (ROB-06)!
		pastStart := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Hour)
		pastEnd := pastStart.Add(time.Hour)
		orphan := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orphan-shard1-record",
				Namespace: nsSub,
				Labels: map[string]string{
					meteringv1alpha1.LabelMeterName:    meterName,
					meteringv1alpha1.LabelWindowClosed: labelTrue,
					meteringv1alpha1.LabelExported:     labelTrue,
					meteringv1alpha1.LabelShard:        "1",
				},
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    meterName,
				ResourceRef: meteringv1alpha1.ObjectReference{Kind: kindPod, Name: "old-pod", UID: "old-uid-1"},
				WindowStart: metav1.NewTime(pastStart),
				WindowEnd:   metav1.NewTime(pastEnd),
			},
		}
		Expect(k8sClient.Create(ctx, orphan)).To(Succeed())
		orphan.Status.WindowClosed = true
		orphan.Status.Exported = true
		Expect(k8sClient.Status().Update(ctx, orphan)).To(Succeed())

		// Restart single shard-0 (ShardTotal=1, GCInterval=2s) -> must adopt and garbage-collect orphan shard=1 CR!
		_ = startManager(managerSpec{
			PodName:    "metering-controller-manager-0",
			ShardIndex: 0,
			ShardTotal: 1,
			GCInterval: 2 * time.Second,
		})
		Eventually(func() bool {
			var cur meteringv1alpha1.ResourceUsage
			return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsSub, Name: orphan.Name}, &cur))
		}, 20*time.Second, 250*time.Millisecond).Should(BeTrue(),
			"shard-0 must garbage-collect expired orphan shard=1 ledger after scale-down (ROB-06)")

		// Clean up Leases created by sharded test so AfterSuite leaves cluster completely clean.
		for _, leaseName := range []string{"metering.scclabs.dev-shard-0", "metering.scclabs.dev-shard-1"} {
			_ = k8sClient.Delete(ctx, &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: ctrlNamespace},
			})
		}
	})
})
