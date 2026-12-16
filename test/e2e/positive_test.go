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
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	parquetgo "github.com/parquet-go/parquet-go"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/parquet"
)

const (
	e2eLoopbackCIDRs = "127.0.0.0/8,::1/128"
	e2eStorageClass  = "fast-nvme"
	e2eLBClass       = "service.k8s.aws/nlb"
	e2eSnapClass     = "csi-snap"
	e2eGWClass       = "envoy-gw"
	e2eNodeDedicated = "e2e-dedicated"
	e2eFormatCSV     = "csv"
)

var _ = Describe("Positive Full-Pipeline E2E", Ordered, func() {
	BeforeAll(func() {
		requireControlPlaneMode()
	})

	AfterEach(func() {
		cleanupControlPlaneSpec(context.Background())
	})

	It("meters all 7 resource kinds, KEP-753 resize, attribution, metrics, pause, dryRun and overlap", func() {
		ctx := context.Background()
		mp := startManager(managerSpec{PodName: "mgr-pos-kinds-0"})

		ns := createTenantNS(ctx, "kinds",
			map[string]string{labelKeyTeam: "ai-platform"},
			map[string]string{"org.example.io/unit": "research"},
		)
		nodeName := "e2e-node-kinds-1"
		node := createNode(ctx, nodeName, map[string]string{
			"topology.kubernetes.io/zone":                "us-west-2a",
			labelKeyInstType:                             "p5.48xlarge",
			e2eNodeDedicated:                             labelTrue,
			meteringv1alpha1.DefaultTenantNamespaceLabel: ns,
		}, "16", "64Gi")

		meterName := "e2e-all-kinds"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces: []string{ns},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{
						meteringv1alpha1.MeteredKindPod,
						meteringv1alpha1.MeteredKindPVC,
						meteringv1alpha1.MeteredKindService,
						meteringv1alpha1.MeteredKindResourceQuota,
						meteringv1alpha1.MeteredKindNode,
						meteringv1alpha1.MeteredKindVolumeSnapshot,
						meteringv1alpha1.MeteredKindGateway,
					},
				},
				NodeMetering: &meteringv1alpha1.NodeMeteringPolicy{
					NodeSelector: &metav1.LabelSelector{MatchLabels: map[string]string{e2eNodeDedicated: labelTrue}},
				},
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{
					NamespaceLabels:      []string{labelKeyTeam},
					NamespaceAnnotations: []string{"org.example.io/unit"},
					WorkloadLabels:       []string{labelKeyAppName},
					ResourceLabels:       []string{"tier"},
					NodeLabels:           []string{labelKeyInstType},
					BuiltinFields:        []string{"topologyZone", "schedulerName"},
					KeyAliases:           map[string]string{labelKeyInstType: "instance_type"},
				},
			},
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Create all 7 metered resources.
		pod := createDeploymentOwnedPod(ctx, ns, "trainer", "trainer-0", nodeName, "1", "1Gi",
			map[string]string{labelKeyAppName: "llm-train"},
			map[string]string{"tier": "gpu-pool"},
		)
		pvc := createBoundPVC(ctx, ns, "weights-pvc", e2eStorageClass, "20Gi")
		svc := createLoadBalancerService(ctx, ns, "infer-lb", e2eLBClass)
		rq := createResourceQuota(ctx, ns, "tenant-quota", "8", "32Gi")
		vs := createReadyVolumeSnapshot(ctx, ns, "ckpt-snap", e2eSnapClass, "10Gi")
		gw := createProvisionedGateway(ctx, ns, "edge-gw", e2eGWClass)

		// Verify all 7 resources are immediately tracked via the lazy Prometheus /metrics collector.
		waitMetricPositive(mp, `metering_usage_cpu_millicore_seconds_total{cluster="e2e-cluster",meter="e2e-all-kinds"`)
		waitMetricPositive(mp, `metering_usage_storage_byte_seconds_total{cluster="e2e-cluster",meter="e2e-all-kinds"`)
		waitMetricPositive(mp,
			`metering_usage_snapshot_storage_byte_seconds_total{cluster="e2e-cluster",meter="e2e-all-kinds"`)
		waitMetricPositive(mp, `metering_usage_extended_seconds_total{cluster="e2e-cluster",meter="e2e-all-kinds"`)

		// Verify overlapping meter detection + dryRun mode, then bump a benign annotation on meterName
		// to trigger an immediate status sync (rather than waiting the 60s statusRequeue interval).
		dryMeter := "e2e-dryrun-overlap"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: dryMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				DryRun:   true,
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{ns}},
			},
		})
		waitMeterCondition(ctx, dryMeter, meteringv1alpha1.ConditionDryRun, metav1.ConditionTrue)
		waitMeterCondition(ctx, dryMeter, meteringv1alpha1.ConditionOverlapDetected, metav1.ConditionTrue)

		var curMeter meteringv1alpha1.ResourceMeter
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &curMeter)).To(Succeed())
		curMeter.Spec.RetentionPeriod = &metav1.Duration{Duration: 24 * time.Hour}
		Expect(k8sClient.Update(ctx, &curMeter)).To(Succeed())

		Eventually(func() int32 {
			var m meteringv1alpha1.ResourceMeter
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &m); err != nil {
				return 0
			}
			return m.Status.ObservedResources
		}, 20*time.Second, 200*time.Millisecond).Should(BeNumerically(">=", 7))
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionOverlapDetected, metav1.ConditionTrue)
		waitMetricPositive(mp, `metering_shard_active_slots{cluster="e2e-cluster",meter="e2e-all-kinds"`)

		// Allow >= 2 seconds of active integration, then perform KEP-753 in-place resize on Pod.
		time.Sleep(2200 * time.Millisecond)
		var livePod corev1.Pod
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &livePod)).To(Succeed())
		Expect(livePod.Finalizers).To(BeEmpty(), "metering must NEVER inject finalizers on workload Pods")
		livePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: labelKeyApp,
			AllocatedResources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		}}
		Expect(k8sClient.Status().Update(ctx, &livePod)).To(Succeed())

		// Sleep 2s at resized rate, then delete all 6 namespaced objects and remove tenant label from Node to seal.
		time.Sleep(2200 * time.Millisecond)
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		Expect(k8sClient.Delete(ctx, pvc)).To(Succeed())
		// In envtest (no kube-controller-manager), StorageObjectInUseProtection attaches
		// kubernetes.io/pvc-protection finalizer; clear it so kube-apiserver removes the PVC.
		var livePVC corev1.PersistentVolumeClaim
		pvcKey := types.NamespacedName{Namespace: ns, Name: pvc.Name}
		if k8sClient.Get(ctx, pvcKey, &livePVC) == nil && len(livePVC.Finalizers) > 0 {
			livePVC.Finalizers = nil
			Expect(k8sClient.Update(ctx, &livePVC)).To(Succeed())
		}
		Expect(k8sClient.Delete(ctx, svc)).To(Succeed())
		Expect(k8sClient.Delete(ctx, rq)).To(Succeed())
		Expect(k8sClient.Delete(ctx, vs)).To(Succeed())
		Expect(k8sClient.Delete(ctx, gw)).To(Succeed())

		// Release dedicated Node from tenant by removing its tenant-namespace label -> seals Node immediately.
		var liveNode corev1.Node
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: node.Name}, &liveNode)).To(Succeed())
		delete(liveNode.Labels, meteringv1alpha1.DefaultTenantNamespaceLabel)
		Expect(k8sClient.Update(ctx, &liveNode)).To(Succeed())

		// Verify all 7 kinds produced closed ResourceUsage ledgers with exact attribution & dimensions.
		uPod := waitClosedUsage(ctx, ns, meterName, "Pod", pod.Name)
		Expect(uPod.Spec.WorkloadRef.Kind).To(Equal("Deployment"))
		Expect(uPod.Spec.WorkloadRef.Name).To(Equal("trainer"))
		Expect(uPod.Spec.OwnerChain).To(HaveLen(2))
		Expect(uPod.Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">=", 3000))
		Expect(uPod.Status.Dimensions[labelKeyTeam]).To(Equal("ai-platform"))
		Expect(uPod.Status.Dimensions["org.example.io/unit"]).To(Equal("research"))
		Expect(uPod.Status.Dimensions[labelKeyAppName]).To(Equal("llm-train"))
		Expect(uPod.Status.Dimensions["tier"]).To(Equal("gpu-pool"))
		Expect(uPod.Status.Dimensions["instance_type"]).To(Equal("p5.48xlarge"))
		Expect(uPod.Status.Dimensions["topologyZone"]).To(Equal("us-west-2a"))

		uPVC := waitClosedUsage(ctx, ns, meterName, "PersistentVolumeClaim", pvc.Name)
		Expect(uPVC.Status.Usage.StorageByteSeconds).To(BeNumerically(">", 0))
		Expect(uPVC.Status.Dimensions["storageClassName"]).To(Equal(e2eStorageClass))

		uSvc := waitClosedUsage(ctx, ns, meterName, "Service", svc.Name)
		Expect(uSvc.Status.Usage.ExtendedSeconds["service.k8s.io/loadbalancer"]).To(BeNumerically(">", 0))
		Expect(uSvc.Status.Dimensions["loadBalancerClass"]).To(Equal(e2eLBClass))

		uRQ := waitClosedUsage(ctx, ns, meterName, "ResourceQuota", rq.Name)
		Expect(uRQ.Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">", 0))

		uVS := waitClosedUsage(ctx, ns, meterName, "VolumeSnapshot", vs.GetName())
		Expect(uVS.Status.Usage.SnapshotStorageByteSeconds).To(BeNumerically(">", 0))
		Expect(uVS.Status.Dimensions["volumeSnapshotClassName"]).To(Equal(e2eSnapClass))

		uGW := waitClosedUsage(ctx, ns, meterName, "Gateway", gw.GetName())
		Expect(uGW.Status.Usage.ExtendedSeconds["gateway.networking.k8s.io/gateway"]).To(BeNumerically(">", 0))
		Expect(uGW.Status.Dimensions["gatewayClassName"]).To(Equal(e2eGWClass))

		uNode := waitClosedUsage(ctx, ns, meterName, "Node", node.Name)
		Expect(uNode.Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">", 0))

		// DryRun meter must have written ZERO ResourceUsages while incrementing dryrun metric.
		for _, u := range listAllUsages(ctx, ns) {
			Expect(u.Spec.MeterRef).NotTo(Equal(dryMeter), "dryRun meter must never persist ResourceUsages")
		}
		waitMetricPositive(mp, `metering_dryrun_estimated_records_total{cluster="e2e-cluster",meter="e2e-dryrun-overlap"`)

		// Verify spec.paused=true -> Paused=True/Ready=False and resume -> Paused=False/Ready=True.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &curMeter)).To(Succeed())
		curMeter.Spec.Paused = true
		Expect(k8sClient.Update(ctx, &curMeter)).To(Succeed())
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionPaused, metav1.ConditionTrue)
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionFalse)

		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &curMeter)).To(Succeed())
		curMeter.Spec.Paused = false
		Expect(k8sClient.Update(ctx, &curMeter)).To(Succeed())
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionPaused, metav1.ConditionFalse)
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)
	})

	It("delivers multi-sink exports (mTLS Webhook HMAC + rotation, S3 Parquet, OTLP, CSV, Manifest & Summary)", func() {
		ctx := context.Background()
		bundle := generateTLSBundle()
		wh := startMockWebhook(bundle, true, testHMACSecretVal)
		s3Srv := startMockS3(bundle)
		otlpSrv := startMockOTLP(bundle)

		fileRoot := GinkgoT().TempDir()
		_ = startManager(managerSpec{
			PodName:       "mgr-pos-export-0",
			FileRoot:      fileRoot,
			AllowCIDRs:    e2eLoopbackCIDRs,
			FlushInterval: 200 * time.Millisecond,
		})

		ns := createTenantNS(ctx, "export", map[string]string{labelKeyTeam: "billing-ops"}, nil)
		nodeName := "e2e-node-export-1"
		createNode(ctx, nodeName, nil, "8", "32Gi")

		meterName := "e2e-multi-sink"
		// Create authorized Secrets in metering-system (AUTH-02 label + allowed-meters/hosts).
		createExportSecret(ctx, e2eCABundleSecret, corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyCA: bundle.CAPEM}, true,
			map[string]string{meteringv1alpha1.AnnotationAllowedMeters: meterName})
		createExportSecret(ctx, "e2e-mtls-client", corev1.SecretTypeTLS,
			map[string][]byte{"tls.crt": bundle.ClientCertPEM, "tls.key": bundle.ClientKeyPEM}, true,
			map[string]string{meteringv1alpha1.AnnotationAllowedMeters: meterName})
		whSec := createExportSecret(ctx, "e2e-wh-creds", corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyBearer: []byte("tok-v1"), "hmacSecret": []byte(testHMACSecretVal)}, true,
			map[string]string{
				meteringv1alpha1.AnnotationAllowedMeters: meterName,
				meteringv1alpha1.AnnotationAllowedHosts:  "127.0.0.1",
			})
		createExportSecret(ctx, "e2e-s3-creds", corev1.SecretTypeOpaque,
			map[string][]byte{
				"accessKeyId":     []byte("AKIAE2ETEST0001"),
				"secretAccessKey": []byte("e2e-s3-secret-key"),
				"sessionToken":    []byte("e2e-sts-token"),
			}, true,
			map[string]string{meteringv1alpha1.AnnotationAllowedMeters: meterName})
		createExportSecret(ctx, "e2e-otlp-creds", corev1.SecretTypeOpaque,
			map[string][]byte{secretKeyBearer: []byte("otlp-tok-1")}, true, nil)

		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Minute},
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces:    []string{ns},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindPod},
				},
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{NamespaceLabels: []string{labelKeyTeam}},
				Rollup: &meteringv1alpha1.RollupSpec{
					Enabled:        true,
					WindowDuration: &metav1.Duration{Duration: time.Minute},
					GroupBy:        []meteringv1alpha1.RollupGroupBy{meteringv1alpha1.RollupGroupByWorkload},
				},
				Export: &meteringv1alpha1.ExportSpec{
					EmitWindowManifest: true,
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{
						{
							Name:        "mtls-wh",
							RecordTypes: []string{exporter.RecordTypeUsage, exporter.RecordTypeSummary},
							Webhook: &meteringv1alpha1.WebhookSinkSpec{
								URL:          wh.URL(),
								Format:       meteringv1alpha1.ExportFormatJSON,
								Headers:      map[string]string{"X-E2E-Suite": "positive"},
								SecretRef:    &meteringv1alpha1.SecretRef{Name: "e2e-wh-creds"},
								CASecretRef:  &meteringv1alpha1.SecretRef{Name: e2eCABundleSecret},
								TLSSecretRef: &meteringv1alpha1.SecretRef{Name: "e2e-mtls-client"},
							},
						},
						{
							Name: "ca-s3-parquet",
							S3: &meteringv1alpha1.S3SinkSpec{
								Endpoint:     s3Srv.Endpoint(),
								Region:       "us-east-1",
								Bucket:       "e2e-lake",
								Prefix:       "usage",
								UsePathStyle: true,
								Format:       meteringv1alpha1.ExportFormatParquet,
								Compression:  meteringv1alpha1.ExportCompressionZstd,
								SecretRef:    &meteringv1alpha1.SecretRef{Name: "e2e-s3-creds"},
								CASecretRef:  &meteringv1alpha1.SecretRef{Name: e2eCABundleSecret},
							},
						},
						{
							Name: "otel-logs",
							OTLP: &meteringv1alpha1.OTLPSinkSpec{
								Endpoint:    otlpSrv.Endpoint(),
								Compression: meteringv1alpha1.ExportCompressionGzip,
								SecretRef:   &meteringv1alpha1.SecretRef{Name: "e2e-otlp-creds"},
								CASecretRef: &meteringv1alpha1.SecretRef{Name: e2eCABundleSecret},
							},
						},
						{
							Name: "local-csv",
							File: &meteringv1alpha1.FileSinkSpec{
								Directory: "csv-out",
								Format:    meteringv1alpha1.ExportFormatCSV,
							},
						},
					},
				},
			},
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionExportConfigured, metav1.ConditionTrue)

		// Run a pod across the real 1-minute UTC boundary (plus a short pod to verify immediate seal + dynamic rotation).
		pShort := createScheduledPod(ctx, ns, "short-pod", nodeName, "500m", "256Mi")
		createScheduledPod(ctx, ns, "boundary-pod", nodeName, "1", "512Mi")
		time.Sleep(2200 * time.Millisecond)
		Expect(k8sClient.Delete(ctx, pShort, client.GracePeriodSeconds(0))).To(Succeed())

		// Wait until short-pod usage is exported to all 4 sinks.
		Eventually(func() bool {
			u := waitClosedUsage(ctx, ns, meterName, "Pod", pShort.Name)
			return u.Status.Exported && len(u.Status.ExportedSinks) == 4
		}, 25*time.Second, 250*time.Millisecond).Should(BeTrue(), "short-pod usage not exported to all 4 sinks")

		// Verify mTLS Webhook received valid Bearer v1 + timestamp-bound HMAC-SHA256 signature.
		dels := wh.Deliveries()
		Expect(dels).NotTo(BeEmpty())
		Expect(dels[0].ValidHMAC).To(BeTrue(), "webhook HMAC signature with X-Metering-Timestamp must verify")
		Expect(dels[0].Headers.Get(headerAuth)).To(Equal("Bearer tok-v1"))
		Expect(dels[0].Headers.Get("X-E2E-Suite")).To(Equal("positive"))

		// Verify S3 received valid SigV4 Parquet payload readable by parquet-go.
		s3Objs := s3Srv.Objects()
		Expect(s3Objs).NotTo(BeEmpty())
		var parquetFound bool
		for k, body := range s3Objs {
			if strings.HasSuffix(k, ".parquet") {
				rows, rErr := parquetgo.Read[parquet.Row](bytes.NewReader(body), int64(len(body)))
				Expect(rErr).NotTo(HaveOccurred())
				Expect(rows).NotTo(BeEmpty())
				parquetFound = true
			}
		}
		Expect(parquetFound).To(BeTrue(), "expected Parquet object uploaded to S3")

		// Verify OTLP received rich structured attributes.
		otlpJoined := strings.Join(otlpSrv.Payloads(), "\n")
		Expect(otlpJoined).To(ContainSubstring("metering.usage.cpu_millicore_seconds"))
		Expect(otlpJoined).To(ContainSubstring("metering.dimension.team"))

		// Verify FileSink wrote canonical 18-column lossless CSV under fileRoot/csv-out.
		var csvFiles []string
		Expect(filepath.WalkDir(filepath.Join(fileRoot, "csv-out"), func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(p, ".csv") {
				csvFiles = append(csvFiles, p)
			}
			return nil
		})).To(Succeed())
		Expect(csvFiles).NotTo(BeEmpty())
		rawCSV, err := os.ReadFile(csvFiles[0])
		Expect(err).NotTo(HaveOccurred())
		parsedCSV, err := csv.NewReader(bytes.NewReader(rawCSV)).ReadAll()
		Expect(err).NotTo(HaveOccurred())
		Expect(parsedCSV[0]).To(Equal(exporter.FlattenedCSVHeader))

		// Rotate Webhook bearerToken in Secret (ADD-01); wait for real UTC 1m boundary + 30s secret cache expiry.
		var liveSec corev1.Secret
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ctrlNamespace, Name: whSec.Name}, &liveSec)).To(Succeed())
		liveSec.Data[secretKeyBearer] = []byte("tok-v2-rotated")
		Expect(k8sClient.Update(ctx, &liveSec)).To(Succeed())

		// Wait up to 75s for the real 1-minute UTC boundary seal: WindowManifest + Summary export + rotated token!
		Eventually(func() bool {
			return len(wh.Manifests()) > 0
		}, 75*time.Second, 500*time.Millisecond).Should(BeTrue(), "expected UTC boundary WindowManifest on Webhook")

		Eventually(func() bool {
			var sums meteringv1alpha1.ResourceUsageSummaryList
			if err := k8sClient.List(ctx, &sums, client.InNamespace(ns)); err != nil {
				return false
			}
			for i := range sums.Items {
				if sums.Items[i].Spec.MeterRef == meterName &&
					sums.Items[i].Status.WindowClosed &&
					sums.Items[i].Status.Exported {
					return true
				}
			}
			return false
		}, 30*time.Second, 300*time.Millisecond).Should(BeTrue(), "expected closed and exported ResourceUsageSummary")

		// Trigger one post-TTL seal if the UTC boundary happened before the 30s secret cache expired.
		Eventually(func() bool {
			for _, d := range wh.Deliveries() {
				if d.Headers.Get(headerAuth) == "Bearer tok-v2-rotated" {
					return true
				}
			}
			pRot := createScheduledPod(ctx, ns, fmt.Sprintf("rot-%d", time.Now().UnixNano()%10000), nodeName, "100m", "64Mi")
			time.Sleep(1500 * time.Millisecond)
			_ = k8sClient.Delete(ctx, pRot, client.GracePeriodSeconds(0))
			return false
		}, 45*time.Second, 3*time.Second).Should(BeTrue(), "expected rotated bearer token without restarting manager")
	})

	It("supports SummaryOnly with _overflow cardinality cap and StreamOnly zero-etcd mode", func() {
		ctx := context.Background()
		fileRoot := GinkgoT().TempDir()
		mp := startManager(managerSpec{
			PodName:               "mgr-pos-modes-0",
			FileRoot:              fileRoot,
			MaxSummaryGroupsPerNS: 2,
			FlushInterval:         200 * time.Millisecond,
		})

		nsSum := createTenantNS(ctx, "sumonly", nil, nil)
		nsStream := createTenantNS(ctx, "streamonly", nil, nil)
		nodeName := "e2e-node-modes-1"
		createNode(ctx, nodeName, nil, "8", "32Gi")

		sumMeter := "e2e-summary-only"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: sumMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				LedgerMode:     meteringv1alpha1.LedgerModeSummaryOnly,
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{nsSum}},
				Dimensions:     meteringv1alpha1.DimensionExtractorSpec{ResourceLabels: []string{labelKeyJobID}},
				Rollup: &meteringv1alpha1.RollupSpec{
					Enabled:           true,
					WindowDuration:    &metav1.Duration{Duration: time.Hour},
					GroupBy:           []meteringv1alpha1.RollupGroupBy{},
					GroupByDimensions: []string{labelKeyJobID},
				},
			},
		})
		waitMeterCondition(ctx, sumMeter, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		streamMeter := "e2e-stream-only"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: streamMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				LedgerMode:     meteringv1alpha1.LedgerModeStreamOnly,
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{nsStream}},
				Export: &meteringv1alpha1.ExportSpec{
					Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
						Name: "stream-file",
						File: &meteringv1alpha1.FileSinkSpec{Directory: "stream", Format: meteringv1alpha1.ExportFormatJSON},
					}},
				},
			},
		})
		waitMeterCondition(ctx, streamMeter, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		// Create 4 pods with 4 distinct job-id values > MaxSummaryGroupsPerNS=2.
		sumPods := make([]*corev1.Pod, 0, 4)
		for i := range 4 {
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("job-%d", i), Namespace: nsSum,
					Labels: map[string]string{labelKeyJobID: fmt.Sprintf("batch-%d", i)},
				},
				Spec: corev1.PodSpec{
					NodeName: nodeName,
					Containers: []corev1.Container{{
						Name: "c", Image: testPauseImage,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m")},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, p)).To(Succeed())
			p.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
			sumPods = append(sumPods, p)
		}
		pStream := createScheduledPod(ctx, nsStream, "stream-pod", nodeName, "500m", "256Mi")
		time.Sleep(2200 * time.Millisecond)

		for _, p := range sumPods {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
		Expect(k8sClient.Delete(ctx, pStream, client.GracePeriodSeconds(0))).To(Succeed())

		// SummaryOnly: overflow metric increments and ZERO ResourceUsage CRs written.
		waitMetricPositive(mp, `metering_rollup_cardinality_overflow_total{cluster="e2e-cluster",meter="e2e-summary-only"`)
		Expect(listAllUsages(ctx, nsSum)).To(BeEmpty(), "SummaryOnly must write zero ResourceUsage CRs")

		// Force-close SummaryOnly rollup by deleting meter cleanly (ROB-06) and verify _overflow summary exists!
		Expect(k8sClient.Delete(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: sumMeter},
		})).To(Succeed())
		Eventually(func() bool {
			var sums meteringv1alpha1.ResourceUsageSummaryList
			if err := k8sClient.List(ctx, &sums, client.InNamespace(nsSum)); err != nil {
				return false
			}
			for i := range sums.Items {
				if sums.Items[i].Spec.GroupByDimensions["job-id"] == "_overflow" {
					return true
				}
			}
			return false
		}, 20*time.Second, 250*time.Millisecond).Should(BeTrue(), "expected _overflow ResourceUsageSummary")

		// StreamOnly: record streamed to file sink, ZERO ResourceUsage / Summary CRs in etcd.
		Eventually(func() int {
			var count int
			_ = filepath.WalkDir(filepath.Join(fileRoot, "stream"), func(_ string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					count++
				}
				return nil
			})
			return count
		}, 20*time.Second, 250*time.Millisecond).Should(BeNumerically(">=", 1))
		Expect(listAllUsages(ctx, nsStream)).To(BeEmpty(), "StreamOnly must write zero ResourceUsage CRs")
	})

	It("validates the full kubectl-metering CLI and minimal (-tags noparquet) CLI contract", func() {
		ctx := context.Background()
		_ = startManager(managerSpec{PodName: "mgr-pos-cli-0"})

		ns := createTenantNS(ctx, "cli", map[string]string{labelKeyTeam: "cli-qa"}, nil)
		nodeName := "e2e-node-cli-1"
		createNode(ctx, nodeName, map[string]string{
			"topology.kubernetes.io/zone":                "ap-east-1a",
			meteringv1alpha1.DefaultTenantNamespaceLabel: ns,
		}, "4", "16Gi")

		meterName := "e2e-cli-meter"
		createResourceMeter(ctx, &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour},
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces: []string{ns},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{
						meteringv1alpha1.MeteredKindPod,
						meteringv1alpha1.MeteredKindService,
						meteringv1alpha1.MeteredKindNode,
						meteringv1alpha1.MeteredKindGateway,
					},
				},
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{
					NamespaceLabels: []string{labelKeyTeam},
					WorkloadLabels:  []string{labelKeyAppName},
					BuiltinFields:   []string{"topologyZone"},
				},
			},
		})
		waitMeterCondition(ctx, meterName, meteringv1alpha1.ConditionReady, metav1.ConditionTrue)

		pod := createDeploymentOwnedPod(ctx, ns, "api-srv", "api-srv-0", nodeName, "1", "1Gi",
			map[string]string{labelKeyAppName: "checkout"}, nil)
		svc := createLoadBalancerService(ctx, ns, "api-lb", e2eLBClass)
		gw := createProvisionedGateway(ctx, ns, "api-gw", e2eGWClass)
		time.Sleep(2200 * time.Millisecond)

		// explain before deleting resources (verifies WorkloadResolver, loadBalancerClass, Node ignoring -n).
		out, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"explain", "pod/"+pod.Name, "-n", ns, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "explain pod stderr=%s", errOut)
		Expect(out).To(ContainSubstring(`"Deployment"`))
		Expect(out).To(ContainSubstring(`"checkout"`))
		Expect(out).To(ContainSubstring(`"ap-east-1a"`))

		out, errOut, err = runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"explain", "svc/"+svc.Name, "-n", ns, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "explain svc stderr=%s", errOut)
		Expect(out).To(ContainSubstring(e2eLBClass))

		out, errOut, err = runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"explain", "node/"+nodeName, "-n", "unrelated-ns", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "explain node stderr=%s", errOut)
		Expect(out).To(ContainSubstring(`"tenantNamespace": "` + ns + `"`))

		// Seal resources to test query, export (all formats), status, and audit.
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		Expect(k8sClient.Delete(ctx, gw)).To(Succeed())
		waitClosedUsage(ctx, ns, meterName, "Pod", pod.Name)
		waitClosedUsage(ctx, ns, meterName, "Gateway", gw.GetName())

		// Pre-subcommand --kubeconfig + --kind gw server-side selector.
		out, errOut, err = runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"query", "-n", ns, "--kind", "gw", "--closed-only", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "query gw stderr=%s", errOut)
		Expect(out).To(ContainSubstring(`"records": 1`))

		// export --format csv (canonical 18-col lossless) & csv-wide & parquet.
		csvOut, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"export", "-n", ns, "--closed-only", "--format", e2eFormatCSV)
		Expect(err).NotTo(HaveOccurred(), "export csv stderr=%s", errOut)
		Expect(strings.Split(csvOut, "\n")[0]).To(Equal(strings.Join(exporter.FlattenedCSVHeader, ",")))

		wideOut, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"export", "-n", ns, "--closed-only", "--format", "csv-wide")
		Expect(err).NotTo(HaveOccurred(), "export csv-wide stderr=%s", errOut)
		Expect(wideOut).To(ContainSubstring("cpuCoreHours"))

		pqOut, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath,
			"export", "-n", ns, "--closed-only", "--format", "parquet", "--compression", "zstd")
		Expect(err).NotTo(HaveOccurred(), "export parquet stderr=%s", errOut)
		rows, err := parquetgo.Read[parquet.Row](bytes.NewReader([]byte(pqOut)), int64(len(pqOut)))
		Expect(err).NotTo(HaveOccurred())
		Expect(rows).NotTo(BeEmpty())

		// status & audit JSON contract.
		stOut, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath, "status", "--check-export", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "status stderr=%s", errOut)
		var stRows []map[string]any
		Expect(json.Unmarshal([]byte(stOut), &stRows)).To(Succeed())
		Expect(stRows).NotTo(BeEmpty())

		audOut, errOut, err := runCLI(cliBin, "--kubeconfig", kubeconfigPath, "audit", "-n", ns, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "audit stderr=%s", errOut)
		Expect(audOut).To(ContainSubstring(`"exportBacklog"`))

		// Minimal -tags noparquet binary: csv works, parquet returns clean error, bad flags fail.
		minCSV, errOut, err := runCLI(cliMinimalBin, "--kubeconfig", kubeconfigPath,
			"export", "-n", ns, "--format", e2eFormatCSV)
		Expect(err).NotTo(HaveOccurred(), "minimal csv stderr=%s", errOut)
		Expect(minCSV).To(ContainSubstring("quantity_seconds"))

		_, minErr, err := runCLI(cliMinimalBin, "--kubeconfig", kubeconfigPath,
			"export", "-n", ns, "--format", "parquet")
		Expect(err).To(HaveOccurred())
		Expect(minErr).To(ContainSubstring("noparquet"))

		_, _, err = runCLI(cliBin, "--kubeconfig", kubeconfigPath, "status", "-o", "yaml")
		Expect(err).To(HaveOccurred())
		_, _, err = runCLI(cliBin, "--kubeconfig", kubeconfigPath, "export", "-n", ns, "--compression", "lz4")
		Expect(err).To(HaveOccurred())
	})
})
