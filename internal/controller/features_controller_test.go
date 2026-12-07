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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	testFeatCluster     = "bz1-dev1"
	testFeatImage       = "busybox"
	testFeatBearerToken = "super-secret-token"
	testFeatHMACSecret  = "hmac-signing-key"
	testFeatSecretName  = "webhook-creds"
	testFeatCostKey     = "cost-center"
	testFeatOwnerAnnKey = "owner-email"
	testFeatNodePoolKey = "pool"
	testFeatNodePoolVal = "a100"
	testFeatDRAClass    = "gpu.nvidia.com"
	testFeatVSClass     = "csi-rbd-snap"
	testVSAPIVersion    = "snapshot.storage.k8s.io/v1"
	testFakeMeterOne    = "m1"
	testFakePodOne      = "p1"
	fieldAPIVersion     = "apiVersion"
	fieldKind           = "kind"
	fieldMetadata       = "metadata"
	fieldNamespace      = "namespace"
)

func ensureNamespace(ctx context.Context, name string, lbls, anns map[string]string) {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      lbls,
			Annotations: anns,
		},
	}
	err := k8sClient.Create(ctx, ns)
	if apierrors.IsAlreadyExists(err) {
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name}, ns)).To(Succeed())
		return
	}
	Expect(err).NotTo(HaveOccurred())
}

func newTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	Expect(clientgoscheme.AddToScheme(s)).To(Succeed())
	Expect(meteringv1alpha1.AddToScheme(s)).To(Succeed())
	return s
}

func collectFakeEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func verifyWebhookSignature(body []byte, sigHeader string) bool {
	mac := hmac.New(sha256.New, []byte(testFeatHMACSecret))
	_, _ = mac.Write(body)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return sigHeader == expected
}

var _ = Describe("CRD CEL Validations", func() {
	ctx := context.Background()

	It("rejects invalid or mutated ResourceMeter durations via CEL", func() {
		tooShort := metav1.Duration{Duration: 30 * time.Second}
		invalidMeter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-short-win"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &tooShort,
			},
		}
		Expect(k8sClient.Create(ctx, invalidMeter)).NotTo(Succeed())

		validDur := metav1.Duration{Duration: time.Hour}
		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-immut-win"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &validDur,
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		newDur := metav1.Duration{Duration: 2 * time.Hour}
		meter.Spec.WindowDuration = &newDur
		Expect(k8sClient.Update(ctx, meter)).NotTo(Succeed())
	})

	It("enforces immutable identity and irreversible windowClosed on ResourceUsage and Summary", func() {
		ns := "cel-check-ns"
		ensureNamespace(ctx, ns, nil, nil)

		t0 := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		t1 := t0.Add(time.Hour)

		badUsage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-bad-range", Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    testFakeMeterOne,
				ResourceRef: meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne},
				WorkloadRef: meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne},
				WindowStart: metav1.NewTime(t1),
				WindowEnd:   metav1.NewTime(t0),
			},
		}
		Expect(k8sClient.Create(ctx, badUsage)).NotTo(Succeed())

		usage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-valid-usage", Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    testFakeMeterOne,
				ResourceRef: meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne, UID: "uid-cel-1"},
				WorkloadRef: meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne, UID: "uid-cel-1"},
				WindowStart: metav1.NewTime(t0),
				WindowEnd:   metav1.NewTime(t1),
			},
		}
		Expect(k8sClient.Create(ctx, usage)).To(Succeed())

		usage.Spec.MeterRef = "m2"
		Expect(k8sClient.Update(ctx, usage)).NotTo(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: usage.Name}, usage)).To(Succeed())
		usage.Status.WindowClosed = true
		Expect(k8sClient.Status().Update(ctx, usage)).To(Succeed())

		usage.Status.WindowClosed = false
		Expect(k8sClient.Status().Update(ctx, usage)).NotTo(Succeed())

		summary := &meteringv1alpha1.ResourceUsageSummary{
			ObjectMeta: metav1.ObjectMeta{Name: "cel-valid-summary", Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSummarySpec{
				MeterRef:    testFakeMeterOne,
				WindowStart: metav1.NewTime(t0),
				WindowEnd:   metav1.NewTime(t1.Add(23 * time.Hour)),
			},
		}
		Expect(k8sClient.Create(ctx, summary)).To(Succeed())

		summary.Spec.WindowEnd = metav1.NewTime(t1)
		Expect(k8sClient.Update(ctx, summary)).NotTo(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: summary.Name}, summary)).To(Succeed())
		summary.Status.WindowClosed = true
		Expect(k8sClient.Status().Update(ctx, summary)).To(Succeed())

		summary.Status.WindowClosed = false
		Expect(k8sClient.Status().Update(ctx, summary)).NotTo(Succeed())
	})
})

var _ = Describe("PodPolicy, DRA, and Enhanced Dimensions", func() {
	ctx := context.Background()

	It("enforces StartPolicy=Running, RequestsOrLimits, Overhead, Pod-level resources, and enhanced dimensions", func() {
		const (
			nsName     = "feat-podpolicy-ns"
			meterName  = "feat-podpolicy-meter"
			nodeName   = "feat-policy-node"
			deployName = "train-svc"
			wlTierKey  = "wl-tier"
			wlOwnerKey = "wl-owner"
			jobTagKey  = "job-tag"
			rcName     = "sandbox-rc"
		)
		ensureNamespace(ctx, nsName,
			map[string]string{testFeatCostKey: "cc-ml"},
			map[string]string{testFeatOwnerAnnKey: "ml@example.org"},
		)
		Expect(k8sClient.Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nodeName,
				Labels: map[string]string{testFeatNodePoolKey: testFeatNodePoolVal},
			},
		})).To(Succeed())

		rc := &nodev1.RuntimeClass{
			ObjectMeta: metav1.ObjectMeta{Name: rcName},
			Handler:    "kata",
			Overhead: &nodev1.Overhead{
				PodFixed: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
			},
		}
		Expect(k8sClient.Create(ctx, rc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rc) })

		deploy := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:        deployName,
				Namespace:   nsName,
				Labels:      map[string]string{wlTierKey: "prod"},
				Annotations: map[string]string{wlOwnerKey: "team-a"},
			},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{testAppLabelKey: deployName}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{testAppLabelKey: deployName}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: testFeatImage}}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, deploy)).To(Succeed())

		isCtrl := true
		tSched := time.Date(2025, 6, 15, 10, 5, 0, 0, time.UTC)
		tRunning := time.Date(2025, 6, 15, 10, 15, 0, 0, time.UTC)
		tNow := time.Date(2025, 6, 15, 10, 45, 0, 0, time.UTC)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "policy-pod",
				Namespace:   nsName,
				Annotations: map[string]string{jobTagKey: "nightly"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testAppsV1, Kind: testKindDeployment,
					Name: deploy.Name, UID: deploy.UID, Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:         nodeName,
				RuntimeClassName: new(rcName),
				Overhead:         corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
				Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
				Containers: []corev1.Container{{
					Name:  testMainContainer,
					Image: testFeatImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("4"),
							testGPUResource:    resource.MustParse("1"),
						},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodPending
		pod.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(tSched),
		}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
				PodPolicy: meteringv1alpha1.PodMeteringPolicy{
					StartPolicy:     meteringv1alpha1.PodStartPolicyRunning,
					ResourcePolicy:  meteringv1alpha1.ResourceCalculationPolicyRequestsOrLimits,
					IncludeOverhead: true,
				},
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{
					NamespaceLabels:      []string{testFeatCostKey},
					NamespaceAnnotations: []string{testFeatOwnerAnnKey},
					WorkloadLabels:       []string{wlTierKey},
					WorkloadAnnotations:  []string{wlOwnerKey},
					NodeLabels:           []string{testFeatNodePoolKey},
					ResourceAnnotations:  []string{jobTagKey},
					BuiltinFields:        []string{metering.DimensionNodeName, metering.DimensionQOSClass},
					KeyAliases:           map[string]string{testFeatCostKey: "costCenter"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		rec := &ResourceMeterReconciler{
			Client:      k8sClient,
			APIReader:   k8sClient,
			Scheme:      k8sClient.Scheme(),
			ClusterName: testFeatCluster,
			Now:         func() time.Time { return tNow },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var usages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(BeEmpty())

		// Transition Pod to Running at tRunning (10:15 -> 10:45 = 1800s).
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  testMainContainer,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(tRunning)}},
		}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		_, err = rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(HaveLen(1))
		u := usages.Items[0]
		Expect(u.Spec.ClusterName).To(Equal(testFeatCluster))
		Expect(u.Labels[meteringv1alpha1.LabelClusterName]).To(Equal(testFeatCluster))
		Expect(u.Status.ActiveSeconds).To(Equal(int64(1800)))
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(2250 * 1800)))
		Expect(u.Status.Usage.ExtendedSeconds[testGPUResource]).To(Equal(int64(1800)))
		Expect(u.Status.Dimensions).To(Equal(map[string]string{
			"costCenter":               "cc-ml",
			testFeatOwnerAnnKey:        "ml@example.org",
			wlTierKey:                  "prod",
			wlOwnerKey:                 "team-a",
			testFeatNodePoolKey:        testFeatNodePoolVal,
			jobTagKey:                  "nightly",
			metering.DimensionNodeName: nodeName,
			metering.DimensionQOSClass: string(corev1.PodQOSBurstable),
		}))
	})

	It("meters DRA ResourceClaims across resource.k8s.io/v1 and v1beta1 fallback", func() {
		testScheme := newTestScheme()
		nsName := "feat-dra-ns"
		meterName := "feat-dra-meter"
		tStart := time.Date(2025, 6, 15, 11, 0, 0, 0, time.UTC)
		tNow := tStart.Add(10 * time.Minute)

		const testDRAGPUReq = "gpu-req"
		claimV1 := &unstructured.Unstructured{
			Object: map[string]any{
				fieldAPIVersion: resourceClaimAPIGroup + "/" + resourceClaimV1,
				fieldKind:       resourceClaimKind,
				fieldMetadata:   map[string]any{fieldName: "claim-v1", fieldNamespace: nsName},
				fieldSpec: map[string]any{
					fieldDevices: map[string]any{
						fieldRequests: []any{
							map[string]any{
								fieldName: testDRAGPUReq,
								"exactly": map[string]any{
									fieldDeviceClassName: testFeatDRAClass,
									fieldCount:           int64(2),
								},
							},
						},
					},
				},
				fieldStatus: map[string]any{
					fieldAllocation: map[string]any{
						fieldDevices: map[string]any{
							fieldResults: []any{
								map[string]any{fieldRequest: testDRAGPUReq, fieldDriver: testFeatDRAClass, fieldDevice: "gpu-0"},
								map[string]any{fieldRequest: testDRAGPUReq, fieldDriver: testFeatDRAClass, fieldDevice: "gpu-1"},
							},
						},
					},
				},
			},
		}
		claimV1Beta1 := &unstructured.Unstructured{
			Object: map[string]any{
				fieldAPIVersion: resourceClaimAPIGroup + "/" + resourceClaimV1Beta1,
				fieldKind:       resourceClaimKind,
				fieldMetadata:   map[string]any{fieldName: "claim-beta", fieldNamespace: nsName},
				fieldSpec: map[string]any{
					fieldDevices: map[string]any{
						fieldRequests: []any{
							map[string]any{
								fieldName:            "nic-req",
								fieldDeviceClassName: "rdma.mellanox.com",
								fieldCount:           int64(1),
							},
						},
					},
				},
				fieldStatus: map[string]any{
					fieldAllocation: map[string]any{
						fieldDevices: map[string]any{
							fieldResults: []any{
								map[string]any{fieldRequest: "nic-req", fieldDriver: "rdma", fieldDevice: "mlx5-0"},
							},
						},
					},
				},
			},
		}

		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName, CreationTimestamp: metav1.NewTime(tStart)},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "dra-pod",
				Namespace:         nsName,
				UID:               "uid-dra-pod",
				CreationTimestamp: metav1.NewTime(tStart),
			},
			Spec: corev1.PodSpec{
				NodeName: "node-dra",
				ResourceClaims: []corev1.PodResourceClaim{
					{Name: "gpu", ResourceClaimName: new("claim-v1")},
					{Name: "nic", ResourceClaimTemplateName: new("nic-tmpl")},
				},
				Containers: []corev1.Container{{
					Name:  "worker",
					Image: testFeatImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase:     corev1.PodRunning,
				StartTime: new(metav1.NewTime(tStart)),
				ResourceClaimStatuses: []corev1.PodResourceClaimStatus{
					{Name: "nic", ResourceClaimName: new("claim-beta")},
				},
			},
		}

		fc := fake.NewClientBuilder().
			WithScheme(testScheme).
			WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
			WithObjects(ns, meter, pod, claimV1, claimV1Beta1).
			Build()

		rec := &ResourceMeterReconciler{
			Client:    fc,
			APIReader: fc,
			Scheme:    testScheme,
			Now:       func() time.Time { return tNow },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var usages meteringv1alpha1.ResourceUsageList
		Expect(fc.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(HaveLen(1))
		ext := usages.Items[0].Status.Usage.ExtendedSeconds
		Expect(ext["dra.resource.k8s.io/"+testFeatDRAClass]).To(Equal(int64(2 * 600)))
		Expect(ext["dra.resource.k8s.io/rdma.mellanox.com"]).To(Equal(int64(600)))
	})
})

var _ = Describe("WaitForFirstConsumer PVC Bound Time", func() {
	ctx := context.Background()

	It("uses observed bound transition time in envtest and PV CreationTimestamp without Pending backfill", func() {
		const (
			nsName    = "feat-wfc-ns"
			meterName = "feat-wfc-meter"
		)
		ensureNamespace(ctx, nsName, nil, nil)

		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "wfc-pvc", Namespace: nsName},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pvc)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces:    []string{nsName},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindPVC},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		baseNow := time.Now().UTC()
		boundAt := baseNow.Add(30 * time.Minute)
		sweepAt := baseNow.Add(45 * time.Minute)
		curNow := baseNow

		rec := &ResourceMeterReconciler{
			Client:    k8sClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
			Now:       func() time.Time { return curNow },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var usages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(BeEmpty())

		oldPVC := pvc.DeepCopy()
		pvc.Status.Phase = corev1.ClaimBound
		pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}
		Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())

		curNow = boundAt
		Expect(PVCPredicate().Update(event.UpdateEvent{ObjectOld: oldPVC, ObjectNew: pvc})).To(BeTrue())
		rec.recordPVCBoundTime(pvc.UID, curNow)

		curNow = sweepAt
		_, err = rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).NotTo(BeEmpty())
		var totalActive int64
		for i := range usages.Items {
			totalActive += usages.Items[i].Status.ActiveSeconds
		}
		Expect(totalActive).To(Equal(int64(15 * 60)))

		const wfcPVNS = "wfc-pv"
		testScheme := newTestScheme()
		pvcCreated := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		pvCreated := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
		fc := fake.NewClientBuilder().
			WithScheme(testScheme).
			WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
			WithObjects(
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: wfcPVNS}},
				&meteringv1alpha1.ResourceMeter{
					ObjectMeta: metav1.ObjectMeta{Name: "m-pv", CreationTimestamp: metav1.NewTime(pvcCreated)},
					Spec: meteringv1alpha1.ResourceMeterSpec{
						Selector: meteringv1alpha1.ResourceSelector{
							Namespaces:    []string{wfcPVNS},
							ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindPVC},
						},
					},
				},
				&corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{Name: "pv-bound", CreationTimestamp: metav1.NewTime(pvCreated)},
				},
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name: "pvc-wfc-pv", Namespace: wfcPVNS, UID: "uid-wfc-pv",
						CreationTimestamp: metav1.NewTime(pvcCreated),
					},
					Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-bound"},
					Status: corev1.PersistentVolumeClaimStatus{
						Phase:    corev1.ClaimBound,
						Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")},
					},
				},
			).Build()

		pvRec := &ResourceMeterReconciler{
			Client:    fc,
			APIReader: fc,
			Scheme:    testScheme,
			Now:       func() time.Time { return pvCreated.Add(20 * time.Minute) },
		}
		_, err = pvRec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "m-pv"}})
		Expect(err).NotTo(HaveOccurred())

		var pvUsages meteringv1alpha1.ResourceUsageList
		Expect(fc.List(ctx, &pvUsages, client.InNamespace(wfcPVNS))).To(Succeed())
		Expect(pvUsages.Items).To(HaveLen(1))
		Expect(pvUsages.Items[0].Status.ActiveSeconds).To(Equal(int64(20 * 60)))
	})
})

var _ = Describe("Service, Node, ResourceQuota, and VolumeSnapshot Metering", func() {
	ctx := context.Background()

	It("meters LoadBalancer Service, tenant-attributed Node, and normalized ResourceQuota in envtest", func() {
		const (
			nsTenant  = "feat-infra-tenant"
			nsOther   = "feat-infra-unmatched"
			meterName = "feat-infra-meter"
		)
		ensureNamespace(ctx, nsTenant, nil, nil)
		ensureNamespace(ctx, nsOther, nil, nil)

		Expect(k8sClient.Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "feat-pool-node",
				Labels: map[string]string{
					meteringv1alpha1.DefaultTenantNamespaceLabel: nsTenant,
					testFeatNodePoolKey:                          testFeatNodePoolVal,
				},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
				},
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "feat-other-node",
				Labels: map[string]string{
					meteringv1alpha1.DefaultTenantNamespaceLabel: nsOther,
					testFeatNodePoolKey:                          testFeatNodePoolVal,
				},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16")},
			},
		})).To(Succeed())

		lbClass := "service.k8s.io/nlb"
		lbSvc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "api-lb", Namespace: nsTenant},
			Spec: corev1.ServiceSpec{
				Type:              corev1.ServiceTypeLoadBalancer,
				LoadBalancerClass: &lbClass,
				Ports:             []corev1.ServicePort{{Port: 443}},
			},
		}
		Expect(k8sClient.Create(ctx, lbSvc)).To(Succeed())
		lbSvc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "198.51.100.10"}}
		Expect(k8sClient.Status().Update(ctx, lbSvc)).To(Succeed())

		Expect(k8sClient.Create(ctx, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "internal-cip", Namespace: nsTenant},
			Spec: corev1.ServiceSpec{
				Type:  corev1.ServiceTypeClusterIP,
				Ports: []corev1.ServicePort{{Port: 80}},
			},
		})).To(Succeed())

		rq := &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-rq", Namespace: nsTenant},
			Spec: corev1.ResourceQuotaSpec{
				Hard: corev1.ResourceList{
					"requests.cpu":            resource.MustParse("10"),
					"requests.memory":         resource.MustParse("64Gi"),
					"requests.nvidia.com/gpu": resource.MustParse("2"),
					"pods":                    resource.MustParse("50"),
					"limits.cpu":              resource.MustParse("20"),
				},
			},
		}
		Expect(k8sClient.Create(ctx, rq)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces: []string{nsTenant},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{
						meteringv1alpha1.MeteredKindService,
						meteringv1alpha1.MeteredKindNode,
						meteringv1alpha1.MeteredKindResourceQuota,
					},
				},
				NodeMetering: &meteringv1alpha1.NodeMeteringPolicy{
					NodeSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{testFeatNodePoolKey: testFeatNodePoolVal},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		now := time.Now().UTC().Add(10 * time.Minute)
		rec := &ResourceMeterReconciler{
			Client:    k8sClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
			Now:       func() time.Time { return now },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var svcUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &svcUsages, client.InNamespace(nsTenant),
			client.MatchingLabels{meteringv1alpha1.LabelResourceKind: string(meteringv1alpha1.MeteredKindService)})).To(Succeed())
		Expect(svcUsages.Items).NotTo(BeEmpty())
		Expect(svcUsages.Items[0].Status.Usage.ExtendedSeconds[string(metering.ResourceLoadBalancer)]).To(BeNumerically(">", 0))
		Expect(svcUsages.Items[0].Status.Dimensions[metering.DimensionLoadBalancerClass]).To(Equal(lbClass))

		var nodeUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &nodeUsages, client.InNamespace(nsTenant),
			client.MatchingLabels{meteringv1alpha1.LabelResourceKind: string(meteringv1alpha1.MeteredKindNode)})).To(Succeed())
		Expect(nodeUsages.Items).NotTo(BeEmpty())
		Expect(nodeUsages.Items[0].Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">", 0))

		var otherUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &otherUsages, client.InNamespace(nsOther))).To(Succeed())
		Expect(otherUsages.Items).To(BeEmpty())

		var rqUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &rqUsages, client.InNamespace(nsTenant),
			client.MatchingLabels{meteringv1alpha1.LabelResourceKind: string(meteringv1alpha1.MeteredKindResourceQuota)})).To(Succeed())
		Expect(rqUsages.Items).NotTo(BeEmpty())
		Expect(rqUsages.Items[0].Status.Usage.ExtendedSeconds[testGPUResource]).To(BeNumerically(">", 0))
		Expect(rqUsages.Items[0].Status.Requests).NotTo(HaveKey(corev1.ResourcePods))
	})

	It("meters ready VolumeSnapshots into SnapshotStorageByteSeconds", func() {
		testScheme := newTestScheme()
		nsName := "feat-vs-ns"
		meterName := "feat-vs-meter"
		t0 := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		tNow := t0.Add(15 * time.Minute)

		readyVS := &unstructured.Unstructured{
			Object: map[string]any{
				fieldAPIVersion: testVSAPIVersion,
				fieldKind:       volumeSnapshotKind,
				fieldMetadata: map[string]any{
					fieldName:           "snap-ready",
					fieldNamespace:      nsName,
					"uid":               "uid-snap-ready",
					"creationTimestamp": t0.Format(time.RFC3339),
				},
				fieldSpec: map[string]any{fieldVolumeSnapshotClassName: testFeatVSClass},
				fieldStatus: map[string]any{
					fieldReadyToUse:  true,
					fieldRestoreSize: "20Gi",
				},
			},
		}
		pendingVS := &unstructured.Unstructured{
			Object: map[string]any{
				fieldAPIVersion: testVSAPIVersion,
				fieldKind:       volumeSnapshotKind,
				fieldMetadata: map[string]any{
					fieldName:           "snap-pending",
					fieldNamespace:      nsName,
					"uid":               "uid-snap-pending",
					"creationTimestamp": t0.Format(time.RFC3339),
				},
				fieldStatus: map[string]any{
					fieldReadyToUse:  false,
					fieldRestoreSize: "50Gi",
				},
			},
		}

		fc := fake.NewClientBuilder().
			WithScheme(testScheme).
			WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
			WithObjects(
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}},
				&meteringv1alpha1.ResourceMeter{
					ObjectMeta: metav1.ObjectMeta{Name: meterName, CreationTimestamp: metav1.NewTime(t0)},
					Spec: meteringv1alpha1.ResourceMeterSpec{
						Selector: meteringv1alpha1.ResourceSelector{
							Namespaces:    []string{nsName},
							ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindVolumeSnapshot},
						},
					},
				},
				readyVS,
				pendingVS,
			).Build()

		rec := &ResourceMeterReconciler{
			Client:                fc,
			APIReader:             fc,
			Scheme:                testScheme,
			ClusterName:           testFeatCluster,
			EnableVolumeSnapshots: true,
			Now:                   func() time.Time { return tNow },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var usages meteringv1alpha1.ResourceUsageList
		Expect(fc.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(HaveLen(1))
		Expect(usages.Items[0].Status.Usage.SnapshotStorageByteSeconds).To(Equal(int64(20*1024*1024*1024) * 900))
		Expect(usages.Items[0].Status.Dimensions[metering.DimensionVolumeSnapshotClass]).To(Equal(testFeatVSClass))
	})
})

var _ = Describe("Export Pipeline, Backoff, and TTL Hold", func() {
	ctx := context.Background()

	It("retries webhook 5xx with exponential backoff, holds unexported records past TTL, and deletes once exported", func() {
		const nsName = "feat-export-ns"
		ensureNamespace(ctx, nsName, nil, nil)
		Expect(k8sClient.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: testFeatSecretName, Namespace: nsName},
			Data: map[string][]byte{
				"bearerToken": []byte(testFeatBearerToken),
				"hmacSecret":  []byte(testFeatHMACSecret),
			},
		})).To(Succeed())

		var calls atomic.Int32
		var gotAuth string
		var gotRec exporter.ExportRecord
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			n := calls.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("downstream error"))
				return
			}
			gotAuth = r.Header.Get("Authorization")
			sig := r.Header.Get("X-Metering-Signature")
			Expect(verifyWebhookSignature(body, sig)).To(BeTrue())
			Expect(json.Unmarshal(body, &gotRec)).To(Succeed())
			w.WriteHeader(http.StatusOK)
		}))
		DeferCleanup(srv.Close)

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "feat-export-meter"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
				Export: &meteringv1alpha1.ExportSpec{
					Webhook: &meteringv1alpha1.WebhookSinkSpec{
						URL:       srv.URL,
						Format:    meteringv1alpha1.ExportFormatJSON,
						SecretRef: &meteringv1alpha1.SecretRef{Name: testFeatSecretName},
					},
					ExportMaxHoldPeriod: &metav1.Duration{Duration: 24 * time.Hour},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		tStart := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		tEnd := tStart.Add(time.Hour)
		ttl := metav1.Duration{Duration: time.Hour}
		hold := metav1.Duration{Duration: 24 * time.Hour}

		usageKey := types.NamespacedName{Namespace: nsName, Name: "export-retry-window"}
		usage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      usageKey.Name,
				Namespace: nsName,
				Labels:    map[string]string{meteringv1alpha1.LabelExported: testFalseStr},
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:            meter.Name,
				ClusterName:         testFeatCluster,
				ResourceRef:         meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne, UID: "uid-exp-1"},
				WorkloadRef:         meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: testFakePodOne, UID: "uid-exp-1"},
				WindowStart:         metav1.NewTime(tStart),
				WindowEnd:           metav1.NewTime(tEnd),
				RetentionPeriod:     &ttl,
				ExportRequired:      true,
				ExportMaxHoldPeriod: &hold,
			},
		}
		Expect(k8sClient.Create(ctx, usage)).To(Succeed())
		usage.Status.WindowClosed = true
		usage.Status.ActiveSeconds = 3600
		usage.Status.Usage.CPUMilliCoreSeconds = 3600000
		Expect(k8sClient.Status().Update(ctx, usage)).To(Succeed())

		curNow := tEnd.Add(90 * time.Minute)
		recorder := events.NewFakeRecorder(16)
		reconciler := &ResourceUsageReconciler{
			Client:                 k8sClient,
			APIReader:              k8sClient,
			Scheme:                 k8sClient.Scheme(),
			ClusterName:            testFeatCluster,
			Recorder:               recorder,
			DefaultSecretNamespace: nsName,
			Now:                    func() time.Time { return curNow },
		}

		res, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: usageKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(10 * time.Second))

		var afterFail meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, usageKey, &afterFail)).To(Succeed())
		Expect(afterFail.Status.Exported).To(BeFalse())
		Expect(afterFail.Status.ExportAttempts).To(Equal(int32(1)))
		Expect(afterFail.Status.LastExportError).To(ContainSubstring("500"))
		cond := meta.FindStatusCondition(afterFail.Status.Conditions, conditionTypeExported)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(collectFakeEvents(recorder)).To(ContainElement(ContainSubstring(eventReasonExportFailed)))

		expiredBefore := testutil.ToFloat64(
			metering.RecordsExpiredTotal.WithLabelValues(testFeatCluster, testKindPod),
		)
		res, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: usageKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())
		Expect(gotAuth).To(Equal("Bearer " + testFeatBearerToken))
		Expect(gotRec.Name).To(Equal(usageKey.Name))

		err = k8sClient.Get(ctx, usageKey, &meteringv1alpha1.ResourceUsage{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
		expiredAfter := testutil.ToFloat64(
			metering.RecordsExpiredTotal.WithLabelValues(testFeatCluster, testKindPod),
		)
		Expect(expiredAfter).To(Equal(expiredBefore + 1))

		holdKey := types.NamespacedName{Namespace: nsName, Name: "hold-expired-window"}
		holdUsage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: holdKey.Name, Namespace: nsName},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:            "missing-meter",
				ResourceRef:         meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "p2", UID: "u2"},
				WorkloadRef:         meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "p2", UID: "u2"},
				WindowStart:         metav1.NewTime(tStart),
				WindowEnd:           metav1.NewTime(tEnd),
				RetentionPeriod:     &ttl,
				ExportRequired:      true,
				ExportMaxHoldPeriod: &hold,
			},
		}
		Expect(k8sClient.Create(ctx, holdUsage)).To(Succeed())
		curNow = tEnd.Add(26 * time.Hour)
		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: holdKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, holdKey, &meteringv1alpha1.ResourceUsage{}))).To(BeTrue())
	})
})

var _ = Describe("Terminating Namespace Flush and ArchiveNamespace", func() {
	ctx := context.Background()

	It("flushes active resources to webhook and copies sealed records into ArchiveNamespace", func() {
		const (
			termNS    = "feat-term-ns"
			archiveNS = "feat-archive-ns"
			meterName = "feat-term-meter"
		)
		ensureNamespace(ctx, termNS, nil, nil)
		ensureNamespace(ctx, archiveNS, nil, nil)

		var pushed []exporter.ExportRecord
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			var batch []exporter.ExportRecord
			if err := json.Unmarshal(body, &batch); err == nil && len(batch) > 0 {
				pushed = append(pushed, batch...)
			} else {
				var single exporter.ExportRecord
				if err := json.Unmarshal(body, &single); err == nil && single.Name != "" {
					pushed = append(pushed, single)
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		DeferCleanup(srv.Close)

		tStart := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		tNow := tStart.Add(30 * time.Minute)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "term-pod", Namespace: termNS},
			Spec: corev1.PodSpec{
				NodeName: "node-term",
				Containers: []corev1.Container{{
					Name:  testAppLabelKey,
					Image: testFeatImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(tStart),
		}}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector:         meteringv1alpha1.ResourceSelector{Namespaces: []string{termNS}},
				ArchiveNamespace: archiveNS,
				Export: &meteringv1alpha1.ExportSpec{
					Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		recorder := events.NewFakeRecorder(16)
		rec := &ResourceMeterReconciler{
			Client:      k8sClient,
			APIReader:   k8sClient,
			Scheme:      k8sClient.Scheme(),
			ClusterName: testFeatCluster,
			Recorder:    recorder,
			Now:         func() time.Time { return tNow },
		}

		var nsObj corev1.Namespace
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: termNS}, &nsObj)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &nsObj)).To(Succeed())

		tNow = tStart.Add(45 * time.Minute)
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: nsFlushEventPrefix + termNS,
			Name:      termNS,
		}})
		Expect(err).NotTo(HaveOccurred())

		Expect(pushed).To(HaveLen(1))
		Expect(pushed[0].SourceNamespace).To(Equal(termNS))
		Expect(pushed[0].Usage.CPUMilliCoreSeconds).To(Equal(int64(2000 * 2700)))

		var archived meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &archived, client.InNamespace(archiveNS))).To(Succeed())
		Expect(archived.Items).To(HaveLen(1))
		copyRec := archived.Items[0]
		Expect(copyRec.Spec.SourceNamespace).To(Equal(termNS))
		Expect(copyRec.Labels[meteringv1alpha1.LabelSourceNamespace]).To(Equal(termNS))
		Expect(copyRec.Status.WindowClosed).To(BeTrue())
		Expect(copyRec.Status.Exported).To(BeTrue())
		Expect(collectFakeEvents(recorder)).To(ContainElement(ContainSubstring(eventReasonNamespaceFlushed)))
	})
})

var _ = Describe("ResourceUsageSummary Rollup, Idempotency, and Compaction", func() {
	ctx := context.Background()

	It("rolls up closed windows idempotently, exports summaries, and compacts eligible sources", func() {
		const (
			nsName    = "feat-rollup-ns"
			meterName = "feat-rollup-meter"
		)
		ensureNamespace(ctx, nsName, nil, nil)

		var exportedSummaries []exporter.ExportRecord
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			var rec exporter.ExportRecord
			Expect(json.Unmarshal(body, &rec)).To(Succeed())
			exportedSummaries = append(exportedSummaries, rec)
			w.WriteHeader(http.StatusOK)
		}))
		DeferCleanup(srv.Close)

		rollupDur := metav1.Duration{Duration: 24 * time.Hour}
		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
				Rollup: &meteringv1alpha1.RollupSpec{
					Enabled:                  true,
					WindowDuration:           &rollupDur,
					GroupBy:                  []meteringv1alpha1.RollupGroupBy{meteringv1alpha1.RollupGroupByWorkload},
					DimensionKeys:            []string{testTeamLabel},
					CompactSourceAfterRollup: true,
				},
				Export: &meteringv1alpha1.ExportSpec{
					Webhook:          &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
					IncludeSummaries: true,
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		dayStart := time.Date(2025, 6, 15, 0, 0, 0, 0, time.UTC)
		sanitizedMeter := metering.SanitizeLabelValue(meterName)
		wlRef := meteringv1alpha1.ObjectReference{
			APIVersion: testAppsV1, Kind: testKindDeployment, Name: "infer", UID: "uid-infer",
		}

		for i, expRequired := range []bool{false, true} {
			wStart := dayStart.Add(time.Duration(i) * time.Hour)
			suffix := string(rune('a' + i))
			src := &meteringv1alpha1.ResourceUsage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "src-ru-" + suffix,
					Namespace: nsName,
					Labels: map[string]string{
						meteringv1alpha1.LabelMeterName:    sanitizedMeter,
						meteringv1alpha1.LabelWindowClosed: labelBoolTrue,
					},
				},
				Spec: meteringv1alpha1.ResourceUsageSpec{
					MeterRef:       meterName,
					ResourceRef:    meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "pod-" + suffix, UID: "uid-" + suffix},
					WorkloadRef:    wlRef,
					WindowStart:    metav1.NewTime(wStart),
					WindowEnd:      metav1.NewTime(wStart.Add(time.Hour)),
					ExportRequired: expRequired,
				},
			}
			Expect(k8sClient.Create(ctx, src)).To(Succeed())
			src.Status.WindowClosed = true
			src.Status.ActiveSeconds = 3600
			src.Status.Usage.CPUMilliCoreSeconds = 1000 * 3600
			src.Status.Dimensions = map[string]string{testTeamLabel: "ai", "ignored": "x"}
			Expect(k8sClient.Status().Update(ctx, src)).To(Succeed())
		}

		curNow := dayStart.Add(12 * time.Hour)
		sumRec := &ResourceUsageSummaryReconciler{
			Client:      k8sClient,
			APIReader:   k8sClient,
			Scheme:      k8sClient.Scheme(),
			ClusterName: testFeatCluster,
			Now:         func() time.Time { return curNow },
		}

		_, err := sumRec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		_, err = sumRec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var summaries meteringv1alpha1.ResourceUsageSummaryList
		Expect(k8sClient.List(ctx, &summaries, client.InNamespace(nsName))).To(Succeed())
		Expect(summaries.Items).To(HaveLen(1))
		Expect(summaries.Items[0].Status.WindowClosed).To(BeFalse())
		Expect(summaries.Items[0].Status.RecordCount).To(Equal(int32(2)))
		Expect(summaries.Items[0].Status.ActiveSeconds).To(Equal(int64(7200)))
		Expect(summaries.Items[0].Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(2 * 1000 * 3600)))
		Expect(summaries.Items[0].Spec.Dimensions).To(Equal(map[string]string{testTeamLabel: "ai"}))

		curNow = dayStart.Add(25 * time.Hour)
		_, err = sumRec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var sealed meteringv1alpha1.ResourceUsageSummary
		sumKey := types.NamespacedName{Namespace: nsName, Name: summaries.Items[0].Name}
		Expect(k8sClient.Get(ctx, sumKey, &sealed)).To(Succeed())
		Expect(sealed.Status.WindowClosed).To(BeTrue())

		var sourcesBefore meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &sourcesBefore, client.InNamespace(nsName))).To(Succeed())
		Expect(sourcesBefore.Items).To(HaveLen(2))

		_, err = sumRec.Reconcile(ctx, reconcile.Request{NamespacedName: sumKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(exportedSummaries).To(HaveLen(1))
		Expect(exportedSummaries[0].RecordType).To(Equal(exporter.RecordTypeSummary))

		_, err = sumRec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var sourcesAfter meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &sourcesAfter, client.InNamespace(nsName))).To(Succeed())
		Expect(sourcesAfter.Items).To(HaveLen(1))
		Expect(sourcesAfter.Items[0].Name).To(Equal("src-ru-b"))
	})
})

var _ = Describe("Paused Meters, Multi-Meter Overlap, Buffer Evictions, and Shutdown Flush", func() {
	ctx := context.Background()

	It("handles spec.paused and unpausing cleanly without modifying existing usage", func() {
		const (
			nsName    = "feat-paused-ns"
			meterName = "feat-paused-meter"
		)
		ensureNamespace(ctx, nsName, nil, nil)

		t0 := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "paused-pod", Namespace: nsName},
			Spec: corev1.PodSpec{
				NodeName: "node-p",
				Containers: []corev1.Container{{
					Name:  "c",
					Image: testFeatImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.StartTime = new(metav1.NewTime(t0))
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
				Paused:   true,
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		rec := &ResourceMeterReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Now:    func() time.Time { return t0.Add(10 * time.Minute) },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var got meteringv1alpha1.ResourceMeter
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &got)).To(Succeed())
		pausedCond := meta.FindStatusCondition(got.Status.Conditions, conditionTypePaused)
		readyCond := meta.FindStatusCondition(got.Status.Conditions, conditionTypeReady)
		Expect(pausedCond).NotTo(BeNil())
		Expect(pausedCond.Status).To(Equal(metav1.ConditionTrue))
		Expect(readyCond).NotTo(BeNil())
		Expect(readyCond.Status).To(Equal(metav1.ConditionFalse))
		Expect(readyCond.Reason).To(Equal(reasonPaused))

		var usages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(BeEmpty())

		got.Spec.Paused = false
		Expect(k8sClient.Update(ctx, &got)).To(Succeed())
		_, err = rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterName}, &got)).To(Succeed())
		pausedAfter := meta.FindStatusCondition(got.Status.Conditions, conditionTypePaused)
		readyAfter := meta.FindStatusCondition(got.Status.Conditions, conditionTypeReady)
		Expect(pausedAfter).NotTo(BeNil())
		Expect(pausedAfter.Status).To(Equal(metav1.ConditionFalse))
		Expect(readyAfter).NotTo(BeNil())
		Expect(readyAfter.Status).To(Equal(metav1.ConditionTrue))
		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(HaveLen(1))
	})

	It("detects overlapping non-paused ResourceMeters and emits Warning event", func() {
		const nsName = "feat-overlap-ns"
		ensureNamespace(ctx, nsName, nil, nil)

		meterA := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "feat-overlap-a"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
			},
		}
		meterB := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: "feat-overlap-b"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
			},
		}
		Expect(k8sClient.Create(ctx, meterA)).To(Succeed())
		Expect(k8sClient.Create(ctx, meterB)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, meterA)
			_ = k8sClient.Delete(ctx, meterB)
		})

		recorder := events.NewFakeRecorder(16)
		rec := &ResourceMeterReconciler{
			Client:   k8sClient,
			Scheme:   k8sClient.Scheme(),
			Recorder: recorder,
			Now:      func() time.Time { return time.Now().UTC() },
		}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterA.Name}})
		Expect(err).NotTo(HaveOccurred())

		var got meteringv1alpha1.ResourceMeter
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: meterA.Name}, &got)).To(Succeed())
		Expect(got.Status.OverlappingMeters).To(ContainElement(meterB.Name))
		ovCond := meta.FindStatusCondition(got.Status.Conditions, conditionTypeOverlapDetected)
		Expect(ovCond).NotTo(BeNil())
		Expect(ovCond.Status).To(Equal(metav1.ConditionTrue))
		Expect(collectFakeEvents(recorder)).To(ContainElement(ContainSubstring(eventReasonOverlap)))
	})

	It("records non-silent deletedBuffer eviction metrics/events and drains FlushPendingDeleted", func() {
		const (
			nsName    = "feat-shutdown-ns"
			meterName = "feat-shutdown-meter"
		)
		ensureNamespace(ctx, nsName, nil, nil)

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, meter) })

		t0 := time.Date(2025, 6, 15, 10, 0, 0, 0, time.UTC)
		recorder := events.NewFakeRecorder(16)
		rec := &ResourceMeterReconciler{
			Client:   k8sClient,
			Scheme:   k8sClient.Scheme(),
			Recorder: recorder,
			Now:      func() time.Time { return t0.Add(20 * time.Minute) },
		}

		const shutdownNode = "node-shutdown"
		evictedBefore := testutil.ToFloat64(
			metering.DeletedBufferEvictionsTotal.WithLabelValues(testKindPod),
		)
		for i := range maxDeletedPerKey + 1 {
			rec.recordDeletedPod(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "evict-pod",
					Namespace: nsName,
					UID:       types.UID("u-" + string(rune('a'+i))),
				},
				Spec: corev1.PodSpec{NodeName: shutdownNode},
			}, t0.Add(time.Duration(i)*time.Second))
		}
		evictedAfter := testutil.ToFloat64(
			metering.DeletedBufferEvictionsTotal.WithLabelValues(testKindPod),
		)
		Expect(evictedAfter).To(Equal(evictedBefore + 1))
		Expect(collectFakeEvents(recorder)).To(ContainElement(ContainSubstring(eventReasonBufferEvicted)))

		rec.deletedPods.pop(nsName, "evict-pod")
		flushPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "flush-pod", Namespace: nsName, UID: "uid-flush-pod",
				CreationTimestamp: metav1.NewTime(t0),
			},
			Spec: corev1.PodSpec{
				NodeName: shutdownNode,
				Containers: []corev1.Container{{
					Name: "c", Image: testFeatImage,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase:     corev1.PodRunning,
				StartTime: new(metav1.NewTime(t0)),
			},
		}
		flushPVC := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: "flush-pvc", Namespace: nsName, UID: "uid-flush-pvc",
				CreationTimestamp: metav1.NewTime(t0),
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase:    corev1.ClaimBound,
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
			},
		}
		rec.recordDeletedPod(flushPod, t0.Add(20*time.Minute))
		rec.recordDeletedPVC(flushPVC, t0.Add(20*time.Minute))

		Expect(rec.FlushPendingDeleted(ctx)).To(Succeed())

		var usages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
		Expect(usages.Items).To(HaveLen(2))
		for i := range usages.Items {
			Expect(usages.Items[i].Status.WindowClosed).To(BeTrue())
			Expect(usages.Items[i].Status.ActiveSeconds).To(Equal(int64(1200)))
		}
	})
})
