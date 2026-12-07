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

package metering

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	testClusterProd   = "prod-cluster"
	testMeterMain     = "main-meter"
	testNodeGPU       = "gpu-node-01"
	testStorageClass  = "nvme-fast"
	testDRAVendorGPU  = "gpu.nvidia.com"
	testDRAResName    = corev1.ResourceName("dra.resource.k8s.io/gpu.nvidia.com")
	testServiceName   = "public-lb"
	testQuotaName     = "tenant-quota"
	testForbiddenKind = "RestrictedJob"
	testQuotaReqCPU   = "requests.cpu"
	testSinkWebhook   = "webhook"
	testResultSuccess = "success"
	testSidecar       = "sidecar"
	testSharedKey     = "shared"
	testLabelTier     = "tier"
	testTierTraining  = "training"
	testWorkerZero    = "worker-0"
	testQty16Gi       = "16Gi"
	testDimOrg        = "org"
	testDimNSNote     = "ns-note"
	testDimWLLabel    = "wl-lbl"
	testDimWLNote     = "wl-note"
	testDimInstance   = "instance"
	testDimResLabel   = "res-lbl"
	testDimResNote    = "res-note"
)

type recordingForbiddenReader struct {
	client.Reader
	forbiddenKind string
	gets          int
}

func (r *recordingForbiddenReader) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	r.gets++
	if obj.GetObjectKind().GroupVersionKind().Kind == r.forbiddenKind {
		return apierrors.NewForbidden(
			schema.GroupResource{Group: "custom.scclabs.dev", Resource: "restrictedjobs"},
			key.Name,
			errors.New("access denied"),
		)
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestEffectivePodRequestsPoliciesOverheadAndDRA(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	basePod := func() *corev1.Pod {
		return &corev1.Pod{
			Spec: corev1.PodSpec{
				Overhead: corev1.ResourceList{
					corev1.ResourceCPU:              resource.MustParse("250m"),
					corev1.ResourceMemory:           resource.MustParse("512Mi"),
					corev1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
				},
				InitContainers: []corev1.Container{
					{
						Name:          testSidecar,
						RestartPolicy: &always,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
							Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
						},
					},
					{
						Name: "init-heavy",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
						},
					},
				},
				Containers: []corev1.Container{{
					Name: testContainerApp,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
							testGPUResource:       resource.MustParse("1"),
						},
					},
				}},
			},
		}
	}

	claims := []DRAClaimAllocation{
		{DeviceClassName: testDRAVendorGPU, Count: 2},
		{DeviceClassName: testDRAVendorGPU, Count: 1},
		{DeviceClassName: "", Count: 3},
		{DeviceClassName: "ignored-zero", Count: 0},
	}

	cases := []struct {
		name     string
		podMod   func(*corev1.Pod)
		policy   meteringv1alpha1.PodMeteringPolicy
		claims   []DRAClaimAllocation
		wantCPU  int64
		wantMem  int64
		wantGPU  int64
		wantDRA  int64
		wantEpem int64
	}{
		{
			name:    "default Requests + default IncludeDRA=true",
			policy:  meteringv1alpha1.PodMeteringPolicy{},
			claims:  claims,
			wantCPU: 2500, // initPeak 500m+2000m=2500m > regular+sidecar 1500m
			wantMem: 2 * 1024 * 1024 * 1024,
			wantDRA: 3,
		},
		{
			name: "RequestsOrLimits fills missing GPU from Limits",
			policy: meteringv1alpha1.PodMeteringPolicy{
				ResourcePolicy: meteringv1alpha1.ResourceCalculationPolicyRequestsOrLimits,
			},
			wantCPU: 2500,
			wantMem: 2 * 1024 * 1024 * 1024,
			wantGPU: 1,
		},
		{
			name: "MaxRequestsLimits takes container + sidecar limits and IncludeOverhead",
			policy: meteringv1alpha1.PodMeteringPolicy{
				ResourcePolicy:  meteringv1alpha1.ResourceCalculationPolicyMaxRequestsLimits,
				IncludeOverhead: true,
				IncludeDRA:      new(false),
			},
			claims:   claims,
			wantCPU:  5250, // regular(4000) + sidecar(1000) + overhead(250)
			wantMem:  8*1024*1024*1024 + 512*1024*1024,
			wantGPU:  1,
			wantDRA:  0,
			wantEpem: 1024 * 1024 * 1024,
		},
		{
			name: "KEP-2837 pod-level Resources wins over smaller container sum",
			podMod: func(p *corev1.Pod) {
				p.Spec.Resources = &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
				}
			},
			policy: meteringv1alpha1.PodMeteringPolicy{
				ResourcePolicy: meteringv1alpha1.ResourceCalculationPolicyRequests,
			},
			wantCPU: 6000,
			wantMem: 2 * 1024 * 1024 * 1024,
		},
		{
			name: "KEP-2837 pod-level Resources evaluated with MaxRequestsLimits",
			podMod: func(p *corev1.Pod) {
				p.Spec.Resources = &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
				}
			},
			policy: meteringv1alpha1.PodMeteringPolicy{
				ResourcePolicy: meteringv1alpha1.ResourceCalculationPolicyMaxRequestsLimits,
			},
			wantCPU: 8000,
			wantMem: 8 * 1024 * 1024 * 1024,
			wantGPU: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := basePod()
			if tc.podMod != nil {
				tc.podMod(p)
			}
			got := EffectivePodRequestsWithPolicy(p, tc.policy, tc.claims)
			if q := got[corev1.ResourceCPU]; q.MilliValue() != tc.wantCPU {
				t.Fatalf("CPU = %dm, want %dm", q.MilliValue(), tc.wantCPU)
			}
			if q := got[corev1.ResourceMemory]; q.Value() != tc.wantMem {
				t.Fatalf("Memory = %d, want %d", q.Value(), tc.wantMem)
			}
			if q := got[testGPUResource]; q.Value() != tc.wantGPU {
				t.Fatalf("GPU = %d, want %d", q.Value(), tc.wantGPU)
			}
			if q := got[testDRAResName]; q.Value() != tc.wantDRA {
				t.Fatalf("DRA = %d, want %d", q.Value(), tc.wantDRA)
			}
			if q := got[corev1.ResourceEphemeralStorage]; q.Value() != tc.wantEpem {
				t.Fatalf("EphemeralStorage = %d, want %d", q.Value(), tc.wantEpem)
			}
		})
	}
}

func TestPodLifecycleWithRunningPolicy(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tSched := t0.Add(1 * time.Minute)
	tStatusStart := t0.Add(2 * time.Minute)
	tReady := t0.Add(3 * time.Minute)
	tSidecarStart := t0.Add(4 * time.Minute)
	tContainerStart := t0.Add(5 * time.Minute)
	tFinish := t0.Add(20 * time.Minute)
	always := corev1.ContainerRestartPolicyAlways

	pendingScheduled := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.PodSpec{NodeName: testNodeGPU},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tSched),
			}},
		},
	}
	if _, _, active := PodLifecycleWithPolicy(pendingScheduled, nil, meteringv1alpha1.PodStartPolicyRunning); active {
		t.Fatal("expected Pending scheduled Pod to be inactive under PodStartPolicyRunning")
	}

	// Non-sidecar init container at t0 must be ignored; sidecar at tSidecarStart < tContainerStart wins.
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Spec: corev1.PodSpec{
			NodeName: testNodeGPU,
			InitContainers: []corev1.Container{
				{Name: "init-prep"},
				{Name: testSidecar, RestartPolicy: &always},
			},
		},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: new(metav1.NewTime(tStatusStart)),
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tSched)},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tReady)},
			},
			InitContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "init-prep",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						StartedAt: metav1.NewTime(t0), FinishedAt: metav1.NewTime(tSidecarStart),
					}},
				},
				{
					Name: testSidecar,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
						StartedAt: metav1.NewTime(tSidecarStart),
					}},
				},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: testContainerApp,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{
					StartedAt: metav1.NewTime(tContainerStart),
				}},
			}},
		},
	}
	start, end, active := PodLifecycleWithPolicy(runningPod, nil, meteringv1alpha1.PodStartPolicyRunning)
	if !active || !start.Equal(tSidecarStart) || end != nil {
		t.Fatalf("runningPod start=%v end=%v active=%v, want start=%v", start, end, active, tSidecarStart)
	}

	// Fallback order: PodReady -> Status.StartTime -> Scheduled/CreationTimestamp for terminal pod.
	readyFallback := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: new(metav1.NewTime(tStatusStart)),
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tReady)},
			},
		},
	}
	s, _, ok := PodLifecycleWithPolicy(readyFallback, nil, meteringv1alpha1.PodStartPolicyRunning)
	if !ok || !s.Equal(tReady) {
		t.Fatalf("expected PodReady fallback %v, got %v (ok=%v)", tReady, s, ok)
	}

	terminalPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tSched)},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: testContainerApp,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					StartedAt:  metav1.NewTime(tContainerStart),
					FinishedAt: metav1.NewTime(tFinish),
				}},
			}},
		},
	}
	s, e, ok := PodLifecycleWithPolicy(terminalPod, nil, meteringv1alpha1.PodStartPolicyRunning)
	if !ok || !s.Equal(tContainerStart) || e == nil || !e.Equal(tFinish) {
		t.Fatalf("terminalPod got start=%v end=%v ok=%v, want %v..%v", s, e, ok, tContainerStart, tFinish)
	}

	// Terminal pod with zero container/ready/startTime falls back to scheduledAt.
	minimalTerminal := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(tSched),
			}},
		},
	}
	s2, e2, ok2 := PodLifecycleWithPolicy(minimalTerminal, nil, meteringv1alpha1.PodStartPolicyRunning)
	if !ok2 || !s2.Equal(tSched) || e2 == nil || !e2.Equal(tSched) {
		t.Fatalf("minimalTerminal got start=%v end=%v ok=%v, want %v", s2, e2, ok2, tSched)
	}
}

func TestWaitForFirstConsumerPVCBoundTimeFix(t *testing.T) {
	created := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	pvCreated := created.Add(2 * time.Hour)
	observedEarlier := created.Add(90 * time.Minute)
	observedLater := created.Add(3 * time.Hour)
	beforeCreate := created.Add(-10 * time.Minute)

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(created)},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("50Gi")},
		},
	}

	if got := ResolvePVCBoundStart(pvc, &pvCreated, nil); got == nil || !got.Equal(pvCreated) {
		t.Fatalf("ResolvePVCBoundStart(pv only) = %v, want %v", got, pvCreated)
	}
	if got := ResolvePVCBoundStart(pvc, &pvCreated, &observedEarlier); got == nil || !got.Equal(observedEarlier) {
		t.Fatalf("ResolvePVCBoundStart(observed earlier) = %v, want %v", got, observedEarlier)
	}
	if got := ResolvePVCBoundStart(pvc, &pvCreated, &observedLater); got == nil || !got.Equal(pvCreated) {
		t.Fatalf("ResolvePVCBoundStart(pv earlier) = %v, want %v", got, pvCreated)
	}
	if got := ResolvePVCBoundStart(pvc, &beforeCreate, nil); got != nil {
		t.Fatalf("ResolvePVCBoundStart(beforeCreate) = %v, want nil", got)
	}

	start, _, active := PVCLifecycleWithBoundTime(pvc, nil, &pvCreated)
	if !active || !start.Equal(pvCreated) {
		t.Fatalf("PVCLifecycleWithBoundTime = (%v, %v), want (%v, true)", start, active, pvCreated)
	}

	// Backward-compatible PVCLifecycle uses CreationTimestamp.
	compatStart, _, compatActive := PVCLifecycle(pvc, nil)
	if !compatActive || !compatStart.Equal(created) {
		t.Fatalf("PVCLifecycle = (%v, %v), want (%v, true)", compatStart, compatActive, created)
	}
}

func qtyVal(rl corev1.ResourceList, name corev1.ResourceName) int64 {
	q := rl[name]
	return q.Value()
}

func qtyMilli(rl corev1.ResourceList, name corev1.ResourceName) int64 {
	q := rl[name]
	return q.MilliValue()
}

func TestVolumeSnapshotRequestsAndLifecycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tDel := t0.Add(30 * time.Minute)

	if reqs := EffectiveVolumeSnapshotRequests(nil); reqs != nil {
		t.Fatalf("expected nil for nil restoreSize, got %v", reqs)
	}
	snapSize := resource.MustParse("20Gi")
	vsReqs := EffectiveVolumeSnapshotRequests(&snapSize)
	if qtyVal(vsReqs, corev1.ResourceStorage) != 20*1024*1024*1024 {
		t.Fatalf("VolumeSnapshot storage = %v, want 20Gi", vsReqs)
	}
	if _, _, ok := VolumeSnapshotLifecycle(t0, false, nil); ok {
		t.Fatal("expected readyToUse=false VolumeSnapshot to be inactive")
	}
	vsStart, vsEnd, vsActive := VolumeSnapshotLifecycle(t0, true, &tDel)
	if !vsActive || !vsStart.Equal(t0) || vsEnd == nil || !vsEnd.Equal(tDel) {
		t.Fatalf("VolumeSnapshotLifecycle = (%v, %v, %v)", vsStart, vsEnd, vsActive)
	}
}

func TestLoadBalancerServiceRequestsAndLifecycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tReady := t0.Add(5 * time.Minute)
	tDel := t0.Add(30 * time.Minute)

	clusterIP := &corev1.Service{Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP}}
	if reqs := EffectiveLoadBalancerServiceRequests(clusterIP); reqs != nil {
		t.Fatalf("expected nil for ClusterIP service, got %v", reqs)
	}
	pendingLB := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
	}
	if reqs := EffectiveLoadBalancerServiceRequests(pendingLB); reqs != nil {
		t.Fatalf("expected nil for LB without ingress, got %v", reqs)
	}
	if _, _, ok := ServiceLifecycle(pendingLB, nil, &tReady); ok {
		t.Fatal("expected pending LB without ingress to be inactive")
	}
	readyLB := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: testServiceName, CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
		Status: corev1.ServiceStatus{
			LoadBalancer: corev1.LoadBalancerStatus{
				Ingress: []corev1.LoadBalancerIngress{{IP: "203.0.113.10"}},
			},
		},
	}
	lbReqs := EffectiveLoadBalancerServiceRequests(readyLB)
	if qtyVal(lbReqs, ResourceLoadBalancer) != 1 {
		t.Fatalf("LoadBalancer units = %v, want 1", lbReqs)
	}
	lbStart, lbEnd, lbActive := ServiceLifecycle(readyLB, &tDel, &tReady)
	if !lbActive || !lbStart.Equal(tReady) || lbEnd == nil || !lbEnd.Equal(tDel) {
		t.Fatalf("ServiceLifecycle = (%v, %v, %v)", lbStart, lbEnd, lbActive)
	}
}

func TestNodeRequestsAndLifecycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tDel := t0.Add(30 * time.Minute)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: testNodeGPU, CreationTimestamp: metav1.NewTime(t0)},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("32"),
				corev1.ResourceMemory: resource.MustParse("128Gi"),
				testGPUResource:       resource.MustParse("8"),
				"zero.io/dev":         resource.MustParse("0"),
			},
		},
	}
	nodeReqs := EffectiveNodeRequests(node)
	if qtyMilli(nodeReqs, corev1.ResourceCPU) != 32000 || qtyVal(nodeReqs, testGPUResource) != 8 {
		t.Fatalf("unexpected Node requests: %+v", nodeReqs)
	}
	if _, exists := nodeReqs["zero.io/dev"]; exists {
		t.Fatal("expected zero allocatable entry to be omitted")
	}
	nStart, nEnd, nActive := NodeLifecycle(node, &tDel)
	if !nActive || !nStart.Equal(t0) || nEnd == nil || !nEnd.Equal(tDel) {
		t.Fatalf("NodeLifecycle = (%v, %v, %v)", nStart, nEnd, nActive)
	}
}

func TestResourceQuotaRequestsAndLifecycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tDel := t0.Add(30 * time.Minute)

	excludedCounts := []struct {
		key corev1.ResourceName
		qty string
	}{
		{corev1.ResourcePods, "100"},
		{"services", "10"},
		{"services.loadbalancers", "2"},
		{"services.nodeports", "5"},
		{"persistentvolumeclaims", "30"},
		{"configmaps", "40"},
		{"secrets", "50"},
		{"replicationcontrollers", "10"},
		{"resourcequotas", "5"},
		{"fast-ssd.storageclass.storage.k8s.io/persistentvolumeclaims", "15"},
		{"count/deployments.apps", "20"},
		{"limits.cpu", testQty16Gi},
	}

	const scStorageKey = corev1.ResourceName("fast-ssd.storageclass.storage.k8s.io/requests.storage")
	hard := corev1.ResourceList{
		"cpu":                        resource.MustParse("2"),
		testQuotaReqCPU:              resource.MustParse("4"),
		"requests.memory":            resource.MustParse(testQty16Gi),
		"requests.ephemeral-storage": resource.MustParse("50Gi"),
		"requests.storage":           resource.MustParse("200Gi"),
		"requests.nvidia.com/gpu":    resource.MustParse("4"),
		scStorageKey:                 resource.MustParse("300Gi"),
	}
	for _, item := range excludedCounts {
		hard[item.key] = resource.MustParse(item.qty)
	}

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testQuotaName, CreationTimestamp: metav1.NewTime(t0)},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: hard,
		},
	}
	rqReqs := EffectiveResourceQuotaRequests(rq)
	if qtyMilli(rqReqs, corev1.ResourceCPU) != 4000 ||
		qtyVal(rqReqs, corev1.ResourceMemory) != 16*1024*1024*1024 ||
		qtyVal(rqReqs, corev1.ResourceEphemeralStorage) != 50*1024*1024*1024 ||
		qtyVal(rqReqs, corev1.ResourceStorage) != 200*1024*1024*1024 ||
		qtyVal(rqReqs, testGPUResource) != 4 ||
		qtyVal(rqReqs, scStorageKey) != 300*1024*1024*1024 {
		t.Fatalf("unexpected normalized ResourceQuota requests: %+v", rqReqs)
	}
	for _, item := range excludedCounts {
		if _, exists := rqReqs[item.key]; exists {
			t.Fatalf("expected quota key %q to be excluded, got %+v", item.key, rqReqs)
		}
	}
	if len(rqReqs) != 6 {
		t.Fatalf("expected 6 normalized quota keys (object counts/limits ignored), got %d: %+v",
			len(rqReqs), rqReqs)
	}
	rqFallback := &corev1.ResourceQuota{
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{testQuotaReqCPU: resource.MustParse("2")},
		},
	}
	if got := qtyMilli(EffectiveResourceQuotaRequests(rqFallback), corev1.ResourceCPU); got != 2000 {
		t.Fatalf("ResourceQuota spec.hard fallback = %dm, want 2000m", got)
	}
	qStart, qEnd, qActive := ResourceQuotaLifecycle(rq, &tDel)
	if !qActive || !qStart.Equal(t0) || qEnd == nil || !qEnd.Equal(tDel) {
		t.Fatalf("ResourceQuotaLifecycle = (%v, %v, %v)", qStart, qEnd, qActive)
	}
}

func TestWorkloadResolverWithMetadataAndForbidden(t *testing.T) {
	tScheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(tScheme)

	isCtrl := true
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-deploy",
			Namespace: testNamespace,
			UID:       types.UID("uid-deploy-meta"),
			Labels:    map[string]string{testContainerApp: testContainerTrainer, testLabelTier: testTierTraining},
			Annotations: map[string]string{
				lastAppliedAnnotation:    testBigPayload,
				"cni.cilium.io/identity": "123",
				testOversizedKey:         strings.Repeat("z", maxAnnotationBytes+5),
				"team-owner":             "ml-platform",
			},
		},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-deploy-abc",
			Namespace: testNamespace,
			UID:       types.UID("uid-rs-meta"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: testAppsV1,
				Kind:       testKindDeployment,
				Name:       deploy.Name,
				UID:        deploy.UID,
				Controller: &isCtrl,
			}},
		},
	}

	baseClient := fake.NewClientBuilder().WithScheme(tScheme).WithObjects(deploy, rs).Build()
	recReader := &recordingForbiddenReader{Reader: baseClient, forbiddenKind: testForbiddenKind}
	resolver := NewWorkloadResolver()
	ctx := context.Background()

	self := meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "pod-meta"}
	owners := []metav1.OwnerReference{{
		APIVersion: testAppsV1, Kind: testKindReplicaSet, Name: rs.Name, UID: rs.UID, Controller: &isCtrl,
	}}

	res := resolver.ResolveWithMetadata(ctx, recReader, testNamespace, self, owners)
	if res.WorkloadRef.Kind != testKindDeployment || res.WorkloadRef.Name != deploy.Name {
		t.Fatalf("unexpected WorkloadRef: %+v", res.WorkloadRef)
	}
	if res.ForbiddenOwner != nil {
		t.Fatalf("unexpected ForbiddenOwner: %+v", res.ForbiddenOwner)
	}
	if res.Labels[testLabelTier] != testTierTraining ||
		len(res.Annotations) != 1 ||
		res.Annotations["team-owner"] != "ml-platform" {
		t.Fatalf("unexpected root metadata: labels=%v annotations=%v", res.Labels, res.Annotations)
	}

	// Second call must hit cache without calling reader.Get again.
	getsBefore := recReader.gets
	cachedRes := resolver.ResolveWithMetadata(ctx, recReader, testNamespace, self, owners)
	if recReader.gets != getsBefore || cachedRes.Labels[testLabelTier] != testTierTraining {
		t.Fatalf("expected cached ResolveWithMetadata hit: gets %d->%d labels=%v",
			getsBefore, recReader.gets, cachedRes.Labels)
	}

	// Forbidden owner stops climbing and reports ForbiddenOwner.
	forbOwners := []metav1.OwnerReference{{
		APIVersion: "custom.scclabs.dev/v1alpha1",
		Kind:       testForbiddenKind,
		Name:       "secret-job",
		UID:        types.UID("uid-forb"),
		Controller: &isCtrl,
	}}
	forbRes := resolver.ResolveWithMetadata(ctx, recReader, testNamespace, self, forbOwners)
	if forbRes.ForbiddenOwner == nil || forbRes.ForbiddenOwner.Kind != testForbiddenKind {
		t.Fatalf("expected ForbiddenOwner kind %s, got %+v", testForbiddenKind, forbRes.ForbiddenOwner)
	}
	if forbRes.WorkloadRef.Kind != testForbiddenKind {
		t.Fatalf("expected WorkloadRef=%s on forbidden stop, got %+v", testForbiddenKind, forbRes.WorkloadRef)
	}
}

func TestExtractDimensionsAllLayersAndConvenienceHelpers(t *testing.T) {
	spec := meteringv1alpha1.DimensionExtractorSpec{
		NamespaceLabels:      []string{testDimOrg, testSharedKey},
		NamespaceAnnotations: []string{testDimNSNote, testSharedKey},
		WorkloadLabels:       []string{testDimWLLabel, testSharedKey},
		WorkloadAnnotations:  []string{testDimWLNote, testSharedKey},
		NodeLabels:           []string{testDimInstance, testSharedKey},
		ResourceLabels:       []string{testDimResLabel, testSharedKey},
		ResourceAnnotations:  []string{testDimResNote, testSharedKey},
		BuiltinFields:        []string{DimensionPriorityClassName, DimensionQOSClass, DimensionNodeName},
		KeyAliases: map[string]string{
			testDimOrg: "organization",
			"qosClass": "qos",
		},
	}

	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeName:          testNodeGPU,
			PriorityClassName: "high-priority",
			RuntimeClassName:  new("gvisor"),
		},
		Status: corev1.PodStatus{
			QOSClass: corev1.PodQOSGuaranteed,
		},
	}
	builtins := ExtractPodBuiltinFields(pod)
	if builtins[DimensionRuntimeClassName] != "gvisor" {
		t.Fatalf("expected runtimeClassName in ExtractPodBuiltinFields, got %v", builtins)
	}

	dims := ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:      map[string]string{testDimOrg: "acme", testSharedKey: "from-ns-lbl"},
		NamespaceAnnotations: map[string]string{testDimNSNote: "n1", testSharedKey: "from-ns-ann"},
		WorkloadLabels:       map[string]string{testDimWLLabel: "w1", testSharedKey: "from-wl-lbl"},
		WorkloadAnnotations:  map[string]string{testDimWLNote: "wa1", testSharedKey: "from-wl-ann"},
		NodeLabels:           map[string]string{testDimInstance: "a100", testSharedKey: "from-node"},
		ResourceLabels:       map[string]string{testDimResLabel: "r1", testSharedKey: "from-res-lbl"},
		ResourceAnnotations:  map[string]string{testDimResNote: "ra1", testSharedKey: "from-res-ann"},
		BuiltinFields:        builtins,
		Extra:                map[string]string{"customExtra": "ex"},
	})

	want := map[string]string{
		"organization":             "acme",
		testDimNSNote:              "n1",
		testDimWLLabel:             "w1",
		testDimWLNote:              "wa1",
		testDimInstance:            "a100",
		testDimResLabel:            "r1",
		testDimResNote:             "ra1",
		testSharedKey:              "from-res-ann",
		DimensionPriorityClassName: "high-priority",
		"qos":                      string(corev1.PodQOSGuaranteed),
		DimensionNodeName:          testNodeGPU,
		"customExtra":              "ex",
	}
	if len(dims) != len(want) {
		t.Fatalf("ExtractDimensions len=%d want=%d: got=%v", len(dims), len(want), dims)
	}
	for k, v := range want {
		if dims[k] != v {
			t.Fatalf("dims[%q] = %q, want %q", k, dims[k], v)
		}
	}
	if _, hasFiltered := dims[DimensionRuntimeClassName]; hasFiltered {
		t.Fatal("expected unconfigured runtimeClassName to be excluded")
	}

	// Verify keyAliases still honors maxDimensionKeys cap (64).
	manyKeys := make([]string, 70)
	manyLabels := make(map[string]string, 70)
	manyAliases := make(map[string]string, 70)
	for i := range 70 {
		k := fmt.Sprintf("raw-%02d", i)
		manyKeys[i] = k
		manyLabels[k] = "v"
		manyAliases[k] = fmt.Sprintf("alias-%02d", i)
	}
	capped := ExtractDimensions(
		meteringv1alpha1.DimensionExtractorSpec{ResourceLabels: manyKeys, KeyAliases: manyAliases},
		DimensionSources{ResourceLabels: manyLabels},
	)
	if len(capped) != maxDimensionKeys {
		t.Fatalf("aliased dimensions len = %d, want %d", len(capped), maxDimensionKeys)
	}

	svcDims := ExtractServiceDimensions(
		meteringv1alpha1.DimensionExtractorSpec{ResourceAnnotations: []string{"lb-note"}},
		nil,
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"lb-note": "public"}},
			Spec:       corev1.ServiceSpec{LoadBalancerClass: new("service.k8s.io/nlb")},
		},
	)
	if svcDims[DimensionLoadBalancerClass] != "service.k8s.io/nlb" || svcDims["lb-note"] != "public" {
		t.Fatalf("unexpected ExtractServiceDimensions: %v", svcDims)
	}

	vsDims := ExtractVolumeSnapshotDimensions(
		meteringv1alpha1.DimensionExtractorSpec{NamespaceLabels: []string{"tenant"}},
		map[string]string{"tenant": "alpha"}, nil, nil, testStorageClass,
	)
	if vsDims[DimensionVolumeSnapshotClass] != testStorageClass || vsDims["tenant"] != "alpha" {
		t.Fatalf("unexpected ExtractVolumeSnapshotDimensions: %v", vsDims)
	}

	nodeDims := ExtractNodeDimensions(
		meteringv1alpha1.DimensionExtractorSpec{
			NodeLabels:    []string{"accel-pool"},
			BuiltinFields: []string{DimensionNodeName},
		},
		nil,
		&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: testNodeGPU, Labels: map[string]string{"accel-pool": "h100"}},
		},
	)
	if nodeDims["accel-pool"] != "h100" || nodeDims[DimensionNodeName] != testNodeGPU {
		t.Fatalf("unexpected ExtractNodeDimensions: %v", nodeDims)
	}

	rqDims := ExtractResourceQuotaDimensions(
		meteringv1alpha1.DimensionExtractorSpec{ResourceLabels: []string{testLabelTier}},
		nil,
		&corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{testLabelTier: "gold"}}},
	)
	if rqDims[testLabelTier] != "gold" {
		t.Fatalf("unexpected ExtractResourceQuotaDimensions: %v", rqDims)
	}
}

func TestWindowNamesSummaryAndSnapshotUsage(t *testing.T) {
	bucket := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	kindPrefixes := map[meteringv1alpha1.MeteredResourceKind]string{
		meteringv1alpha1.MeteredKindPod:            "-pod-",
		meteringv1alpha1.MeteredKindPVC:            "-pvc-",
		meteringv1alpha1.MeteredKindVolumeSnapshot: "-vs-",
		meteringv1alpha1.MeteredKindService:        "-svc-",
		meteringv1alpha1.MeteredKindNode:           "-node-",
		meteringv1alpha1.MeteredKindResourceQuota:  "-quota-",
	}
	for kind, wantSub := range kindPrefixes {
		name := WindowRecordName("m", kind, "res", "uid123", bucket)
		if !strings.Contains(name, wantSub) || len(name) > maxK8sNameLength {
			t.Fatalf("WindowRecordName(%s) = %q, want substring %q and len<=63", kind, name, wantSub)
		}
	}

	sumA := SummaryRecordName(testMeterMain, bucket, "hash-alpha-01")
	sumB := SummaryRecordName(testMeterMain, bucket, "hash-alpha-02")
	longMeter := strings.Repeat("very-long-meter-name-", 3)
	sumLongA := SummaryRecordName(longMeter, bucket, strings.Repeat("abcdef", 12))
	sumLongB := SummaryRecordName(longMeter, bucket, strings.Repeat("abcdef", 11)+"abcdeg")
	if sumA == sumB || sumLongA == sumLongB {
		t.Fatal("SummaryRecordName collided on distinct groupKeyHash")
	}
	if len(sumA) > maxK8sNameLength || len(sumLongA) > maxK8sNameLength {
		t.Fatalf("SummaryRecordName exceeded 63 chars: %d, %d", len(sumA), len(sumLongA))
	}
	if SummaryRecordName(testMeterMain, bucket, "hash-alpha-01") != sumA {
		t.Fatal("SummaryRecordName must be deterministic")
	}

	vsDelta := MultiplyRequestsBySeconds(
		meteringv1alpha1.MeteredKindVolumeSnapshot,
		corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		60,
	)
	wantSnap := int64(10*1024*1024*1024) * 60
	if vsDelta.SnapshotStorageByteSeconds != wantSnap || vsDelta.StorageByteSeconds != 0 {
		t.Fatalf("VolumeSnapshot MultiplyRequestsBySeconds = %+v, want SnapshotStorageByteSeconds=%d",
			vsDelta, wantSnap)
	}

	var total meteringv1alpha1.UsageQuantities
	AddUsage(&total, vsDelta)
	AddUsage(&total, vsDelta)
	if total.SnapshotStorageByteSeconds != 2*wantSnap {
		t.Fatalf("AddUsage SnapshotStorageByteSeconds = %d, want %d", total.SnapshotStorageByteSeconds, 2*wantSnap)
	}
}

func TestCacheCompactionNewFieldsAndKinds(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: testNamespace},
		Spec: corev1.PodSpec{
			NodeName:          testNodeGPU,
			PriorityClassName: "critical",
			RuntimeClassName:  new("kata"),
			Overhead:          corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
			},
			ResourceClaims: []corev1.PodResourceClaim{{Name: "dra-gpu", ResourceClaimName: new("claim-1")}},
			Containers: []corev1.Container{{
				Name: testContainerApp,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{
			QOSClass:              corev1.PodQOSBurstable,
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{{Name: "dra-gpu", ResourceClaimName: new("claim-1")}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  testContainerApp,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: t0}},
			}},
		},
	}

	snap := CompactPodSnapshot(pod)
	if snap.Spec.PriorityClassName != "critical" ||
		*snap.Spec.RuntimeClassName != "kata" ||
		snap.Spec.Resources == nil ||
		qtyMilli(snap.Spec.Overhead, corev1.ResourceCPU) != 100 ||
		len(snap.Spec.ResourceClaims) != 1 ||
		len(snap.Status.ResourceClaimStatuses) != 1 ||
		snap.Status.QOSClass != corev1.PodQOSBurstable ||
		qtyMilli(snap.Spec.Containers[0].Resources.Limits, corev1.ResourceCPU) != 2000 ||
		!snap.Status.ContainerStatuses[0].State.Running.StartedAt.Equal(&t0) {
		t.Fatalf("CompactPodSnapshot dropped required metering fields: %+v", snap)
	}

	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        testServiceName,
			Namespace:   testNamespace,
			Annotations: map[string]string{lastAppliedAnnotation: "x", "keep": "yes"},
		},
		Spec: corev1.ServiceSpec{
			Type:              corev1.ServiceTypeLoadBalancer,
			LoadBalancerClass: new("nlb"),
			ClusterIP:         "10.96.0.10",
			Ports:             []corev1.ServicePort{{Port: 443}},
		},
		Status: corev1.ServiceStatus{
			LoadBalancer: corev1.LoadBalancerStatus{Ingress: []corev1.LoadBalancerIngress{{IP: "1.2.3.4"}}},
		},
	}
	svcSnap := CompactServiceSnapshot(svc)
	svcCachedObj, err := CompactServiceForCache(svc)
	if err != nil {
		t.Fatalf("CompactServiceForCache error: %v", err)
	}
	svcCached := svcCachedObj.(*corev1.Service)
	if len(svcSnap.Spec.Ports) != 0 || svcSnap.Spec.ClusterIP != "" ||
		len(svcCached.Spec.Ports) != 0 ||
		len(svcCached.Status.LoadBalancer.Ingress) != 1 ||
		svcCached.Annotations["keep"] != "yes" ||
		len(svcCached.Annotations) != 1 {
		t.Fatalf("unexpected compacted Service: snap=%+v cached=%+v", svcSnap, svcCached)
	}

	rq := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: testQuotaName, Namespace: testNamespace},
		Spec: corev1.ResourceQuotaSpec{
			Hard:   corev1.ResourceList{testQuotaReqCPU: resource.MustParse("4")},
			Scopes: []corev1.ResourceQuotaScope{corev1.ResourceQuotaScopeNotTerminating},
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{testQuotaReqCPU: resource.MustParse("4")},
			Used: corev1.ResourceList{testQuotaReqCPU: resource.MustParse("2")},
		},
	}
	rqSnap := CompactResourceQuotaSnapshot(rq)
	rqCachedObj, err := CompactResourceQuotaForCache(rq)
	if err != nil {
		t.Fatalf("CompactResourceQuotaForCache error: %v", err)
	}
	rqCached := rqCachedObj.(*corev1.ResourceQuota)
	if len(rqSnap.Spec.Scopes) != 0 || len(rqSnap.Status.Used) != 0 ||
		len(rqCached.Status.Used) != 0 ||
		qtyMilli(rqCached.Status.Hard, testQuotaReqCPU) != 4000 {
		t.Fatalf("unexpected compacted ResourceQuota: snap=%+v cached=%+v", rqSnap, rqCached)
	}
}

func resetAllMetricsForTest() {
	TenantResourceUsageTotal.Reset()
	OpenWindowsGauge.Reset()
	WindowsSealedTotal.Reset()
	RecordsExpiredTotal.Reset()
	TrackedResourcesGauge.Reset()
	DeletedBufferEvictionsTotal.Reset()
	MetricCardinalityOverflowTotal.Reset()
	ReconcileDurationSeconds.Reset()
	ExportTotal.Reset()
	ExportDurationSeconds.Reset()
	RollupSummariesTotal.Reset()
	metricGuardMu.Lock()
	clear(trackedWorkloads)
	clear(trackedExtNames)
	metricGuardMu.Unlock()
}

func TestPrometheusSelfMonitoringMetrics(t *testing.T) {
	resetAllMetricsForTest()
	defer resetAllMetricsForTest()

	RecordUsageDeltaWithCluster(testClusterProd, testMeterMain, testNamespace, testKindPod, testWorkerZero,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds:        2000,
			SnapshotStorageByteSeconds: 4096,
		},
	)
	if v := testutil.ToFloat64(TenantResourceUsageTotal.WithLabelValues(
		testClusterProd, testMeterMain, testNamespace, testKindPod, testWorkerZero,
		"snapshot-storage", unitByteSeconds,
	)); v != 4096 {
		t.Fatalf("snapshot-storage metric = %v, want 4096", v)
	}

	SetOpenWindows(testClusterProd, testMeterMain, 7)
	if v := testutil.ToFloat64(OpenWindowsGauge.WithLabelValues(testClusterProd, testMeterMain)); v != 7 {
		t.Fatalf("OpenWindowsGauge = %v, want 7", v)
	}

	RecordWindowSealed(testClusterProd, testMeterMain, testKindPod)
	if v := testutil.ToFloat64(WindowsSealedTotal.WithLabelValues(testClusterProd, testMeterMain, testKindPod)); v != 1 {
		t.Fatalf("WindowsSealedTotal = %v, want 1", v)
	}

	RecordExpired(testClusterProd, testKindPod)
	if v := testutil.ToFloat64(RecordsExpiredTotal.WithLabelValues(testClusterProd, testKindPod)); v != 1 {
		t.Fatalf("RecordsExpiredTotal = %v, want 1", v)
	}

	SetTrackedResources(testClusterProd, testMeterMain, testKindPod, 12)
	if v := testutil.ToFloat64(
		TrackedResourcesGauge.WithLabelValues(testClusterProd, testMeterMain, testKindPod),
	); v != 12 {
		t.Fatalf("TrackedResourcesGauge = %v, want 12", v)
	}

	RecordDeletedBufferEviction(testKindPod)
	if v := testutil.ToFloat64(DeletedBufferEvictionsTotal.WithLabelValues(testKindPod)); v != 1 {
		t.Fatalf("DeletedBufferEvictionsTotal = %v, want 1", v)
	}

	ObserveReconcileDuration("resourcemeter", testResultSuccess, 250*time.Millisecond)
	if c := testutil.CollectAndCount(ReconcileDurationSeconds); c != 1 {
		t.Fatalf("ReconcileDurationSeconds series = %d, want 1", c)
	}

	RecordExport(testClusterProd, testMeterMain, testSinkWebhook, testResultSuccess)
	if v := testutil.ToFloat64(
		ExportTotal.WithLabelValues(testClusterProd, testMeterMain, testSinkWebhook, testResultSuccess),
	); v != 1 {
		t.Fatalf("ExportTotal = %v, want 1", v)
	}

	ObserveExportDuration(testSinkWebhook, 150*time.Millisecond)
	if c := testutil.CollectAndCount(ExportDurationSeconds); c != 1 {
		t.Fatalf("ExportDurationSeconds series = %d, want 1", c)
	}

	RecordRollupSummary(testClusterProd, testMeterMain)
	if v := testutil.ToFloat64(RollupSummariesTotal.WithLabelValues(testClusterProd, testMeterMain)); v != 1 {
		t.Fatalf("RollupSummariesTotal = %v, want 1", v)
	}
}
