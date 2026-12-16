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
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	testGPUResource          = corev1.ResourceName("nvidia.com/gpu")
	testNamespace            = "team-a"
	testKindPod              = "Pod"
	testKindDeployment       = "Deployment"
	testKindInferenceService = "InferenceService"
	testAppsV1               = "apps/v1"
	testContainerApp         = "app"
	testContainerTrainer     = "trainer"
	testKindReplicaSet       = "ReplicaSet"
	testVictimDeploy         = "victim-deploy"
)

func TestWindowRecordNameUIDDisambiguationAndTruncation(t *testing.T) {
	bucket := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nameA := WindowRecordName("cluster", meteringv1alpha1.MeteredKindPod, "worker-0", "aaa111-uid", bucket)
	nameB := WindowRecordName("cluster", meteringv1alpha1.MeteredKindPod, "worker-0", "bbb222-uid", bucket)

	if nameA == nameB {
		t.Fatalf("recreated Pod with different UID collided: %q", nameA)
	}
	if !strings.HasSuffix(nameA, "-202612061000") {
		t.Errorf("expected aligned stamp suffix -202612061000, got %q", nameA)
	}

	longA := WindowRecordName(
		"enterprise-global-meter", meteringv1alpha1.MeteredKindPVC,
		"extremely-long-persistent-volume-claim-alpha", "uid-alpha-001", bucket,
	)
	longB := WindowRecordName(
		"enterprise-global-meter", meteringv1alpha1.MeteredKindPVC,
		"extremely-long-persistent-volume-claim-beta", "uid-beta-002", bucket,
	)
	if len(longA) > maxK8sNameLength || len(longB) > maxK8sNameLength || longA == longB {
		t.Fatalf("invalid truncated names: %q (%d) vs %q (%d)", longA, len(longA), longB, len(longB))
	}
}

func TestEffectivePodRequestsKEP753AndInPlaceResize(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{
					Name:          "sidecar",
					RestartPolicy: &always,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("500m"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
				{
					Name: "model-downloader",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:              resource.MustParse("6"),
							corev1.ResourceEphemeralStorage: resource.MustParse("20Gi"),
						},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name: testContainerTrainer,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("16Gi"),
							testGPUResource:       resource.MustParse("4"),
							"amd.com/gpu":         resource.MustParse("2"),
							"rdma/hca":            resource.MustParse("1"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: testContainerTrainer,
					// Simulate KEP-753 in-place resize allocating 8 cores instead of spec's 2 cores.
					AllocatedResources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						testGPUResource:       resource.MustParse("4"),
						"amd.com/gpu":         resource.MustParse("2"),
						"rdma/hca":            resource.MustParse("1"),
					},
				},
			},
		},
	}

	got := EffectivePodRequestsWithPolicy(pod, meteringv1alpha1.PodMeteringPolicy{}, nil)
	// regular(8000m) + sidecar(500m) = 8500m > initPeak(500m + 6000m = 6500m)
	if cpu := got[corev1.ResourceCPU]; cpu.MilliValue() != 8500 {
		t.Errorf("CPU = %dm, want 8500m", cpu.MilliValue())
	}
	if eph := got[corev1.ResourceEphemeralStorage]; eph.Value() != 20*1024*1024*1024 {
		t.Errorf("ephemeral-storage = %d, want 20Gi", eph.Value())
	}
	// Heterogeneous accelerators stay distinct rather than summed blindly.
	if nv := got[testGPUResource]; nv.Value() != 4 {
		t.Errorf("nvidia.com/gpu = %d, want 4", nv.Value())
	}
	if amd := got["amd.com/gpu"]; amd.Value() != 2 {
		t.Errorf("amd.com/gpu = %d, want 2", amd.Value())
	}
	if rdma := got["rdma/hca"]; rdma.Value() != 1 {
		t.Errorf("rdma/hca = %d, want 1", rdma.Value())
	}
}

func TestPodAndPVCLifecycleFiltering(t *testing.T) {
	unscheduledPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Now()},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	if _, _, active := PodLifecycleWithPolicy(unscheduledPod, nil, meteringv1alpha1.PodStartPolicyScheduled); active {
		t.Fatal("expected unscheduled Pending Pod to be inactive")
	}

	unboundPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Now()},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	if _, _, active := PVCLifecycleWithBoundTime(unboundPVC, nil, nil); active {
		t.Fatal("expected unbound Pending PVC to be inactive")
	}
}

func TestWorkloadResolverMultiHopAndCustomCRD(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)

	isCtrl := true
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-serving-deploy",
			Namespace: testNamespace,
			UID:       types.UID("uid-deploy"),
			// Owned by a custom InferenceService CRD not registered in scheme!
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "infer.scclabs.dev/v1alpha1",
				Kind:       testKindInferenceService,
				Name:       "qwen-72b",
				UID:        types.UID("uid-isvc"),
				Controller: &isCtrl,
			}},
		},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-serving-deploy-7f8d9",
			Namespace: testNamespace,
			UID:       types.UID("uid-rs"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: testAppsV1,
				Kind:       testKindDeployment,
				Name:       deploy.Name,
				UID:        deploy.UID,
				Controller: &isCtrl,
			}},
		},
	}
	cron := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nightly-etl",
			Namespace: testNamespace,
			UID:       types.UID("uid-cron"),
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nightly-etl-29011200",
			Namespace: testNamespace,
			UID:       types.UID("uid-job"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "CronJob",
				Name:       cron.Name,
				UID:        cron.UID,
				Controller: &isCtrl,
			}},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy, rs, cron, job).Build()
	get := getterFromReader(fakeClient)
	resolver := NewWorkloadResolver()
	ctx := context.Background()

	// 1. 3-hop chain: Pod -> ReplicaSet -> Deployment -> InferenceService (unregistered custom CRD)
	res1 := resolver.ResolveWithMetadata(ctx, get, testNamespace,
		meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "pod-1"},
		[]metav1.OwnerReference{{
			APIVersion: testAppsV1, Kind: testKindReplicaSet, Name: rs.Name, UID: rs.UID, Controller: &isCtrl,
		}},
	)
	if res1.WorkloadRef.Kind != testKindInferenceService ||
		res1.WorkloadRef.Name != "qwen-72b" || len(res1.OwnerChain) != 3 {
		t.Fatalf("3-hop custom CRD resolution got workload=%+v, chain=%+v", res1.WorkloadRef, res1.OwnerChain)
	}

	// 2. 2-hop native chain: Pod -> Job -> CronJob
	res2 := resolver.ResolveWithMetadata(ctx, get, testNamespace,
		meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "etl-pod"},
		[]metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: &isCtrl,
		}},
	)
	if res2.WorkloadRef.Kind != "CronJob" || res2.WorkloadRef.Name != "nightly-etl" {
		t.Fatalf("CronJob resolution got %+v", res2.WorkloadRef)
	}

	// 3. Direct 1-hop open-source CRD: Pod -> PyTorchJob (0 API objects needed)
	res3 := resolver.ResolveWithMetadata(ctx, get, testNamespace,
		meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "sft-worker-0"},
		[]metav1.OwnerReference{{
			APIVersion: "kubeflow.org/v1", Kind: "PyTorchJob", Name: "llama3-sft", UID: "uid-pt", Controller: &isCtrl,
		}},
	)
	if res3.WorkloadRef.Kind != "PyTorchJob" || res3.WorkloadRef.Name != "llama3-sft" {
		t.Fatalf("PyTorchJob resolution got %+v", res3.WorkloadRef)
	}
}

func getterFromReader(r client.Reader) ObjectGetter {
	if r == nil {
		return nil
	}
	return func(ctx context.Context, key types.NamespacedName, obj runtime.Object) error {
		return r.Get(ctx, key, obj.(client.Object))
	}
}
