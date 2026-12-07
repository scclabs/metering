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
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func BenchmarkEffectivePodRequestsStandard(b *testing.B) {
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: testContainerApp,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:              resource.MustParse("2"),
							corev1.ResourceMemory:           resource.MustParse("4Gi"),
							corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
							testGPUResource:                 resource.MustParse("1"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{Name: testContainerApp}},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		reqs := EffectivePodRequests(pod)
		if len(reqs) == 0 {
			b.Fatal("empty requests")
		}
	}
}

func BenchmarkSliceWindows168h(b *testing.B) {
	now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	start := now.Add(-168 * time.Hour)
	floor := start.Truncate(time.Hour)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		wins := SliceWindows(start, nil, floor, now, time.Hour)
		if len(wins) == 0 {
			b.Fatal("empty slices")
		}
	}
}

func BenchmarkWindowRecordName(b *testing.B) {
	bucket := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		name := WindowRecordName(
			"cluster-default",
			meteringv1alpha1.MeteredKindPod,
			"infer-api-6d8f9c7b5-worker-0",
			"a1b2c3d4-1111-2222-3333-444455556666",
			bucket,
		)
		if len(name) == 0 {
			b.Fatal("empty name")
		}
	}
}

func BenchmarkIntegrateWindow(b *testing.B) {
	bStart := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	bEnd := bStart.Add(time.Hour)
	reqs := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("4"),
		corev1.ResourceMemory: resource.MustParse("16Gi"),
		"nvidia.com/gpu":      resource.MustParse("2"),
	}
	baseStatus := meteringv1alpha1.ResourceUsageStatus{
		ActiveRange: &meteringv1alpha1.ActiveTimeRange{
			StartTime:      metav1.NewTime(bStart),
			LastSampleTime: metav1.NewTime(bStart),
		},
		Requests: reqs,
	}
	win := WindowSlice{
		BucketStart: bStart,
		BucketEnd:   bEnd,
		ActiveStart: bStart,
		ActiveEnd:   bStart.Add(30 * time.Minute),
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		st := *baseStatus.DeepCopy()
		_ = IntegrateWindow(&st, meteringv1alpha1.MeteredKindPod, win, reqs)
	}
}

func benchmarkWorkloadResolverScale(b *testing.B, count int) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)

	isCtrl := true
	const rsFanout = 10
	numRS := max(count/rsFanout, 1)
	objs := make([]runtime.Object, 0, numRS*2)
	owners := make([][]metav1.OwnerReference, count)
	for i := range numRS {
		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("dep-%d", i),
				Namespace: "tenant-bench",
				UID:       types.UID(fmt.Sprintf("uid-dep-%d", i)),
			},
		}
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("dep-%d-rs", i),
				Namespace: "tenant-bench",
				UID:       types.UID(fmt.Sprintf("uid-rs-%d", i)),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testAppsV1,
					Kind:       testKindDeployment,
					Name:       dep.Name,
					UID:        dep.UID,
					Controller: &isCtrl,
				}},
			},
		}
		objs = append(objs, dep, rs)
	}
	for i := range count {
		rsIdx := i % numRS
		owners[i] = []metav1.OwnerReference{{
			APIVersion: testAppsV1,
			Kind:       testKindReplicaSet,
			Name:       fmt.Sprintf("dep-%d-rs", rsIdx),
			UID:        types.UID(fmt.Sprintf("uid-rs-%d", rsIdx)),
			Controller: &isCtrl,
		}}
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).Build()
	ctx := context.Background()
	selfRef := meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "pod-0"}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		resolver := NewWorkloadResolver()
		for i := range count {
			wRef, _ := resolver.Resolve(ctx, fakeClient, "tenant-bench", selfRef, owners[i])
			if wRef.Kind != testKindDeployment {
				b.Fatalf("got kind %q", wRef.Kind)
			}
		}
	}
}

func BenchmarkWorkloadResolver100(b *testing.B) {
	benchmarkWorkloadResolverScale(b, 100)
}

func BenchmarkWorkloadResolver10000(b *testing.B) {
	benchmarkWorkloadResolverScale(b, 10000)
}
