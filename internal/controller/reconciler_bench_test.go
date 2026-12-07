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
	"fmt"
	"runtime"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

const testMainContainer = "main"

func buildBenchmarkFixtures(
	podCount int,
	closedWindowsPerPod int,
	now time.Time,
) (*apiruntime.Scheme, []client.Object) {
	scheme := apiruntime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = meteringv1alpha1.AddToScheme(scheme)

	const meterName = testMeterName
	const nsName = "tenant-bench"
	meterStart := now.Truncate(time.Hour).Add(-time.Duration(closedWindowsPerPod) * time.Hour)
	podStart := meterStart

	meter := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{
			Name:              meterName,
			UID:               types.UID("meter-uid-1"),
			Generation:        1,
			CreationTimestamp: metav1.NewTime(meterStart),
		},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Selector: meteringv1alpha1.ResourceSelector{
				Namespaces: []string{nsName},
			},
			WindowDuration:     &metav1.Duration{Duration: time.Hour},
			CollectionInterval: &metav1.Duration{Duration: time.Minute},
			RetentionPeriod:    &metav1.Duration{Duration: 168 * time.Hour},
			Dimensions: meteringv1alpha1.DimensionExtractorSpec{
				NamespaceLabels: []string{testTeamLabel},
				ResourceLabels:  []string{testAppLabelKey},
			},
		},
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nsName,
			Labels: map[string]string{testTeamLabel: "ai-platform"},
		},
	}

	objs := make([]client.Object, 0, 2+podCount*(closedWindowsPerPod+2))
	objs = append(objs, meter, ns)

	reqs := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("2"),
		corev1.ResourceMemory: resource.MustParse("4Gi"),
	}
	podStartMeta := metav1.NewTime(podStart)
	isCtrl := true

	for i := range podCount {
		podName := fmt.Sprintf("worker-%05d", i)
		podUID := types.UID(fmt.Sprintf("uid-pod-%05d", i))
		deployName := fmt.Sprintf("deploy-%03d", i%100)
		deployUID := types.UID(fmt.Sprintf("uid-dep-%03d", i%100))

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         nsName,
				UID:               podUID,
				CreationTimestamp: podStartMeta,
				Labels:            map[string]string{testAppLabelKey: deployName},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testAppsV1,
					Kind:       testKindDeployment,
					Name:       deployName,
					UID:        deployUID,
					Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-01",
				Containers: []corev1.Container{{
					Name: testMainContainer,
					Resources: corev1.ResourceRequirements{
						Requests: reqs,
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase:     corev1.PodRunning,
				StartTime: &podStartMeta,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: podStartMeta,
				}},
			},
		}
		objs = append(objs, pod)

		// Pre-populate closed historical windows + 1 current open window (steady state).
		for w := range closedWindowsPerPod + 1 {
			bStart := meterStart.Add(time.Duration(w) * time.Hour)
			bEnd := bStart.Add(time.Hour)
			closed := w < closedWindowsPerPod
			sampleAt := bEnd
			var endPtr *metav1.Time
			if closed {
				endMeta := metav1.NewTime(bEnd)
				endPtr = &endMeta
			} else {
				sampleAt = now.Add(-time.Minute)
			}

			uName := metering.WindowRecordName(meterName, meteringv1alpha1.MeteredKindPod, podName, string(podUID), bStart)
			closedStr := testFalseStr
			if closed {
				closedStr = "true"
			}
			usage := &meteringv1alpha1.ResourceUsage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      uName,
					Namespace: nsName,
					Labels: map[string]string{
						meteringv1alpha1.LabelMeterName:    meterName,
						meteringv1alpha1.LabelResourceKind: testKindPod,
						meteringv1alpha1.LabelWorkloadKind: testKindDeployment,
						meteringv1alpha1.LabelWorkloadName: deployName,
						meteringv1alpha1.LabelWindowStart:  metering.WindowStamp(bStart),
						meteringv1alpha1.LabelWindowClosed: closedStr,
					},
				},
				Spec: meteringv1alpha1.ResourceUsageSpec{
					MeterRef: meterName,
					ResourceRef: meteringv1alpha1.ObjectReference{
						APIVersion: "v1", Kind: testKindPod, Name: podName, UID: string(podUID),
					},
					WorkloadRef: meteringv1alpha1.ObjectReference{
						APIVersion: testAppsV1, Kind: testKindDeployment, Name: deployName, UID: string(deployUID),
					},
					WindowStart:     metav1.NewTime(bStart),
					WindowEnd:       metav1.NewTime(bEnd),
					RetentionPeriod: &metav1.Duration{Duration: 168 * time.Hour},
				},
				Status: meteringv1alpha1.ResourceUsageStatus{
					ActiveRange: &meteringv1alpha1.ActiveTimeRange{
						StartTime:      metav1.NewTime(bStart),
						EndTime:        endPtr,
						LastSampleTime: metav1.NewTime(sampleAt),
					},
					ActiveSeconds: int64(sampleAt.Sub(bStart).Seconds()),
					Requests:      reqs,
					Dimensions:    map[string]string{testTeamLabel: "ai-platform", testAppLabelKey: deployName},
					WindowClosed:  closed,
				},
			}
			objs = append(objs, usage)
		}
	}

	return scheme, objs
}

func benchmarkReconcileSweep(b *testing.B, podCount, closedWindowsPerPod int) {
	now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	scheme, objs := buildBenchmarkFixtures(podCount, closedWindowsPerPod, now)

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
		Build()

	reconciler := &ResourceMeterReconciler{
		Client:    fakeClient,
		APIReader: fakeClient,
		Scheme:    scheme,
		Now:       func() time.Time { return now },
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: testMeterName}}

	// Warm up one reconcile (realistic steady-state).
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		b.Fatalf("warmup reconcile failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		now = now.Add(time.Minute)
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			b.Fatalf("reconcile failed: %v", err)
		}
	}
}

func BenchmarkReconcileSweep100Pods24h(b *testing.B) {
	benchmarkReconcileSweep(b, 100, 24)
}

func BenchmarkReconcileSweep10000Pods1h(b *testing.B) {
	benchmarkReconcileSweep(b, 10000, 1)
}

func BenchmarkReconcileSweep10000Pods24h(b *testing.B) {
	benchmarkReconcileSweep(b, 10000, 24)
}

func benchmarkSinglePodEvent(b *testing.B, podCount, closedWindowsPerPod int) {
	now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	scheme, objs := buildBenchmarkFixtures(podCount, closedWindowsPerPod, now)

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
		Build()

	reconciler := &ResourceMeterReconciler{
		Client:    fakeClient,
		APIReader: fakeClient,
		Scheme:    scheme,
		Now:       func() time.Time { return now },
	}
	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{
		Namespace: podEventNamespacePrefix + "tenant-bench",
		Name:      "worker-00000",
	}}
	// Warmup
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		b.Fatalf("warmup failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		now = now.Add(time.Second)
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			b.Fatalf("reconcile failed: %v", err)
		}
	}
}

func BenchmarkSinglePodEvent100(b *testing.B) {
	benchmarkSinglePodEvent(b, 100, 24)
}

func BenchmarkSinglePodEvent10000(b *testing.B) {
	benchmarkSinglePodEvent(b, 10000, 24)
}

func benchmarkReconcileSweepIndexed(b *testing.B, podCount, closedWindowsPerPod int, advanceClock bool) {
	now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC)
	scheme, objs := buildBenchmarkFixtures(podCount, closedWindowsPerPod, now)

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithIndex(&meteringv1alpha1.ResourceUsage{}, OpenUsageMeterIndexName, OpenUsageMeterIndexValue).
		WithStatusSubresource(&meteringv1alpha1.ResourceMeter{}, &meteringv1alpha1.ResourceUsage{}).
		Build()

	reconciler := &ResourceMeterReconciler{
		Client:        fakeClient,
		APIReader:     fakeClient,
		Scheme:        scheme,
		Now:           func() time.Time { return now },
		useFieldIndex: true,
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: testMeterName}}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		b.Fatalf("warmup reconcile failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if advanceClock {
			now = now.Add(time.Minute)
		}
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			b.Fatalf("reconcile failed: %v", err)
		}
	}
}

func BenchmarkReconcileSweepIndexed100Pods24h(b *testing.B) {
	benchmarkReconcileSweepIndexed(b, 100, 24, true)
}

func BenchmarkReconcileSweepIndexed100Pods24hNoOp(b *testing.B) {
	benchmarkReconcileSweepIndexed(b, 100, 24, false)
}

func BenchmarkReconcileSweepIndexed10000Pods24hNoOp(b *testing.B) {
	benchmarkReconcileSweepIndexed(b, 10000, 24, false)
}

func BenchmarkPodPredicateHeartbeat10000(b *testing.B) {
	pred := PodPredicate()
	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns", Labels: map[string]string{testAppLabelKey: testVLLMLabel}},
		Spec: corev1.PodSpec{
			NodeName: "gpu-01",
			Containers: []corev1.Container{{
				Name: testMainContainer,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						testGPUResource:       resource.MustParse("2"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	newPod := oldPod.DeepCopy()
	newPod.Status.PodIP = "10.0.0.42"

	ev := event.UpdateEvent{ObjectOld: oldPod, ObjectNew: newPod}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for range 10000 {
			if pred.Update(ev) {
				b.Fatal("heartbeat update should be filtered")
			}
		}
	}
}

func makeHeavyRealisticPod(i int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("worker-%05d", i),
			Namespace: "tenant-prod",
			UID:       types.UID(fmt.Sprintf("uid-%05d", i)),
			Labels:    map[string]string{testAppLabelKey: testVLLMLabel, "tier": "gpu"},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/last-applied-configuration": `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker"},"spec":{"containers":[{"name":"app","image":"vllm:v1","env":[{"name":"TOKEN","value":"long-config-blob-0123456789abcdef"}]}]}}`,
				"cni.projectcalico.org/podIP":                      "10.244.1.42/32",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kube-controller-manager", Operation: metav1.ManagedFieldsOperationApply, APIVersion: "v1"},
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1"},
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-01",
			Volumes: []corev1.Volume{
				{Name: "kube-api-access", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "model-cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
			Containers: []corev1.Container{{
				Name:    testVLLMLabel,
				Image:   "ghcr.io/vllm-project/vllm-openai:v0.6.3",
				Command: []string{"python3", "-m", "vllm.entrypoints.openai.api_server"},
				Env: []corev1.EnvVar{
					{Name: "HF_HOME", Value: "/models"},
					{Name: "CUDA_VISIBLE_DEVICES", Value: "0,1,2,3"},
					{Name: "NCCL_DEBUG", Value: "INFO"},
					{Name: "POD_SECRET_TOKEN", Value: "secret-0123456789abcdef"},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "kube-api-access", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true},
					{Name: "model-cache", MountPath: "/models"},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("32Gi"),
						testGPUResource:       resource.MustParse("4"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIP:  "10.244.1.42",
			PodIPs: []corev1.PodIP{{IP: "10.244.1.42"}},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        testVLLMLabel,
				Image:       "ghcr.io/vllm-project/vllm-openai:v0.6.3",
				ImageID:     "docker-pullable://ghcr.io/vllm-project/vllm-openai@sha256:abcdef0123456789",
				ContainerID: "containerd://0123456789abcdef",
				Ready:       true,
			}},
		},
	}
}

func BenchmarkCacheTransformMemory10000Pods(b *testing.B) {
	b.Run("raw-untransformed", func(b *testing.B) {
		for b.Loop() {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			pods := make([]*corev1.Pod, 10000)
			for i := range 10000 {
				pods[i] = makeHeavyRealisticPod(i)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(pods)
			var delta uint64
			if after.HeapAlloc > before.HeapAlloc {
				delta = after.HeapAlloc - before.HeapAlloc
			}
			b.ReportMetric(float64(delta)/1024/1024, "live_MiB")
		}
	})

	b.Run("compact-cache-transform", func(b *testing.B) {
		for b.Loop() {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			pods := make([]*corev1.Pod, 10000)
			for i := range 10000 {
				p, err := metering.CompactPodForCache(makeHeavyRealisticPod(i))
				if err != nil {
					b.Fatal(err)
				}
				pods[i] = p.(*corev1.Pod)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(pods)
			var delta uint64
			if after.HeapAlloc > before.HeapAlloc {
				delta = after.HeapAlloc - before.HeapAlloc
			}
			b.ReportMetric(float64(delta)/1024/1024, "live_MiB")
		}
	})
}

func makeHeavyRealisticNode(i int) *corev1.Node {
	images := make([]corev1.ContainerImage, 50)
	for j := range 50 {
		images[j] = corev1.ContainerImage{
			Names:     []string{fmt.Sprintf("ghcr.io/scclabs/model-image-%02d:v1.2.%d", j, i%10)},
			SizeBytes: 1024 * 1024 * 512,
		}
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("gpu-node-%04d", i),
			Labels: map[string]string{
				"node.kubernetes.io/instance-type": testInstTypeVal,
				"nvidia.com/gpu.product":           testGPUProdVal,
			},
			Annotations: map[string]string{
				"node.alpha.kubernetes.io/ttl": "0",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1"},
			},
		},
		Status: corev1.NodeStatus{
			Images: images,
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func BenchmarkCacheTransformMemory1000Nodes(b *testing.B) {
	b.Run("raw-untransformed", func(b *testing.B) {
		for b.Loop() {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			nodes := make([]*corev1.Node, 1000)
			for i := range 1000 {
				nodes[i] = makeHeavyRealisticNode(i)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(nodes)
			var delta uint64
			if after.HeapAlloc > before.HeapAlloc {
				delta = after.HeapAlloc - before.HeapAlloc
			}
			b.ReportMetric(float64(delta)/1024/1024, "live_MiB")
		}
	})

	b.Run("compact-cache-transform", func(b *testing.B) {
		for b.Loop() {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			nodes := make([]*corev1.Node, 1000)
			for i := range 1000 {
				n, err := metering.CompactNodeForCache(makeHeavyRealisticNode(i))
				if err != nil {
					b.Fatal(err)
				}
				nodes[i] = n.(*corev1.Node)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(nodes)
			var delta uint64
			if after.HeapAlloc > before.HeapAlloc {
				delta = after.HeapAlloc - before.HeapAlloc
			}
			b.ReportMetric(float64(delta)/1024/1024, "live_MiB")
		}
	})
}
