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

	"github.com/prometheus/client_golang/prometheus/testutil"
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

func TestSecurityOwnerRefUIDSpoofingAndCachePoisoning(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)

	isCtrl := true
	realDeploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testVictimDeploy,
			Namespace: testNamespace,
			UID:       types.UID("real-deploy-uid"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "infer.scclabs.dev/v1alpha1",
				Kind:       testKindInferenceService,
				Name:       "protected-model",
				UID:        types.UID("isvc-uid"),
				Controller: &isCtrl,
			}},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(realDeploy).Build()
	resolver := NewWorkloadResolver()
	ctx := context.Background()

	// Attacker Pod claims ownership by victim-deploy with a spoofed UID.
	spoofedRef, spoofedChain := resolver.Resolve(ctx, fakeClient, testNamespace,
		meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "evil-pod"},
		[]metav1.OwnerReference{{
			APIVersion: testAppsV1,
			Kind:       testKindDeployment,
			Name:       testVictimDeploy,
			UID:        types.UID("spoofed-uid"),
			Controller: &isCtrl,
		}},
	)
	if spoofedRef.Kind == testKindInferenceService || len(spoofedChain) > 1 {
		t.Fatalf(
			"UID-spoofed ownerReference must not climb into InferenceService: ref=%+v chain=%+v",
			spoofedRef, spoofedChain,
		)
	}

	// Verify real Deployment with genuine UID still resolves cleanly (cache not poisoned).
	realRef, realChain := resolver.Resolve(ctx, fakeClient, testNamespace,
		meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "good-pod"},
		[]metav1.OwnerReference{{
			APIVersion: testAppsV1,
			Kind:       testKindDeployment,
			Name:       testVictimDeploy,
			UID:        types.UID("real-deploy-uid"),
			Controller: &isCtrl,
		}},
	)
	if realRef.Kind != testKindInferenceService || len(realChain) != 2 {
		t.Fatalf("real Deployment resolution corrupted: ref=%+v chain=%+v", realRef, realChain)
	}
}

func TestSecurityOwnerRefPathTraversalRejected(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	resolver := NewWorkloadResolver()

	isCtrl := true
	self := meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: testKindPod, Name: "pod-1", UID: "p1"}
	for _, badName := range []string{"../kube-system/coredns", ".", "..", `foo\bar`} {
		wRef, chain := resolver.Resolve(context.Background(), fakeClient, testNamespace, self,
			[]metav1.OwnerReference{{
				APIVersion: testAppsV1,
				Kind:       testKindDeployment,
				Name:       badName,
				UID:        types.UID("bad-uid"),
				Controller: &isCtrl,
			}},
		)
		if wRef != self || chain != nil {
			t.Fatalf("expected invalid owner name %q to fall back to selfRef, got ref=%+v chain=%+v", badName, wRef, chain)
		}
	}
}

func TestSecurityWindowDurationAndSliceDoSProtection(t *testing.T) {
	spec := meteringv1alpha1.ResourceMeterSpec{
		WindowDuration:     &metav1.Duration{Duration: time.Second},
		CollectionInterval: &metav1.Duration{Duration: 10 * time.Millisecond},
	}
	if got := spec.EffectiveWindowDuration(); got != meteringv1alpha1.MinWindowDuration {
		t.Fatalf("EffectiveWindowDuration = %v, want clamped >= %v", got, meteringv1alpha1.MinWindowDuration)
	}
	if got := spec.EffectiveCollectionInterval(); got != meteringv1alpha1.MinCollectionInterval {
		t.Fatalf("EffectiveCollectionInterval = %v, want clamped >= %v", got, meteringv1alpha1.MinCollectionInterval)
	}

	// 10-year backfill with 1s step and no floor must clamp step to 1m and cap slice count.
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ancient := now.Add(-10 * 365 * 24 * time.Hour)
	slices := SliceWindows(ancient, nil, time.Time{}, now, time.Second)
	if len(slices) > maxWindowSlices || len(slices) == 0 {
		t.Fatalf("SliceWindows len = %d, want 1..%d", len(slices), maxWindowSlices)
	}
	if slices[0].BucketEnd.Sub(slices[0].BucketStart) != time.Minute {
		t.Fatalf("expected sub-minute step clamped to 1m, got %v", slices[0].BucketEnd.Sub(slices[0].BucketStart))
	}
}

func TestSecurityPrometheusCardinalityBounded(t *testing.T) {
	TenantResourceUsageTotal.Reset()
	metricGuardMu.Lock()
	clear(trackedWorkloads)
	clear(trackedExtNames)
	origMax := maxMetricWorkload
	maxMetricWorkload = 50
	metricGuardMu.Unlock()
	defer func() {
		metricGuardMu.Lock()
		clear(trackedWorkloads)
		clear(trackedExtNames)
		maxMetricWorkload = origMax
		metricGuardMu.Unlock()
		TenantResourceUsageTotal.Reset()
	}()

	delta := meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 1000}
	for i := range 200 {
		// Distinct forged workload_kind + workload_name pairs must both fold into _overflow once capped.
		RecordUsageDelta(
			"sec-meter", "sec-ns",
			fmt.Sprintf("ForgedKind-%d", i),
			fmt.Sprintf("ephemeral-pod-%d", i),
			delta,
		)
	}

	metricGuardMu.Lock()
	trackedCount := len(trackedWorkloads)
	metricGuardMu.Unlock()
	if trackedCount > 50 {
		t.Fatalf("trackedWorkloads = %d, exceeded cap 50", trackedCount)
	}
	if totalSeries := testutil.CollectAndCount(TenantResourceUsageTotal); totalSeries > 51 {
		t.Fatalf("Prometheus series count = %d, expected <= 51 (50 tracked + 1 _overflow)", totalSeries)
	}
	overflowVal := testutil.ToFloat64(TenantResourceUsageTotal.WithLabelValues(
		"sec-meter", "sec-ns", overflowWorkloadLabel, overflowWorkloadLabel, "cpu", "millicore_seconds",
	))
	if overflowVal != float64(150*1000) {
		t.Fatalf("overflow counter = %v, want %v", overflowVal, float64(150*1000))
	}
}

func TestSecurityDimensionKeyCountBounded(t *testing.T) {
	keys := make([]string, 150)
	labels := make(map[string]string, 150)
	for i := range 150 {
		k := fmt.Sprintf("dim-key-%03d", i)
		keys[i] = k
		labels[k] = "val"
	}
	dims := ExtractPodDimensions(meteringv1alpha1.DimensionExtractorSpec{ResourceLabels: keys}, nil, labels, nil)
	if len(dims) > maxDimensionKeys {
		t.Fatalf("ExtractPodDimensions len = %d, want <= %d", len(dims), maxDimensionKeys)
	}
}

func TestSecurityCacheTransformsStripSensitiveAndHeavyFields(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "app-0",
			Namespace:       "tenant-a",
			UID:             "pod-uid",
			ResourceVersion: "101",
			Annotations:     map[string]string{"kubectl.kubernetes.io/last-applied-configuration": "{big}", "other": "val"},
			ManagedFields: []metav1.ManagedFieldsEntry{{
				Manager: "kube-controller-manager",
			}},
			Finalizers: []string{"example.com/finalizer"},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Volumes:  []corev1.Volume{{Name: "secret-vol"}},
			Containers: []corev1.Container{{
				Name:  testContainerApp,
				Image: "nginx",
				Env:   []corev1.EnvVar{{Name: "API_SECRET", Value: "supersecret"}},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIPs: []corev1.PodIP{{IP: "10.0.0.5"}},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        testContainerApp,
				ContainerID: "containerd://abc",
				AllocatedResources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("4"),
				},
			}},
		},
	}

	transformed, err := CompactPodForCache(pod)
	if err != nil {
		t.Fatalf("CompactPodForCache error: %v", err)
	}
	tp := transformed.(*corev1.Pod)
	if tp.ResourceVersion != "101" {
		t.Fatalf("expected Pod ResourceVersion preserved, got %q", tp.ResourceVersion)
	}
	if len(tp.ManagedFields) != 0 || tp.Annotations != nil || len(tp.Finalizers) != 0 {
		t.Fatalf("expected pod metadata stripped, got managedFields=%v ann=%v fin=%v",
			tp.ManagedFields, tp.Annotations, tp.Finalizers)
	}
	if len(tp.Spec.Volumes) != 0 || len(tp.Spec.Containers[0].Env) != 0 || tp.Spec.Containers[0].Image != "" {
		t.Fatalf("expected sensitive/heavy pod spec fields stripped")
	}
	if len(tp.Status.PodIPs) != 0 || len(tp.Status.Conditions) != 1 ||
		tp.Status.Conditions[0].Type != corev1.PodScheduled {
		t.Fatalf("expected only PodScheduled condition retained, got %+v", tp.Status.Conditions)
	}
	if got := EffectivePodRequests(tp)[corev1.ResourceCPU]; got.MilliValue() != 4000 {
		t.Fatalf("EffectivePodRequests after cache transform = %dm, want 4000m", got.MilliValue())
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "node-1",
			ResourceVersion: "202",
			Labels:          map[string]string{"node.kubernetes.io/instance-type": "g5.xlarge"},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Status: corev1.NodeStatus{
			Images: []corev1.ContainerImage{{Names: []string{"huge-image:latest"}, SizeBytes: 1024}},
		},
	}
	tNodeObj, err := CompactNodeForCache(node)
	if err != nil {
		t.Fatalf("CompactNodeForCache error: %v", err)
	}
	tNode := tNodeObj.(*corev1.Node)
	if tNode.ResourceVersion != "202" {
		t.Fatalf("expected Node ResourceVersion preserved, got %q", tNode.ResourceVersion)
	}
	if len(tNode.Status.Images) != 0 || len(tNode.ManagedFields) != 0 ||
		tNode.Labels["node.kubernetes.io/instance-type"] != "g5.xlarge" {
		t.Fatalf("CompactNodeForCache did not strip/preserve expected fields: %+v", tNode)
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "tenant-a",
			ResourceVersion: "303",
			Labels:          map[string]string{"team": "ai"},
			Annotations:     map[string]string{"extra": "drop"},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		},
		Spec: corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
		Status: corev1.NamespaceStatus{
			Phase:      corev1.NamespaceActive,
			Conditions: []corev1.NamespaceCondition{{Type: corev1.NamespaceDeletionContentFailure}},
		},
	}
	tNSObj, err := CompactNamespaceForCache(ns)
	if err != nil {
		t.Fatalf("CompactNamespaceForCache error: %v", err)
	}
	tNS := tNSObj.(*corev1.Namespace)
	if tNS.ResourceVersion != "303" || tNS.Labels["team"] != "ai" || tNS.Status.Phase != corev1.NamespaceActive {
		t.Fatalf("CompactNamespaceForCache did not preserve required fields: %+v", tNS)
	}
	if len(tNS.ManagedFields) != 0 || tNS.Annotations != nil || len(tNS.Spec.Finalizers) != 0 ||
		len(tNS.Status.Conditions) != 0 {
		t.Fatalf("CompactNamespaceForCache did not strip unused fields: %+v", tNS)
	}
}
