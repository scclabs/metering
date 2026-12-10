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
	"strings"
	"testing"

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

const (
	testSecMeter     = "sec-meter"
	testSecNS        = "sec-ns"
	testOversizedKey = "oversized"
	testBigPayload   = "{big}"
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
	get := getterFromReader(fakeClient)
	spoofedRef, spoofedChain := resolver.Resolve(ctx, get, testNamespace,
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
	realRef, realChain := resolver.Resolve(ctx, get, testNamespace,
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
		wRef, chain := resolver.Resolve(context.Background(), getterFromReader(fakeClient), testNamespace, self,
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

func TestSecurityPrometheusCardinalityBounded(t *testing.T) {
	TenantResourceUsageTotal.Reset()
	MetricCardinalityOverflowTotal.Reset()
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
		MetricCardinalityOverflowTotal.Reset()
	}()

	delta := meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 1000}
	for i := range 200 {
		// Distinct forged workload_kind + workload_name pairs must both fold into _overflow once capped.
		RecordUsageDelta(
			testSecMeter, testSecNS,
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
		"", testSecMeter, testSecNS, overflowWorkloadLabel, overflowWorkloadLabel, "cpu", unitMillicoreSeconds,
	))
	if overflowVal != float64(150*1000) {
		t.Fatalf("overflow counter = %v, want %v", overflowVal, float64(150*1000))
	}
	if wfOverflow := testutil.ToFloat64(
		MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeWorkload),
	); wfOverflow != 150 {
		t.Fatalf("MetricCardinalityOverflowTotal[workload] = %v, want 150", wfOverflow)
	}

	// Extended resource names beyond maxExtendedResourceKeys must fold into extended_overflow
	// and increment MetricCardinalityOverflowTotal[extended_resource].
	extMap := make(map[string]int64, 40)
	for i := range 40 {
		extMap[fmt.Sprintf("example.io/gpu-%02d", i)] = 10
	}
	RecordUsageDelta(testSecMeter, testSecNS, "ForgedKind-0", "ephemeral-pod-0",
		meteringv1alpha1.UsageQuantities{ExtendedSeconds: extMap})
	if extOverflow := testutil.ToFloat64(
		MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended),
	); extOverflow != float64(40-maxExtendedResourceKeys) {
		t.Fatalf("MetricCardinalityOverflowTotal[extended_resource] = %v, want %d",
			extOverflow, 40-maxExtendedResourceKeys)
	}
}

// withAnnotationWhitelist installs the cached-annotation whitelist for one test.
func withAnnotationWhitelist(t *testing.T, keys ...string) {
	t.Helper()
	prev := annotationWhitelist.Load()
	SetAnnotationWhitelist(keys)
	t.Cleanup(func() { annotationWhitelist.Store(prev) })
}

func TestSecurityCacheTransformsStripSensitiveAndHeavyFields(t *testing.T) {
	// Only annotations referenced by a meter (plus none of the heavy/sensitive ones) are cached;
	// whitelisted values above the size bound are still dropped.
	withAnnotationWhitelist(t, "note", "node-pool", "extra", testOversizedKey)
	oversized := strings.Repeat("x", maxAnnotationBytes+10)
	assertPodCacheTransform(t, oversized)
	assertNodeCacheTransform(t, oversized)
	assertNamespaceCacheTransform(t, oversized)
}

func assertPodCacheTransform(t *testing.T, oversized string) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "app-0",
			Namespace:       "tenant-a",
			UID:             "pod-uid",
			ResourceVersion: "101",
			Annotations: map[string]string{
				lastAppliedAnnotation:               testBigPayload,
				"cni.projectcalico.org/podIP":       "10.0.0.5",
				"k8s.v1.cni.cncf.io/network-status": "huge",
				testOversizedKey:                    oversized,
				"note":                              "note-val",
			},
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
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIPs: []corev1.PodIP{{IP: "10.0.0.5"}},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()},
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
	if len(tp.ManagedFields) != 0 || len(tp.Finalizers) != 0 {
		t.Fatalf("expected pod metadata stripped, got managedFields=%v fin=%v",
			tp.ManagedFields, tp.Finalizers)
	}
	if len(tp.Annotations) != 1 || tp.Annotations["note"] != "note-val" {
		t.Fatalf("expected only compact non-sensitive annotation retained, got %v", tp.Annotations)
	}
	if len(tp.Spec.Volumes) != 0 || len(tp.Spec.Containers[0].Env) != 0 || tp.Spec.Containers[0].Image != "" {
		t.Fatalf("expected sensitive/heavy pod spec fields stripped")
	}
	if len(tp.Status.PodIPs) != 0 || len(tp.Status.Conditions) != 2 ||
		tp.Status.Conditions[0].Type != corev1.PodReady ||
		tp.Status.Conditions[1].Type != corev1.PodScheduled {
		t.Fatalf("expected PodReady + PodScheduled retained and Initialized stripped, got %+v", tp.Status.Conditions)
	}
	if got := EffectivePodRequests(tp)[corev1.ResourceCPU]; got.MilliValue() != 4000 {
		t.Fatalf("EffectivePodRequests after cache transform = %dm, want 4000m", got.MilliValue())
	}
}

func assertNodeCacheTransform(t *testing.T, oversized string) {
	t.Helper()
	nowMeta := metav1.Now()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "node-1",
			ResourceVersion:   "202",
			CreationTimestamp: nowMeta,
			Labels:            map[string]string{"node.kubernetes.io/instance-type": "g5.xlarge"},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/ttl": "0",
				testOversizedKey:            oversized,
				"node-pool":                 "gpu-pool",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Spec: corev1.NodeSpec{PodCIDR: "10.244.0.0/24"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16")},
			Addresses:   []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}},
			Images:      []corev1.ContainerImage{{Names: []string{"huge-image:latest"}, SizeBytes: 1024}},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse},
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	tNodeObj, err := CompactNodeForCache(node)
	if err != nil {
		t.Fatalf("CompactNodeForCache error: %v", err)
	}
	tNode := tNodeObj.(*corev1.Node)
	if tNode.ResourceVersion != "202" || tNode.CreationTimestamp.IsZero() {
		t.Fatalf("expected Node ResourceVersion and CreationTimestamp preserved, got %+v", tNode.ObjectMeta)
	}
	nodeCPU := tNode.Status.Allocatable[corev1.ResourceCPU]
	if len(tNode.Status.Images) != 0 || len(tNode.Status.Addresses) != 0 ||
		tNode.Spec.PodCIDR != "" || len(tNode.ManagedFields) != 0 ||
		tNode.Labels["node.kubernetes.io/instance-type"] != "g5.xlarge" ||
		nodeCPU.Value() != 16 ||
		len(tNode.Status.Conditions) != 1 || tNode.Status.Conditions[0].Type != corev1.NodeReady ||
		len(tNode.Annotations) != 1 || tNode.Annotations["node-pool"] != "gpu-pool" {
		t.Fatalf("CompactNodeForCache did not strip/preserve expected fields: %+v", tNode)
	}
}

func assertNamespaceCacheTransform(t *testing.T, oversized string) {
	t.Helper()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "tenant-a",
			ResourceVersion: "303",
			Labels:          map[string]string{"team": "ai"},
			Annotations: map[string]string{
				lastAppliedAnnotation: testBigPayload,
				testOversizedKey:      oversized,
				"extra":               "retain",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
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
	if len(tNS.ManagedFields) != 0 || len(tNS.Spec.Finalizers) != 0 ||
		len(tNS.Status.Conditions) != 0 ||
		len(tNS.Annotations) != 1 || tNS.Annotations["extra"] != "retain" {
		t.Fatalf("CompactNamespaceForCache did not strip/retain expected fields: %+v", tNS)
	}
}

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
