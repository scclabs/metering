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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// F4: ResourceFilter + extended builtin dimensions (topology, scheduler, DRA).
func TestResourceFilterAndExtendedBuiltins(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-job-0", Namespace: "team-ai"},
		Spec: corev1.PodSpec{
			NodeName:           "gpu-node-1",
			SchedulerName:      "volcano",
			ServiceAccountName: "trainer-sa",
			Containers: []corev1.Container{{
				Name: "main",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:           resource.MustParse("4"),
						corev1.ResourceMemory:        resource.MustParse("16Gi"),
						"nvidia.com/gpu":             resource.MustParse("2"),
						"hugepages-2Mi":              resource.MustParse("1Gi"),
						"example.com/dummy-reserved": resource.MustParse("1"),
					},
				},
			}},
		},
	}

	policy := meteringv1alpha1.PodMeteringPolicy{
		ResourceFilter: &meteringv1alpha1.ResourceFilterSpec{
			IncludePrefixes: []string{"cpu", "memory", "nvidia.com/"},
			ExcludePrefixes: []string{"hugepages-", "example.com/"},
		},
	}
	reqs := EffectivePodRequestsWithPolicy(pod, policy, nil)
	if _, ok := reqs["hugepages-2Mi"]; ok {
		t.Fatalf("hugepages-2Mi should be excluded")
	}
	if _, ok := reqs["example.com/dummy-reserved"]; ok {
		t.Fatalf("example.com/dummy-reserved should be excluded")
	}
	gpuQty := reqs["nvidia.com/gpu"]
	cpuQty := reqs[corev1.ResourceCPU]
	if gpuQty.Value() != 2 || cpuQty.MilliValue() != 4000 {
		t.Fatalf("unexpected filtered requests: %+v", reqs)
	}

	nodeLabels := map[string]string{
		"topology.kubernetes.io/zone":      "us-east-1a",
		"topology.kubernetes.io/region":    "us-east-1",
		"node.kubernetes.io/instance-type": "p4d.24xlarge",
		"kubernetes.io/arch":               "amd64",
	}
	builtin := ExtractPodBuiltinFields(pod)
	builtin = AppendNodeTopologyBuiltinFields(builtin, nodeLabels)
	builtin = AppendDRABuiltinFields(builtin, []DRAClaimAllocation{{DeviceClassName: "gpu.nvidia.com", Count: 2}})

	dims := ExtractDimensions(meteringv1alpha1.DimensionExtractorSpec{
		BuiltinFields: []string{
			DimensionSchedulerName, DimensionServiceAccountName,
			DimensionTopologyZone, DimensionTopologyRegion,
			DimensionInstanceType, DimensionArch, DimensionDRADeviceClasses,
		},
	}, DimensionSources{BuiltinFields: builtin})

	want := map[string]string{
		DimensionSchedulerName:      "volcano",
		DimensionServiceAccountName: "trainer-sa",
		DimensionTopologyZone:       "us-east-1a",
		DimensionTopologyRegion:     "us-east-1",
		DimensionInstanceType:       "p4d.24xlarge",
		DimensionArch:               "amd64",
		DimensionDRADeviceClasses:   "gpu.nvidia.com",
	}
	for k, v := range want {
		if dims[k] != v {
			t.Errorf("dim[%s] = %q, want %q", k, dims[k], v)
		}
	}
}

// F5: Rollup GroupByDimensions partitioning + overflow collapse conserving totals.
func TestRollupGroupByDimensionsAndOverflow(t *testing.T) {
	ws := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	meter := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: "m1"},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Rollup: &meteringv1alpha1.RollupSpec{
				Enabled:           true,
				GroupBy:           []meteringv1alpha1.RollupGroupBy{meteringv1alpha1.RollupGroupByWorkload},
				GroupByDimensions: []string{"instanceType"},
			},
		},
	}
	mkUsage := func(name, inst string) *meteringv1alpha1.ResourceUsage {
		return &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:    "m1",
				WorkloadRef: meteringv1alpha1.ObjectReference{Kind: "Deployment", Name: "api", UID: "wl-1"},
				WindowStart: metav1.NewTime(ws),
				WindowEnd:   metav1.NewTime(ws.Add(time.Hour)),
			},
			Status: meteringv1alpha1.ResourceUsageStatus{
				ActiveSeconds: 3600,
				Usage:         meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000},
				Dimensions:    map[string]string{"instanceType": inst},
			},
		}
	}

	cA100 := NewRollupContributionWithShard(meter, mkUsage("u1", "a100"), "")
	cH100 := NewRollupContributionWithShard(meter, mkUsage("u2", "h100"), "")
	if cA100.Summary == cH100.Summary {
		t.Fatalf("expected distinct summaries for distinct groupByDimensions values, both got %s", cA100.Summary)
	}
	if cA100.GroupByDimensions["instanceType"] != "a100" {
		t.Fatalf("unexpected GroupByDimensions: %+v", cA100.GroupByDimensions)
	}

	cA100.CollapseToOverflow("m1")
	cH100.CollapseToOverflow("m1")
	if cA100.Summary != cH100.Summary {
		t.Fatalf("overflowed contributions should share the same summary name: %s vs %s", cA100.Summary, cH100.Summary)
	}
	if cA100.GroupByDimensions["instanceType"] != OverflowDimensionValue {
		t.Fatalf("expected _overflow sentinel, got %+v", cA100.GroupByDimensions)
	}
}

// F8: Gateway API parsing, request extraction, and cache compaction.
func TestGatewayParsingAndCompaction(t *testing.T) {
	unready := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": GatewayAPIVersion, "kind": "Gateway",
		"metadata": map[string]any{"name": "gw-1", "namespace": "team-a"},
		"spec":     map[string]any{"gatewayClassName": "envoy"},
	}}
	if reqs := EffectiveGatewayRequests(unready); len(reqs) != 0 {
		t.Fatalf("unprovisioned gateway should yield nil requests, got %+v", reqs)
	}

	ready := unready.DeepCopy()
	ready.Object["status"] = map[string]any{
		"conditions": []any{map[string]any{"type": "Programmed", "status": "True"}},
	}
	info := ParseGateway(ready)
	if !info.Provisioned || info.ClassName != "envoy" {
		t.Fatalf("unexpected GatewayInfo: %+v", info)
	}
	reqs := EffectiveGatewayRequests(ready)
	gwQty := reqs[ResourceGateway]
	if gwQty.Value() != 1 {
		t.Fatalf("expected gateway count 1, got %+v", reqs)
	}
	compacted, err := CompactGatewayForCache(ready.DeepCopy())
	if err != nil {
		t.Fatalf("CompactGatewayForCache: %v", err)
	}
	if !ParseGateway(compacted.(*unstructured.Unstructured)).Provisioned {
		t.Fatalf("compacted gateway lost Provisioned state")
	}
}

// F10: ObservedPeak recording, window reset, and NamespaceSlotStats.
func TestEngineObservedPeakAndShardStats(t *testing.T) {
	eng := NewEngine(time.Hour)
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(t0.Unix())

	obs := func(uid, ns string) *Observation {
		o := &Observation{
			ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1", Namespace: ns, Name: uid, UID: uid},
			Start:  t0,
			Active: true,
		}
		o.SetRequests(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")})
		return o
	}
	eng.Observe(obs("p1", "ns-big"), t0.Unix(), nil)
	eng.Observe(obs("p2", "ns-big"), t0.Unix(), nil)
	eng.Observe(obs("p3", "ns-small"), t0.Unix(), nil)

	total, topRatio := eng.NamespaceSlotStats()
	if total != 3 || topRatio < 0.66 || topRatio > 0.67 {
		t.Fatalf("NamespaceSlotStats = (%d, %.3f), want (3, 0.667)", total, topRatio)
	}

	eng.RecordPeakByName("ns-big", "p1", 500, 1024)
	eng.RecordPeakByName("ns-big", "p1", 1200, 512)
	eng.RecordPeakByName("ns-big", "p1", 800, 2048)

	seals := eng.Advance(t0.Add(time.Hour).Unix(), nil)
	var p1Sealed *Sealed
	for i := range seals {
		if seals[i].ID.UID == "p1" {
			p1Sealed = &seals[i]
		}
	}
	if p1Sealed == nil {
		t.Fatalf("expected sealed window for p1")
	}
	if p1Sealed.PeakCPU != 1200 || p1Sealed.PeakMem != 2048 || p1Sealed.PeakSamples != 3 {
		t.Fatalf("unexpected peak on sealed window: cpu=%d mem=%d samples=%d",
			p1Sealed.PeakCPU, p1Sealed.PeakMem, p1Sealed.PeakSamples)
	}
	u := UsageRecord(LedgerContext{Meter: "m1", Now: t0.Add(time.Hour)}, p1Sealed, true)
	if u.Status.ObservedPeak == nil ||
		u.Status.ObservedPeak.CPUMillicores != 1200 ||
		u.Status.ObservedPeak.MemoryBytes != 2048 {
		t.Fatalf("unexpected ResourceUsage.Status.ObservedPeak: %+v", u.Status.ObservedPeak)
	}
	// Deterministic request-based usage must remain unaffected by actual peak samples.
	if u.Status.Usage.CPUMilliCoreSeconds != 2000*3600 {
		t.Fatalf("CPUMilliCoreSeconds = %d, want %d", u.Status.Usage.CPUMilliCoreSeconds, 2000*3600)
	}
}
