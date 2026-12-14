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

package prommetrics

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

func TestLazyUsageCollectorMonotonicAcrossWindowBoundary(t *testing.T) {
	eng := metering.NewEngine(time.Hour)
	start := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	attr := metering.NewAttribution(meteringv1alpha1.ObjectReference{
		APIVersion: "apps/v1", Kind: "Deployment", Name: "trainer", UID: "wl-1",
	}, nil, nil)
	obs := &metering.Observation{
		ID: metering.ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: "team-ai", Name: "trainer-0", UID: "01234567-89ab-cdef-0123-456789abcdef",
		},
		Start:  start,
		Active: true,
		Attr:   attr,
	}
	obs.SetRequests(corev1.ResourceList{
		corev1.ResourceCPU:                    resource.MustParse("2"),
		corev1.ResourceMemory:                 resource.MustParse("1Gi"),
		corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
	})
	eng.Observe(obs, start.Unix(), nil)

	col := NewUsageCollector()
	nowSec := start.Add(1800 * time.Second).Unix()
	col.SetProvider(func() []MeterEngineView {
		return []MeterEngineView{{Cluster: "bz1-dev1", Meter: "main", NowSec: nowSec, Engine: eng}}
	})

	helpLine := "# HELP metering_usage_cpu_millicore_seconds_total " +
		"Cumulative requested CPU millicore-seconds per cluster, meter, tenant namespace, and root workload.\n" +
		"# TYPE metering_usage_cpu_millicore_seconds_total counter\n"
	labels := `cluster="bz1-dev1",meter="main",namespace="team-ai",workload_kind="Deployment",workload_name="trainer"`
	expectedMid := "\n" + helpLine + "metering_usage_cpu_millicore_seconds_total{" + labels + "} 3.6e+06\n"
	if err := testutil.CollectAndCompare(col, strings.NewReader(expectedMid),
		"metering_usage_cpu_millicore_seconds_total"); err != nil {
		t.Fatalf("mid-window scrape mismatch: %v", err)
	}

	// Scrape 10s after boundary BEFORE Advance, then AFTER Advance: totals must stay identical and monotonic.
	nowSec = start.Add(3610 * time.Second).Unix()
	expectedCross := "\n" + helpLine + "metering_usage_cpu_millicore_seconds_total{" + labels + "} 7.22e+06\n"
	if err := testutil.CollectAndCompare(col, strings.NewReader(expectedCross),
		"metering_usage_cpu_millicore_seconds_total"); err != nil {
		t.Fatalf("pre-advance cross-boundary mismatch: %v", err)
	}
	seals := eng.Advance(nowSec, nil)
	if len(seals) != 1 {
		t.Fatalf("expected 1 sealed window, got %d", len(seals))
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(expectedCross),
		"metering_usage_cpu_millicore_seconds_total"); err != nil {
		t.Fatalf("post-advance cross-boundary mismatch: %v", err)
	}
}

func TestExtendedResourceCardinalityBoundedAndDeleteMeterMetrics(t *testing.T) {
	MetricCardinalityOverflowTotal.Reset()
	eng := metering.NewEngine(time.Hour)
	start := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	reqs := corev1.ResourceList{}
	for i := range 40 {
		reqs[corev1.ResourceName(fmt.Sprintf("vendor.io/dev-%02d", i))] = resource.MustParse("1")
	}
	obs := &metering.Observation{
		ID: metering.ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: "ns-a", Name: "p1", UID: "u1",
		},
		Start:  start,
		Active: true,
	}
	obs.SetRequests(reqs)
	eng.Observe(obs, start.Unix(), nil)

	col := NewUsageCollector()
	col.SetProvider(func() []MeterEngineView {
		return []MeterEngineView{{Cluster: "c1", Meter: "m1", NowSec: start.Add(10 * time.Second).Unix(), Engine: eng}}
	})
	cnt := testutil.CollectAndCount(col, "metering_usage_extended_seconds_total")
	if cnt != maxExtendedResourceKeys+1 {
		t.Fatalf("extended series count = %d, want %d (capped + overflow)", cnt, maxExtendedResourceKeys+1)
	}
	if ov := testutil.ToFloat64(MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended)); ov != 8 {
		t.Fatalf("extended cardinality overflow = %v, want 8", ov)
	}

	// Verify DeleteMeterMetrics clears every per-meter gauge/counter vector including shard gauges (BUG-08).
	ShardSealLagSecondsGauge.WithLabelValues("c1", "m1", "0").Set(42)
	ShardActiveSlotsGauge.WithLabelValues("c1", "m1", "0").Set(10)
	ShardTopNamespaceRatioGauge.WithLabelValues("c1", "m1", "0").Set(0.5)
	WindowManifestsTotal.WithLabelValues("c1", "m1", "s3", "success").Inc()
	DryRunEstimatedRecordsTotal.WithLabelValues("c1", "m1", "Pod").Inc()
	RollupCardinalityOverflowTotal.WithLabelValues("c1", "m1").Inc()
	RecordWindowSealed("c1", "m1", "Pod")
	SetTrackedResources("c1", "m1", "Pod", 5)

	DeleteMeterMetrics("m1")
	for _, c := range []prometheus.Collector{
		ShardSealLagSecondsGauge, ShardActiveSlotsGauge, ShardTopNamespaceRatioGauge,
		WindowManifestsTotal, DryRunEstimatedRecordsTotal, RollupCardinalityOverflowTotal,
		WindowsSealedTotal, TrackedResourcesGauge,
	} {
		if n := testutil.CollectAndCount(c); n != 0 {
			t.Fatalf("expected 0 remaining series after DeleteMeterMetrics, got %d", n)
		}
	}
}
