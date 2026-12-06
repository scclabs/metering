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
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	// defaultMaxMetricWorkloads bounds distinct (meter, namespace, workload_kind, workload_name)
	// tuples exported to Prometheus to prevent unbounded label cardinality OOM DoS.
	defaultMaxMetricWorkloads = 10000
	maxExtendedResourceKeys   = 32
	overflowWorkloadLabel     = "_overflow"
)

var (
	// TenantResourceUsageTotal exports tenant-level metered resource-time deltas
	// aggregated by (meter, namespace, workload_kind, workload_name, resource, unit).
	TenantResourceUsageTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "metering",
			Subsystem: "tenant",
			Name:      "resource_usage_total",
			Help:      "Cumulative requested resource-time metered per tenant namespace and root workload.",
		},
		[]string{"meter", "namespace", "workload_kind", "workload_name", "resource", "unit"},
	)

	metricGuardMu     sync.Mutex
	trackedWorkloads  = make(map[string]struct{})
	trackedExtNames   = make(map[string]struct{})
	maxMetricWorkload = defaultMaxMetricWorkloads
)

func init() {
	ctrlmetrics.Registry.MustRegister(TenantResourceUsageTotal)
}

// boundMetricLabels enforces cardinality bounds on Prometheus labels to protect controller memory.
func boundMetricLabels(meterName, namespace, workloadKind, workloadName string) (string, string, string, string) {
	m := SanitizeLabelValue(meterName)
	ns := SanitizeLabelValue(namespace)
	wk := SanitizeLabelValue(workloadKind)
	wn := SanitizeLabelValue(workloadName)

	key := m + "|" + ns + "|" + wk + "|" + wn
	metricGuardMu.Lock()
	defer metricGuardMu.Unlock()
	if _, ok := trackedWorkloads[key]; ok {
		return m, ns, wk, wn
	}
	if len(trackedWorkloads) < maxMetricWorkload {
		trackedWorkloads[key] = struct{}{}
		return m, ns, wk, wn
	}
	return m, ns, overflowWorkloadLabel, overflowWorkloadLabel
}

func boundExtendedResourceLabel(extName string) string {
	metricGuardMu.Lock()
	defer metricGuardMu.Unlock()
	if _, ok := trackedExtNames[extName]; ok {
		return extName
	}
	if len(trackedExtNames) < maxExtendedResourceKeys {
		trackedExtNames[extName] = struct{}{}
		return extName
	}
	return "extended_overflow"
}

// RecordUsageDelta increments Prometheus counters for a newly integrated UsageQuantities delta.
func RecordUsageDelta(
	meterName, namespace, workloadKind, workloadName string,
	delta meteringv1alpha1.UsageQuantities,
) {
	m, ns, wk, wn := boundMetricLabels(meterName, namespace, workloadKind, workloadName)
	if delta.CPUMilliCoreSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			m, ns, wk, wn, "cpu", "millicore_seconds",
		).Add(float64(delta.CPUMilliCoreSeconds))
	}
	if delta.MemoryByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			m, ns, wk, wn, "memory", "byte_seconds",
		).Add(float64(delta.MemoryByteSeconds))
	}
	if delta.EphemeralStorageByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			m, ns, wk, wn, "ephemeral-storage", "byte_seconds",
		).Add(float64(delta.EphemeralStorageByteSeconds))
	}
	if delta.StorageByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			m, ns, wk, wn, "storage", "byte_seconds",
		).Add(float64(delta.StorageByteSeconds))
	}
	for extName, sec := range delta.ExtendedSeconds {
		if sec > 0 {
			TenantResourceUsageTotal.WithLabelValues(
				m, ns, wk, wn, boundExtendedResourceLabel(extName), "unit_seconds",
			).Add(float64(sec))
		}
	}
}
