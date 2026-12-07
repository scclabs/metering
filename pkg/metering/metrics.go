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
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	// defaultMaxMetricWorkloads bounds distinct (cluster, meter, namespace, workload_kind, workload_name)
	// tuples exported to Prometheus to prevent unbounded label cardinality OOM DoS.
	defaultMaxMetricWorkloads = 10000
	maxExtendedResourceKeys   = 32
	overflowWorkloadLabel     = "_overflow"
	overflowExtendedLabel     = "extended_overflow"
	overflowTypeWorkload      = "workload"
	overflowTypeExtended      = "extended_resource"
	metricNamespace           = "metering"
	labelCluster              = "cluster"
	labelMeter                = "meter"
	labelResourceKind         = "resource_kind"
	unitByteSeconds           = "byte_seconds"
	unitMillicoreSeconds      = "millicore_seconds"
	unitUnitSeconds           = "unit_seconds"
)

var (
	// TenantResourceUsageTotal exports tenant-level metered resource-time deltas
	// aggregated by (cluster, meter, namespace, workload_kind, workload_name, resource, unit).
	TenantResourceUsageTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Subsystem: "tenant",
			Name:      "resource_usage_total",
			Help:      "Cumulative requested resource-time metered per cluster, tenant namespace, and root workload.",
		},
		[]string{labelCluster, labelMeter, "namespace", "workload_kind", "workload_name", "resource", "unit"},
	)

	// OpenWindowsGauge tracks the current number of open ResourceUsage windows per cluster and meter.
	OpenWindowsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "open_windows",
			Help:      "Current number of open (unsealed) ResourceUsage windows.",
		},
		[]string{labelCluster, labelMeter},
	)

	// WindowsSealedTotal counts sealed ResourceUsage windows per cluster, meter, and resource kind.
	WindowsSealedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "windows_sealed_total",
			Help:      "Total number of ResourceUsage windows sealed.",
		},
		[]string{labelCluster, labelMeter, labelResourceKind},
	)

	// RecordsExpiredTotal counts ResourceUsage/ResourceUsageSummary records deleted by TTL cleanup.
	RecordsExpiredTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "records_expired_total",
			Help:      "Total number of closed metering records deleted after TTL expiration.",
		},
		[]string{labelCluster, labelResourceKind},
	)

	// TrackedResourcesGauge tracks the live metered resources observed per cluster, meter, and kind.
	TrackedResourcesGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "tracked_resources",
			Help:      "Number of live metered resources tracked in the latest reconcile.",
		},
		[]string{labelCluster, labelMeter, labelResourceKind},
	)

	// DeletedBufferEvictionsTotal counts evictions from the bounded deleted-resource snapshot buffer.
	DeletedBufferEvictionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "deleted_buffer_evictions_total",
			Help:      "Total deleted-resource snapshots evicted from memory buffers before processing.",
		},
		[]string{labelResourceKind},
	)

	// MetricCardinalityOverflowTotal counts Prometheus metric cardinality cap overflows by type.
	MetricCardinalityOverflowTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "metric_cardinality_overflow_total",
			Help:      "Total Prometheus label cardinality cap overflows by label dimension type.",
		},
		[]string{"type"},
	)

	// ReconcileDurationSeconds observes controller reconcile latency by controller and outcome.
	ReconcileDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricNamespace,
			Name:      "reconcile_duration_seconds",
			Help:      "Duration of metering controller reconciliations in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"controller", "result"},
	)

	// ExportTotal counts sealed record export attempts per cluster, meter, sink, and outcome.
	ExportTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "export_total",
			Help:      "Total metering export operations by cluster, meter, sink, and result.",
		},
		[]string{labelCluster, labelMeter, "sink", "result"},
	)

	// ExportDurationSeconds observes external sink export latency in seconds.
	ExportDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricNamespace,
			Name:      "export_duration_seconds",
			Help:      "Duration of metering sink export requests in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"sink"},
	)

	// RollupSummariesTotal counts ResourceUsageSummary windows produced or updated per cluster and meter.
	RollupSummariesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "rollup_summaries_total",
			Help:      "Total ResourceUsageSummary rollup windows produced or sealed.",
		},
		[]string{labelCluster, labelMeter},
	)

	metricGuardMu     sync.Mutex
	trackedWorkloads  = make(map[string]struct{})
	trackedExtNames   = make(map[string]struct{})
	maxMetricWorkload = defaultMaxMetricWorkloads
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		TenantResourceUsageTotal,
		OpenWindowsGauge,
		WindowsSealedTotal,
		RecordsExpiredTotal,
		TrackedResourcesGauge,
		DeletedBufferEvictionsTotal,
		MetricCardinalityOverflowTotal,
		ReconcileDurationSeconds,
		ExportTotal,
		ExportDurationSeconds,
		RollupSummariesTotal,
	)
}

func sanitizeClusterLabel(cluster string) string {
	c := strings.TrimSpace(cluster)
	if c == "" {
		return ""
	}
	return SanitizeLabelValue(c)
}

// boundMetricLabels enforces cardinality bounds on Prometheus labels to protect controller memory.
func boundMetricLabels(
	cluster, meterName, namespace, workloadKind, workloadName string,
) (string, string, string, string, string) {
	c := sanitizeClusterLabel(cluster)
	m := SanitizeLabelValue(meterName)
	ns := SanitizeLabelValue(namespace)
	wk := SanitizeLabelValue(workloadKind)
	wn := SanitizeLabelValue(workloadName)

	key := c + "|" + m + "|" + ns + "|" + wk + "|" + wn
	metricGuardMu.Lock()
	if _, ok := trackedWorkloads[key]; ok {
		metricGuardMu.Unlock()
		return c, m, ns, wk, wn
	}
	if len(trackedWorkloads) < maxMetricWorkload {
		trackedWorkloads[key] = struct{}{}
		metricGuardMu.Unlock()
		return c, m, ns, wk, wn
	}
	metricGuardMu.Unlock()

	MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeWorkload).Inc()
	return c, m, ns, overflowWorkloadLabel, overflowWorkloadLabel
}

func boundExtendedResourceLabel(extName string) string {
	metricGuardMu.Lock()
	if _, ok := trackedExtNames[extName]; ok {
		metricGuardMu.Unlock()
		return extName
	}
	if len(trackedExtNames) < maxExtendedResourceKeys {
		trackedExtNames[extName] = struct{}{}
		metricGuardMu.Unlock()
		return extName
	}
	metricGuardMu.Unlock()

	MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended).Inc()
	return overflowExtendedLabel
}

// RecordUsageDelta increments Prometheus counters for a newly integrated UsageQuantities delta
// using an empty cluster label.
func RecordUsageDelta(
	meterName, namespace, workloadKind, workloadName string,
	delta meteringv1alpha1.UsageQuantities,
) {
	RecordUsageDeltaWithCluster("", meterName, namespace, workloadKind, workloadName, delta)
}

// RecordUsageDeltaWithCluster increments Prometheus counters for a newly integrated UsageQuantities delta.
func RecordUsageDeltaWithCluster(
	cluster, meterName, namespace, workloadKind, workloadName string,
	delta meteringv1alpha1.UsageQuantities,
) {
	if !hasPositiveUsage(delta) {
		return
	}
	c, m, ns, wk, wn := boundMetricLabels(cluster, meterName, namespace, workloadKind, workloadName)
	if delta.CPUMilliCoreSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			c, m, ns, wk, wn, "cpu", unitMillicoreSeconds,
		).Add(float64(delta.CPUMilliCoreSeconds))
	}
	if delta.MemoryByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			c, m, ns, wk, wn, "memory", unitByteSeconds,
		).Add(float64(delta.MemoryByteSeconds))
	}
	if delta.EphemeralStorageByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			c, m, ns, wk, wn, "ephemeral-storage", unitByteSeconds,
		).Add(float64(delta.EphemeralStorageByteSeconds))
	}
	if delta.StorageByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			c, m, ns, wk, wn, "storage", unitByteSeconds,
		).Add(float64(delta.StorageByteSeconds))
	}
	if delta.SnapshotStorageByteSeconds > 0 {
		TenantResourceUsageTotal.WithLabelValues(
			c, m, ns, wk, wn, "snapshot-storage", unitByteSeconds,
		).Add(float64(delta.SnapshotStorageByteSeconds))
	}
	for extName, sec := range delta.ExtendedSeconds {
		if sec > 0 {
			TenantResourceUsageTotal.WithLabelValues(
				c, m, ns, wk, wn, boundExtendedResourceLabel(extName), unitUnitSeconds,
			).Add(float64(sec))
		}
	}
}

func hasPositiveUsage(d meteringv1alpha1.UsageQuantities) bool {
	if d.CPUMilliCoreSeconds > 0 ||
		d.MemoryByteSeconds > 0 ||
		d.EphemeralStorageByteSeconds > 0 ||
		d.StorageByteSeconds > 0 ||
		d.SnapshotStorageByteSeconds > 0 {
		return true
	}
	for _, sec := range d.ExtendedSeconds {
		if sec > 0 {
			return true
		}
	}
	return false
}

// SetOpenWindows sets the current open window gauge for cluster and meter.
func SetOpenWindows(cluster, meter string, count float64) {
	OpenWindowsGauge.WithLabelValues(sanitizeClusterLabel(cluster), SanitizeLabelValue(meter)).Set(count)
}

// RecordWindowSealed increments WindowsSealedTotal for cluster, meter, and resource kind.
func RecordWindowSealed(cluster, meter, kind string) {
	WindowsSealedTotal.WithLabelValues(
		sanitizeClusterLabel(cluster), SanitizeLabelValue(meter), SanitizeLabelValue(kind),
	).Inc()
}

// RecordExpired increments RecordsExpiredTotal for cluster and resource kind.
func RecordExpired(cluster, kind string) {
	RecordsExpiredTotal.WithLabelValues(sanitizeClusterLabel(cluster), SanitizeLabelValue(kind)).Inc()
}

// SetTrackedResources sets the tracked resource gauge for cluster, meter, and resource kind.
func SetTrackedResources(cluster, meter, kind string, count float64) {
	TrackedResourcesGauge.WithLabelValues(
		sanitizeClusterLabel(cluster), SanitizeLabelValue(meter), SanitizeLabelValue(kind),
	).Set(count)
}

// RecordDeletedBufferEviction increments DeletedBufferEvictionsTotal for resource kind.
func RecordDeletedBufferEviction(kind string) {
	DeletedBufferEvictionsTotal.WithLabelValues(SanitizeLabelValue(kind)).Inc()
}

// ObserveReconcileDuration observes controller reconcile duration in seconds.
func ObserveReconcileDuration(controller, result string, d time.Duration) {
	ReconcileDurationSeconds.WithLabelValues(SanitizeLabelValue(controller), SanitizeLabelValue(result)).
		Observe(d.Seconds())
}

// RecordExport increments ExportTotal for cluster, meter, sink, and result.
func RecordExport(cluster, meter, sink, result string) {
	ExportTotal.WithLabelValues(
		sanitizeClusterLabel(cluster),
		SanitizeLabelValue(meter),
		SanitizeLabelValue(sink),
		SanitizeLabelValue(result),
	).Inc()
}

// ObserveExportDuration observes external sink export latency in seconds.
func ObserveExportDuration(sink string, d time.Duration) {
	ExportDurationSeconds.WithLabelValues(SanitizeLabelValue(sink)).Observe(d.Seconds())
}

// RecordRollupSummary increments RollupSummariesTotal for cluster and meter.
func RecordRollupSummary(cluster, meter string) {
	RollupSummariesTotal.WithLabelValues(sanitizeClusterLabel(cluster), SanitizeLabelValue(meter)).Inc()
}
