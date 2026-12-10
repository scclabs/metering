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
	labelResult               = "result"
	labelResourceKind         = "resource_kind"
	labelSink                 = "sink"
	labelShard                = "shard"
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
		[]string{"controller", labelResult},
	)

	// ExportTotal counts sealed record export attempts per cluster, meter, sink, and outcome.
	ExportTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "export_total",
			Help:      "Total metering export operations by cluster, meter, sink, and result.",
		},
		[]string{labelCluster, labelMeter, labelSink, labelResult},
	)

	// ExportDurationSeconds observes external sink export latency in seconds.
	ExportDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricNamespace,
			Name:      "export_duration_seconds",
			Help:      "Duration of metering sink export requests in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{labelSink},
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

	// EngineSealDurationSeconds observes the latency of boundary seal passes.
	EngineSealDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricNamespace,
			Name:      "engine_seal_duration_seconds",
			Help:      "Duration of in-memory engine window boundary seal passes in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{labelMeter},
	)

	// LedgerWritesTotal counts API writes performed by the ledger writer by object type and result.
	LedgerWritesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "ledger_writes_total",
			Help:      "Total ledger API writes by record type, operation, and result.",
		},
		[]string{"type", "op", labelResult},
	)

	// ExportQueueDepth reports the number of sealed records waiting for export.
	ExportQueueDepth = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "export_queue_depth",
		Help:      "Number of sealed records queued for export.",
	})

	// ExportDroppedTotal counts records dropped because the export queue was full or retries were exhausted.
	ExportDroppedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "export_dropped_total",
			Help:      "Total records dropped from the in-memory export queue.",
		},
		[]string{labelMeter, "reason"},
	)

	// UsageSaturatedTotal counts usage arithmetic clamped at the int64 maximum.
	UsageSaturatedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: metricNamespace,
		Name:      "usage_saturated_total",
		Help:      "Total usage arithmetic operations clamped at the int64 maximum instead of wrapping.",
	})

	// RollupCardinalityOverflowTotal counts rollup contributions collapsed into the _overflow bucket.
	RollupCardinalityOverflowTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "rollup_cardinality_overflow_total",
			Help:      "Total rollup contributions collapsed into the overflow bucket due to dimension cardinality caps.",
		},
		[]string{labelCluster, labelMeter},
	)

	// ExportSpillDroppedTotal counts spillover WAL segments/records dropped when max disk cap is reached.
	ExportSpillDroppedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: metricNamespace,
		Name:      "export_spill_dropped_total",
		Help:      "Total export spillover WAL records dropped due to disk capacity limits.",
	})

	// ExportSpillBytesGauge reports current bytes stored in the local export spillover WAL.
	ExportSpillBytesGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "export_spill_bytes",
		Help:      "Current disk bytes occupied by the local export spillover WAL.",
	})

	// WindowManifestsTotal counts window reconciliation manifests emitted per cluster, meter, sink, and result.
	WindowManifestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "window_manifests_total",
			Help:      "Total window reconciliation manifests emitted by cluster, meter, sink, and result.",
		},
		[]string{labelCluster, labelMeter, labelSink, labelResult},
	)

	// DryRunEstimatedRecordsTotal counts sealed windows observed by DryRun meters without persistence or export.
	DryRunEstimatedRecordsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: metricNamespace,
			Name:      "dryrun_estimated_records_total",
			Help:      "Estimated sealed usage records observed by DryRun meters (not persisted or exported).",
		},
		[]string{labelCluster, labelMeter, labelResourceKind},
	)

	// ShardActiveSlotsGauge reports total live memory slots tracked by this controller shard.
	ShardActiveSlotsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "shard_active_slots",
			Help:      "Total active memory slots held by this shard per cluster and meter.",
		},
		[]string{labelCluster, labelMeter, labelShard},
	)

	// ShardTopNamespaceRatioGauge reports the share of slots owned by the largest single Namespace on this shard.
	ShardTopNamespaceRatioGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "shard_top_namespace_ratio",
			Help:      "Fraction of active slots on this shard owned by its largest single Namespace (0..1).",
		},
		[]string{labelCluster, labelMeter, labelShard},
	)

	// ShardSealLagSecondsGauge reports seconds elapsed since this shard's last settled window boundary.
	ShardSealLagSecondsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "shard_seal_lag_seconds",
			Help:      "Seconds elapsed since this shard's settledWindowEnd watermark.",
		},
		[]string{labelCluster, labelMeter, labelShard},
	)

	metricGuardMu     sync.Mutex
	trackedWorkloads  = make(map[string]struct{})
	trackedExtNames   = make(map[string]struct{})
	maxMetricWorkload = defaultMaxMetricWorkloads
	guardResetAt      = time.Now()
)

// metricGuardRecycle is the minimum interval between cardinality guard resets once the cap is hit.
const metricGuardRecycle = time.Hour

var registerOnce sync.Once

// RegisterMetrics registers all metering Prometheus collectors with reg (idempotent).
func RegisterMetrics(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	registerOnce.Do(func() {
		reg.MustRegister(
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
			EngineSealDurationSeconds,
			LedgerWritesTotal,
			ExportQueueDepth,
			ExportDroppedTotal,
			UsageSaturatedTotal,
			RollupCardinalityOverflowTotal,
			ExportSpillDroppedTotal,
			ExportSpillBytesGauge,
			WindowManifestsTotal,
			DryRunEstimatedRecordsTotal,
			ShardActiveSlotsGauge,
			ShardTopNamespaceRatioGauge,
			ShardSealLagSecondsGauge,
		)
	})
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
	if len(trackedWorkloads) >= maxMetricWorkload && time.Since(guardResetAt) >= metricGuardRecycle {
		// Recycle the guard (dropping its series, i.e. a counter reset) instead of locking new
		// workloads out of their own series forever; the series count stays bounded by the cap.
		clear(trackedWorkloads)
		TenantResourceUsageTotal.Reset()
		guardResetAt = time.Now()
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

// DeleteMeterMetrics removes every per-meter series of a paused or deleted meter.
func DeleteMeterMetrics(meter string) {
	m := prometheus.Labels{labelMeter: SanitizeLabelValue(meter)}
	TenantResourceUsageTotal.DeletePartialMatch(m)
	OpenWindowsGauge.DeletePartialMatch(m)
	TrackedResourcesGauge.DeletePartialMatch(m)
	WindowsSealedTotal.DeletePartialMatch(m)
	ExportTotal.DeletePartialMatch(m)
	RollupSummariesTotal.DeletePartialMatch(m)
	EngineSealDurationSeconds.DeletePartialMatch(m)
	ExportDroppedTotal.DeletePartialMatch(m)
	prefix := "|" + m[labelMeter] + "|"
	metricGuardMu.Lock()
	for k := range trackedWorkloads {
		if strings.Contains(k, prefix) {
			delete(trackedWorkloads, k)
		}
	}
	metricGuardMu.Unlock()
}

// Result maps an error to the "success"/"error" metric label value.
func Result(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}
