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

// Package prommetrics isolates Prometheus metric collectors from the pure pkg/metering engine so
// lightweight consumers (such as kubectl-metering) never link prometheus/client_golang.
package prommetrics

import (
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/scclabs/metering/pkg/metering"
)

const (
	maxExtendedResourceKeys = 32
	overflowExtendedLabel   = "extended_overflow"
	overflowTypeWorkload    = "workload"
	overflowTypeExtended    = "extended_resource"
	metricNamespace         = "metering"
	labelCluster            = "cluster"
	labelMeter              = "meter"
	labelResult             = "result"
	labelResourceKind       = "resource_kind"
	labelSink               = "sink"
	labelShard              = "shard"
)

var (
	usageLabels    = []string{labelCluster, labelMeter, "namespace", "workload_kind", "workload_name"}
	extUsageLabels = []string{labelCluster, labelMeter, "namespace", "workload_kind", "workload_name", "resource"}

	descUsageCPU = prometheus.NewDesc(
		"metering_usage_cpu_millicore_seconds_total",
		"Cumulative requested CPU millicore-seconds per cluster, meter, tenant namespace, and root workload.",
		usageLabels, nil,
	)
	descUsageMemory = prometheus.NewDesc(
		"metering_usage_memory_byte_seconds_total",
		"Cumulative requested memory byte-seconds per cluster, meter, tenant namespace, and root workload.",
		usageLabels, nil,
	)
	descUsageEphemeral = prometheus.NewDesc(
		"metering_usage_ephemeral_storage_byte_seconds_total",
		"Cumulative requested ephemeral-storage byte-seconds per cluster, meter, tenant namespace, and root workload.",
		usageLabels, nil,
	)
	descUsageStorage = prometheus.NewDesc(
		"metering_usage_storage_byte_seconds_total",
		"Cumulative bound PVC storage byte-seconds per cluster, meter, tenant namespace, and root workload.",
		usageLabels, nil,
	)
	descUsageSnapshot = prometheus.NewDesc(
		"metering_usage_snapshot_storage_byte_seconds_total",
		"Cumulative VolumeSnapshot storage byte-seconds per cluster, meter, tenant namespace, and root workload.",
		usageLabels, nil,
	)
	descUsageExtended = prometheus.NewDesc(
		"metering_usage_extended_seconds_total",
		"Cumulative requested extended resource unit-seconds per cluster, meter, tenant namespace, and root workload.",
		extUsageLabels, nil,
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

	// UsageSaturatedTotal exports the lock-free atomic saturating-arithmetic counter from pkg/metering.
	UsageSaturatedTotal = prometheus.NewCounterFunc(prometheus.CounterOpts{
		Namespace: metricNamespace,
		Name:      "usage_saturated_total",
		Help:      "Total usage arithmetic operations clamped at the integer maximum instead of wrapping.",
	}, func() float64 {
		return float64(metering.SaturatedEvents())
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

	// DefaultUsageCollector is the lazy real-time Prometheus usage collector registered with the manager.
	DefaultUsageCollector = NewUsageCollector()
)

// MeterEngineView supplies one active (non-paused, non-dryRun) Engine for lazy Prometheus scraping.
type MeterEngineView struct {
	Cluster string
	Meter   string
	NowSec  int64
	Engine  *metering.Engine
}

// UsageCollector lazily computes real-time metering_usage_*_seconds_total series on Prometheus scrape
// directly from active slot watermarks and atomically folded sealed windows (zero background polling).
type UsageCollector struct {
	mu                 sync.Mutex
	provider           func() []MeterEngineView
	trackedExtByMeter  map[string]map[string]struct{}
	overflowExtByMeter map[string]map[string]struct{}
	overflowCapHit     map[string]bool
	reportedOverflow   map[string]uint64
	meterEngine        map[string]*metering.Engine
	deletedMeters      map[string]*metering.Engine
}

// NewUsageCollector constructs a lazy real-time usage collector.
func NewUsageCollector() *UsageCollector {
	return &UsageCollector{
		trackedExtByMeter:  make(map[string]map[string]struct{}),
		overflowExtByMeter: make(map[string]map[string]struct{}),
		overflowCapHit:     make(map[string]bool),
		reportedOverflow:   make(map[string]uint64),
		meterEngine:        make(map[string]*metering.Engine),
		deletedMeters:      make(map[string]*metering.Engine),
	}
}

type sanitizedSeriesKey struct {
	cluster string
	meter   string
	ns      string
	wk      string
	wn      string
}

// SetProvider wires the active engine snapshot provider from the controller runtime.
func (c *UsageCollector) SetProvider(fn func() []MeterEngineView) {
	c.mu.Lock()
	c.provider = fn
	c.mu.Unlock()
}

// Describe implements prometheus.Collector.
func (c *UsageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descUsageCPU
	ch <- descUsageMemory
	ch <- descUsageEphemeral
	ch <- descUsageStorage
	ch <- descUsageSnapshot
	ch <- descUsageExtended
}

// Collect implements prometheus.Collector.
// Samples are aggregated by post-sanitization label tuple across all views so label collisions
// (e.g. "_standalone" vs "standalone" or >63-char prefix matches) can never cause HTTP 500 scrape failures (VULN-02).
func (c *UsageCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	provider := c.provider
	c.mu.Unlock()
	if provider == nil {
		return
	}
	views := provider()
	merged := make(map[sanitizedSeriesKey]*metering.WorkloadTotals, len(views)*16)
	for _, v := range views {
		if v.Engine == nil {
			continue
		}
		samples, overflows := v.Engine.CollectWorkloadTotals(v.NowSec)
		cluster := sanitizeClusterLabel(v.Cluster)
		meter := metering.SanitizeLabelValue(v.Meter)

		c.mu.Lock()
		// Ignore stale views snapshotted concurrently with DeleteMeterMetrics for this Engine.
		if deletedEng, ok := c.deletedMeters[meter]; ok && deletedEng == v.Engine {
			c.mu.Unlock()
			continue
		}
		if prevEng, ok := c.meterEngine[meter]; ok && prevEng != v.Engine {
			delete(c.reportedOverflow, meter)
			delete(c.trackedExtByMeter, meter)
			delete(c.overflowExtByMeter, meter)
			delete(c.overflowCapHit, meter)
		}
		c.meterEngine[meter] = v.Engine
		delete(c.deletedMeters, meter)
		if prev := c.reportedOverflow[meter]; overflows > prev {
			MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeWorkload).Add(float64(overflows - prev))
			c.reportedOverflow[meter] = overflows
		}
		c.mu.Unlock()

		for i := range samples {
			s := &samples[i]
			sk := sanitizedSeriesKey{
				cluster: cluster,
				meter:   meter,
				ns:      metering.SanitizeLabelValue(s.Key.Namespace),
				wk:      metering.SanitizeLabelValue(s.Key.WorkloadKind),
				wn:      metering.SanitizeLabelValue(s.Key.WorkloadName),
			}
			dst := merged[sk]
			if dst == nil {
				dst = &metering.WorkloadTotals{}
				merged[sk] = dst
			}
			t := &s.Totals
			dst.CPU = metering.SatAddInt64(dst.CPU, t.CPU)
			dst.Mem = metering.SatAddInt64(dst.Mem, t.Mem)
			dst.Eph = metering.SatAddInt64(dst.Eph, t.Eph)
			dst.Storage = metering.SatAddInt64(dst.Storage, t.Storage)
			dst.SnapshotStorage = metering.SatAddInt64(dst.SnapshotStorage, t.SnapshotStorage)
			for extName, sec := range t.Ext {
				if sec <= 0 {
					continue
				}
				lbl := c.boundExtendedLabel(meter, extName)
				if dst.Ext == nil {
					dst.Ext = make(map[string]int64, len(t.Ext))
				}
				dst.Ext[lbl] = metering.SatAddInt64(dst.Ext[lbl], sec)
			}
		}
	}

	for sk, t := range merged {
		if t.CPU > 0 {
			ch <- prometheus.MustNewConstMetric(
				descUsageCPU, prometheus.CounterValue, float64(t.CPU), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn,
			)
		}
		if t.Mem > 0 {
			ch <- prometheus.MustNewConstMetric(
				descUsageMemory, prometheus.CounterValue, float64(t.Mem), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn,
			)
		}
		if t.Eph > 0 {
			ch <- prometheus.MustNewConstMetric(
				descUsageEphemeral, prometheus.CounterValue, float64(t.Eph), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn,
			)
		}
		if t.Storage > 0 {
			ch <- prometheus.MustNewConstMetric(
				descUsageStorage, prometheus.CounterValue, float64(t.Storage), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn,
			)
		}
		if t.SnapshotStorage > 0 {
			ch <- prometheus.MustNewConstMetric(
				descUsageSnapshot, prometheus.CounterValue, float64(t.SnapshotStorage), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn,
			)
		}
		for lbl, sec := range t.Ext {
			if sec > 0 {
				ch <- prometheus.MustNewConstMetric(
					descUsageExtended, prometheus.CounterValue, float64(sec), sk.cluster, sk.meter, sk.ns, sk.wk, sk.wn, lbl,
				)
			}
		}
	}
}

func (c *UsageCollector) boundExtendedLabel(meter, extName string) string {
	san := metering.SanitizeLabelValue(extName)
	c.mu.Lock()
	defer c.mu.Unlock()
	tracked := c.trackedExtByMeter[meter]
	if tracked == nil {
		tracked = make(map[string]struct{})
		c.trackedExtByMeter[meter] = tracked
	}
	if _, ok := tracked[san]; ok {
		return san
	}
	if len(tracked) < maxExtendedResourceKeys {
		tracked[san] = struct{}{}
		return san
	}
	// Count each newly overflowed extended resource key once rather than inflating on every scrape (VULN-04).
	ov := c.overflowExtByMeter[meter]
	if ov == nil {
		ov = make(map[string]struct{})
		c.overflowExtByMeter[meter] = ov
	}
	if _, seen := ov[san]; !seen {
		if len(ov) < 1024 {
			ov[san] = struct{}{}
			MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended).Inc()
		} else if !c.overflowCapHit[meter] {
			c.overflowCapHit[meter] = true
			MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended).Inc()
		}
	}
	return overflowExtendedLabel
}

var registerOnce sync.Once

// AllCollectors returns the complete list of Prometheus collectors registered by the metering controller.
func AllCollectors() []prometheus.Collector {
	return []prometheus.Collector{
		DefaultUsageCollector,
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
	}
}

// RegisterMetrics registers all metering Prometheus collectors with reg (idempotent).
func RegisterMetrics(reg prometheus.Registerer) {
	if reg == nil {
		return
	}
	registerOnce.Do(func() {
		reg.MustRegister(AllCollectors()...)
	})
}

func sanitizeClusterLabel(cluster string) string {
	c := strings.TrimSpace(cluster)
	if c == "" {
		return ""
	}
	return metering.SanitizeLabelValue(c)
}

// RecordWindowSealed increments WindowsSealedTotal for cluster, meter, and resource kind.
func RecordWindowSealed(cluster, meter, kind string) {
	WindowsSealedTotal.WithLabelValues(
		sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter), metering.SanitizeLabelValue(kind),
	).Inc()
}

// RecordExpired increments RecordsExpiredTotal for cluster and resource kind.
func RecordExpired(cluster, kind string) {
	RecordsExpiredTotal.WithLabelValues(sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(kind)).Inc()
}

// SetTrackedResources sets the tracked resource gauge for cluster, meter, and resource kind.
func SetTrackedResources(cluster, meter, kind string, count float64) {
	TrackedResourcesGauge.WithLabelValues(
		sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter), metering.SanitizeLabelValue(kind),
	).Set(count)
}

// RecordDeletedBufferEviction increments DeletedBufferEvictionsTotal for resource kind.
func RecordDeletedBufferEviction(kind string) {
	DeletedBufferEvictionsTotal.WithLabelValues(metering.SanitizeLabelValue(kind)).Inc()
}

// ObserveReconcileDuration observes controller reconcile duration in seconds.
func ObserveReconcileDuration(controller, result string, d time.Duration) {
	ReconcileDurationSeconds.WithLabelValues(
		metering.SanitizeLabelValue(controller), metering.SanitizeLabelValue(result),
	).Observe(d.Seconds())
}

// RecordExport increments ExportTotal for cluster, meter, sink, and result.
func RecordExport(cluster, meter, sink, result string) {
	ExportTotal.WithLabelValues(
		sanitizeClusterLabel(cluster),
		metering.SanitizeLabelValue(meter),
		metering.SanitizeLabelValue(sink),
		metering.SanitizeLabelValue(result),
	).Inc()
}

// ObserveExportDuration observes external sink export latency in seconds.
func ObserveExportDuration(sink string, d time.Duration) {
	ExportDurationSeconds.WithLabelValues(metering.SanitizeLabelValue(sink)).Observe(d.Seconds())
}

// RecordRollupSummary increments RollupSummariesTotal for cluster and meter.
func RecordRollupSummary(cluster, meter string) {
	RollupSummariesTotal.WithLabelValues(sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter)).Inc()
}

// RecordRollupCardinalityOverflow increments RollupCardinalityOverflowTotal with sanitized labels.
func RecordRollupCardinalityOverflow(cluster, meter string) {
	RollupCardinalityOverflowTotal.WithLabelValues(
		sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter),
	).Inc()
}

// RecordDryRunEstimated increments DryRunEstimatedRecordsTotal with sanitized labels.
func RecordDryRunEstimated(cluster, meter, kind string) {
	DryRunEstimatedRecordsTotal.WithLabelValues(
		sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter), metering.SanitizeLabelValue(kind),
	).Inc()
}

// RecordWindowManifest increments WindowManifestsTotal with sanitized labels.
func RecordWindowManifest(cluster, meter, sink, result string) {
	WindowManifestsTotal.WithLabelValues(
		sanitizeClusterLabel(cluster),
		metering.SanitizeLabelValue(meter),
		metering.SanitizeLabelValue(sink),
		metering.SanitizeLabelValue(result),
	).Inc()
}

// SetShardStats updates shard slot, skew, and seal-lag gauges using sanitized cluster and meter labels.
func SetShardStats(cluster, meter, shard string, activeSlots int, topRatio, sealLagSeconds float64) {
	c, m, s := sanitizeClusterLabel(cluster), metering.SanitizeLabelValue(meter), metering.SanitizeLabelValue(shard)
	ShardActiveSlotsGauge.WithLabelValues(c, m, s).Set(float64(activeSlots))
	ShardTopNamespaceRatioGauge.WithLabelValues(c, m, s).Set(topRatio)
	ShardSealLagSecondsGauge.WithLabelValues(c, m, s).Set(sealLagSeconds)
}

// DeletePausedMeterMetrics removes per-meter gauge/counter series for a paused meter without
// clearing UsageCollector's tracked extended-resource allowlist or reported overflow watermark,
// so resuming the same Engine never double-counts overflows or reshuffles extended labels.
func DeletePausedMeterMetrics(meter string) {
	san := metering.SanitizeLabelValue(meter)
	deleteMeterSeries(san)
}

// DeleteMeterMetrics removes every per-meter series of a deleted meter (BUG-08).
func DeleteMeterMetrics(meter string) {
	san := metering.SanitizeLabelValue(meter)
	deleteMeterSeries(san)
	DefaultUsageCollector.mu.Lock()
	if eng, ok := DefaultUsageCollector.meterEngine[san]; ok {
		if len(DefaultUsageCollector.deletedMeters) >= 1024 {
			clear(DefaultUsageCollector.deletedMeters)
		}
		DefaultUsageCollector.deletedMeters[san] = eng
		delete(DefaultUsageCollector.meterEngine, san)
	}
	delete(DefaultUsageCollector.reportedOverflow, san)
	delete(DefaultUsageCollector.trackedExtByMeter, san)
	delete(DefaultUsageCollector.overflowExtByMeter, san)
	delete(DefaultUsageCollector.overflowCapHit, san)
	DefaultUsageCollector.mu.Unlock()
}

func deleteMeterSeries(san string) {
	m := prometheus.Labels{labelMeter: san}
	WindowsSealedTotal.DeletePartialMatch(m)
	TrackedResourcesGauge.DeletePartialMatch(m)
	ExportTotal.DeletePartialMatch(m)
	RollupSummariesTotal.DeletePartialMatch(m)
	EngineSealDurationSeconds.DeletePartialMatch(m)
	ExportDroppedTotal.DeletePartialMatch(m)
	RollupCardinalityOverflowTotal.DeletePartialMatch(m)
	WindowManifestsTotal.DeletePartialMatch(m)
	DryRunEstimatedRecordsTotal.DeletePartialMatch(m)
	ShardActiveSlotsGauge.DeletePartialMatch(m)
	ShardTopNamespaceRatioGauge.DeletePartialMatch(m)
	ShardSealLagSecondsGauge.DeletePartialMatch(m)
}

// Result maps an error to the "success"/"error" metric label value.
func Result(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}
