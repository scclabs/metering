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

package exporter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync"
	"time"
)

const (
	// ManifestVersion is the schema version of WindowManifest receipts.
	ManifestVersion = "v1alpha1"
	// CloudEventTypeManifest is the CloudEvents type emitted when sending a WindowManifest to a Webhook.
	CloudEventTypeManifest = "dev.scclabs.metering.window.manifest.v1"

	// maxManifestDedupEntries bounds per-window deduplication memory (~4 MiB worst-case) for
	// 24h windows with extreme ephemeral Pod churn (VULN-03).
	maxManifestDedupEntries = 200000
)

// WindowManifest is a per-shard UTC window reconciliation receipt emitted after a window seals.
// Downstream data lakes and pipelines can verify recordCount and totals against ingested rows.
type WindowManifest struct {
	ManifestVersion string           `json:"manifestVersion"`
	ClusterName     string           `json:"clusterName,omitempty"`
	MeterRef        string           `json:"meterRef"`
	ShardIndex      int              `json:"shardIndex"`
	ShardTotal      int              `json:"shardTotal"`
	WindowStart     time.Time        `json:"windowStart"`
	WindowEnd       time.Time        `json:"windowEnd"`
	RecordCount     int              `json:"recordCount"`
	Totals          map[string]int64 `json:"totals"`
	SaturatedCount  int              `json:"saturatedCount,omitempty"`
	TotalsSaturated bool             `json:"totalsSaturated,omitempty"`
	BatchHashes     []string         `json:"batchHashes,omitempty"`
	GeneratedAt     time.Time        `json:"generatedAt"`
}

// ManifestSink is an optional interface implemented by sinks that can persist or deliver
// WindowManifest reconciliation receipts.
type ManifestSink interface {
	ExportManifest(ctx context.Context, manifest WindowManifest) error
}

// ManifestAccumulator incrementally accumulates every sealed ResourceUsage record of one UTC window
// across both mid-window lifecycle terminations and boundary seals using an O(1)-space
// order-independent streaming XOR hash over per-record SHA-256 digests (VULN-03).
type ManifestAccumulator struct {
	mu              sync.Mutex
	windowStart     time.Time
	windowEnd       time.Time
	totals          map[string]int64
	recordCount     int
	saturatedCount  int
	totalsSaturated bool
	hashXOR         [sha256.Size]byte
	seen            map[[16]byte]struct{}
}

// NewManifestAccumulator initializes an accumulator for [windowStart, windowEnd).
func NewManifestAccumulator(windowStart, windowEnd time.Time) *ManifestAccumulator {
	return &ManifestAccumulator{
		windowStart: windowStart.UTC(),
		windowEnd:   windowEnd.UTC(),
		totals:      make(map[string]int64, 8),
		seen:        make(map[[16]byte]struct{}),
	}
}

// Add records one sealed ExportRecord into the window accumulator (idempotent by deterministic record identity).
func (a *ManifestAccumulator) Add(r ExportRecord) {
	sum := sha256.Sum256([]byte(RecordIdentity(r)))
	var dedupKey [16]byte
	copy(dedupKey[:], sum[:16])

	a.mu.Lock()
	defer a.mu.Unlock()
	if _, dup := a.seen[dedupKey]; dup {
		return
	}
	if len(a.seen) < maxManifestDedupEntries {
		a.seen[dedupKey] = struct{}{}
	}
	a.recordCount++
	for i := range a.hashXOR {
		a.hashXOR[i] ^= sum[i]
	}
	if isRecordSaturated(r.Usage) {
		a.saturatedCount++
	}
	totSat := addPositive(a.totals, "cpu", r.Usage.CPUMilliCoreSeconds)
	totSat = addPositive(a.totals, "memory", r.Usage.MemoryByteSeconds) || totSat
	totSat = addPositive(a.totals, "ephemeral-storage", r.Usage.EphemeralStorageByteSeconds) || totSat
	totSat = addPositive(a.totals, "storage", r.Usage.StorageByteSeconds) || totSat
	totSat = addPositive(a.totals, "snapshot-storage", r.Usage.SnapshotStorageByteSeconds) || totSat
	for k, v := range r.Usage.ExtendedSeconds {
		totSat = addPositive(a.totals, k, v) || totSat
	}
	if totSat {
		a.totalsSaturated = true
	}
}

// Build finalizes a deterministic WindowManifest snapshot from the accumulated records.
func (a *ManifestAccumulator) Build(cluster, meter string, shardIndex, shardTotal int, now time.Time) WindowManifest {
	a.mu.Lock()
	count := a.recordCount
	sat := a.saturatedCount
	totSat := a.totalsSaturated
	hashXOR := a.hashXOR
	totals := make(map[string]int64, len(a.totals))
	maps.Copy(totals, a.totals)
	ws, we := a.windowStart, a.windowEnd
	a.mu.Unlock()

	var hashes []string
	if count > 0 {
		hashes = []string{"sha256:" + hex.EncodeToString(hashXOR[:])}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return WindowManifest{
		ManifestVersion: ManifestVersion,
		ClusterName:     strings.TrimSpace(cluster),
		MeterRef:        meter,
		ShardIndex:      shardIndex,
		ShardTotal:      max(shardTotal, 1),
		WindowStart:     ws,
		WindowEnd:       we,
		RecordCount:     count,
		Totals:          totals,
		SaturatedCount:  sat,
		TotalsSaturated: totSat,
		BatchHashes:     hashes,
		GeneratedAt:     now.UTC(),
	}
}

func isRecordSaturated(u UsageQuantities) bool {
	if u.CPUMilliCoreSeconds == math.MaxInt64 ||
		u.MemoryByteSeconds == math.MaxInt64 ||
		u.EphemeralStorageByteSeconds == math.MaxInt64 ||
		u.StorageByteSeconds == math.MaxInt64 ||
		u.SnapshotStorageByteSeconds == math.MaxInt64 {
		return true
	}
	for _, v := range u.ExtendedSeconds {
		if v == math.MaxInt64 {
			return true
		}
	}
	return false
}

func addPositive(dst map[string]int64, k string, v int64) bool {
	if v <= 0 {
		return false
	}
	if dst[k] > math.MaxInt64-v {
		dst[k] = math.MaxInt64
		return true
	}
	dst[k] += v
	return false
}

// ManifestRelativeSegments returns collision-free relative storage segments for a WindowManifest,
// embedding the full UTC window timestamp so sub-hour windows (e.g. 5m/15m) never overwrite each other (BUG-02).
func ManifestRelativeSegments(m WindowManifest) []string {
	cluster := strings.TrimSpace(m.ClusterName)
	if cluster == "" {
		cluster = DefaultUnknownValue
	}
	ws := m.WindowStart.UTC()
	return []string{
		"_manifests",
		"cluster=" + SanitizeKeyComponent(cluster),
		"meter=" + SanitizeKeyComponent(m.MeterRef),
		"date=" + ws.Format("2006-01-02"),
		"hour=" + ws.Format("15"),
		fmt.Sprintf("window-%s-shard-%d-of-%d.json", ws.Format(WindowStampFormat), m.ShardIndex, max(m.ShardTotal, 1)),
	}
}
