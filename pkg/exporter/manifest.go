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
	"slices"
	"strings"
	"time"
)

const (
	// ManifestVersion is the schema version of WindowManifest receipts.
	ManifestVersion = "v1alpha1"
	// CloudEventTypeManifest is the CloudEvents type emitted when sending a WindowManifest to a Webhook.
	CloudEventTypeManifest = "dev.scclabs.metering.window.manifest.v1"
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
	BatchHashes     []string         `json:"batchHashes,omitempty"`
	GeneratedAt     time.Time        `json:"generatedAt"`
}

// ManifestSink is an optional interface implemented by sinks that can persist or deliver
// WindowManifest reconciliation receipts.
type ManifestSink interface {
	ExportManifest(ctx context.Context, manifest WindowManifest) error
}

// BuildWindowManifest constructs a deterministic reconciliation manifest from a window's sealed records.
func BuildWindowManifest(
	cluster, meter string,
	shardIndex, shardTotal int,
	windowStart, windowEnd, now time.Time,
	records []ExportRecord,
) WindowManifest {
	totals := make(map[string]int64, 8)
	uids := make([]string, 0, len(records))
	for _, r := range records {
		addPositive(totals, "cpu", r.Usage.CPUMilliCoreSeconds)
		addPositive(totals, "memory", r.Usage.MemoryByteSeconds)
		addPositive(totals, "ephemeral-storage", r.Usage.EphemeralStorageByteSeconds)
		addPositive(totals, "storage", r.Usage.StorageByteSeconds)
		addPositive(totals, "snapshot-storage", r.Usage.SnapshotStorageByteSeconds)
		for k, v := range r.Usage.ExtendedSeconds {
			addPositive(totals, k, v)
		}
		uids = append(uids, r.UID+"/"+r.Namespace+"/"+r.Name)
	}
	slices.Sort(uids)
	h := sha256.New()
	for _, u := range uids {
		_, _ = h.Write([]byte(u))
		_, _ = h.Write([]byte{'\n'})
	}
	var hashes []string
	if len(uids) > 0 {
		hashes = []string{"sha256:" + hex.EncodeToString(h.Sum(nil))}
	}
	return WindowManifest{
		ManifestVersion: ManifestVersion,
		ClusterName:     strings.TrimSpace(cluster),
		MeterRef:        meter,
		ShardIndex:      shardIndex,
		ShardTotal:      max(shardTotal, 1),
		WindowStart:     windowStart.UTC(),
		WindowEnd:       windowEnd.UTC(),
		RecordCount:     len(records),
		Totals:          totals,
		BatchHashes:     hashes,
		GeneratedAt:     now.UTC(),
	}
}

func addPositive(dst map[string]int64, k string, v int64) {
	if v <= 0 {
		return
	}
	if dst[k] > (1<<63-1)-v {
		dst[k] = 1<<63 - 1
		return
	}
	dst[k] += v
}

func manifestRelativeSegments(m WindowManifest) []string {
	cluster := strings.TrimSpace(m.ClusterName)
	if cluster == "" {
		cluster = defaultUnknownValue
	}
	ws := m.WindowStart.UTC()
	return []string{
		"_manifests",
		"cluster=" + sanitizeKeyComponent(cluster),
		"meter=" + sanitizeKeyComponent(m.MeterRef),
		"date=" + ws.Format("2006-01-02"),
		"hour=" + ws.Format("15"),
		fmt.Sprintf("shard-%d-of-%d.json", m.ShardIndex, max(m.ShardTotal, 1)),
	}
}
