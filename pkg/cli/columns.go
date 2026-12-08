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

package cli

import (
	"encoding/csv"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	milliCoreSecondsPerCoreHour = 3_600_000.0
	byteSecondsPerGiBHour       = 1024.0 * 1024.0 * 1024.0 * 3600.0
	secondsPerHour              = 3600.0
)

// usageColumns are the canonical usage column names shared by query (table/csv/json) and
// export csv. totalStorageGiBHours = pvcStorageGiBHours + snapshotGiBHours; ephemeral storage
// is node-local scratch space and reported separately.
var usageColumns = []string{
	"cpuCoreHours",
	"memoryGiBHours",
	"ephemeralGiBHours",
	"pvcStorageGiBHours",
	"snapshotGiBHours",
	"totalStorageGiBHours",
	"extendedUnitsHours",
}

// UsageHours is the human-unit view of lossless UsageQuantities.
type UsageHours struct {
	CPUCoreHours         float64            `json:"cpuCoreHours"`
	MemoryGiBHours       float64            `json:"memoryGiBHours"`
	EphemeralGiBHours    float64            `json:"ephemeralGiBHours"`
	PVCStorageGiBHours   float64            `json:"pvcStorageGiBHours"`
	SnapshotGiBHours     float64            `json:"snapshotGiBHours"`
	TotalStorageGiBHours float64            `json:"totalStorageGiBHours"`
	ExtendedUnitsHours   map[string]float64 `json:"extendedUnitsHours,omitempty"`
}

// ToUsageHours converts integer resource-seconds into Core·h, GiB·h and Unit·h.
func ToUsageHours(u exporter.UsageQuantities) UsageHours {
	h := UsageHours{
		CPUCoreHours:         float64(u.CPUMilliCoreSeconds) / milliCoreSecondsPerCoreHour,
		MemoryGiBHours:       float64(u.MemoryByteSeconds) / byteSecondsPerGiBHour,
		EphemeralGiBHours:    float64(u.EphemeralStorageByteSeconds) / byteSecondsPerGiBHour,
		PVCStorageGiBHours:   float64(u.StorageByteSeconds) / byteSecondsPerGiBHour,
		SnapshotGiBHours:     float64(u.SnapshotStorageByteSeconds) / byteSecondsPerGiBHour,
		TotalStorageGiBHours: float64(SatAdd(u.StorageByteSeconds, u.SnapshotStorageByteSeconds)) / byteSecondsPerGiBHour,
	}
	for k, sec := range u.ExtendedSeconds {
		if sec <= 0 {
			continue
		}
		if h.ExtendedUnitsHours == nil {
			h.ExtendedUnitsHours = make(map[string]float64, len(u.ExtendedSeconds))
		}
		h.ExtendedUnitsHours[k] = float64(sec) / secondsPerHour
	}
	return h
}

// cells renders the usage columns in usageColumns order; prec < 0 means full precision.
func (h UsageHours) cells(prec int, sep string) []string {
	return []string{
		formatFloat(h.CPUCoreHours, prec),
		formatFloat(h.MemoryGiBHours, prec),
		formatFloat(h.EphemeralGiBHours, prec),
		formatFloat(h.PVCStorageGiBHours, prec),
		formatFloat(h.SnapshotGiBHours, prec),
		formatFloat(h.TotalStorageGiBHours, prec),
		formatExtended(h.ExtendedUnitsHours, prec, sep),
	}
}

// formatExtended renders extended Unit·h as sorted "key=value" pairs joined by sep.
func formatExtended(ext map[string]float64, prec int, sep string) string {
	keys := slices.Sorted(maps.Keys(ext))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + formatFloat(ext[k], prec)
	}
	return strings.Join(parts, sep)
}

func formatFloat(v float64, prec int) string {
	return strconv.FormatFloat(v, 'f', prec, 64)
}

// SatAdd returns a+b clamped to [math.MinInt64, math.MaxInt64] instead of wrapping.
func SatAdd(a, b int64) int64 {
	s := a + b
	switch {
	case a > 0 && b > 0 && s < 0:
		return math.MaxInt64
	case a < 0 && b < 0 && s >= 0:
		return math.MinInt64
	default:
		return s
	}
}

// addUsage accumulates src into dst with saturating arithmetic.
func addUsage(dst *exporter.UsageQuantities, src exporter.UsageQuantities) {
	dst.CPUMilliCoreSeconds = SatAdd(dst.CPUMilliCoreSeconds, src.CPUMilliCoreSeconds)
	dst.MemoryByteSeconds = SatAdd(dst.MemoryByteSeconds, src.MemoryByteSeconds)
	dst.EphemeralStorageByteSeconds = SatAdd(dst.EphemeralStorageByteSeconds, src.EphemeralStorageByteSeconds)
	dst.StorageByteSeconds = SatAdd(dst.StorageByteSeconds, src.StorageByteSeconds)
	dst.SnapshotStorageByteSeconds = SatAdd(dst.SnapshotStorageByteSeconds, src.SnapshotStorageByteSeconds)
	for k, sec := range src.ExtendedSeconds {
		if sec <= 0 {
			continue
		}
		if dst.ExtendedSeconds == nil {
			dst.ExtendedSeconds = make(map[string]int64, len(src.ExtendedSeconds))
		}
		dst.ExtendedSeconds[k] = SatAdd(dst.ExtendedSeconds[k], sec)
	}
}

// EscapeCSVCell defends against spreadsheet formula injection (CSV injection) by prefixing a
// single quote to cells starting with '=', '+', '-', '@', TAB or CR.
func EscapeCSVCell(s string) string {
	if s != "" && strings.ContainsRune("=+-@\t\r", rune(s[0])) {
		return "'" + s
	}
	return s
}

// safeCSVWriter writes RFC 4180 CSV with every cell passed through EscapeCSVCell.
type safeCSVWriter struct {
	w   *csv.Writer
	buf []string
}

func newSafeCSVWriter(w io.Writer) *safeCSVWriter {
	return &safeCSVWriter{w: csv.NewWriter(w)}
}

func (s *safeCSVWriter) Write(cells []string) error {
	s.buf = s.buf[:0]
	for _, c := range cells {
		s.buf = append(s.buf, EscapeCSVCell(c))
	}
	if err := s.w.Write(s.buf); err != nil {
		return fmt.Errorf("write csv: %w", err)
	}
	return nil
}

func (s *safeCSVWriter) Flush() error {
	s.w.Flush()
	return s.w.Error()
}
