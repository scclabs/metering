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
	"math"
	"strings"
	"testing"
	"time"
)

func TestManifestAccumulatorTotalsSaturatedOrderIndependent(t *testing.T) {
	// H-07(1): Aggregate totals exceeding int64 max must flag TotalsSaturated=true order-independently
	// even when individual records are unsaturated.
	r1 := sampleUsageRecord()
	r1.UID, r1.Name = "u1", "rec-1"
	r1.Usage.MemoryByteSeconds = (math.MaxInt64 / 2) + 100
	r2 := sampleUsageRecord()
	r2.UID, r2.Name = "u2", "rec-2"
	r2.Usage.MemoryByteSeconds = (math.MaxInt64 / 2) + 200

	now := r1.WindowEnd.Add(time.Second)
	accA := NewManifestAccumulator(r1.WindowStart, r1.WindowEnd)
	accA.Add(r1)
	accA.Add(r2)
	mA := accA.Build("prod", "m", 0, 1, now)

	accB := NewManifestAccumulator(r1.WindowStart, r1.WindowEnd)
	accB.Add(r2)
	accB.Add(r1)
	mB := accB.Build("prod", "m", 0, 1, now)

	if !mA.TotalsSaturated || !mB.TotalsSaturated {
		t.Fatalf("expected TotalsSaturated=true, got (%v, %v)", mA.TotalsSaturated, mB.TotalsSaturated)
	}
	if mA.SaturatedCount != 0 || mB.SaturatedCount != 0 {
		t.Fatalf("individually unsaturated records should keep SaturatedCount=0, got (%d, %d)",
			mA.SaturatedCount, mB.SaturatedCount)
	}
	if mA.Totals["memory"] != math.MaxInt64 || mB.Totals["memory"] != math.MaxInt64 {
		t.Fatalf("expected clamped memory total, got (%d, %d)", mA.Totals["memory"], mB.Totals["memory"])
	}
}

func TestEscapeCSVCellC0ControlAndCloudEventEscaping(t *testing.T) {
	// L-01: C0 control chars before formula triggers must be escaped; CloudEvent source URI-escaped.
	if got := EscapeCSVCell("\x00=1+1"); !strings.HasPrefix(got, "'") {
		t.Fatalf("EscapeCSVCell(\\x00=1+1) = %q, want leading quote", got)
	}
	if got := EscapeCSVCell("\x01+SUM(A1)"); !strings.HasPrefix(got, "'") {
		t.Fatalf("EscapeCSVCell(\\x01+SUM) = %q, want leading quote", got)
	}

	rec := sampleUsageRecord()
	rec.ClusterName = "prod east/1"
	ce := BuildCloudEvent(rec)
	if strings.Contains(ce.Source, " ") {
		t.Fatalf("CloudEvent Source contains unescaped space: %q", ce.Source)
	}
}
