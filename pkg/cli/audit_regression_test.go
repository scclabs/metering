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
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

func TestAggregatorNoSaturationAtMultiTiBMonthAndTotalStorageExact(t *testing.T) {
	// H-12: Multi-TiB monthly memory/storage queries must not clamp at 2,386,092.94 GiB*h,
	// and TotalStorageGiBHours must equal PVCStorageGiBHours + SnapshotGiBHours.
	agg := NewAggregator([]GroupBySpec{{Field: GroupNamespace}})
	// Each record represents 2 TiB for 24h = 2048 * 1024^3 * 86400 byte-seconds.
	twoTiBDay := int64(2048) * (1 << 30) * 86400
	for i := range 30 {
		agg.Add(exporter.ExportRecord{
			Namespace: "big-tenant",
			Name:      fmt.Sprintf("day-%d", i),
			Usage: exporter.UsageQuantities{
				MemoryByteSeconds:          twoTiBDay * 5, // 10 TiB * 30d = 7,372,800 GiB*h (> int64 max!)
				StorageByteSeconds:         twoTiBDay * 2, // 4 TiB * 30d = 2,949,120 GiB*h
				SnapshotStorageByteSeconds: twoTiBDay * 2, // 4 TiB * 30d = 2,949,120 GiB*h
			},
		})
	}
	rows := agg.Rows()
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	r := rows[0]
	wantMem := 10.0 * 1024.0 * 24.0 * 30.0 // 7,372,800 GiB*h
	if math.Abs(r.MemoryGiBHours-wantMem) > 1.0 {
		t.Fatalf("MemoryGiBHours = %.2f, want %.2f (clamped at int64?)", r.MemoryGiBHours, wantMem)
	}
	wantPVC := 4.0 * 1024.0 * 24.0 * 30.0
	if math.Abs(r.PVCStorageGiBHours-wantPVC) > 1.0 {
		t.Fatalf("PVCStorageGiBHours = %.2f, want %.2f", r.PVCStorageGiBHours, wantPVC)
	}
	if math.Abs(r.TotalStorageGiBHours-(r.PVCStorageGiBHours+r.SnapshotGiBHours)) > 0.01 {
		t.Fatalf("TotalStorageGiBHours = %.2f != pvc(%.2f)+snap(%.2f)",
			r.TotalStorageGiBHours, r.PVCStorageGiBHours, r.SnapshotGiBHours)
	}
}

func TestFilterRejectsEqualFromTo(t *testing.T) {
	// M-14: Empty half-open [T, T) must be rejected by resolve and return false in MatchesFilter.
	ts := "2026-12-01T12:30:00Z"
	sf := SelectionFlags{From: ts, To: ts}
	if _, _, err := sf.resolve(time.Now().UTC()); err == nil {
		t.Fatal("expected resolve to reject --from == --to")
	}
	tPoint := time.Date(2026, 12, 1, 12, 30, 0, 0, time.UTC)
	rec := exporter.ExportRecord{
		WindowStart: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		WindowEnd:   time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC),
	}
	if MatchesFilter(rec, true, FilterCriteria{From: tPoint, To: tPoint}) {
		t.Fatal("MatchesFilter must return false when From == To")
	}
}

func TestAuditGapSweepContainedWindowsAndCrossNSNodeOverlap(t *testing.T) {
	// M-14: Contained windows must not produce a false window_gap.
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	byMeterRes := map[string][]auditWindow{
		"m|ns|uid1": {
			{meter: "m", start: t0, end: t0.Add(3 * time.Hour)},
			{meter: "m", start: t0.Add(30 * time.Minute), end: t0.Add(1 * time.Hour)},
			{meter: "m", start: t0.Add(90 * time.Minute), end: t0.Add(2 * time.Hour)},
		},
	}
	// Cross-namespace Node overlap keyed by Kind|UID must be detected.
	byRes := map[string][]auditWindow{
		"Node|node-uid-1": {
			{meter: "m1", start: t0, end: t0.Add(time.Hour)},
			{meter: "m2", start: t0, end: t0.Add(time.Hour)},
		},
	}
	var rep auditReport
	detectAuditGapsAndOverlaps(&rep, byMeterRes, byRes, func(cat, detail string) {
		rep.Findings = append(rep.Findings, auditFinding{Category: cat, Detail: detail})
	})
	if rep.WindowGaps != 0 {
		t.Fatalf("expected 0 gaps for contained windows, got %d (%+v)", rep.WindowGaps, rep.Findings)
	}
	if rep.Overlaps != 1 {
		t.Fatalf("expected 1 overlap for cross-ns Node, got %d", rep.Overlaps)
	}
}

func TestExplainTerminatedAndZeroRequestPodInactive(t *testing.T) {
	// M-14: Completed/terminated Pods and zero-request Pods must report Active=false in explain.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	donePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: "ns", CreationTimestamp: metav1.NewTime(t0)},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	meter := &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: "m"}}
	active, _, _, _ := explainKindMetrics(
		context.Background(), nil, metering.NewLookupCache[[]metering.DRAClaimAllocation](time.Minute, 8),
		meter, meteringv1alpha1.MeteredKindPod, explainTarget{pod: donePod}, t0.Add(time.Minute),
	)
	if active {
		t.Fatal("completed Pod should report active=false in explain")
	}

	zeroReqPod := donePod.DeepCopy()
	zeroReqPod.Status.Phase = corev1.PodRunning
	zeroReqPod.Spec.Containers[0].Resources.Requests = nil
	active2, _, _, _ := explainKindMetrics(
		context.Background(), nil, metering.NewLookupCache[[]metering.DRAClaimAllocation](time.Minute, 8),
		meter, meteringv1alpha1.MeteredKindPod, explainTarget{pod: zeroReqPod}, t0.Add(time.Minute),
	)
	if active2 {
		t.Fatal("zero-request BestEffort Pod should report active=false in explain")
	}
}

func TestCLIVersionHelpAndAuditClosedOnlyFalseRejected(t *testing.T) {
	// L-04: version -h prints usage, version extra fails, audit --closed-only=false fails.
	var out bytes.Buffer
	opts := Options{Out: &out, ErrOut: &out}
	if err := Run(context.Background(), opts, []string{"version", "-h"}); err != nil {
		t.Fatalf("version -h error: %v", err)
	}
	if !strings.Contains(out.String(), "Usage:") {
		t.Fatalf("expected versionUsage, got %q", out.String())
	}
	if err := Run(context.Background(), opts, []string{"version", "extra"}); err == nil {
		t.Fatal("expected error for unexpected arg to version")
	}
	if err := Run(context.Background(), opts, []string{"audit", "--closed-only=false"}); err == nil {
		t.Fatal("expected error for audit --closed-only=false")
	}
}
