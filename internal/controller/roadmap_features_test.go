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

package controller

import (
	"testing"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

func TestRollupCardinalityCapAndOverflow(t *testing.T) {
	const (
		nsTeamA  = "team-a"
		dimInst  = "instanceType"
		meterRef = "m1"
	)
	s := &meterState{
		name:     meterRef,
		pending:  map[string]metering.RollupContribution{},
		nsGroups: map[int64]map[string]map[string]struct{}{},
	}
	bucket := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	c1 := metering.RollupContribution{
		Summary: "sum-1", Namespace: nsTeamA, Bucket: bucket,
		GroupByDimensions: map[string]string{dimInst: "a100"},
		Dims:              map[string]string{dimInst: "a100"},
	}
	c2 := metering.RollupContribution{
		Summary: "sum-2", Namespace: nsTeamA, Bucket: bucket,
		GroupByDimensions: map[string]string{dimInst: "h100"},
		Dims:              map[string]string{dimInst: "h100"},
	}
	c3 := metering.RollupContribution{
		Summary: "sum-3", Namespace: nsTeamA, Bucket: bucket,
		GroupByDimensions: map[string]string{dimInst: "b200"},
		Dims:              map[string]string{dimInst: "b200"},
	}
	if s.addPendingWithCap("u1", c1, meterRef, 2) {
		t.Fatalf("first group should not overflow")
	}
	if s.addPendingWithCap("u2", c2, meterRef, 2) {
		t.Fatalf("second group should not overflow")
	}
	if !s.addPendingWithCap("u3", c3, meterRef, 2) {
		t.Fatalf("third group should overflow cap=2")
	}
	if s.pending["u3"].GroupByDimensions[dimInst] != metering.OverflowDimensionValue {
		t.Fatalf("expected _overflow sentinel, got %+v", s.pending["u3"].GroupByDimensions)
	}
}

func TestExtractPodMetricsTotals(t *testing.T) {
	obj := map[string]any{
		"containers": []any{
			map[string]any{"name": "a", "usage": map[string]any{"cpu": "250m", "memory": "128Mi"}},
			map[string]any{"name": "b", "usage": map[string]any{"cpu": "750m", "memory": "128Mi"}},
		},
	}
	cpu, mem := extractPodMetricsTotals(obj)
	if cpu != 1000 || mem != 256*1024*1024 {
		t.Fatalf("extractPodMetricsTotals = (%d, %d), want (1000, %d)", cpu, mem, 256*1024*1024)
	}
}

func TestNeedsNodeTopologyBuiltins(t *testing.T) {
	if metering.NeedsNodeLabels(meteringv1alpha1.DimensionExtractorSpec{
		BuiltinFields: []string{metering.DimensionSchedulerName},
	}) {
		t.Fatalf("schedulerName should not require node lookup")
	}
	if !metering.NeedsNodeLabels(meteringv1alpha1.DimensionExtractorSpec{
		BuiltinFields: []string{metering.DimensionTopologyZone},
	}) {
		t.Fatalf("topologyZone should require node lookup")
	}
	_ = meteringv1alpha1.MeteredKindGateway
}
