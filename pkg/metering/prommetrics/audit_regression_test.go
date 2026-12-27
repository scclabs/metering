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

package prommetrics

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

func TestDeletePausedMeterMetricsPreservesCollectorAndCapsExtOverflow(t *testing.T) {
	// M-04: Pausing a meter must not wipe UsageCollector state (avoiding overflow double-count on resume),
	// and >1024 overflowed extended keys must not increment overflow counter on every scrape.
	c := NewUsageCollector()
	eng := metering.NewEngine(time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())

	ext := make([]metering.ExtEntry, 0, 40)
	for i := range 40 {
		ext = append(ext, metering.ExtEntry{Name: fmt.Sprintf("vendor.io/gpu-%02d", i), Rate: 1})
	}
	eng.Observe(&metering.Observation{
		ID:     metering.ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: "u-pm-1"},
		Start:  base,
		Active: true,
		Ext:    ext,
	}, base.Unix(), nil)

	meter := "pause-test-meter"
	c.SetProvider(func() []MeterEngineView {
		return []MeterEngineView{{Cluster: "c", Meter: meter, NowSec: base.Unix() + 10, Engine: eng}}
	})

	ch := make(chan prometheus.Metric, 256)
	c.Collect(ch)
	close(ch)
	beforeOv := testutil.ToFloat64(MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended))

	// Pause must NOT reset collector tracking.
	DeletePausedMeterMetrics(meter)
	ch2 := make(chan prometheus.Metric, 256)
	c.Collect(ch2)
	close(ch2)
	afterPauseOv := testutil.ToFloat64(MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended))
	if afterPauseOv != beforeOv {
		t.Fatalf("pause/resume inflated extended overflow counter: before=%v after=%v", beforeOv, afterPauseOv)
	}

	// Simulate >1024 overflowed keys hitting cap: subsequent scrapes must not keep incrementing.
	c.mu.Lock()
	c.overflowExtByMeter[meter] = make(map[string]struct{}, 1024)
	for i := range 1024 {
		c.overflowExtByMeter[meter][fmt.Sprintf("k-%d", i)] = struct{}{}
	}
	c.mu.Unlock()

	_ = c.boundExtendedLabel(meter, "extra-key-1")
	afterCap1 := testutil.ToFloat64(MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended))
	_ = c.boundExtendedLabel(meter, "extra-key-2")
	_ = c.boundExtendedLabel(meter, "extra-key-3")
	afterCap3 := testutil.ToFloat64(MetricCardinalityOverflowTotal.WithLabelValues(overflowTypeExtended))
	if afterCap3 != afterCap1 {
		t.Fatalf("overflow counter kept incrementing past 1024 cap: %v -> %v", afterCap1, afterCap3)
	}
}
