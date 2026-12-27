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
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

var podMetricsListGVK = schema.GroupVersionKind{
	Group:   "metrics.k8s.io",
	Version: "v1beta1",
	Kind:    "PodMetricsList",
}

const (
	peakMetricsPageSize = 500
	maxPeakBackoff      = 10 * time.Minute
	maxPerNSPeakQueries = 128
)

// runPeakObserver periodically samples metrics.k8s.io/v1beta1 PodMetrics (when enabled) using
// paginated list calls (scoped per owned Namespace when sharded) and writes peaks directly into
// the engine's Pod name index (zero Pod Get calls).
func (m *Metering) runPeakObserver(ctx context.Context) {
	interval := m.opts.PeakSampleInterval
	maxBackoff := max(maxPeakBackoff, interval)
	cur := interval
	timer := time.NewTimer(cur)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if m.samplePodPeaks(ctx) {
				cur = interval
			} else {
				cur = min(cur*2, maxBackoff)
			}
			timer.Reset(cur)
		}
	}
}

func (m *Metering) samplePodPeaks(ctx context.Context) bool {
	allStates := m.readyStates()
	states := make([]*meterState, 0, len(allStates))
	for _, s := range allStates {
		meter := s.spec()
		if meter == nil || meter.Spec.Paused || !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
			continue
		}
		states = append(states, s)
	}
	if len(states) == 0 {
		return true
	}
	sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	// When sharded, query PodMetrics per owned tenant Namespace when bounded to avoid N× cluster-wide lists.
	if m.opts.ShardTotal > 1 {
		nsSet := make(map[string]struct{})
		for _, s := range states {
			for _, ns := range s.engine.ActiveNamespaces() {
				if m.participatesInNamespace(ns) {
					nsSet[ns] = struct{}{}
				}
			}
		}
		if len(nsSet) == 0 {
			return true
		}
		if len(nsSet) <= maxPerNSPeakQueries {
			allOK := true
			for ns := range nsSet {
				if !m.samplePodMetricsScope(sctx, states, client.InNamespace(ns)) {
					allOK = false
				}
			}
			return allOK
		}
	}
	return m.samplePodMetricsScope(sctx, states)
}

func (m *Metering) samplePodMetricsScope(
	sctx context.Context, states []*meterState, extraOpts ...client.ListOption,
) bool {
	for cont := ""; ; {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(podMetricsListGVK)
		opts := make([]client.ListOption, 0, len(extraOpts)+2)
		opts = append(opts, client.Limit(peakMetricsPageSize))
		opts = append(opts, extraOpts...)
		if cont != "" {
			opts = append(opts, client.Continue(cont))
		}
		if err := m.reader.List(sctx, list, opts...); err != nil {
			ctrl.LoggerFrom(sctx).V(2).Info("peak usage metrics unavailable; backing off", "error", err.Error())
			return false
		}
		for i := range list.Items {
			pm := &list.Items[i]
			ns := pm.GetNamespace()
			name := pm.GetName()
			if !m.ownsObject(meteringv1alpha1.MeteredKindPod, ns, name) {
				continue
			}
			cpuMilli, memBytes := extractPodMetricsTotals(pm.Object)
			if cpuMilli <= 0 && memBytes <= 0 {
				continue
			}
			for _, s := range states {
				s.engine.RecordPeakByName(ns, name, cpuMilli, memBytes)
			}
		}
		cont = list.GetContinue()
		if cont == "" {
			return true
		}
	}
}

func extractPodMetricsTotals(obj map[string]any) (cpuMilli, memBytes int64) {
	containers, ok, _ := unstructured.NestedSlice(obj, "containers")
	if !ok {
		return 0, 0
	}
	for _, raw := range containers {
		cm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		usage, ok := cm["usage"].(map[string]any)
		if !ok {
			continue
		}
		if cs, ok := usage["cpu"].(string); ok {
			if q, err := resource.ParseQuantity(cs); err == nil && q.Sign() > 0 {
				cpuMilli = metering.SatAddInt64(cpuMilli, metering.SafeMilliValue(q))
			}
		}
		if ms, ok := usage["memory"].(string); ok {
			if q, err := resource.ParseQuantity(ms); err == nil && q.Sign() > 0 {
				memBytes = metering.SatAddInt64(memBytes, metering.SafeValue(q))
			}
		}
	}
	return cpuMilli, memBytes
}
