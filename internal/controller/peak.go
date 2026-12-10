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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
)

var podMetricsListGVK = schema.GroupVersionKind{
	Group:   "metrics.k8s.io",
	Version: "v1beta1",
	Kind:    "PodMetricsList",
}

// runPeakObserver periodically samples metrics.k8s.io/v1beta1 PodMetrics (when enabled) and
// records per-Pod peak CPU/Memory values into matching memory slots. Missing Metrics Server or
// RBAC errors degrade silently so deterministic request-based metering is never impacted.
func (m *Metering) runPeakObserver(ctx context.Context) {
	t := time.NewTicker(m.opts.PeakSampleInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.samplePodPeaks(ctx)
		}
	}
}

func (m *Metering) samplePodPeaks(ctx context.Context) {
	states := m.readyStates()
	if len(states) == 0 {
		return
	}
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(podMetricsListGVK)
	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := m.reader.List(sctx, list); err != nil {
		ctrl.LoggerFrom(ctx).V(2).Info("peak usage metrics unavailable; skipping sample", "error", err.Error())
		return
	}
	for i := range list.Items {
		pm := &list.Items[i]
		ns := pm.GetNamespace()
		if !m.ownsNamespace(ns) {
			continue
		}
		cpuMilli, memBytes := extractPodMetricsTotals(pm.Object)
		if cpuMilli <= 0 && memBytes <= 0 {
			continue
		}
		var pod corev1.Pod
		if err := m.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.GetName()}, &pod); err != nil {
			continue
		}
		uid := string(pod.UID)
		for _, s := range states {
			s.engine.RecordPeak(uid, cpuMilli, memBytes)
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
				cpuMilli += q.MilliValue()
			}
		}
		if ms, ok := usage["memory"].(string); ok {
			if q, err := resource.ParseQuantity(ms); err == nil && q.Sign() > 0 {
				memBytes += q.Value()
			}
		}
	}
	return cpuMilli, memBytes
}
