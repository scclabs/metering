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

// Package k8s adapts Kubernetes metering CRs (ResourceUsage and ResourceUsageSummary) into
// pure standard-library exporter.ExportRecord values without pulling in server-side sink dependencies.
package k8s

import (
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

// FromResourceUsage converts a ResourceUsage object into an exporter.ExportRecord.
func FromResourceUsage(u *meteringv1alpha1.ResourceUsage, clusterFallback string) exporter.ExportRecord {
	if u == nil {
		return exporter.ExportRecord{
			RecordType:  exporter.RecordTypeUsage,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	rec := exporter.ExportRecord{
		RecordType:    exporter.RecordTypeUsage,
		UID:           string(u.UID),
		Name:          u.Name,
		Namespace:     u.Namespace,
		ClusterName:   resolveClusterName(u.Spec.ClusterName, clusterFallback),
		MeterRef:      u.Spec.MeterRef,
		ResourceRef:   toExportObjectRef(u.Spec.ResourceRef),
		WorkloadRef:   toExportObjectRef(u.Spec.WorkloadRef),
		OwnerChain:    toExportOwnerChain(u.Spec.OwnerChain),
		WindowStart:   toUTCTime(u.Spec.WindowStart),
		WindowEnd:     toUTCTime(u.Spec.WindowEnd),
		ActiveSeconds: u.Status.ActiveSeconds,
		Requests:      stringifyResourceList(u.Status.Requests),
		Usage:         toExportUsage(u.Status.Usage),
		ObservedPeak:  toExportPeak(u.Status.ObservedPeak),
		Dimensions:    maps.Clone(u.Status.Dimensions),
		ExportedAt:    resolveExportedAt(u.Status.ExportedAt),
	}

	if u.Status.ActiveRange != nil {
		if !u.Status.ActiveRange.StartTime.IsZero() {
			start := u.Status.ActiveRange.StartTime.UTC()
			rec.ActiveStart = &start
		}
		if u.Status.ActiveRange.EndTime != nil && !u.Status.ActiveRange.EndTime.IsZero() {
			end := u.Status.ActiveRange.EndTime.UTC()
			rec.ActiveEnd = &end
		}
	}

	return rec
}

// FromResourceUsageSummary converts a ResourceUsageSummary object into an exporter.ExportRecord.
func FromResourceUsageSummary(s *meteringv1alpha1.ResourceUsageSummary, clusterFallback string) exporter.ExportRecord {
	if s == nil {
		return exporter.ExportRecord{
			RecordType:  exporter.RecordTypeSummary,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	dims := maps.Clone(s.Spec.Dimensions)
	if len(s.Spec.GroupByDimensions) > 0 {
		if dims == nil {
			dims = make(map[string]string, len(s.Spec.GroupByDimensions))
		}
		for k, v := range s.Spec.GroupByDimensions {
			if _, exists := dims[k]; !exists {
				dims[k] = v
			}
		}
	}

	rec := exporter.ExportRecord{
		RecordType:    exporter.RecordTypeSummary,
		UID:           string(s.UID),
		Name:          s.Name,
		Namespace:     s.Namespace,
		ClusterName:   resolveClusterName(s.Spec.ClusterName, clusterFallback),
		MeterRef:      s.Spec.MeterRef,
		WindowStart:   toUTCTime(s.Spec.WindowStart),
		WindowEnd:     toUTCTime(s.Spec.WindowEnd),
		ActiveSeconds: s.Status.ActiveSeconds,
		RecordCount:   s.Status.RecordCount,
		Usage:         toExportUsage(s.Status.Usage),
		Dimensions:    dims,
		ExportedAt:    resolveExportedAt(s.Status.ExportedAt),
	}

	if s.Spec.WorkloadRef != nil {
		rec.WorkloadRef = toExportObjectRef(*s.Spec.WorkloadRef)
	}
	if s.Spec.ResourceKind != "" {
		rec.ResourceRef = exporter.ObjectReference{
			Kind: string(s.Spec.ResourceKind),
		}
	}

	return rec
}

func resolveClusterName(specCluster, fallback string) string {
	if trimmed := strings.TrimSpace(specCluster); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(fallback)
}

func resolveExportedAt(exportedAt *metav1.Time) time.Time {
	if exportedAt != nil && !exportedAt.IsZero() {
		return exportedAt.UTC()
	}
	return time.Now().UTC()
}

func toUTCTime(t metav1.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func toExportObjectRef(ref meteringv1alpha1.ObjectReference) exporter.ObjectReference {
	return exporter.ObjectReference{
		APIVersion: ref.APIVersion,
		Kind:       ref.Kind,
		Name:       ref.Name,
		UID:        ref.UID,
	}
}

func toExportOwnerChain(chain []meteringv1alpha1.ObjectReference) []exporter.ObjectReference {
	if len(chain) == 0 {
		return nil
	}
	out := make([]exporter.ObjectReference, 0, len(chain))
	for _, item := range chain {
		out = append(out, toExportObjectRef(item))
	}
	return out
}

func stringifyResourceList(list corev1.ResourceList) map[string]string {
	if len(list) == 0 {
		return nil
	}
	out := make(map[string]string, len(list))
	for name, qty := range list {
		out[string(name)] = qty.String()
	}
	return out
}

func toExportUsage(u meteringv1alpha1.UsageQuantities) exporter.UsageQuantities {
	return exporter.UsageQuantities{
		CPUMilliCoreSeconds:         u.CPUMilliCoreSeconds,
		MemoryByteSeconds:           u.MemoryByteSeconds,
		EphemeralStorageByteSeconds: u.EphemeralStorageByteSeconds,
		StorageByteSeconds:          u.StorageByteSeconds,
		SnapshotStorageByteSeconds:  u.SnapshotStorageByteSeconds,
		ExtendedSeconds:             maps.Clone(u.ExtendedSeconds),
	}
}

func toExportPeak(p *meteringv1alpha1.ObservedPeakUsage) *exporter.ObservedPeakUsage {
	if p == nil || p.SampleCount <= 0 {
		return nil
	}
	return &exporter.ObservedPeakUsage{
		CPUMillicores: p.CPUMillicores,
		MemoryBytes:   p.MemoryBytes,
		SampleCount:   p.SampleCount,
	}
}
