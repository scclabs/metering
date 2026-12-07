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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ResourceUsageSummarySpec defines the immutable window identity and rollup grouping of a summary record.
// +kubebuilder:validation:XValidation:rule="self.meterRef == oldSelf.meterRef && self.windowStart == oldSelf.windowStart && self.windowEnd == oldSelf.windowEnd",message="meterRef, windowStart, and windowEnd are immutable"
// +kubebuilder:validation:XValidation:rule="self.windowEnd > self.windowStart",message="windowEnd must be after windowStart"
type ResourceUsageSummarySpec struct {
	// MeterRef is the name of the cluster-scoped ResourceMeter policy.
	// +required
	MeterRef string `json:"meterRef"`

	// ClusterName identifies the source cluster producing this summary record.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`

	// WindowStart is the aligned rollup UTC bucket start boundary (inclusive).
	// +required
	WindowStart metav1.Time `json:"windowStart"`

	// WindowEnd is the aligned rollup UTC bucket end boundary (exclusive).
	// +required
	WindowEnd metav1.Time `json:"windowEnd"`

	// GroupBy records the rollup grouping keys applied to produce this summary.
	// +optional
	GroupBy []RollupGroupBy `json:"groupBy,omitempty"`

	// WorkloadRef identifies the grouped root workload when grouped by Workload.
	// +optional
	WorkloadRef *ObjectReference `json:"workloadRef,omitempty"`

	// ResourceKind identifies the grouped resource kind when grouped by ResourceKind.
	// +optional
	ResourceKind MeteredResourceKind `json:"resourceKind,omitempty"`

	// Dimensions holds preserved metadata dimensions shared across the grouped records.
	// +optional
	Dimensions map[string]string `json:"dimensions,omitempty"`

	// RetentionPeriod snapshots the TTL duration applied once WindowClosed becomes true.
	// +optional
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`

	// ExportRequired indicates whether this summary must be exported before TTL deletion.
	// +optional
	ExportRequired bool `json:"exportRequired,omitempty"`

	// ExportMaxHoldPeriod bounds how long an unexported summary is held past TTL expiration.
	// +optional
	ExportMaxHoldPeriod *metav1.Duration `json:"exportMaxHoldPeriod,omitempty"`
}

// ResourceUsageSummaryStatus defines the aggregated usage state of a ResourceUsageSummary.
type ResourceUsageSummaryStatus struct {
	// RecordCount is the number of source ResourceUsage records aggregated into this summary.
	// +optional
	RecordCount int32 `json:"recordCount,omitempty"`

	// ActiveSeconds is the sum of activeSeconds across aggregated source ResourceUsage records.
	// +optional
	ActiveSeconds int64 `json:"activeSeconds,omitempty"`

	// Usage holds the summed lossless resource-seconds across aggregated source records.
	// +optional
	Usage UsageQuantities `json:"usage,omitempty"`

	// WindowClosed locks this summary once the rollup UTC window has elapsed and aggregation is final.
	// +optional
	WindowClosed bool `json:"windowClosed,omitempty"`

	// Exported marks whether this sealed summary has been successfully exported to configured sinks.
	// +optional
	Exported bool `json:"exported,omitempty"`

	// ExportedAt records when export completed.
	// +optional
	ExportedAt *metav1.Time `json:"exportedAt,omitempty"`

	// ExportAttempts tracks the number of export attempts performed for this summary.
	// +optional
	ExportAttempts int32 `json:"exportAttempts,omitempty"`

	// LastExportError records the most recent export error message, if any.
	// +optional
	LastExportError string `json:"lastExportError,omitempty"`

	// LastUpdateTime is the wall-clock timestamp of the latest status update.
	// +optional
	LastUpdateTime *metav1.Time `json:"lastUpdateTime,omitempty"`

	// Conditions represent standard Kubernetes status conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=rusummary
// +kubebuilder:printcolumn:name="Meter",type="string",JSONPath=".spec.meterRef"
// +kubebuilder:printcolumn:name="WorkloadKind",type="string",JSONPath=".spec.workloadRef.kind"
// +kubebuilder:printcolumn:name="Workload",type="string",JSONPath=".spec.workloadRef.name"
// +kubebuilder:printcolumn:name="WindowStart",type="string",JSONPath=".spec.windowStart"
// +kubebuilder:printcolumn:name="Records",type="integer",JSONPath=".status.recordCount"
// +kubebuilder:printcolumn:name="ActiveSec",type="integer",JSONPath=".status.activeSeconds"
// +kubebuilder:printcolumn:name="Closed",type="boolean",JSONPath=".status.windowClosed"
// +kubebuilder:printcolumn:name="Exported",type="boolean",JSONPath=".status.exported"
// +kubebuilder:printcolumn:name="CPUMilliSec",type="integer",JSONPath=".status.usage.cpuMilliCoreSeconds",priority=1

// ResourceUsageSummary is the Schema for the namespaced resourceusagesummaries API.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.windowClosed) || !oldSelf.status.windowClosed || (has(self.status) && has(self.status.windowClosed) && self.status.windowClosed)",message="windowClosed cannot be reverted from true to false"
type ResourceUsageSummary struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the immutable window identity and rollup grouping of ResourceUsageSummary
	// +required
	Spec ResourceUsageSummarySpec `json:"spec"`

	// status defines the observed rollup usage state
	// +optional
	Status ResourceUsageSummaryStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResourceUsageSummaryList contains a list of ResourceUsageSummary.
type ResourceUsageSummaryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ResourceUsageSummary `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ResourceUsageSummary{}, &ResourceUsageSummaryList{})
		return nil
	})
}
