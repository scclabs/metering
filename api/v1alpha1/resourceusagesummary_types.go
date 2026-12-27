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
// Retention and export policy are resolved dynamically from the parent ResourceMeter.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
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

	// GroupBy records the rollup grouping keys applied to produce this summary
	// (empty means one summary per tenant Namespace).
	// +optional
	GroupBy []RollupGroupBy `json:"groupBy,omitempty"`

	// WorkloadRef identifies the grouped root workload when grouped by Workload.
	// +optional
	WorkloadRef *ObjectReference `json:"workloadRef,omitempty"`

	// ResourceKind identifies the grouped resource kind when grouped by ResourceKind.
	// +optional
	ResourceKind MeteredResourceKind `json:"resourceKind,omitempty"`

	// GroupByDimensions records the dimension key/value pairs used to partition this summary
	// when rollup.groupByDimensions is configured.
	// +optional
	GroupByDimensions map[string]string `json:"groupByDimensions,omitempty"`

	// Dimensions holds preserved metadata dimensions shared across the grouped records.
	// +optional
	Dimensions map[string]string `json:"dimensions,omitempty"`
}

// ResourceUsageSummaryStatus defines the aggregated usage state of a ResourceUsageSummary.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.windowClosed) || !oldSelf.windowClosed || (has(self.windowClosed) && self.windowClosed)",message="windowClosed cannot be reverted from true to false"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.usage) || has(self.usage)",message="usage cannot be cleared once set"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.sealedThrough) || (has(self.sealedThrough) && self.sealedThrough >= oldSelf.sealedThrough)",message="sealedThrough cannot be cleared or decreased"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.windowClosed) || !oldSelf.windowClosed || (has(self.usage) == has(oldSelf.usage)) && (!has(self.usage) || self.usage == oldSelf.usage) && ((has(self.activeSeconds) ? self.activeSeconds : 0) == (has(oldSelf.activeSeconds) ? oldSelf.activeSeconds : 0)) && ((has(self.recordCount) ? self.recordCount : 0) == (has(oldSelf.recordCount) ? oldSelf.recordCount : 0)) && (has(self.sealedThrough) == has(oldSelf.sealedThrough)) && (!has(self.sealedThrough) || self.sealedThrough == oldSelf.sealedThrough)",message="usage, activeSeconds, recordCount, and sealedThrough are immutable once the window is closed"
// +kubebuilder:validation:XValidation:rule="(has(self.activeSeconds) ? self.activeSeconds : 0) >= (has(oldSelf.activeSeconds) ? oldSelf.activeSeconds : 0) && (has(self.recordCount) ? self.recordCount : 0) >= (has(oldSelf.recordCount) ? oldSelf.recordCount : 0)",message="activeSeconds and recordCount cannot decrease"
type ResourceUsageSummaryStatus struct {
	// RecordCount is the number of sealed per-resource windows aggregated into this summary.
	// +optional
	// +kubebuilder:validation:Minimum=0
	RecordCount int32 `json:"recordCount,omitempty"`

	// ActiveSeconds is the sum of activeSeconds across aggregated per-resource windows.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ActiveSeconds int64 `json:"activeSeconds,omitempty"`

	// Usage holds the summed lossless resource-seconds across aggregated per-resource windows.
	// +optional
	Usage UsageQuantities `json:"usage,omitempty"`

	// SealedThrough is the end of the latest meter window boundary whose live contributions were folded
	// into this summary. Boundary seals at or before this time are never applied twice.
	// +optional
	SealedThrough *metav1.Time `json:"sealedThrough,omitempty"`

	LedgerWindowStatus `json:",inline"`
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

// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || has(self.status)",message="status cannot be cleared once set"
// ResourceUsageSummary is the Schema for the namespaced resourceusagesummaries API.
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
