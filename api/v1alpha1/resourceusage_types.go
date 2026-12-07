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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// LabelMeterName identifies the ResourceMeter policy that produced this record.
	LabelMeterName = "metering.scclabs.dev/meter"
	// LabelResourceKind identifies the metered base resource kind (Pod or PersistentVolumeClaim).
	LabelResourceKind = "metering.scclabs.dev/resource-kind"
	// LabelWorkloadKind identifies the resolved top-level root workload kind.
	LabelWorkloadKind = "metering.scclabs.dev/workload-kind"
	// LabelWorkloadName identifies the resolved top-level root workload name.
	LabelWorkloadName = "metering.scclabs.dev/workload-name"
	// LabelWindowStart stores the aligned UTC bucket start stamp (YYYYMMDDHHMM).
	LabelWindowStart = "metering.scclabs.dev/window-start"
	// LabelWindowClosed marks whether the UTC window is sealed ("true" or "false").
	LabelWindowClosed = "metering.scclabs.dev/window-closed"
	// LabelExported marks whether the record has been exported to configured sinks ("true" or "false").
	LabelExported = "metering.scclabs.dev/exported"
	// LabelClusterName identifies the cluster from which the usage record originated.
	LabelClusterName = "metering.scclabs.dev/cluster"
	// LabelSourceNamespace records the originating tenant Namespace (useful when archived centrally).
	LabelSourceNamespace = "metering.scclabs.dev/source-namespace"
)

// ObjectReference uniquely identifies a Kubernetes object within the same tenant Namespace.
type ObjectReference struct {
	// APIVersion of the object (for example "v1", "apps/v1", "kubeflow.org/v1").
	// +optional
	APIVersion string `json:"apiVersion,omitempty"`

	// Kind of the object (for example "Pod", "Deployment", "PyTorchJob", "PersistentVolumeClaim").
	// +required
	Kind string `json:"kind"`

	// Name of the object.
	// +required
	Name string `json:"name"`

	// UID of the object.
	// +optional
	UID string `json:"uid,omitempty"`
}

// ResourceUsageSpec defines the immutable identity and UTC bucket of a usage slice.
// +kubebuilder:validation:XValidation:rule="self.meterRef == oldSelf.meterRef && self.resourceRef == oldSelf.resourceRef && self.windowStart == oldSelf.windowStart && self.windowEnd == oldSelf.windowEnd",message="meterRef, resourceRef, windowStart, and windowEnd are immutable"
// +kubebuilder:validation:XValidation:rule="self.windowEnd > self.windowStart",message="windowEnd must be after windowStart"
type ResourceUsageSpec struct {
	// MeterRef is the name of the cluster-scoped ResourceMeter policy.
	// +required
	MeterRef string `json:"meterRef"`

	// ClusterName identifies the source cluster producing this usage record.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`

	// SourceNamespace records the originating tenant Namespace (especially when archived centrally).
	// +optional
	SourceNamespace string `json:"sourceNamespace,omitempty"`

	// ResourceRef identifies the metered Kubernetes resource in this Namespace.
	// +required
	ResourceRef ObjectReference `json:"resourceRef"`

	// WorkloadRef identifies the resolved top-level root controller/workload (or self when standalone).
	// +required
	WorkloadRef ObjectReference `json:"workloadRef"`

	// OwnerChain records intermediate controllers from immediate owner up to WorkloadRef (excluding ResourceRef).
	// +optional
	OwnerChain []ObjectReference `json:"ownerChain,omitempty"`

	// WindowStart is the aligned UTC bucket start boundary (inclusive).
	// +required
	WindowStart metav1.Time `json:"windowStart"`

	// WindowEnd is the aligned UTC bucket end boundary (exclusive).
	// +required
	WindowEnd metav1.Time `json:"windowEnd"`

	// RetentionPeriod snapshots the TTL duration applied once WindowClosed becomes true.
	// +optional
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`

	// ExportRequired indicates whether this record must be exported before TTL deletion (subject to ExportMaxHoldPeriod).
	// +optional
	ExportRequired bool `json:"exportRequired,omitempty"`

	// ExportMaxHoldPeriod bounds how long an unexported record is held past TTL expiration.
	// +optional
	ExportMaxHoldPeriod *metav1.Duration `json:"exportMaxHoldPeriod,omitempty"`
}

// ActiveTimeRange tracks the resource's actual active overlap and watermark within [WindowStart, WindowEnd).
type ActiveTimeRange struct {
	// StartTime is when the resource became active within this window.
	// +required
	StartTime metav1.Time `json:"startTime"`

	// EndTime is when the resource stopped or reached WindowEnd (populated when closed or terminated).
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`

	// LastSampleTime is the watermark timestamp up to which resource-seconds have been integrated.
	// +required
	LastSampleTime metav1.Time `json:"lastSampleTime"`
}

// UsageQuantities stores lossless cumulative resource-time integrals in base integer units.
type UsageQuantities struct {
	// CPUMilliCoreSeconds accumulates requested CPU in millicore-seconds (1 core * 1s = 1000).
	// +optional
	CPUMilliCoreSeconds int64 `json:"cpuMilliCoreSeconds,omitempty"`

	// MemoryByteSeconds accumulates requested memory in byte-seconds.
	// +optional
	MemoryByteSeconds int64 `json:"memoryByteSeconds,omitempty"`

	// EphemeralStorageByteSeconds accumulates requested pod ephemeral-storage in byte-seconds.
	// +optional
	EphemeralStorageByteSeconds int64 `json:"ephemeralStorageByteSeconds,omitempty"`

	// StorageByteSeconds accumulates bound PVC storage in byte-seconds.
	// +optional
	StorageByteSeconds int64 `json:"storageByteSeconds,omitempty"`

	// SnapshotStorageByteSeconds accumulates VolumeSnapshot restore size in byte-seconds.
	// +optional
	SnapshotStorageByteSeconds int64 `json:"snapshotStorageByteSeconds,omitempty"`

	// ExtendedSeconds accumulates any extended/device-plugin resources
	// (for example "nvidia.com/gpu", "amd.com/gpu", "rdma/hca") in unit-seconds.
	// +optional
	ExtendedSeconds map[string]int64 `json:"extendedSeconds,omitempty"`
}

// ResourceUsageStatus defines the observed usage ledger state.
type ResourceUsageStatus struct {
	// ActiveRange records the active lifecycle overlap and integration watermark inside this window.
	// +optional
	ActiveRange *ActiveTimeRange `json:"activeRange,omitempty"`

	// ActiveSeconds is the total active duration integrated in this window so far.
	// +optional
	ActiveSeconds int64 `json:"activeSeconds,omitempty"`

	// Requests snapshots the latest effective Kubernetes resource requests.
	// +optional
	Requests corev1.ResourceList `json:"requests,omitempty"`

	// Usage holds the accumulated lossless resource-seconds within [WindowStart, WindowEnd).
	// +optional
	Usage UsageQuantities `json:"usage,omitempty"`

	// Dimensions holds extracted metadata labels (from Namespace, Resource, Node, or PVC StorageClass/VolumeMode).
	// +optional
	Dimensions map[string]string `json:"dimensions,omitempty"`

	// WindowClosed locks this record once the UTC window has elapsed or the resource has permanently terminated/deleted.
	// +optional
	WindowClosed bool `json:"windowClosed,omitempty"`

	// Exported marks whether this sealed record has been successfully exported to all configured sinks.
	// +optional
	Exported bool `json:"exported,omitempty"`

	// ExportedAt records when export completed.
	// +optional
	ExportedAt *metav1.Time `json:"exportedAt,omitempty"`

	// ExportAttempts tracks the number of export attempts performed for this record.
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
// +kubebuilder:resource:scope=Namespaced,shortName=rusage
// +kubebuilder:printcolumn:name="Kind",type="string",JSONPath=".spec.resourceRef.kind"
// +kubebuilder:printcolumn:name="Resource",type="string",JSONPath=".spec.resourceRef.name"
// +kubebuilder:printcolumn:name="WorkloadKind",type="string",JSONPath=".spec.workloadRef.kind"
// +kubebuilder:printcolumn:name="Workload",type="string",JSONPath=".spec.workloadRef.name"
// +kubebuilder:printcolumn:name="WindowStart",type="string",JSONPath=".spec.windowStart"
// +kubebuilder:printcolumn:name="ActiveSec",type="integer",JSONPath=".status.activeSeconds"
// +kubebuilder:printcolumn:name="Closed",type="boolean",JSONPath=".status.windowClosed"
// +kubebuilder:printcolumn:name="Meter",type="string",JSONPath=".spec.meterRef",priority=1
// +kubebuilder:printcolumn:name="CPUMilliSec",type="integer",JSONPath=".status.usage.cpuMilliCoreSeconds",priority=1
// +kubebuilder:printcolumn:name="MemByteSec",type="integer",JSONPath=".status.usage.memoryByteSeconds",priority=1
// +kubebuilder:printcolumn:name="StorageByteSec",type="integer",JSONPath=".status.usage.storageByteSeconds",priority=1
// +kubebuilder:printcolumn:name="Exported",type="boolean",JSONPath=".status.exported",priority=1

// ResourceUsage is the Schema for the namespaced resourceusages API.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.windowClosed) || !oldSelf.status.windowClosed || (has(self.status) && has(self.status.windowClosed) && self.status.windowClosed)",message="windowClosed cannot be reverted from true to false"
type ResourceUsage struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the immutable identity and window of ResourceUsage
	// +required
	Spec ResourceUsageSpec `json:"spec"`

	// status defines the observed state of ResourceUsage
	// +optional
	Status ResourceUsageStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResourceUsageList contains a list of ResourceUsage.
type ResourceUsageList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ResourceUsage `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ResourceUsage{}, &ResourceUsageList{})
		return nil
	})
}
