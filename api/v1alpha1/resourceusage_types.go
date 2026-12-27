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
	// LabelResourceKind identifies the metered base resource kind (Pod, PersistentVolumeClaim, Service, ...).
	LabelResourceKind = "metering.scclabs.dev/resource-kind"
	// LabelWorkloadKind identifies the resolved top-level root workload kind.
	LabelWorkloadKind = "metering.scclabs.dev/workload-kind"
	// LabelWorkloadName identifies the resolved top-level root workload name.
	LabelWorkloadName = "metering.scclabs.dev/workload-name"
	// LabelWindowStart stores the aligned UTC bucket start stamp (YYYYMMDDHHMM).
	LabelWindowStart = "metering.scclabs.dev/window-start"
	// LabelWindowEnd stores the aligned UTC bucket end stamp (YYYYMMDDHHMM) used for TTL scans.
	LabelWindowEnd = "metering.scclabs.dev/window-end"
	// LabelWindowClosed marks whether the UTC window is sealed ("true" or "false").
	LabelWindowClosed = "metering.scclabs.dev/window-closed"
	// LabelExported marks whether the record has been exported to configured sinks ("true" or "false").
	LabelExported = "metering.scclabs.dev/exported"
	// LabelClusterName identifies the cluster from which the usage record originated.
	LabelClusterName = "metering.scclabs.dev/cluster"
	// LabelShard identifies the 0-based controller shard that owns and sealed this ledger record.
	LabelShard = "metering.scclabs.dev/shard"
)

// Standard condition types and reasons for ResourceMeter and ledger records.
const (
	// ConditionReady reports that the policy or ledger record is active/sealed and consistent.
	ConditionReady = "Ready"
	// ConditionPaused reports whether a ResourceMeter is suspended via spec.paused.
	ConditionPaused = "Paused"
	// ConditionOverlapDetected reports selector overlap across active ResourceMeters.
	ConditionOverlapDetected = "OverlapDetected"
	// ConditionExportConfigured reports whether configured export sinks validated cleanly.
	ConditionExportConfigured = "ExportConfigured"
	// ConditionVolumeSnapshotAvailable reports missing VolumeSnapshot CRDs or RBAC when selected.
	ConditionVolumeSnapshotAvailable = "VolumeSnapshotAvailable"
	// ConditionGatewayAvailable reports missing Gateway API CRDs or RBAC when selected.
	ConditionGatewayAvailable = "GatewayAvailable"
	// ConditionExported reports export progress to configured sinks.
	ConditionExported = "Exported"

	// ReasonWindowOpen means the window is still accruing usage (checkpoint record).
	ReasonWindowOpen = "WindowOpen"
	// ReasonWindowClosed means the window elapsed and the record is immutable.
	ReasonWindowClosed = "WindowClosed"
	// ReasonResourceTerminated means the resource ended inside the window and the record is immutable.
	ReasonResourceTerminated = "ResourceTerminated"
	// ReasonExportPending means at least one sink has not acknowledged the record yet.
	ReasonExportPending = "ExportPending"
	// ReasonExportSucceeded means every configured sink acknowledged the record.
	ReasonExportSucceeded = "ExportSucceeded"
	// ReasonExportFailed means the latest export attempt failed and will be retried.
	ReasonExportFailed = "ExportFailed"
	// ReasonExportNotRequired means no export sink is configured.
	ReasonExportNotRequired = "ExportNotRequired"
	// ConditionDryRun reports that a ResourceMeter is running in shadow/dry-run mode.
	ConditionDryRun = "DryRun"
	// ReasonDryRunActive means the meter runs in memory without persisting ledgers or exporting.
	ReasonDryRunActive = "DryRunActive"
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
// Retention and export policy are resolved dynamically from the parent ResourceMeter.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
// +kubebuilder:validation:XValidation:rule="self.windowEnd > self.windowStart",message="windowEnd must be after windowStart"
type ResourceUsageSpec struct {
	// MeterRef is the name of the cluster-scoped ResourceMeter policy.
	// +required
	MeterRef string `json:"meterRef"`

	// ClusterName identifies the source cluster producing this usage record.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`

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
// Values saturate at the int64 maximum instead of wrapping around, and never decrease.
// +kubebuilder:validation:XValidation:rule="!has(self.extendedSeconds) || self.extendedSeconds.all(k, self.extendedSeconds[k] >= 0)",message="extendedSeconds values must be non-negative"
// +kubebuilder:validation:XValidation:rule="(has(self.cpuMilliCoreSeconds) ? self.cpuMilliCoreSeconds : 0) >= (has(oldSelf.cpuMilliCoreSeconds) ? oldSelf.cpuMilliCoreSeconds : 0) && (has(self.memoryByteSeconds) ? self.memoryByteSeconds : 0) >= (has(oldSelf.memoryByteSeconds) ? oldSelf.memoryByteSeconds : 0) && (has(self.ephemeralStorageByteSeconds) ? self.ephemeralStorageByteSeconds : 0) >= (has(oldSelf.ephemeralStorageByteSeconds) ? oldSelf.ephemeralStorageByteSeconds : 0) && (has(self.storageByteSeconds) ? self.storageByteSeconds : 0) >= (has(oldSelf.storageByteSeconds) ? oldSelf.storageByteSeconds : 0) && (has(self.snapshotStorageByteSeconds) ? self.snapshotStorageByteSeconds : 0) >= (has(oldSelf.snapshotStorageByteSeconds) ? oldSelf.snapshotStorageByteSeconds : 0) && (!has(oldSelf.extendedSeconds) || oldSelf.extendedSeconds.all(k, has(self.extendedSeconds) && k in self.extendedSeconds && self.extendedSeconds[k] >= oldSelf.extendedSeconds[k]))",message="usage quantities are monotonic and cannot decrease"
type UsageQuantities struct {
	// CPUMilliCoreSeconds accumulates requested CPU in millicore-seconds (1 core * 1s = 1000).
	// +optional
	// +kubebuilder:validation:Minimum=0
	CPUMilliCoreSeconds int64 `json:"cpuMilliCoreSeconds,omitempty"`

	// MemoryByteSeconds accumulates requested memory in byte-seconds.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MemoryByteSeconds int64 `json:"memoryByteSeconds,omitempty"`

	// EphemeralStorageByteSeconds accumulates requested pod ephemeral-storage in byte-seconds.
	// +optional
	// +kubebuilder:validation:Minimum=0
	EphemeralStorageByteSeconds int64 `json:"ephemeralStorageByteSeconds,omitempty"`

	// StorageByteSeconds accumulates bound PVC storage in byte-seconds.
	// +optional
	// +kubebuilder:validation:Minimum=0
	StorageByteSeconds int64 `json:"storageByteSeconds,omitempty"`

	// SnapshotStorageByteSeconds accumulates VolumeSnapshot restore size in byte-seconds.
	// +optional
	// +kubebuilder:validation:Minimum=0
	SnapshotStorageByteSeconds int64 `json:"snapshotStorageByteSeconds,omitempty"`

	// ExtendedSeconds accumulates any extended/device-plugin resources
	// (for example "nvidia.com/gpu", "amd.com/gpu", "rdma/hca") in unit-seconds.
	// +optional
	ExtendedSeconds map[string]int64 `json:"extendedSeconds,omitempty"`
}

// LedgerWindowStatus holds the sealing and export state shared by ResourceUsage and ResourceUsageSummary.
type LedgerWindowStatus struct {
	// WindowClosed locks this record once the UTC window has elapsed or the resource terminated.
	// +optional
	WindowClosed bool `json:"windowClosed,omitempty"`

	// Exported marks whether this sealed record has been acknowledged by every configured sink.
	// +optional
	Exported bool `json:"exported,omitempty"`

	// ExportedAt records when export completed.
	// +optional
	ExportedAt *metav1.Time `json:"exportedAt,omitempty"`

	// ExportedSinks lists the sink names (webhook, s3, file, otlp, kafka, or named sinks[]) that already acknowledged this record.
	// Retries only target sinks missing from this list.
	// +listType=set
	// +optional
	ExportedSinks []string `json:"exportedSinks,omitempty"`

	// ExportAttempts tracks the number of export attempts performed for this record.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ExportAttempts int32 `json:"exportAttempts,omitempty"`

	// LastExportError records a sanitized, tenant-safe classification of the latest export error.
	// It never contains sink URLs, credentials, or upstream response bodies.
	// +optional
	// +kubebuilder:validation:MaxLength=256
	LastExportError string `json:"lastExportError,omitempty"`

	// LastUpdateTime is the wall-clock timestamp of the latest status update.
	// +optional
	LastUpdateTime *metav1.Time `json:"lastUpdateTime,omitempty"`

	// Conditions represent standard Kubernetes status conditions (Ready, Exported).
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ObservedPeakUsage records optional observed actual resource utilization peaks sampled
// from metrics.k8s.io within the window. It is informational only and never affects deterministic
// request-based usage integration.
type ObservedPeakUsage struct {
	// CPUMillicores is the highest observed CPU usage in millicores during the window.
	// +optional
	// +kubebuilder:validation:Minimum=0
	CPUMillicores int64 `json:"cpuMillicores,omitempty"`

	// MemoryBytes is the highest observed memory working-set/usage in bytes during the window.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MemoryBytes int64 `json:"memoryBytes,omitempty"`

	// SampleCount is the number of metrics samples incorporated into this peak observation.
	// +optional
	// +kubebuilder:validation:Minimum=0
	SampleCount int32 `json:"sampleCount,omitempty"`
}

// ResourceUsageStatus defines the observed usage ledger state.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.windowClosed) || !oldSelf.windowClosed || (has(self.windowClosed) && self.windowClosed)",message="windowClosed cannot be reverted from true to false"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.usage) || has(self.usage)",message="usage cannot be cleared once set"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.windowClosed) || !oldSelf.windowClosed || (has(self.usage) == has(oldSelf.usage)) && (!has(self.usage) || self.usage == oldSelf.usage) && ((has(self.activeSeconds) ? self.activeSeconds : 0) == (has(oldSelf.activeSeconds) ? oldSelf.activeSeconds : 0)) && (has(self.dimensions) == has(oldSelf.dimensions)) && (!has(self.dimensions) || self.dimensions == oldSelf.dimensions) && (has(self.requests) == has(oldSelf.requests)) && (!has(self.requests) || self.requests == oldSelf.requests) && (has(self.activeRange) == has(oldSelf.activeRange)) && (!has(self.activeRange) || self.activeRange == oldSelf.activeRange) && (has(self.observedPeak) == has(oldSelf.observedPeak)) && (!has(self.observedPeak) || self.observedPeak == oldSelf.observedPeak)",message="usage, activeSeconds, dimensions, requests, activeRange, and observedPeak are immutable once the window is closed"
// +kubebuilder:validation:XValidation:rule="(has(self.activeSeconds) ? self.activeSeconds : 0) >= (has(oldSelf.activeSeconds) ? oldSelf.activeSeconds : 0)",message="activeSeconds cannot decrease"
type ResourceUsageStatus struct {
	// ActiveRange records the active lifecycle overlap and integration watermark inside this window.
	// +optional
	ActiveRange *ActiveTimeRange `json:"activeRange,omitempty"`

	// ActiveSeconds is the total active duration integrated in this window so far.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ActiveSeconds int64 `json:"activeSeconds,omitempty"`

	// Requests snapshots the latest effective Kubernetes resource requests.
	// +optional
	Requests corev1.ResourceList `json:"requests,omitempty"`

	// Usage holds the accumulated lossless resource-seconds within [WindowStart, WindowEnd).
	// +optional
	Usage UsageQuantities `json:"usage,omitempty"`

	// ObservedPeak optionally records peak actual CPU/Memory usage observed during the window
	// when --enable-peak-usage-observation is enabled on the controller.
	// +optional
	ObservedPeak *ObservedPeakUsage `json:"observedPeak,omitempty"`

	// Dimensions holds extracted metadata labels (from Namespace, Resource, Workload, Node, or built-in fields).
	// +optional
	Dimensions map[string]string `json:"dimensions,omitempty"`

	LedgerWindowStatus `json:",inline"`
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

// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || has(self.status)",message="status cannot be cleared once set"
// ResourceUsage is the Schema for the namespaced resourceusages API.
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
