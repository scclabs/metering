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
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// MeteredResourceKind defines supported base Kubernetes resource kinds.
// +kubebuilder:validation:Enum=Pod;PersistentVolumeClaim
type MeteredResourceKind string

const (
	MeteredKindPod MeteredResourceKind = "Pod"
	MeteredKindPVC MeteredResourceKind = "PersistentVolumeClaim"

	DefaultWindowDuration     = time.Hour
	MinWindowDuration         = time.Minute
	DefaultCollectionInterval = time.Minute
	MinCollectionInterval     = 10 * time.Second
	DefaultRetentionPeriod    = 168 * time.Hour
)

// DefaultExcludedNamespaces lists system namespaces skipped when ExcludeNamespaces is nil.
var DefaultExcludedNamespaces = []string{
	"kube-system",
	"kube-public",
	"kube-node-lease",
	"metering-system",
}

// DimensionExtractorSpec configures declarative label propagation into ResourceUsage.status.dimensions.
type DimensionExtractorSpec struct {
	// NamespaceLabels lists label keys copied from the tenant Namespace.
	// +optional
	NamespaceLabels []string `json:"namespaceLabels,omitempty"`

	// ResourceLabels lists label keys copied from the metered Pod or PVC
	// (overrides NamespaceLabels on key collision).
	// +optional
	ResourceLabels []string `json:"resourceLabels,omitempty"`

	// NodeLabels lists label keys copied from the scheduled Node of a Pod
	// (for example, node.kubernetes.io/instance-type or nvidia.com/gpu.product).
	// +optional
	NodeLabels []string `json:"nodeLabels,omitempty"`
}

// ResourceSelector defines which tenant namespaces and workload resources to meter.
type ResourceSelector struct {
	// NamespaceSelector filters target tenant Namespaces by labels
	// (empty matches all non-excluded Namespaces).
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`

	// Namespaces restricts metering to an explicit allowlist of Namespace names when non-empty.
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// ExcludeNamespaces skips system or unmanaged Namespaces.
	// Defaults to ["kube-system", "kube-public", "kube-node-lease", "metering-system"] when omitted.
	// +optional
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`

	// LabelSelector filters target Pods and PVCs by labels.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`

	// ResourceTypes restricts metered resource kinds.
	// Defaults to ["Pod", "PersistentVolumeClaim"] when empty.
	// +optional
	ResourceTypes []MeteredResourceKind `json:"resourceTypes,omitempty"`
}

// ResourceMeterSpec defines the desired cluster-wide metering policy.
type ResourceMeterSpec struct {
	// Selector defines which tenant namespaces and workload resources to meter.
	// +optional
	Selector ResourceSelector `json:"selector,omitempty"`

	// WindowDuration is the deterministic UTC bucket size (for example "1h", "15m").
	// +optional
	// +kubebuilder:default="1h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// CollectionInterval is the periodic watermark advancement interval for running resources.
	// +optional
	// +kubebuilder:default="1m"
	CollectionInterval *metav1.Duration `json:"collectionInterval,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsage records are kept before TTL deletion.
	// Set to "0s" to disable automatic deletion.
	// +optional
	// +kubebuilder:default="168h"
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`

	// Dimensions configures generic metadata label extraction from Namespace, Pod/PVC, and Node.
	// +optional
	Dimensions DimensionExtractorSpec `json:"dimensions,omitempty"`
}

// EffectiveWindowDuration returns WindowDuration (clamped to >= MinWindowDuration) or DefaultWindowDuration (1h).
func (s *ResourceMeterSpec) EffectiveWindowDuration() time.Duration {
	if s.WindowDuration != nil && s.WindowDuration.Duration > 0 {
		if s.WindowDuration.Duration < MinWindowDuration {
			return MinWindowDuration
		}
		return s.WindowDuration.Duration
	}
	return DefaultWindowDuration
}

// EffectiveCollectionInterval returns CollectionInterval (clamped to >= MinCollectionInterval) or DefaultCollectionInterval (1m).
func (s *ResourceMeterSpec) EffectiveCollectionInterval() time.Duration {
	if s.CollectionInterval != nil && s.CollectionInterval.Duration > 0 {
		if s.CollectionInterval.Duration < MinCollectionInterval {
			return MinCollectionInterval
		}
		return s.CollectionInterval.Duration
	}
	return DefaultCollectionInterval
}

// EffectiveRetentionPeriod returns RetentionPeriod; nil defaults to 168h, while explicit <=0 disables TTL cleanup.
func (s *ResourceMeterSpec) EffectiveRetentionPeriod() time.Duration {
	if s.RetentionPeriod == nil {
		return DefaultRetentionPeriod
	}
	return s.RetentionPeriod.Duration
}

// MetersKind reports whether kind is enabled by Selector.ResourceTypes (empty means both Pod and PVC).
func (s *ResourceMeterSpec) MetersKind(kind MeteredResourceKind) bool {
	if len(s.Selector.ResourceTypes) == 0 {
		return true
	}
	return slices.Contains(s.Selector.ResourceTypes, kind)
}

// ResourceMeterStatus defines the observed state of ResourceMeter.
type ResourceMeterStatus struct {
	// ObservedNamespaces records the count of active tenant Namespaces matched in the latest reconcile.
	// +optional
	ObservedNamespaces int32 `json:"observedNamespaces,omitempty"`

	// LastSyncTime is when periodic reconciliation last completed.
	// +optional
	LastSyncTime *metav1.Time `json:"lastSyncTime,omitempty"`

	// Conditions represent the current state of the ResourceMeter policy.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=rmeter
// +kubebuilder:printcolumn:name="Window",type="string",JSONPath=".spec.windowDuration"
// +kubebuilder:printcolumn:name="Interval",type="string",JSONPath=".spec.collectionInterval"
// +kubebuilder:printcolumn:name="Retention",type="string",JSONPath=".spec.retentionPeriod"
// +kubebuilder:printcolumn:name="Namespaces",type="integer",JSONPath=".status.observedNamespaces"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// ResourceMeter is the Schema for the cluster-scoped resourcemeters API.
type ResourceMeter struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ResourceMeter
	// +optional
	Spec ResourceMeterSpec `json:"spec"`

	// status defines the observed state of ResourceMeter
	// +optional
	Status ResourceMeterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResourceMeterList contains a list of ResourceMeter.
type ResourceMeterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ResourceMeter `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ResourceMeter{}, &ResourceMeterList{})
		return nil
	})
}
