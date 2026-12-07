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
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// MeteredResourceKind defines supported Kubernetes resource kinds for metering.
// +kubebuilder:validation:Enum=Pod;PersistentVolumeClaim;VolumeSnapshot;Service;Node;ResourceQuota
type MeteredResourceKind string

const (
	MeteredKindPod            MeteredResourceKind = "Pod"
	MeteredKindPVC            MeteredResourceKind = "PersistentVolumeClaim"
	MeteredKindVolumeSnapshot MeteredResourceKind = "VolumeSnapshot"
	MeteredKindService        MeteredResourceKind = "Service"
	MeteredKindNode           MeteredResourceKind = "Node"
	MeteredKindResourceQuota  MeteredResourceKind = "ResourceQuota"

	DefaultWindowDuration        = time.Hour
	MinWindowDuration            = time.Minute
	DefaultCollectionInterval    = time.Minute
	MinCollectionInterval        = 10 * time.Second
	DefaultRetentionPeriod       = 168 * time.Hour
	DefaultTenantNamespaceLabel  = "metering.scclabs.dev/tenant-namespace"
	DefaultExportMaxHoldPeriod   = 24 * time.Hour
	DefaultRollupWindowDuration  = 24 * time.Hour
	DefaultRollupRetentionPeriod = 720 * time.Hour
)

// DefaultExcludedNamespaces lists system namespaces skipped when ExcludeNamespaces is nil.
var DefaultExcludedNamespaces = []string{
	"kube-system",
	"kube-public",
	"kube-node-lease",
	"metering-system",
}

// PodStartPolicy defines when a Pod begins accruing metered usage.
// +kubebuilder:validation:Enum=Scheduled;Running
type PodStartPolicy string

const (
	PodStartPolicyScheduled PodStartPolicy = "Scheduled"
	PodStartPolicyRunning   PodStartPolicy = "Running"
)

// ResourceCalculationPolicy defines how a Pod's metered resource quantities are derived.
// +kubebuilder:validation:Enum=Requests;RequestsOrLimits;MaxRequestsLimits
type ResourceCalculationPolicy string

const (
	ResourceCalculationPolicyRequests          ResourceCalculationPolicy = "Requests"
	ResourceCalculationPolicyRequestsOrLimits  ResourceCalculationPolicy = "RequestsOrLimits"
	ResourceCalculationPolicyMaxRequestsLimits ResourceCalculationPolicy = "MaxRequestsLimits"
)

// PodMeteringPolicy configures Pod lifecycle, resource calculation, overhead, and DRA device metering.
type PodMeteringPolicy struct {
	// StartPolicy controls whether Pod metering begins when Scheduled (default) or Running.
	// +optional
	// +kubebuilder:default="Scheduled"
	StartPolicy PodStartPolicy `json:"startPolicy,omitempty"`

	// ResourcePolicy controls how container requests/limits are evaluated:
	// Requests (default), RequestsOrLimits, or MaxRequestsLimits.
	// +optional
	// +kubebuilder:default="Requests"
	ResourcePolicy ResourceCalculationPolicy `json:"resourcePolicy,omitempty"`

	// IncludeOverhead includes pod.Spec.Overhead in metered Pod resource quantities when true.
	// +optional
	IncludeOverhead bool `json:"includeOverhead,omitempty"`

	// IncludeDRA includes Pod ResourceClaims / Dynamic Resource Allocation devices when true (defaults to true).
	// +optional
	// +kubebuilder:default=true
	IncludeDRA *bool `json:"includeDRA,omitempty"`
}

// EffectiveStartPolicy returns StartPolicy or defaults to PodStartPolicyScheduled.
func (p PodMeteringPolicy) EffectiveStartPolicy() PodStartPolicy {
	if p.StartPolicy == PodStartPolicyRunning {
		return PodStartPolicyRunning
	}
	return PodStartPolicyScheduled
}

// EffectiveResourcePolicy returns ResourcePolicy or defaults to ResourceCalculationPolicyRequests.
func (p PodMeteringPolicy) EffectiveResourcePolicy() ResourceCalculationPolicy {
	switch p.ResourcePolicy {
	case ResourceCalculationPolicyRequestsOrLimits, ResourceCalculationPolicyMaxRequestsLimits:
		return p.ResourcePolicy
	default:
		return ResourceCalculationPolicyRequests
	}
}

// EffectiveIncludeDRA returns IncludeDRA or defaults to true when unset.
func (p PodMeteringPolicy) EffectiveIncludeDRA() bool {
	if p.IncludeDRA == nil {
		return true
	}
	return *p.IncludeDRA
}

// NodeMeteringPolicy configures cluster Node metering and tenant attribution.
type NodeMeteringPolicy struct {
	// TenantNamespaceLabel specifies the Node label key whose value attributes the Node to a tenant Namespace.
	// Defaults to "metering.scclabs.dev/tenant-namespace" when omitted.
	// +optional
	// +kubebuilder:default="metering.scclabs.dev/tenant-namespace"
	TenantNamespaceLabel string `json:"tenantNamespaceLabel,omitempty"`

	// NodeSelector filters which Nodes are metered when Node metering is enabled.
	// +optional
	NodeSelector *metav1.LabelSelector `json:"nodeSelector,omitempty"`
}

// EffectiveTenantNamespaceLabel returns TenantNamespaceLabel or defaults to DefaultTenantNamespaceLabel.
func (n *NodeMeteringPolicy) EffectiveTenantNamespaceLabel() string {
	if n != nil {
		if label := strings.TrimSpace(n.TenantNamespaceLabel); label != "" {
			return label
		}
	}
	return DefaultTenantNamespaceLabel
}

// ExportFormat defines the serialization format emitted by metering export sinks.
// +kubebuilder:validation:Enum=json;cloudevents;focus
type ExportFormat string

const (
	ExportFormatJSON        ExportFormat = "json"
	ExportFormatCloudEvents ExportFormat = "cloudevents"
	ExportFormatFOCUS       ExportFormat = "focus"
)

// SecretRef references a Kubernetes Secret containing sink credentials.
type SecretRef struct {
	// Name of the Secret.
	// +required
	Name string `json:"name"`

	// Namespace of the Secret (optional; defaults to the controller pod namespace).
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// WebhookSinkSpec configures HTTP webhook export for sealed usage records.
type WebhookSinkSpec struct {
	// URL is the target HTTP/HTTPS endpoint receiving exported records.
	// +required
	URL string `json:"url"`

	// Format selects the payload serialization format (json, cloudevents, or focus).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`

	// Headers specifies additional static HTTP headers sent with each request.
	// +optional
	Headers map[string]string `json:"headers,omitempty"`

	// SecretRef optionally references a Secret providing bearerToken and/or hmacSecret keys.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`

	// Timeout overrides the HTTP request timeout.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// InsecureSkipVerify skips TLS certificate verification when true.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// S3SinkSpec configures S3-compatible object storage export for sealed usage records.
type S3SinkSpec struct {
	// Endpoint is the optional custom S3 endpoint URL (for example MinIO or Ceph RGW).
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Region specifies the AWS/S3 region used for SigV4 signing.
	// +optional
	Region string `json:"region,omitempty"`

	// Bucket is the destination S3 bucket name.
	// +required
	Bucket string `json:"bucket"`

	// Prefix is an optional key prefix prepended to exported object keys.
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// UsePathStyle enables path-style S3 addressing instead of virtual-hosted-style URLs.
	// +optional
	UsePathStyle bool `json:"usePathStyle,omitempty"`

	// Format selects the payload serialization format (json, cloudevents, or focus).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`

	// SecretRef references a Secret providing accessKeyId, secretAccessKey, and optional sessionToken.
	// +optional
	SecretRef SecretRef `json:"secretRef,omitzero"`

	// Timeout overrides the S3 HTTP PUT timeout.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// FileSinkSpec configures local directory JSONL export for sealed usage records.
type FileSinkSpec struct {
	// Directory is the base filesystem path where partitioned JSONL files are written.
	// +required
	Directory string `json:"directory"`

	// Format selects the payload serialization format (json, cloudevents, or focus).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`
}

// ExportSpec configures sinks and retention hold behavior for sealed usage records.
type ExportSpec struct {
	// Webhook configures an HTTP webhook export sink.
	// +optional
	Webhook *WebhookSinkSpec `json:"webhook,omitempty"`

	// S3 configures an S3-compatible object storage export sink.
	// +optional
	S3 *S3SinkSpec `json:"s3,omitempty"`

	// File configures a local filesystem export sink.
	// +optional
	File *FileSinkSpec `json:"file,omitempty"`

	// RequireExportBeforeDelete blocks TTL deletion of closed records until exported
	// (defaults to true when any sink is configured).
	// +optional
	RequireExportBeforeDelete *bool `json:"requireExportBeforeDelete,omitempty"`

	// ExportMaxHoldPeriod bounds how long unexported records are retained before TTL deletion proceeds
	// (defaults to 24h when omitted or <= 0).
	// +optional
	// +kubebuilder:default="24h"
	ExportMaxHoldPeriod *metav1.Duration `json:"exportMaxHoldPeriod,omitempty"`

	// IncludeSummaries exports ResourceUsageSummary records in addition to ResourceUsage records when true.
	// +optional
	IncludeSummaries bool `json:"includeSummaries,omitempty"`
}

// HasSinks reports whether at least one export sink is configured.
func (e *ExportSpec) HasSinks() bool {
	if e == nil {
		return false
	}
	return e.Webhook != nil || e.S3 != nil || e.File != nil
}

// EffectiveRequireExportBeforeDelete returns true when HasSinks() and RequireExportBeforeDelete is nil,
// or returns *RequireExportBeforeDelete when explicitly set.
func (e *ExportSpec) EffectiveRequireExportBeforeDelete() bool {
	if e == nil {
		return false
	}
	if e.RequireExportBeforeDelete != nil {
		return *e.RequireExportBeforeDelete
	}
	return e.HasSinks()
}

// EffectiveExportMaxHoldPeriod returns ExportMaxHoldPeriod or defaults to 24h when nil or <= 0.
func (e *ExportSpec) EffectiveExportMaxHoldPeriod() time.Duration {
	if e == nil || e.ExportMaxHoldPeriod == nil || e.ExportMaxHoldPeriod.Duration <= 0 {
		return DefaultExportMaxHoldPeriod
	}
	return e.ExportMaxHoldPeriod.Duration
}

// RollupGroupBy defines grouping keys when aggregating ResourceUsage into ResourceUsageSummary.
// +kubebuilder:validation:Enum=Namespace;Workload;ResourceKind
type RollupGroupBy string

const (
	RollupGroupByNamespace    RollupGroupBy = "Namespace"
	RollupGroupByWorkload     RollupGroupBy = "Workload"
	RollupGroupByResourceKind RollupGroupBy = "ResourceKind"
)

// RollupSpec configures periodic aggregation of closed ResourceUsage records into ResourceUsageSummary.
type RollupSpec struct {
	// Enabled enables rollup aggregation into ResourceUsageSummary records.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// WindowDuration is the rollup UTC bucket size (defaults to 24h).
	// +optional
	// +kubebuilder:default="24h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// GroupBy defines the dimensions used to group source ResourceUsage records (defaults to ["Workload"]).
	// +optional
	// +kubebuilder:default={"Workload"}
	GroupBy []RollupGroupBy `json:"groupBy,omitempty"`

	// DimensionKeys restricts which dimension keys are propagated into ResourceUsageSummary records.
	// +optional
	DimensionKeys []string `json:"dimensionKeys,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsageSummary records are kept before TTL deletion
	// (defaults to 720h; set to "0s" to disable automatic deletion).
	// +optional
	// +kubebuilder:default="720h"
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`

	// CompactSourceAfterRollup marks source ResourceUsage records eligible for earlier compaction once rolled up.
	// +optional
	CompactSourceAfterRollup bool `json:"compactSourceAfterRollup,omitempty"`
}

// EffectiveWindowDuration returns WindowDuration (clamped to >= MinWindowDuration) or DefaultRollupWindowDuration (24h).
func (r *RollupSpec) EffectiveWindowDuration() time.Duration {
	if r != nil && r.WindowDuration != nil && r.WindowDuration.Duration > 0 {
		if r.WindowDuration.Duration < MinWindowDuration {
			return MinWindowDuration
		}
		return r.WindowDuration.Duration
	}
	return DefaultRollupWindowDuration
}

// EffectiveGroupBy returns GroupBy or defaults to [RollupGroupByWorkload].
func (r *RollupSpec) EffectiveGroupBy() []RollupGroupBy {
	if r == nil || len(r.GroupBy) == 0 {
		return []RollupGroupBy{RollupGroupByWorkload}
	}
	return slices.Clone(r.GroupBy)
}

// EffectiveRetentionPeriod returns RetentionPeriod; nil defaults to 720h, while explicit <= 0 disables TTL cleanup.
func (r *RollupSpec) EffectiveRetentionPeriod() time.Duration {
	if r == nil || r.RetentionPeriod == nil {
		return DefaultRollupRetentionPeriod
	}
	return r.RetentionPeriod.Duration
}

// DimensionExtractorSpec configures declarative metadata propagation into ResourceUsage.status.dimensions.
type DimensionExtractorSpec struct {
	// NamespaceLabels lists label keys copied from the tenant Namespace.
	// +optional
	NamespaceLabels []string `json:"namespaceLabels,omitempty"`

	// NamespaceAnnotations lists annotation keys copied from the tenant Namespace.
	// +optional
	NamespaceAnnotations []string `json:"namespaceAnnotations,omitempty"`

	// ResourceLabels lists label keys copied from the metered resource
	// (overrides NamespaceLabels on key collision).
	// +optional
	ResourceLabels []string `json:"resourceLabels,omitempty"`

	// ResourceAnnotations lists annotation keys copied from the metered resource.
	// +optional
	ResourceAnnotations []string `json:"resourceAnnotations,omitempty"`

	// NodeLabels lists label keys copied from the scheduled Node of a Pod or a metered Node
	// (for example, node.kubernetes.io/instance-type or nvidia.com/gpu.product).
	// +optional
	NodeLabels []string `json:"nodeLabels,omitempty"`

	// WorkloadLabels lists label keys copied from the resolved root workload object.
	// +optional
	WorkloadLabels []string `json:"workloadLabels,omitempty"`

	// WorkloadAnnotations lists annotation keys copied from the resolved root workload object.
	// +optional
	WorkloadAnnotations []string `json:"workloadAnnotations,omitempty"`

	// BuiltinFields lists built-in Kubernetes resource fields to extract as dimensions
	// (supported values: priorityClassName, runtimeClassName, qosClass, nodeName).
	// +optional
	BuiltinFields []string `json:"builtinFields,omitempty"`

	// KeyAliases renames extracted dimension keys (map[sourceKey]targetKey) before storing in status.dimensions.
	// +optional
	KeyAliases map[string]string `json:"keyAliases,omitempty"`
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

	// LabelSelector filters target workload resources by labels.
	// +optional
	LabelSelector *metav1.LabelSelector `json:"labelSelector,omitempty"`

	// ResourceTypes restricts metered resource kinds.
	// Defaults to ["Pod", "PersistentVolumeClaim"] when empty.
	// +optional
	ResourceTypes []MeteredResourceKind `json:"resourceTypes,omitempty"`
}

// ResourceMeterSpec defines the desired cluster-wide metering policy.
// +kubebuilder:validation:XValidation:rule="(!has(oldSelf.windowDuration) && !has(self.windowDuration)) || (has(oldSelf.windowDuration) && has(self.windowDuration) && duration(self.windowDuration) == duration(oldSelf.windowDuration))",message="windowDuration is immutable once set"
type ResourceMeterSpec struct {
	// Selector defines which tenant namespaces and workload resources to meter.
	// +optional
	Selector ResourceSelector `json:"selector,omitempty"`

	// Paused suspends periodic reconciliation and metering sweeps for this ResourceMeter when true.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// ArchiveNamespace optionally routes created ResourceUsage and ResourceUsageSummary records
	// into a central archive Namespace instead of each source tenant Namespace.
	// +optional
	ArchiveNamespace string `json:"archiveNamespace,omitempty"`

	// WindowDuration is the deterministic UTC bucket size (for example "1h", "15m").
	// +optional
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('24h')",message="windowDuration must be between 1m and 24h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// CollectionInterval is the periodic watermark advancement interval for running resources.
	// +optional
	// +kubebuilder:default="1m"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('10s')",message="collectionInterval must be at least 10s"
	CollectionInterval *metav1.Duration `json:"collectionInterval,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsage records are kept before TTL deletion.
	// Set to "0s" to disable automatic deletion.
	// +optional
	// +kubebuilder:default="168h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="retentionPeriod must be non-negative"
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`

	// PodPolicy configures Pod start trigger, resource calculation mode, overhead, and DRA claims.
	// +optional
	PodPolicy PodMeteringPolicy `json:"podPolicy,omitempty"`

	// NodeMetering configures cluster Node metering and tenant attribution.
	// +optional
	NodeMetering *NodeMeteringPolicy `json:"nodeMetering,omitempty"`

	// Dimensions configures generic metadata extraction from Namespace, Resource, Workload, and Node.
	// +optional
	Dimensions DimensionExtractorSpec `json:"dimensions,omitempty"`

	// Export configures external sinks and deletion hold policy for sealed usage records.
	// +optional
	Export *ExportSpec `json:"export,omitempty"`

	// Rollup configures periodic aggregation into ResourceUsageSummary records.
	// +optional
	Rollup *RollupSpec `json:"rollup,omitempty"`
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

// MetersKind reports whether kind is enabled by Selector.ResourceTypes
// (empty defaults to Pod and PersistentVolumeClaim only).
func (s *ResourceMeterSpec) MetersKind(kind MeteredResourceKind) bool {
	if len(s.Selector.ResourceTypes) == 0 {
		return kind == MeteredKindPod || kind == MeteredKindPVC
	}
	return slices.Contains(s.Selector.ResourceTypes, kind)
}

// ResourceMeterStatus defines the observed state of ResourceMeter.
type ResourceMeterStatus struct {
	// ObservedNamespaces records the count of active tenant Namespaces matched in the latest reconcile.
	// +optional
	ObservedNamespaces int32 `json:"observedNamespaces,omitempty"`

	// ObservedResources records the total count of metered live resources observed in the latest reconcile.
	// +optional
	ObservedResources int32 `json:"observedResources,omitempty"`

	// OverlappingMeters lists names of other ResourceMeters whose selectors overlap with this policy.
	// +optional
	OverlappingMeters []string `json:"overlappingMeters,omitempty"`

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
// +kubebuilder:printcolumn:name="Paused",type="boolean",JSONPath=".spec.paused"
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
