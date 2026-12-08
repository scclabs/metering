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
	MaxWindowDuration            = 24 * time.Hour
	MaxRollupWindowDuration      = 720 * time.Hour
	DefaultRetentionPeriod       = 168 * time.Hour
	DefaultTenantNamespaceLabel  = "metering.scclabs.dev/tenant-namespace"
	DefaultExportMaxHoldPeriod   = 24 * time.Hour
	DefaultRollupWindowDuration  = 24 * time.Hour
	DefaultRollupRetentionPeriod = 720 * time.Hour
)

// ProtectedSystemNamespaces are never metered, even when listed explicitly in Selector.Namespaces.
// The controller additionally protects its own Namespace (POD_NAMESPACE) at runtime.
var ProtectedSystemNamespaces = []string{
	"kube-system",
	"kube-public",
	"kube-node-lease",
	"metering-system",
}

// LedgerMode selects which ledger objects are persisted into etcd when windows are sealed.
// +kubebuilder:validation:Enum=PerResourceOnSeal;SummaryOnly;StreamOnly
type LedgerMode string

const (
	// LedgerModePerResourceOnSeal persists one sealed ResourceUsage per resource and window (default).
	// Mid-window integration happens in memory with zero etcd writes.
	LedgerModePerResourceOnSeal LedgerMode = "PerResourceOnSeal"
	// LedgerModeSummaryOnly persists only ResourceUsageSummary records; per-resource
	// windows are streamed to export sinks.
	LedgerModeSummaryOnly LedgerMode = "SummaryOnly"
	// LedgerModeStreamOnly persists no ledger objects; sealed windows are streamed to export sinks only.
	LedgerModeStreamOnly LedgerMode = "StreamOnly"
)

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

// ExportCompression selects the payload compression for object storage sinks.
// +kubebuilder:validation:Enum=none;gzip
type ExportCompression string

const (
	ExportCompressionNone ExportCompression = "none"
	ExportCompressionGzip ExportCompression = "gzip"
)

// SecretRef references a Kubernetes Secret in the controller's own Namespace.
// Cross-namespace references are intentionally unsupported: the controller can only read
// Secrets in its own Namespace through a Namespaced Role.
type SecretRef struct {
	// Name of the Secret in the controller Namespace.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// WebhookSinkSpec configures HTTP webhook export for sealed usage records.
type WebhookSinkSpec struct {
	// URL is the target HTTPS endpoint receiving exported records. Plain http:// URLs are
	// rejected at runtime unless the controller runs with --export-allow-insecure-http.
	// +required
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="self.startsWith('https://') || self.startsWith('http://')",message="url must use the https:// (or explicitly allowed http://) scheme"
	URL string `json:"url"`

	// Format selects the payload serialization format (json, cloudevents, or focus).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`

	// Headers specifies additional static, non-sensitive HTTP headers sent with each request.
	// Credential, routing and cloud-metadata headers (Authorization, Proxy-Authorization, Cookie,
	// Host, Metadata*, X-Amz-*, X-Aws-*, X-Google-*, X-Metering-Signature) are rejected.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k.lowerAscii() in ['authorization', 'proxy-authorization', 'cookie', 'set-cookie', 'host', 'x-metering-signature', 'x-forwarded-for', 'x-forwarded-host']) && !k.lowerAscii().startsWith('metadata') && !k.lowerAscii().startsWith('x-amz-') && !k.lowerAscii().startsWith('x-aws-') && !k.lowerAscii().startsWith('x-google-'))",message="headers must not set credential, routing, or cloud metadata headers"
	Headers map[string]string `json:"headers,omitempty"`

	// SecretRef optionally references a Secret (in the controller Namespace) providing
	// the bearerToken and/or hmacSecret keys.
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

	// SecretRef references a Secret (in the controller Namespace) providing the
	// accessKeyId, secretAccessKey, and optional sessionToken keys.
	// +required
	SecretRef SecretRef `json:"secretRef"`

	// Compression selects the object payload compression (none or gzip; defaults to none).
	// gzip-compressed objects use a ".gz" key suffix and Content-Encoding: gzip.
	// +optional
	// +kubebuilder:default="none"
	Compression ExportCompression `json:"compression,omitempty"`

	// Timeout overrides the S3 HTTP PUT timeout.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// FileSinkSpec configures local directory JSONL export for sealed usage records.
// The sink is disabled unless the controller runs with --export-file-root; Directory is
// resolved inside that root through an os.Root sandbox.
type FileSinkSpec struct {
	// Directory is the relative sub-directory under --export-file-root where partitioned JSONL files are written.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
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
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="exportMaxHoldPeriod must be non-negative"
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

// RollupGroupBy defines grouping keys when aggregating sealed windows into ResourceUsageSummary.
// Summaries are always scoped to the tenant Namespace; an empty list yields one summary per Namespace.
// +kubebuilder:validation:Enum=Workload;ResourceKind
type RollupGroupBy string

const (
	RollupGroupByWorkload     RollupGroupBy = "Workload"
	RollupGroupByResourceKind RollupGroupBy = "ResourceKind"
)

// RollupSpec configures periodic aggregation of closed ResourceUsage records into ResourceUsageSummary.
type RollupSpec struct {
	// Enabled enables rollup aggregation into ResourceUsageSummary records.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// WindowDuration is the rollup UTC bucket size (defaults to 24h). It must be a whole multiple of
	// the ResourceMeter windowDuration and between 1m and 720h.
	// +optional
	// +kubebuilder:default="24h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('720h')",message="rollup.windowDuration must be between 1m and 720h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// GroupBy defines the keys used to group sealed windows inside each tenant Namespace
	// (defaults to ["Workload"]; an explicit empty list produces one summary per Namespace).
	// +optional
	// +kubebuilder:default={"Workload"}
	// +listType=set
	GroupBy []RollupGroupBy `json:"groupBy"`

	// DimensionKeys restricts which dimension keys are propagated into ResourceUsageSummary records.
	// +optional
	DimensionKeys []string `json:"dimensionKeys,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsageSummary records are kept before TTL deletion
	// (defaults to 720h; set to "0s" to disable automatic deletion).
	// +optional
	// +kubebuilder:default="720h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="rollup.retentionPeriod must be non-negative"
	RetentionPeriod *metav1.Duration `json:"retentionPeriod,omitempty"`
}

// EffectiveWindowDuration returns WindowDuration clamped to [MinWindowDuration, MaxRollupWindowDuration]
// or DefaultRollupWindowDuration (24h).
func (r *RollupSpec) EffectiveWindowDuration() time.Duration {
	if r != nil && r.WindowDuration != nil && r.WindowDuration.Duration > 0 {
		return min(max(r.WindowDuration.Truncate(time.Second), MinWindowDuration), MaxRollupWindowDuration)
	}
	return DefaultRollupWindowDuration
}

// EffectiveGroupBy returns GroupBy; nil defaults to [RollupGroupByWorkload] while an explicit
// empty list means Namespace-level summaries. Unknown values are dropped and duplicates removed.
func (r *RollupSpec) EffectiveGroupBy() []RollupGroupBy {
	if r == nil || r.GroupBy == nil {
		return []RollupGroupBy{RollupGroupByWorkload}
	}
	out := make([]RollupGroupBy, 0, 2)
	for _, g := range []RollupGroupBy{RollupGroupByWorkload, RollupGroupByResourceKind} {
		if slices.Contains(r.GroupBy, g) {
			out = append(out, g)
		}
	}
	return out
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
	// ProtectedSystemNamespaces and the controller Namespace are never metered, even if listed here.
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// ExcludeNamespaces skips additional unmanaged Namespaces. The protected system Namespaces
	// (kube-system, kube-public, kube-node-lease, metering-system and the controller Namespace)
	// are always excluded regardless of this list.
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
// +kubebuilder:validation:XValidation:rule="!has(self.rollup) || !has(self.rollup.windowDuration) || duration(self.rollup.windowDuration).getSeconds() % (has(self.windowDuration) ? duration(self.windowDuration).getSeconds() : 3600) == 0",message="rollup.windowDuration must be a whole multiple of windowDuration"
// +kubebuilder:validation:XValidation:rule="!has(self.ledgerMode) || self.ledgerMode != 'SummaryOnly' || (has(self.rollup) && has(self.rollup.enabled) && self.rollup.enabled)",message="ledgerMode SummaryOnly requires rollup.enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.ledgerMode) || self.ledgerMode != 'StreamOnly' || (has(self.export) && (has(self.export.webhook) || has(self.export.s3) || has(self.export.file)))",message="ledgerMode StreamOnly requires at least one export sink"
type ResourceMeterSpec struct {
	// Selector defines which tenant namespaces and workload resources to meter.
	// +optional
	Selector ResourceSelector `json:"selector,omitempty"`

	// Paused suspends metering for this ResourceMeter when true. Accrual stops at the pause time,
	// while already open windows are still sealed at their normal UTC boundary. Accrual resumes at the
	// time the meter is unpaused.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// WindowDuration is the deterministic UTC bucket size (for example "1h", "15m"). It must divide
	// 24h evenly so bucket boundaries are globally aligned to UTC midnight.
	// +optional
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('24h')",message="windowDuration must be between 1m and 24h"
	// +kubebuilder:validation:XValidation:rule="duration(self).getSeconds() > 0 && 86400 % duration(self).getSeconds() == 0",message="windowDuration must evenly divide 24h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// LedgerMode selects which ledger objects are persisted into etcd when windows are sealed:
	// PerResourceOnSeal (default), SummaryOnly (requires rollup), or StreamOnly (requires export sinks).
	// +optional
	// +kubebuilder:default="PerResourceOnSeal"
	LedgerMode LedgerMode `json:"ledgerMode,omitempty"`

	// RetentionPeriod defines how long closed ResourceUsage records are kept before TTL deletion.
	// Set to "0s" to disable automatic deletion. Changes apply to existing records immediately.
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
	// Only the label/annotation keys listed here are retained in the controller's informer caches.
	// +optional
	Dimensions DimensionExtractorSpec `json:"dimensions,omitempty"`

	// Export configures external sinks and deletion hold policy for sealed usage records.
	// +optional
	Export *ExportSpec `json:"export,omitempty"`

	// Rollup configures aggregation of sealed windows into ResourceUsageSummary records.
	// +optional
	Rollup *RollupSpec `json:"rollup,omitempty"`
}

// EffectiveWindowDuration returns WindowDuration when it is within [1m, 24h] and divides 24h evenly,
// otherwise DefaultWindowDuration (1h). CRD validation rejects invalid values up front; this guard keeps
// in-memory callers deterministic.
func (s *ResourceMeterSpec) EffectiveWindowDuration() time.Duration {
	if s.WindowDuration != nil {
		d := s.WindowDuration.Truncate(time.Second)
		if d >= MinWindowDuration && d <= MaxWindowDuration && MaxWindowDuration%d == 0 {
			return d
		}
	}
	return DefaultWindowDuration
}

// EffectiveLedgerMode returns LedgerMode or defaults to LedgerModePerResourceOnSeal.
func (s *ResourceMeterSpec) EffectiveLedgerMode() LedgerMode {
	switch s.LedgerMode {
	case LedgerModeSummaryOnly, LedgerModeStreamOnly:
		return s.LedgerMode
	default:
		return LedgerModePerResourceOnSeal
	}
}

// RollupEnabled reports whether rollup summaries are enabled.
func (s *ResourceMeterSpec) RollupEnabled() bool {
	return s.Rollup != nil && s.Rollup.Enabled
}

// PersistsResourceUsage reports whether sealed per-resource windows are persisted as ResourceUsage objects.
func (s *ResourceMeterSpec) PersistsResourceUsage() bool {
	return s.EffectiveLedgerMode() == LedgerModePerResourceOnSeal
}

// PersistsSummaries reports whether ResourceUsageSummary objects are persisted.
func (s *ResourceMeterSpec) PersistsSummaries() bool {
	return s.RollupEnabled() && s.EffectiveLedgerMode() != LedgerModeStreamOnly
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

// ShardStatus reports the progress of one controller shard for a ResourceMeter.
type ShardStatus struct {
	// Index is the shard index (0-based) that owns this entry.
	// +required
	// +kubebuilder:validation:Minimum=0
	Index int32 `json:"index"`

	// SettledWindowEnd is the monotonic watermark up to which every window has been sealed by this shard.
	// Windows ending at or before this time are never rebuilt after a restart.
	// +optional
	SettledWindowEnd *metav1.Time `json:"settledWindowEnd,omitempty"`

	// ObservedNamespaces records the count of tenant Namespaces matched by this shard.
	// +optional
	ObservedNamespaces int32 `json:"observedNamespaces,omitempty"`

	// ObservedResources records the count of resources currently tracked in memory by this shard.
	// +optional
	ObservedResources int32 `json:"observedResources,omitempty"`

	// LastSyncTime is when this shard last sealed windows or resynchronized the policy.
	// +optional
	LastSyncTime *metav1.Time `json:"lastSyncTime,omitempty"`
}

// ResourceMeterStatus defines the observed state of ResourceMeter.
type ResourceMeterStatus struct {
	// ObservedGeneration is the most recent metadata.generation processed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ObservedNamespaces records the total count of tenant Namespaces matched across all shards.
	// +optional
	ObservedNamespaces int32 `json:"observedNamespaces,omitempty"`

	// ObservedResources records the total count of tracked resources across all shards.
	// +optional
	ObservedResources int32 `json:"observedResources,omitempty"`

	// Shards reports per-shard progress and settled watermarks.
	// +listType=map
	// +listMapKey=index
	// +optional
	Shards []ShardStatus `json:"shards,omitempty"`

	// OverlappingMeters lists names of other ResourceMeters whose selectors overlap with this policy.
	// +optional
	OverlappingMeters []string `json:"overlappingMeters,omitempty"`

	// LastSyncTime is when any shard last updated this status.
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
// +kubebuilder:printcolumn:name="Ledger",type="string",JSONPath=".spec.ledgerMode"
// +kubebuilder:printcolumn:name="Retention",type="string",JSONPath=".spec.retentionPeriod"
// +kubebuilder:printcolumn:name="Paused",type="boolean",JSONPath=".spec.paused"
// +kubebuilder:printcolumn:name="Namespaces",type="integer",JSONPath=".status.observedNamespaces"
// +kubebuilder:printcolumn:name="Resources",type="integer",JSONPath=".status.observedResources"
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
