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
// +kubebuilder:validation:Enum=Pod;PersistentVolumeClaim;VolumeSnapshot;Service;Node;ResourceQuota;Gateway
type MeteredResourceKind string

const (
	MeteredKindPod            MeteredResourceKind = "Pod"
	MeteredKindPVC            MeteredResourceKind = "PersistentVolumeClaim"
	MeteredKindVolumeSnapshot MeteredResourceKind = "VolumeSnapshot"
	MeteredKindService        MeteredResourceKind = "Service"
	MeteredKindNode           MeteredResourceKind = "Node"
	MeteredKindResourceQuota  MeteredResourceKind = "ResourceQuota"
	MeteredKindGateway        MeteredResourceKind = "Gateway"

	DefaultWindowDuration        = time.Hour
	MinWindowDuration            = time.Minute
	MaxWindowDuration            = time.Hour * 24
	MaxRollupWindowDuration      = 720 * time.Hour
	DefaultRetentionPeriod       = 168 * time.Hour
	DefaultTenantNamespaceLabel  = "metering.scclabs.dev/tenant-namespace"
	DefaultExportMaxHoldPeriod   = 24 * time.Hour
	DefaultRollupWindowDuration  = 24 * time.Hour
	DefaultRollupRetentionPeriod = 720 * time.Hour

	// LabelExportSecret must be set to "true" on any Secret in the controller Namespace
	// referenced by a ResourceMeter export sink (credential, CA, or mTLS Secret).
	LabelExportSecret = "metering.scclabs.dev/export-secret"
	// AnnotationAllowedMeters optionally restricts a Secret to a comma-separated list of ResourceMeter names.
	AnnotationAllowedMeters = "metering.scclabs.dev/allowed-meters"
	// AnnotationAllowedHosts optionally restricts a Secret to a comma-separated list of sink hostnames.
	AnnotationAllowedHosts = "metering.scclabs.dev/allowed-hosts"
)

// AllMeteredResourceKinds is the canonical list of every MeteredResourceKind supported by the API.
var AllMeteredResourceKinds = []MeteredResourceKind{
	MeteredKindPod,
	MeteredKindPVC,
	MeteredKindVolumeSnapshot,
	MeteredKindService,
	MeteredKindNode,
	MeteredKindResourceQuota,
	MeteredKindGateway,
}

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

// ResourceFilterSpec filters which resource names (including extended/device resources) are metered on Pods.
type ResourceFilterSpec struct {
	// IncludePrefixes restricts metering to resources matching at least one prefix or exact name when non-empty.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	IncludePrefixes []string `json:"includePrefixes,omitempty"`

	// ExcludePrefixes skips resources matching any prefix or exact name (takes precedence over IncludePrefixes).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	ExcludePrefixes []string `json:"excludePrefixes,omitempty"`
}

// PodMeteringPolicy configures Pod lifecycle, resource calculation, overhead, DRA devices, and resource filters.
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

	// ResourceFilter optionally includes or excludes Pod resource names by prefix or exact match.
	// +optional
	ResourceFilter *ResourceFilterSpec `json:"resourceFilter,omitempty"`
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
// +kubebuilder:validation:Enum=json;cloudevents;focus;parquet;csv
type ExportFormat string

const (
	ExportFormatJSON        ExportFormat = "json"
	ExportFormatCloudEvents ExportFormat = "cloudevents"
	ExportFormatFOCUS       ExportFormat = "focus"
	ExportFormatParquet     ExportFormat = "parquet"
	ExportFormatCSV         ExportFormat = "csv"
)

// ExportCompression selects the payload compression for object storage and streaming sinks.
// +kubebuilder:validation:Enum=none;gzip;zstd;snappy
type ExportCompression string

const (
	ExportCompressionNone   ExportCompression = "none"
	ExportCompressionGzip   ExportCompression = "gzip"
	ExportCompressionZstd   ExportCompression = "zstd"
	ExportCompressionSnappy ExportCompression = "snappy"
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
	// +kubebuilder:validation:XValidation:rule="self in ['json', 'cloudevents', 'focus']",message="webhook format must be json, cloudevents, or focus"
	Format ExportFormat `json:"format,omitempty"`

	// Headers specifies additional static, non-sensitive HTTP headers sent with each request.
	// Credential, framing, routing and cloud-metadata headers (Authorization, Proxy-Authorization,
	// Cookie, Set-Cookie, Host, Forwarded, X-Real-IP, True-Client-IP, CF-Connecting-IP,
	// X-Original-URL, X-Rewrite-URL, X-Forwarded-*, Proxy-*, Metadata*, X-Amz-*, X-Aws-*,
	// X-Google-*, X-Azure-*, Content-Length, Content-Type, Content-Encoding, Content-MD5,
	// Accept-Encoding, Transfer-Encoding, Connection, Upgrade, TE, X-Metering-Signature,
	// X-Metering-Timestamp) are rejected.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k.trim().lowerAscii() in ['authorization', 'proxy-authorization', 'cookie', 'set-cookie', 'host', 'x-metering-signature', 'x-metering-timestamp', 'forwarded', 'x-real-ip', 'true-client-ip', 'cf-connecting-ip', 'x-original-url', 'x-rewrite-url', 'content-length', 'transfer-encoding', 'connection', 'upgrade', 'te', 'content-type', 'content-encoding', 'content-md5', 'accept-encoding']) && !k.trim().lowerAscii().startsWith('x-forwarded-') && !k.trim().lowerAscii().startsWith('proxy-') && !k.trim().lowerAscii().startsWith('metadata') && !k.trim().lowerAscii().startsWith('x-amz-') && !k.trim().lowerAscii().startsWith('x-aws-') && !k.trim().lowerAscii().startsWith('x-google-') && !k.trim().lowerAscii().startsWith('x-azure-'))",message="headers must not set credential, framing, routing, or cloud metadata headers"
	Headers map[string]string `json:"headers,omitempty"`

	// SecretRef optionally references an Opaque Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing bearerToken and/or hmacSecret keys.
	// When hmacSecret is set, requests include X-Metering-Timestamp (Unix seconds) and
	// X-Metering-Signature: sha256=<hex(HMAC-SHA256(hmacSecret, "<timestamp>.<raw-body>"))>.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`

	// CASecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing a PEM CA bundle under key "ca.crt".
	// +optional
	CASecretRef *SecretRef `json:"caSecretRef,omitempty"`

	// TLSSecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing mTLS client certificate "tls.crt" and "tls.key".
	// +optional
	TLSSecretRef *SecretRef `json:"tlsSecretRef,omitempty"`

	// Timeout overrides the HTTP request timeout (must be > 0s and <= 5m).
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('5m')",message="timeout must be greater than 0s and at most 5m"
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// InsecureSkipVerify skips TLS certificate verification when true.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// S3WebIdentitySpec configures keyless S3 authentication via AWS STS AssumeRoleWithWebIdentity
// using a Kubernetes projected ServiceAccount JWT mounted under /var/run/secrets/.
type S3WebIdentitySpec struct {
	// RoleARN is the IAM Role ARN to assume via STS AssumeRoleWithWebIdentity.
	// +required
	// +kubebuilder:validation:MinLength=20
	// +kubebuilder:validation:MaxLength=2048
	RoleARN string `json:"roleARN"`

	// TokenFile is the path under /var/run/secrets/ containing a dedicated projected ServiceAccount
	// JWT (the controller's own Kubernetes API token path /var/run/secrets/kubernetes.io/serviceaccount/
	// is forbidden). Defaults to /var/run/secrets/eks.amazonaws.com/serviceaccount/token when omitted.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self == '' || (self.startsWith('/var/run/secrets/') && !self.split('/').exists(p, p == '..') && self != '/var/run/secrets/kubernetes.io/serviceaccount' && !self.startsWith('/var/run/secrets/kubernetes.io/serviceaccount/'))",message="tokenFile must be inside /var/run/secrets/ without '..' and must not reference /var/run/secrets/kubernetes.io/serviceaccount/"
	TokenFile string `json:"tokenFile,omitempty"`

	// STSEndpoint optionally overrides the STS endpoint URL (defaults to https://sts.<region>.amazonaws.com).
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="self == '' || self.startsWith('https://') || self.startsWith('http://')",message="stsEndpoint must use https:// (or explicitly allowed http://)"
	STSEndpoint string `json:"stsEndpoint,omitempty"`

	// RoleSessionName optionally sets the STS session name (defaults to "metering-controller").
	// +optional
	// +kubebuilder:validation:MaxLength=64
	RoleSessionName string `json:"roleSessionName,omitempty"`
}

// S3SinkSpec configures S3-compatible object storage export for sealed usage records.
// +kubebuilder:validation:XValidation:rule="(has(self.secretRef) ? 1 : 0) + (has(self.webIdentity) ? 1 : 0) == 1",message="s3 sink must configure exactly one of secretRef or webIdentity"
// +kubebuilder:validation:XValidation:rule="!has(self.compression) || self.compression in ['none', 'gzip'] || (has(self.format) && self.format == 'parquet')",message="zstd and snappy compression on s3 sink require format: parquet"
type S3SinkSpec struct {
	// Endpoint is the optional custom S3 endpoint URL (for example MinIO or Ceph RGW).
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="self == '' || self.startsWith('https://') || self.startsWith('http://')",message="endpoint must use https:// (or explicitly allowed http://)"
	Endpoint string `json:"endpoint,omitempty"`

	// Region specifies the AWS/S3 region used for SigV4 signing.
	// +optional
	Region string `json:"region,omitempty"`

	// Bucket is the destination S3 bucket name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Bucket string `json:"bucket"`

	// Prefix is an optional key prefix prepended to exported object keys.
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// UsePathStyle enables path-style S3 addressing instead of virtual-hosted-style URLs.
	// +optional
	UsePathStyle bool `json:"usePathStyle,omitempty"`

	// Format selects the payload serialization format (json, cloudevents, focus, parquet, or csv).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`

	// SecretRef references an Opaque Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing accessKeyId, secretAccessKey,
	// and optional sessionToken keys. Mutually exclusive with webIdentity.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`

	// WebIdentity configures keyless STS AssumeRoleWithWebIdentity authentication for S3.
	// Mutually exclusive with secretRef.
	// +optional
	WebIdentity *S3WebIdentitySpec `json:"webIdentity,omitempty"`

	// CASecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing a PEM CA bundle under key "ca.crt".
	// +optional
	CASecretRef *SecretRef `json:"caSecretRef,omitempty"`

	// TLSSecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing mTLS client certificate "tls.crt" and "tls.key".
	// +optional
	TLSSecretRef *SecretRef `json:"tlsSecretRef,omitempty"`

	// Compression selects the object payload compression (none, gzip, zstd, or snappy;
	// zstd and snappy are supported only with format: parquet).
	// +optional
	// +kubebuilder:default="none"
	Compression ExportCompression `json:"compression,omitempty"`

	// Timeout overrides the S3 HTTP PUT timeout (must be > 0s and <= 5m).
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('5m')",message="timeout must be greater than 0s and at most 5m"
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// InsecureSkipVerify skips TLS certificate verification when true (testing only; prefer caSecretRef).
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// FileSinkSpec configures local directory export for sealed usage records.
// The sink is disabled unless the controller runs with --export-file-root; Directory is
// resolved inside that root through an os.Root sandbox.
// +kubebuilder:validation:XValidation:rule="!has(self.compression) || self.compression in ['none', 'gzip'] || (has(self.format) && self.format == 'parquet')",message="zstd and snappy compression on file sink require format: parquet"
type FileSinkSpec struct {
	// Directory is the relative sub-directory under --export-file-root where partitioned files are written.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('/') && !self.split('/').exists(p, p == '..')",message="directory must be a relative path without '..'"
	Directory string `json:"directory"`

	// Format selects the payload serialization format (json, cloudevents, focus, parquet, or csv).
	// +optional
	// +kubebuilder:default="json"
	Format ExportFormat `json:"format,omitempty"`

	// Compression selects optional payload compression (none, gzip, zstd, snappy;
	// zstd and snappy are supported only with format: parquet).
	// +optional
	// +kubebuilder:default="none"
	Compression ExportCompression `json:"compression,omitempty"`
}

// OTLPSinkSpec configures OpenTelemetry OTLP/HTTP Logs export for sealed usage records.
type OTLPSinkSpec struct {
	// Endpoint is the target OTLP/HTTP logs endpoint URL (for example https://otel-collector:4318/v1/logs).
	// +required
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="self.startsWith('https://') || self.startsWith('http://')",message="endpoint must use the https:// (or explicitly allowed http://) scheme"
	Endpoint string `json:"endpoint"`

	// Headers specifies additional static, non-sensitive HTTP headers sent with each request.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k.trim().lowerAscii() in ['authorization', 'proxy-authorization', 'cookie', 'set-cookie', 'host', 'x-metering-signature', 'x-metering-timestamp', 'forwarded', 'x-real-ip', 'true-client-ip', 'cf-connecting-ip', 'x-original-url', 'x-rewrite-url', 'content-length', 'transfer-encoding', 'connection', 'upgrade', 'te', 'content-type', 'content-encoding', 'content-md5', 'accept-encoding']) && !k.trim().lowerAscii().startsWith('x-forwarded-') && !k.trim().lowerAscii().startsWith('proxy-') && !k.trim().lowerAscii().startsWith('metadata') && !k.trim().lowerAscii().startsWith('x-amz-') && !k.trim().lowerAscii().startsWith('x-aws-') && !k.trim().lowerAscii().startsWith('x-google-') && !k.trim().lowerAscii().startsWith('x-azure-'))",message="headers must not set credential, framing, routing, or cloud metadata headers"
	Headers map[string]string `json:"headers,omitempty"`

	// SecretRef optionally references an Opaque Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing bearerToken.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`

	// CASecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing a PEM CA bundle under key "ca.crt".
	// +optional
	CASecretRef *SecretRef `json:"caSecretRef,omitempty"`

	// TLSSecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing mTLS client certificate "tls.crt" and "tls.key".
	// +optional
	TLSSecretRef *SecretRef `json:"tlsSecretRef,omitempty"`

	// Compression selects HTTP request body compression (none or gzip; defaults to gzip).
	// +optional
	// +kubebuilder:default="gzip"
	// +kubebuilder:validation:XValidation:rule="self in ['none', 'gzip']",message="otlp compression must be none or gzip"
	Compression ExportCompression `json:"compression,omitempty"`

	// Timeout overrides the HTTP request timeout (must be > 0s and <= 5m).
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('5m')",message="timeout must be greater than 0s and at most 5m"
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// InsecureSkipVerify skips TLS certificate verification when true.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`
}

// KafkaSASLMechanism selects the SASL authentication mechanism for Kafka brokers.
// +kubebuilder:validation:Enum=NONE;PLAIN;SCRAM-SHA-256;SCRAM-SHA-512
type KafkaSASLMechanism string

const (
	KafkaSASLNone        KafkaSASLMechanism = "NONE"
	KafkaSASLPlain       KafkaSASLMechanism = "PLAIN"
	KafkaSASLSCRAMSHA256 KafkaSASLMechanism = "SCRAM-SHA-256"
	KafkaSASLSCRAMSHA512 KafkaSASLMechanism = "SCRAM-SHA-512"
)

// KafkaSinkSpec configures Apache Kafka / Redpanda streaming export for sealed usage records.
type KafkaSinkSpec struct {
	// Brokers lists bootstrap broker host:port addresses.
	// +required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Brokers []string `json:"brokers"`

	// Topic is the target Kafka topic receiving serialized metering records.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=249
	Topic string `json:"topic"`

	// Format selects the record serialization format (json, cloudevents, or focus).
	// +optional
	// +kubebuilder:default="json"
	// +kubebuilder:validation:XValidation:rule="self in ['json', 'cloudevents', 'focus']",message="kafka format must be json, cloudevents, or focus"
	Format ExportFormat `json:"format,omitempty"`

	// Compression selects Kafka batch compression (none, gzip, zstd, snappy; defaults to snappy).
	// +optional
	// +kubebuilder:default="snappy"
	Compression ExportCompression `json:"compression,omitempty"`

	// TLS enables TLS transport encryption to Kafka brokers.
	// +optional
	TLS bool `json:"tls,omitempty"`

	// InsecureSkipVerify skips TLS certificate verification when TLS is true.
	// +optional
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty"`

	// SASLMechanism selects SASL authentication (NONE, PLAIN, SCRAM-SHA-256, SCRAM-SHA-512).
	// +optional
	// +kubebuilder:default="NONE"
	SASLMechanism KafkaSASLMechanism `json:"saslMechanism,omitempty"`

	// SecretRef references an Opaque Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing saslUsername and saslPassword.
	// +optional
	SecretRef *SecretRef `json:"secretRef,omitempty"`

	// CASecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing a PEM CA bundle under key "ca.crt".
	// +optional
	CASecretRef *SecretRef `json:"caSecretRef,omitempty"`

	// TLSSecretRef optionally references a Secret (in the controller Namespace, labeled
	// metering.scclabs.dev/export-secret=true) providing mTLS client certificate "tls.crt" and "tls.key".
	// +optional
	TLSSecretRef *SecretRef `json:"tlsSecretRef,omitempty"`

	// Timeout overrides the Kafka produce timeout (must be > 0s and <= 5m).
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('5m')",message="timeout must be greater than 0s and at most 5m"
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// NamedExportSinkSpec declares a named export destination with optional record-type filtering.
// +kubebuilder:validation:XValidation:rule="(has(self.webhook) ? 1 : 0) + (has(self.s3) ? 1 : 0) + (has(self.file) ? 1 : 0) + (has(self.otlp) ? 1 : 0) + (has(self.kafka) ? 1 : 0) == 1",message="each named sink must configure exactly one of webhook, s3, file, otlp, or kafka"
type NamedExportSinkSpec struct {
	// Name uniquely identifies this sink inside the ResourceMeter and is recorded in status.exportedSinks.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	Name string `json:"name"`

	// RecordTypes optionally filters which record types this sink receives ("ResourceUsage", "ResourceUsageSummary").
	// When empty, the sink receives ResourceUsage records (plus ResourceUsageSummary when includeSummaries is true).
	// +optional
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:XValidation:rule="self.all(r, r in ['ResourceUsage', 'ResourceUsageSummary'])",message="recordTypes entries must be ResourceUsage or ResourceUsageSummary"
	RecordTypes []string `json:"recordTypes,omitempty"`

	// Webhook configures an HTTP webhook export sink.
	// +optional
	Webhook *WebhookSinkSpec `json:"webhook,omitempty"`

	// S3 configures an S3-compatible object storage export sink.
	// +optional
	S3 *S3SinkSpec `json:"s3,omitempty"`

	// File configures a local filesystem export sink.
	// +optional
	File *FileSinkSpec `json:"file,omitempty"`

	// OTLP configures an OpenTelemetry OTLP/HTTP logs export sink.
	// +optional
	OTLP *OTLPSinkSpec `json:"otlp,omitempty"`

	// Kafka configures a Kafka/Redpanda streaming export sink.
	// +optional
	Kafka *KafkaSinkSpec `json:"kafka,omitempty"`
}

// ExportSpec configures sinks, window manifests, and retention hold behavior for sealed usage records.
// +kubebuilder:validation:XValidation:rule="!has(self.sinks) || self.sinks.all(a, self.sinks.filter(b, b.name == a.name).size() == 1)",message="export.sinks names must be unique"
// +kubebuilder:validation:XValidation:rule="!has(self.sinks) || self.sinks.all(s, !(s.name == 'webhook' && has(self.webhook)) && !(s.name == 's3' && has(self.s3)) && !(s.name == 'file' && has(self.file)) && !(s.name == 'otlp' && has(self.otlp)) && !(s.name == 'kafka' && has(self.kafka)))",message="export.sinks names must not collide with legacy top-level sink fields"
type ExportSpec struct {
	// Webhook configures an HTTP webhook export sink.
	// Deprecated: prefer spec.export.sinks[].
	// +optional
	Webhook *WebhookSinkSpec `json:"webhook,omitempty"`

	// S3 configures an S3-compatible object storage export sink.
	// Deprecated: prefer spec.export.sinks[].
	// +optional
	S3 *S3SinkSpec `json:"s3,omitempty"`

	// File configures a local filesystem export sink.
	// Deprecated: prefer spec.export.sinks[].
	// +optional
	File *FileSinkSpec `json:"file,omitempty"`

	// OTLP configures an OpenTelemetry OTLP/HTTP logs export sink.
	// Deprecated: prefer spec.export.sinks[].
	// +optional
	OTLP *OTLPSinkSpec `json:"otlp,omitempty"`

	// Kafka configures a Kafka/Redpanda streaming export sink.
	// Deprecated: prefer spec.export.sinks[].
	// +optional
	Kafka *KafkaSinkSpec `json:"kafka,omitempty"`

	// Sinks configures multiple named export sinks with optional per-sink recordType filtering.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	Sinks []NamedExportSinkSpec `json:"sinks,omitempty"`

	// EmitWindowManifest emits a per-shard UTC window reconciliation manifest (record count, resource totals,
	// and batch hashes) to supporting sinks once each window seals.
	// +optional
	EmitWindowManifest bool `json:"emitWindowManifest,omitempty"`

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
	return e.Webhook != nil || e.S3 != nil || e.File != nil || e.OTLP != nil || e.Kafka != nil || len(e.Sinks) > 0
}

// ExportsSummaries reports whether sealed ResourceUsageSummary records should be exported
// (either via includeSummaries: true or via any named sink selecting ResourceUsageSummary).
func (e *ExportSpec) ExportsSummaries() bool {
	if !e.HasSinks() {
		return false
	}
	if e.IncludeSummaries {
		return true
	}
	for i := range e.Sinks {
		if slices.Contains(e.Sinks[i].RecordTypes, "ResourceUsageSummary") {
			return true
		}
	}
	return false
}

// NormalizedSinks returns the unified list of named export sinks, normalizing legacy top-level
// single-sink fields (webhook, s3, file, otlp, kafka) into NamedExportSinkSpec entries before sinks[].
func (e *ExportSpec) NormalizedSinks() []NamedExportSinkSpec {
	if e == nil {
		return nil
	}
	out := make([]NamedExportSinkSpec, 0, len(e.Sinks)+5)
	if e.Webhook != nil {
		out = append(out, NamedExportSinkSpec{Name: "webhook", Webhook: e.Webhook})
	}
	if e.S3 != nil {
		out = append(out, NamedExportSinkSpec{Name: "s3", S3: e.S3})
	}
	if e.File != nil {
		out = append(out, NamedExportSinkSpec{Name: "file", File: e.File})
	}
	if e.OTLP != nil {
		out = append(out, NamedExportSinkSpec{Name: "otlp", OTLP: e.OTLP})
	}
	if e.Kafka != nil {
		out = append(out, NamedExportSinkSpec{Name: "kafka", Kafka: e.Kafka})
	}
	out = append(out, e.Sinks...)
	return out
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
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('720h') && duration(self).getMilliseconds() % 1000 == 0 && (duration(self) + duration('999999ns')).getMilliseconds() == duration(self).getMilliseconds()",message="rollup.windowDuration must be whole seconds between 1m and 720h"
	WindowDuration *metav1.Duration `json:"windowDuration,omitempty"`

	// GroupBy defines the keys used to group sealed windows inside each tenant Namespace
	// (defaults to ["Workload"]; an explicit empty list produces one summary per Namespace).
	// +optional
	// +kubebuilder:default={"Workload"}
	// +listType=set
	GroupBy []RollupGroupBy `json:"groupBy"`

	// GroupByDimensions additionally groups rollup summaries by the values of the specified dimension keys
	// (for example ["instanceType", "storageClassName"]). At most 4 keys are allowed to bound cardinality.
	// +optional
	// +kubebuilder:validation:MaxItems=4
	// +listType=set
	GroupByDimensions []string `json:"groupByDimensions,omitempty"`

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
	// +kubebuilder:validation:MaxItems=64
	NamespaceLabels []string `json:"namespaceLabels,omitempty"`

	// NamespaceAnnotations lists annotation keys copied from the tenant Namespace.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	NamespaceAnnotations []string `json:"namespaceAnnotations,omitempty"`

	// ResourceLabels lists label keys copied from the metered resource
	// (overrides NamespaceLabels on key collision).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	ResourceLabels []string `json:"resourceLabels,omitempty"`

	// ResourceAnnotations lists annotation keys copied from the metered resource.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	ResourceAnnotations []string `json:"resourceAnnotations,omitempty"`

	// NodeLabels lists label keys copied from the scheduled Node of a Pod or a metered Node
	// (for example, node.kubernetes.io/instance-type or nvidia.com/gpu.product).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	NodeLabels []string `json:"nodeLabels,omitempty"`

	// WorkloadLabels lists label keys copied from the resolved root workload object.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	WorkloadLabels []string `json:"workloadLabels,omitempty"`

	// WorkloadAnnotations lists annotation keys copied from the resolved root workload object.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	WorkloadAnnotations []string `json:"workloadAnnotations,omitempty"`

	// BuiltinFields lists built-in Kubernetes resource fields to extract as dimensions
	// (supported values: priorityClassName, runtimeClassName, qosClass, nodeName,
	// schedulerName, serviceAccountName, topologyZone, topologyRegion, instanceType, arch, draDeviceClasses).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	BuiltinFields []string `json:"builtinFields,omitempty"`

	// KeyAliases renames extracted dimension keys (map[sourceKey]targetKey) before storing in status.dimensions.
	// +optional
	// +kubebuilder:validation:MaxProperties=64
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
// +kubebuilder:validation:XValidation:rule="!has(self.rollup) || !has(self.rollup.windowDuration) || (has(self.windowDuration) ? (duration(self.windowDuration).getSeconds() > 0 && duration(self.rollup.windowDuration).getSeconds() % duration(self.windowDuration).getSeconds() == 0) : duration(self.rollup.windowDuration).getSeconds() % 3600 == 0)",message="rollup.windowDuration must be a whole multiple of windowDuration"
// +kubebuilder:validation:XValidation:rule="!has(self.ledgerMode) || self.ledgerMode != 'SummaryOnly' || (has(self.rollup) && has(self.rollup.enabled) && self.rollup.enabled)",message="ledgerMode SummaryOnly requires rollup.enabled"
// +kubebuilder:validation:XValidation:rule="!has(self.ledgerMode) || self.ledgerMode != 'StreamOnly' || (has(self.export) && (has(self.export.webhook) || has(self.export.s3) || has(self.export.file) || has(self.export.otlp) || has(self.export.kafka) || (has(self.export.sinks) && size(self.export.sinks) > 0)))",message="ledgerMode StreamOnly requires at least one export sink"
type ResourceMeterSpec struct {
	// Selector defines which tenant namespaces and workload resources to meter.
	// +optional
	Selector ResourceSelector `json:"selector,omitempty"`

	// Paused suspends metering for this ResourceMeter when true. Accrual stops at the pause time,
	// while already open windows are still sealed at their normal UTC boundary. Accrual resumes at the
	// time the meter is unpaused.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// DryRun runs the in-memory metering engine and reports status/metrics without persisting ledger
	// objects to etcd or sending records to external export sinks.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// WindowDuration is the deterministic UTC bucket size (for example "1h", "15m"). It must divide
	// 24h evenly so bucket boundaries are globally aligned to UTC midnight.
	// +optional
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('24h') && duration(self).getMilliseconds() % 1000 == 0 && (duration(self) + duration('999999ns')).getMilliseconds() == duration(self).getMilliseconds()",message="windowDuration must be whole seconds between 1m and 24h"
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
