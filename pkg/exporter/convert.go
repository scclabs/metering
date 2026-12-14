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

package exporter

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	secretKeyBearerToken     = "bearerToken"
	secretKeyHMACSecret      = "hmacSecret"
	secretKeyAccessKeyID     = "accessKeyId"
	secretKeySecretAccessKey = "secretAccessKey"
	secretKeySessionToken    = "sessionToken"
	secretKeySASLUsername    = "saslUsername"
	secretKeySASLPassword    = "saslPassword"
	// Keys present in kubernetes.io/service-account-token Secrets (refused, never read).
	saKeyCACert    = "ca.crt"
	saKeyNamespace = "namespace"
	saKeyToken     = "token"

	defaultSecretCacheTTL = 30 * time.Second
	maxSecretErrorTTL     = 5 * time.Second
	maxSecretCacheEntries = 512
	maxSinkTimeout        = 5 * time.Minute
)

// SecretResolverFunc loads sink credentials referenced by a SecretRef. Secrets are always read
// from the controller Namespace; SecretRef carries no namespace by design.
type SecretResolverFunc func(ctx context.Context, ref meteringv1alpha1.SecretRef) (Credentials, error)

// FromResourceUsage converts a ResourceUsage object into an ExportRecord.
func FromResourceUsage(u *meteringv1alpha1.ResourceUsage, clusterFallback string) ExportRecord {
	if u == nil {
		return ExportRecord{
			RecordType:  RecordTypeUsage,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	rec := ExportRecord{
		RecordType:    RecordTypeUsage,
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

// FromResourceUsageSummary converts a ResourceUsageSummary object into an ExportRecord.
func FromResourceUsageSummary(s *meteringv1alpha1.ResourceUsageSummary, clusterFallback string) ExportRecord {
	if s == nil {
		return ExportRecord{
			RecordType:  RecordTypeSummary,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	rec := ExportRecord{
		RecordType:    RecordTypeSummary,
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
		Dimensions:    maps.Clone(s.Spec.Dimensions),
		ExportedAt:    resolveExportedAt(s.Status.ExportedAt),
	}

	if s.Spec.WorkloadRef != nil {
		rec.WorkloadRef = toExportObjectRef(*s.Spec.WorkloadRef)
	}
	if s.Spec.ResourceKind != "" {
		rec.ResourceRef = ObjectReference{
			Kind: string(s.Spec.ResourceKind),
		}
	}

	return rec
}

// BuildSinksFromExportSpec validates spec against policy and builds all configured sinks
// through ExportSpec.NormalizedSinks(). Referenced Secrets are resolved through resolve.
func BuildSinksFromExportSpec(
	ctx context.Context,
	spec *meteringv1alpha1.ExportSpec,
	resolve SecretResolverFunc,
	policy Policy,
) ([]Sink, error) {
	if spec == nil {
		return nil, nil
	}
	normalized := spec.NormalizedSinks()
	sinks := make([]Sink, 0, len(normalized))
	seenNames := make(map[string]struct{}, len(normalized))
	for i := range normalized {
		ns := &normalized[i]
		name := strings.TrimSpace(ns.Name)
		if name == "" {
			return nil, configError("sinks", "named sink requires a non-empty name")
		}
		if _, dup := seenNames[name]; dup {
			return nil, configError(name, fmt.Sprintf("duplicate export sink name %q", name))
		}
		seenNames[name] = struct{}{}
		var inner Sink
		var err error
		switch {
		case ns.Webhook != nil:
			inner, err = buildWebhookSink(ctx, ns.Webhook, resolve, policy)
		case ns.S3 != nil:
			inner, err = buildS3Sink(ctx, ns.S3, resolve, policy)
		case ns.File != nil:
			inner, err = buildFileSink(ns.File, policy)
		case ns.OTLP != nil:
			inner, err = buildOTLPSink(ctx, name, ns.OTLP, resolve, policy)
		case ns.Kafka != nil:
			kb := getKafkaSinkBuilder()
			if kb == nil {
				return nil, configError(name, "kafka sink plugin is not registered in this binary")
			}
			inner, err = kb(ctx, name, ns.Kafka, resolve, policy)
		default:
			return nil, configError(name, "named sink must configure one of webhook, s3, file, otlp, or kafka")
		}
		if err != nil {
			return nil, err
		}
		if len(ns.RecordTypes) > 0 || name != inner.Name() {
			inner = NewFilteredSink(name, inner, ns.RecordTypes)
		}
		sinks = append(sinks, inner)
	}
	return sinks, nil
}

// CredentialsFromSecretData extracts sink credentials from Secret data using only the dedicated
// keys bearerToken, hmacSecret, accessKeyId, secretAccessKey and sessionToken (values trimmed).
// The generic "token" key is never read, and service-account token Secrets yield no credentials.
func CredentialsFromSecretData(data map[string][]byte) Credentials {
	if len(data) == 0 || looksLikeServiceAccountToken(data) {
		return Credentials{}
	}
	return Credentials{
		BearerToken:     secretValue(data, secretKeyBearerToken),
		HMACSecret:      secretValue(data, secretKeyHMACSecret),
		AccessKeyID:     secretValue(data, secretKeyAccessKeyID),
		SecretAccessKey: secretValue(data, secretKeySecretAccessKey),
		SessionToken:    secretValue(data, secretKeySessionToken),
		SASLUsername:    secretValue(data, secretKeySASLUsername),
		SASLPassword:    secretValue(data, secretKeySASLPassword),
	}
}

// looksLikeServiceAccountToken detects kubernetes.io/service-account-token Secret data.
func looksLikeServiceAccountToken(data map[string][]byte) bool {
	_, hasCA := data[saKeyCACert]
	_, hasNS := data[saKeyNamespace]
	_, hasToken := data[saKeyToken]
	return hasCA && hasNS && hasToken
}

func secretValue(data map[string][]byte, key string) string {
	return strings.TrimSpace(string(data[key]))
}

// NewCachingSecretResolver wraps fetch (which reads Secret.Data by name from the controller
// Namespace) with a bounded, concurrency-safe TTL cache. Successful lookups are cached for ttl
// (<= 0 means 30s); failures are cached for min(ttl, 5s). Service-account token Secrets are refused.
func NewCachingSecretResolver(
	fetch func(ctx context.Context, name string) (map[string][]byte, error),
	ttl time.Duration,
) SecretResolverFunc {
	if ttl <= 0 {
		ttl = defaultSecretCacheTTL
	}
	c := &secretCache{fetch: fetch, ttl: ttl, entries: make(map[string]secretCacheEntry), now: time.Now}
	return c.resolve
}

type secretCacheEntry struct {
	creds   Credentials
	err     error
	expires time.Time
}

type secretCache struct {
	fetch   func(ctx context.Context, name string) (map[string][]byte, error)
	ttl     time.Duration
	now     func() time.Time
	mu      sync.Mutex
	entries map[string]secretCacheEntry
}

func (c *secretCache) resolve(ctx context.Context, ref meteringv1alpha1.SecretRef) (Credentials, error) {
	name := strings.TrimSpace(ref.Name)
	if name == "" {
		return Credentials{}, errors.New("secretRef.name is required")
	}
	now := c.now()
	c.mu.Lock()
	entry, ok := c.entries[name]
	c.mu.Unlock()
	if ok && now.Before(entry.expires) {
		return entry.creds, entry.err
	}

	entry = secretCacheEntry{expires: now.Add(c.ttl)}
	data, err := c.fetch(ctx, name)
	switch {
	case err != nil:
		entry.err = fmt.Errorf("read secret %q: %w", name, err)
	case looksLikeServiceAccountToken(data):
		entry.err = fmt.Errorf("secret %q looks like a service-account token secret and is refused", name)
	default:
		entry.creds = CredentialsFromSecretData(data)
	}
	if entry.err != nil {
		entry.expires = now.Add(min(c.ttl, maxSecretErrorTTL))
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return Credentials{}, entry.err // caller-side cancellation: do not cache
		}
	}

	c.mu.Lock()
	if len(c.entries) >= maxSecretCacheEntries {
		for k, e := range c.entries {
			if !now.Before(e.expires) {
				delete(c.entries, k)
			}
		}
		for k := range c.entries {
			if len(c.entries) < maxSecretCacheEntries {
				break
			}
			delete(c.entries, k)
		}
	}
	c.entries[name] = entry
	c.mu.Unlock()
	return entry.creds, entry.err
}

func buildWebhookSink(
	ctx context.Context,
	cfg *meteringv1alpha1.WebhookSinkSpec,
	resolve SecretResolverFunc,
	policy Policy,
) (*WebhookSink, error) {
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(SinkWebhook, err.Error())
	}
	if format != FormatJSON && format != FormatCloudEvents && format != FormatFOCUS {
		return nil, configError(SinkWebhook, fmt.Sprintf("webhook format %q is not supported", format))
	}
	u, err := parseSinkURL(cfg.URL, policy)
	if err != nil {
		return nil, configError(SinkWebhook, "invalid url: "+err.Error())
	}
	headers, err := validateHeaders(cfg.Headers)
	if err != nil {
		return nil, configError(SinkWebhook, err.Error())
	}
	var creds Credentials
	if cfg.SecretRef != nil {
		if creds, err = resolveSecretCredentials(ctx, SinkWebhook, *cfg.SecretRef, resolve); err != nil {
			return nil, err
		}
	}
	return &WebhookSink{
		url:     u,
		format:  format,
		headers: headers,
		creds:   creds,
		client:  newHTTPClient(policy, cfg.InsecureSkipVerify, sinkTimeout(cfg.Timeout, defaultWebhookTimeout)),
	}, nil
}

func buildS3Sink(
	ctx context.Context,
	cfg *meteringv1alpha1.S3SinkSpec,
	resolve SecretResolverFunc,
	policy Policy,
) (*S3Sink, error) {
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(SinkS3, err.Error())
	}
	var useGzip bool
	compression := string(cfg.Compression)
	switch cfg.Compression {
	case "", meteringv1alpha1.ExportCompressionNone:
	case meteringv1alpha1.ExportCompressionGzip:
		useGzip = true
	case meteringv1alpha1.ExportCompressionZstd, meteringv1alpha1.ExportCompressionSnappy:
		if format != FormatParquet {
			return nil, configError(SinkS3, fmt.Sprintf("compression %q is only supported for parquet format", cfg.Compression))
		}
	default:
		return nil, configError(SinkS3, fmt.Sprintf("unsupported compression %q", cfg.Compression))
	}
	endpoint, region, forcePathStyle, err := resolveS3Endpoint(cfg.Endpoint, cfg.Region, policy)
	if err != nil {
		return nil, configError(SinkS3, err.Error())
	}
	pathStyle := cfg.UsePathStyle || forcePathStyle
	bucket := strings.TrimSpace(cfg.Bucket)
	if !isS3Name(bucket, true) {
		return nil, configError(SinkS3, "invalid bucket name")
	}
	if !pathStyle && (strings.ToLower(bucket) != bucket || strings.Contains(bucket, "_")) {
		return nil, configError(SinkS3, "bucket name is not DNS compatible; enable usePathStyle")
	}
	prefix, err := sanitizeS3Prefix(cfg.Prefix)
	if err != nil {
		return nil, configError(SinkS3, err.Error())
	}
	creds, err := resolveSecretCredentials(ctx, SinkS3, cfg.SecretRef, resolve)
	if err != nil {
		return nil, err
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return nil, &ExportError{
			Sink:   SinkS3,
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("secret %q must provide accessKeyId and secretAccessKey", cfg.SecretRef.Name),
		}
	}
	return &S3Sink{
		endpoint:    endpoint,
		region:      region,
		bucket:      bucket,
		prefix:      prefix,
		pathStyle:   pathStyle,
		format:      format,
		compression: compression,
		gzip:        useGzip,
		creds:       creds,
		client:      newHTTPClient(policy, false, sinkTimeout(cfg.Timeout, defaultS3Timeout)),
		now:         time.Now,
	}, nil
}

func buildFileSink(cfg *meteringv1alpha1.FileSinkSpec, policy Policy) (*FileSink, error) {
	if strings.TrimSpace(policy.FileRoot) == "" {
		return nil, configError(SinkFile, "file sink is disabled (controller started without --export-file-root)")
	}
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(SinkFile, err.Error())
	}
	dir, err := validateFileDirectory(cfg.Directory)
	if err != nil {
		return nil, configError(SinkFile, err.Error())
	}
	return &FileSink{root: policy.FileRoot, directory: dir, format: format, compression: string(cfg.Compression)}, nil
}

func buildOTLPSink(
	ctx context.Context,
	name string,
	cfg *meteringv1alpha1.OTLPSinkSpec,
	resolve SecretResolverFunc,
	policy Policy,
) (*OTLPSink, error) {
	if name == "" {
		name = SinkOTLP
	}
	u, err := parseSinkURL(cfg.Endpoint, policy)
	if err != nil {
		return nil, configError(name, "invalid endpoint: "+err.Error())
	}
	headers, err := validateHeaders(cfg.Headers)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	flatHeaders := make(map[string]string, len(headers))
	for k, vals := range headers {
		if len(vals) > 0 {
			flatHeaders[k] = vals[0]
		}
	}
	useGzip := cfg.Compression == "" || cfg.Compression == meteringv1alpha1.ExportCompressionGzip
	if !useGzip && cfg.Compression != meteringv1alpha1.ExportCompressionNone {
		return nil, configError(name, fmt.Sprintf("unsupported otlp compression %q", cfg.Compression))
	}
	var creds Credentials
	if cfg.SecretRef != nil {
		if creds, err = resolveSecretCredentials(ctx, name, *cfg.SecretRef, resolve); err != nil {
			return nil, err
		}
	}
	return &OTLPSink{
		name:     name,
		endpoint: u,
		headers:  flatHeaders,
		gzip:     useGzip,
		creds:    creds,
		client:   newHTTPClient(policy, cfg.InsecureSkipVerify, sinkTimeout(cfg.Timeout, defaultOTLPTimeout)),
	}, nil
}

func resolveSecretCredentials(
	ctx context.Context,
	sink string,
	ref meteringv1alpha1.SecretRef,
	resolve SecretResolverFunc,
) (Credentials, error) {
	if strings.TrimSpace(ref.Name) == "" {
		return Credentials{}, configError(sink, "secretRef.name is required")
	}
	if resolve == nil {
		return Credentials{}, &ExportError{Sink: sink, Class: ClassCredentials, Detail: "no secret resolver configured"}
	}
	creds, err := resolve(ctx, ref)
	if err != nil {
		return Credentials{}, &ExportError{
			Sink:   sink,
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("resolve secret %q: %v", ref.Name, err),
			Err:    err,
		}
	}
	return creds, nil
}

// Reserved headers that webhook.headers and otlp.headers must never set (case-insensitive), plus
// hop-by-hop framing, reverse-proxy spoofing and cloud-metadata headers.
var (
	deniedHeaders = map[string]struct{}{
		"authorization": {}, "proxy-authorization": {}, "cookie": {}, "set-cookie": {}, "host": {},
		"x-metering-signature": {}, "forwarded": {}, "x-real-ip": {}, "x-original-url": {}, "x-rewrite-url": {},
		"content-length": {}, "transfer-encoding": {}, "connection": {}, "upgrade": {}, "te": {},
		"content-type": {}, "content-encoding": {}, "content-md5": {}, "accept-encoding": {},
	}
	deniedHeaderPrefixes = []string{"x-forwarded-", "metadata", "x-amz-", "x-aws-", "x-google-"}
)

// DeniedHeaderNames returns the sorted list of exact lowercase HTTP header names rejected at runtime.
func DeniedHeaderNames() []string {
	return slices.Sorted(maps.Keys(deniedHeaders))
}

// DeniedHeaderPrefixes returns a copy of lowercase HTTP header prefixes rejected at runtime.
func DeniedHeaderPrefixes() []string {
	return slices.Clone(deniedHeaderPrefixes)
}

func isDeniedHeader(name string) bool {
	lower := strings.ToLower(name)
	if _, ok := deniedHeaders[lower]; ok {
		return true
	}
	for _, p := range deniedHeaderPrefixes {
		if strings.HasPrefix(lower, p) {
			return true
		}
	}
	return false
}

func validateHeaders(in map[string]string) (http.Header, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(http.Header, len(in))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		name := strings.TrimSpace(k)
		if !isHeaderToken(name) {
			return nil, fmt.Errorf("invalid header name %q", k)
		}
		if isDeniedHeader(name) {
			return nil, fmt.Errorf("header %q is reserved and must not be configured", name)
		}
		if strings.ContainsAny(in[k], "\r\n\x00") {
			return nil, fmt.Errorf("header %q has an invalid value", name)
		}
		out.Set(name, in[k])
	}
	return out, nil
}

func isHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c <= ' ' || c >= 0x7f || strings.IndexByte(`"(),/:;<=>?@[\]{}`, c) >= 0 {
			return false
		}
	}
	return true
}

func sinkTimeout(d *metav1.Duration, def time.Duration) time.Duration {
	if d == nil || d.Duration <= 0 {
		return def
	}
	return min(d.Duration, maxSinkTimeout)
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

func toExportObjectRef(ref meteringv1alpha1.ObjectReference) ObjectReference {
	return ObjectReference{
		APIVersion: ref.APIVersion,
		Kind:       ref.Kind,
		Name:       ref.Name,
		UID:        ref.UID,
	}
}

func toExportOwnerChain(chain []meteringv1alpha1.ObjectReference) []ObjectReference {
	if len(chain) == 0 {
		return nil
	}
	out := make([]ObjectReference, 0, len(chain))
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

func toExportUsage(u meteringv1alpha1.UsageQuantities) UsageQuantities {
	return UsageQuantities{
		CPUMilliCoreSeconds:         u.CPUMilliCoreSeconds,
		MemoryByteSeconds:           u.MemoryByteSeconds,
		EphemeralStorageByteSeconds: u.EphemeralStorageByteSeconds,
		StorageByteSeconds:          u.StorageByteSeconds,
		SnapshotStorageByteSeconds:  u.SnapshotStorageByteSeconds,
		ExtendedSeconds:             maps.Clone(u.ExtendedSeconds),
	}
}

func toExportPeak(p *meteringv1alpha1.ObservedPeakUsage) *ObservedPeakUsage {
	if p == nil || p.SampleCount <= 0 {
		return nil
	}
	return &ObservedPeakUsage{
		CPUMillicores: p.CPUMillicores,
		MemoryBytes:   p.MemoryBytes,
		SampleCount:   p.SampleCount,
	}
}
