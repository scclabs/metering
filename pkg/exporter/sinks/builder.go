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

package sinks

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	secretKeyBearerToken     = "bearerToken"
	secretKeyHMACSecret      = "hmacSecret"
	secretKeyAccessKeyID     = "accessKeyId"
	secretKeySecretAccessKey = "secretAccessKey"
	secretKeySessionToken    = "sessionToken"
	secretKeySASLUsername    = "saslUsername"
	secretKeySASLPassword    = "saslPassword"
	secretKeyCACert          = "ca.crt"
	secretKeyTLSCert         = "tls.crt"
	secretKeyTLSKey          = "tls.key"

	// Keys present in kubernetes.io/service-account-token Secrets (refused, never read).
	saKeyCACert    = "ca.crt"
	saKeyNamespace = "namespace"
	saKeyToken     = "token"

	defaultSecretCacheTTL = 30 * time.Second
	maxSecretErrorTTL     = 5 * time.Second
	maxSecretCacheEntries = 512
	secretFetchTimeout    = 10 * time.Second
)

// BuildSinksFromExportSpec validates spec against policy and builds all configured sinks
// through ExportSpec.NormalizedSinks(). Referenced Secrets and custom CA/mTLS bundles are
// validated at build time and credentials are resolved dynamically via resolve (30s cache)
// during Export calls (ADD-01, AUTH-02). If any sink fails to build, all previously built
// sinks in this call are closed cleanly before returning (RACE-01).
func BuildSinksFromExportSpec(
	ctx context.Context,
	meterName string,
	spec *meteringv1alpha1.ExportSpec,
	resolve SecretResolverFunc,
	tlsResolve TLSResolverFunc,
	policy Policy,
) ([]Sink, error) {
	if spec == nil {
		return nil, nil
	}
	normalized := spec.NormalizedSinks()
	built := make([]Sink, 0, len(normalized))
	ok := false
	defer func() {
		if !ok {
			CloseSinks(built)
		}
	}()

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
		for _, rt := range ns.RecordTypes {
			if rt != exporter.RecordTypeUsage && rt != exporter.RecordTypeSummary {
				return nil, configError(name, fmt.Sprintf("unsupported recordType %q", rt))
			}
		}

		var inner Sink
		var err error
		switch {
		case ns.Webhook != nil:
			inner, err = buildWebhookSink(ctx, meterName, name, ns.Webhook, resolve, tlsResolve, policy)
		case ns.S3 != nil:
			inner, err = buildS3Sink(ctx, meterName, name, ns.S3, resolve, tlsResolve, policy)
		case ns.File != nil:
			inner, err = buildFileSink(name, ns.File, policy)
		case ns.OTLP != nil:
			inner, err = buildOTLPSink(ctx, meterName, name, ns.OTLP, resolve, tlsResolve, policy)
		case ns.Kafka != nil:
			kb := getKafkaSinkBuilder()
			if kb == nil {
				return nil, configError(name, "kafka sink plugin is not registered in this binary")
			}
			inner, err = kb(ctx, meterName, name, ns.Kafka, resolve, tlsResolve, policy)
		default:
			return nil, configError(name, "named sink must configure one of webhook, s3, file, otlp, or kafka")
		}
		if err != nil {
			return nil, err
		}
		if len(ns.RecordTypes) > 0 || name != inner.Name() {
			inner = NewFilteredSink(name, inner, ns.RecordTypes)
		}
		built = append(built, inner)
	}
	ok = true
	return built, nil
}

// CredentialsFromSecretData extracts sink credentials from Secret data using only the dedicated
// keys bearerToken, hmacSecret, accessKeyId, secretAccessKey, sessionToken, saslUsername, and
// saslPassword (values trimmed). Service-account token Secrets yield no credentials.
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

// TLSMaterialFromSecretData extracts custom CA and/or mTLS keypair bytes from Secret data.
// Service-account token Secrets are always refused.
func TLSMaterialFromSecretData(data map[string][]byte) TLSMaterial {
	if len(data) == 0 || looksLikeServiceAccountToken(data) {
		return TLSMaterial{}
	}
	return TLSMaterial{
		CACertPEM:     slices.Clone(data[secretKeyCACert]),
		ClientCertPEM: slices.Clone(data[secretKeyTLSCert]),
		ClientKeyPEM:  slices.Clone(data[secretKeyTLSKey]),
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

// NewCachingSecretResolver wraps fetch with a bounded, concurrency-safe singleflight TTL cache
// keyed by (secretName, meterName, sorted targetHosts) so per-meter/host authorization policies
// are preserved and credential rotations take effect within ttl (default 30s) (ADD-01, AUTH-02).
func NewCachingSecretResolver(fetch SecretFetchFunc, ttl time.Duration) SecretResolverFunc {
	if ttl <= 0 {
		ttl = defaultSecretCacheTTL
	}
	c := newRawSecretCache(fetch, ttl)
	return func(ctx context.Context, req SecretRequest) (Credentials, error) {
		req.RequireOpaque = true
		data, err := c.get(ctx, req)
		if err != nil {
			return Credentials{}, err
		}
		return CredentialsFromSecretData(data), nil
	}
}

// NewCachingTLSResolver wraps fetch with a bounded singleflight TTL cache returning TLSMaterial
// (accepting both Opaque and kubernetes.io/tls Secrets; refusing service-account tokens).
func NewCachingTLSResolver(fetch SecretFetchFunc, ttl time.Duration) TLSResolverFunc {
	if ttl <= 0 {
		ttl = defaultSecretCacheTTL
	}
	c := newRawSecretCache(fetch, ttl)
	return func(ctx context.Context, req SecretRequest) (TLSMaterial, error) {
		req.RequireOpaque = false
		data, err := c.get(ctx, req)
		if err != nil {
			return TLSMaterial{}, err
		}
		return TLSMaterialFromSecretData(data), nil
	}
}

type rawSecretCacheEntry struct {
	data    map[string][]byte
	err     error
	expires time.Time
}

type rawSecretFlight struct {
	done chan struct{}
	data map[string][]byte
	err  error
}

type rawSecretCache struct {
	fetch   SecretFetchFunc
	ttl     time.Duration
	now     func() time.Time
	mu      sync.Mutex
	entries map[string]rawSecretCacheEntry
	flights map[string]*rawSecretFlight
}

func newRawSecretCache(fetch SecretFetchFunc, ttl time.Duration) *rawSecretCache {
	return &rawSecretCache{
		fetch:   fetch,
		ttl:     ttl,
		now:     time.Now,
		entries: make(map[string]rawSecretCacheEntry),
		flights: make(map[string]*rawSecretFlight),
	}
}

func secretCacheKey(req SecretRequest) string {
	var b strings.Builder
	b.WriteString(strings.TrimSpace(req.Name))
	b.WriteByte(0)
	b.WriteString(strings.TrimSpace(req.MeterName))
	b.WriteByte(0)
	if req.RequireOpaque {
		b.WriteByte('1')
	} else {
		b.WriteByte('0')
	}
	if len(req.TargetHosts) > 0 {
		hosts := slices.Clone(req.TargetHosts)
		for i := range hosts {
			hosts[i] = strings.ToLower(strings.TrimSpace(hosts[i]))
		}
		slices.Sort(hosts)
		for _, h := range hosts {
			b.WriteByte(0)
			b.WriteString(h)
		}
	}
	return b.String()
}

func (c *rawSecretCache) get(ctx context.Context, req SecretRequest) (map[string][]byte, error) {
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		return nil, errors.New("secretRef.name is required")
	}
	key := secretCacheKey(req)
	now := c.now()

	c.mu.Lock()
	if entry, ok := c.entries[key]; ok && now.Before(entry.expires) {
		c.mu.Unlock()
		return entry.data, entry.err
	}
	if fl, ok := c.flights[key]; ok {
		c.mu.Unlock()
		select {
		case <-fl.done:
			return fl.data, fl.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	fl := &rawSecretFlight{done: make(chan struct{})}
	c.flights[key] = fl
	c.mu.Unlock()

	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), secretFetchTimeout)
	defer cancel()

	var entry rawSecretCacheEntry
	cacheResult := false
	completed := false
	defer func() {
		c.mu.Lock()
		if completed && cacheResult {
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
			c.entries[key] = entry
		}
		if !completed {
			fl.err = fmt.Errorf("read secret %q aborted", req.Name)
		} else {
			fl.data, fl.err = entry.data, entry.err
		}
		delete(c.flights, key)
		close(fl.done)
		c.mu.Unlock()
	}()

	entry = rawSecretCacheEntry{expires: now.Add(c.ttl)}
	data, err := c.fetch(fetchCtx, req)
	switch {
	case err != nil:
		entry.err = fmt.Errorf("read secret %q: %w", req.Name, err)
	case looksLikeServiceAccountToken(data):
		entry.err = fmt.Errorf("secret %q looks like a service-account token secret and is refused", req.Name)
	default:
		entry.data = data
	}
	cacheResult = true
	if entry.err != nil {
		entry.expires = now.Add(min(c.ttl, maxSecretErrorTTL))
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			cacheResult = false
		}
	}
	completed = true
	return entry.data, entry.err
}

// ResolveSinkTLS resolves optional caSecretRef and tlsSecretRef into a merged TLSMaterial (ADD-01).
func ResolveSinkTLS(
	ctx context.Context,
	sinkName string,
	meterName string,
	hosts []string,
	caRef *meteringv1alpha1.SecretRef,
	tlsRef *meteringv1alpha1.SecretRef,
	tlsResolve TLSResolverFunc,
) (TLSMaterial, error) {
	var out TLSMaterial
	if caRef == nil && tlsRef == nil {
		return out, nil
	}
	if tlsResolve == nil {
		return out, &ExportError{Sink: sinkName, Class: ClassCredentials, Detail: "no TLS secret resolver configured"}
	}
	if caRef != nil {
		name := strings.TrimSpace(caRef.Name)
		if name == "" {
			return out, configError(sinkName, "caSecretRef.name is required")
		}
		mat, err := tlsResolve(ctx, SecretRequest{Name: name, MeterName: meterName, TargetHosts: hosts})
		if err != nil {
			return out, &ExportError{
				Sink: sinkName, Class: ClassCredentials,
				Detail: fmt.Sprintf("resolve caSecretRef %q: %v", name, err), Err: err,
			}
		}
		if len(mat.CACertPEM) == 0 {
			return out, &ExportError{
				Sink: sinkName, Class: ClassCredentials,
				Detail: fmt.Sprintf("caSecretRef %q must provide key %q", name, secretKeyCACert),
			}
		}
		out.CACertPEM = mat.CACertPEM
	}
	if tlsRef != nil {
		name := strings.TrimSpace(tlsRef.Name)
		if name == "" {
			return out, configError(sinkName, "tlsSecretRef.name is required")
		}
		mat, err := tlsResolve(ctx, SecretRequest{Name: name, MeterName: meterName, TargetHosts: hosts})
		if err != nil {
			return out, &ExportError{
				Sink: sinkName, Class: ClassCredentials,
				Detail: fmt.Sprintf("resolve tlsSecretRef %q: %v", name, err), Err: err,
			}
		}
		if len(mat.ClientCertPEM) == 0 || len(mat.ClientKeyPEM) == 0 {
			return out, &ExportError{
				Sink: sinkName, Class: ClassCredentials,
				Detail: fmt.Sprintf("tlsSecretRef %q must provide keys %q and %q", name, secretKeyTLSCert, secretKeyTLSKey),
			}
		}
		out.ClientCertPEM = mat.ClientCertPEM
		out.ClientKeyPEM = mat.ClientKeyPEM
	}
	return out, nil
}

func resolveSecretCredentials(
	ctx context.Context,
	sink string,
	req SecretRequest,
	resolve SecretResolverFunc,
) (Credentials, error) {
	req.Name = strings.TrimSpace(req.Name)
	req.RequireOpaque = true
	if req.Name == "" {
		return Credentials{}, configError(sink, "secretRef.name is required")
	}
	if resolve == nil {
		return Credentials{}, &ExportError{Sink: sink, Class: ClassCredentials, Detail: "no secret resolver configured"}
	}
	creds, err := resolve(ctx, req)
	if err != nil {
		return Credentials{}, &ExportError{
			Sink:   sink,
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("resolve secret %q: %v", req.Name, err),
			Err:    err,
		}
	}
	return creds, nil
}

func buildWebhookSink(
	ctx context.Context,
	meterName string,
	name string,
	cfg *meteringv1alpha1.WebhookSinkSpec,
	resolve SecretResolverFunc,
	tlsResolve TLSResolverFunc,
	policy Policy,
) (*WebhookSink, error) {
	if name == "" {
		name = SinkWebhook
	}
	format, err := exporter.NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(name, err.Error())
	}
	if format != exporter.FormatJSON && format != exporter.FormatCloudEvents && format != exporter.FormatFOCUS {
		return nil, configError(name, fmt.Sprintf("webhook format %q is not supported", format))
	}
	u, err := ParseSinkURL(cfg.URL, policy)
	if err != nil {
		return nil, configError(name, "invalid url: "+err.Error())
	}
	headers, err := validateHeaders(cfg.Headers)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	hosts := []string{u.Hostname()}
	httpClient, err := newDynamicHTTPClient(
		ctx, name, meterName, hosts, cfg.CASecretRef, cfg.TLSSecretRef, tlsResolve,
		policy, cfg.InsecureSkipVerify, SinkTimeout(cfg.Timeout, defaultWebhookTimeout),
	)
	if err != nil {
		return nil, err
	}
	var secretReq *SecretRequest
	if cfg.SecretRef != nil {
		req := SecretRequest{Name: cfg.SecretRef.Name, MeterName: meterName, TargetHosts: hosts, RequireOpaque: true}
		creds, err := resolveSecretCredentials(ctx, name, req, resolve)
		if err != nil {
			return nil, err
		}
		if creds.BearerToken == "" && creds.HMACSecret == "" {
			return nil, &ExportError{
				Sink:   name,
				Class:  ClassCredentials,
				Detail: fmt.Sprintf("secret %q must provide bearerToken and/or hmacSecret", cfg.SecretRef.Name),
			}
		}
		secretReq = &req
	}
	return &WebhookSink{
		name:       name,
		url:        u,
		format:     format,
		headers:    headers,
		secretReq:  secretReq,
		resolve:    resolve,
		client:     httpClient.staticClient,
		httpClient: httpClient,
		now:        time.Now,
	}, nil
}

func buildS3Sink(
	ctx context.Context,
	meterName string,
	name string,
	cfg *meteringv1alpha1.S3SinkSpec,
	resolve SecretResolverFunc,
	tlsResolve TLSResolverFunc,
	policy Policy,
) (*S3Sink, error) {
	if name == "" {
		name = SinkS3
	}
	format, err := exporter.NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(name, err.Error())
	}
	if format == exporter.FormatParquet && !exporter.HasParquetEncoder() {
		return nil, configError(name, "parquet encoder plugin is not registered in this binary")
	}
	var useGzip bool
	compression := string(cfg.Compression)
	switch cfg.Compression {
	case "", meteringv1alpha1.ExportCompressionNone:
	case meteringv1alpha1.ExportCompressionGzip:
		useGzip = true
	case meteringv1alpha1.ExportCompressionZstd, meteringv1alpha1.ExportCompressionSnappy:
		if format != exporter.FormatParquet {
			return nil, configError(name, fmt.Sprintf("compression %q is only supported for parquet format", cfg.Compression))
		}
	default:
		return nil, configError(name, fmt.Sprintf("unsupported compression %q", cfg.Compression))
	}
	endpoint, region, forcePathStyle, err := resolveS3Endpoint(cfg.Endpoint, cfg.Region, policy)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	pathStyle := cfg.UsePathStyle || forcePathStyle
	bucket := strings.TrimSpace(cfg.Bucket)
	if !isS3Name(bucket, true) {
		return nil, configError(name, "invalid bucket name")
	}
	if !pathStyle && (strings.ToLower(bucket) != bucket || strings.Contains(bucket, "_")) {
		return nil, configError(name, "bucket name is not DNS compatible; enable usePathStyle")
	}
	prefix, err := sanitizeS3Prefix(cfg.Prefix)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	hasSecret := cfg.SecretRef != nil && strings.TrimSpace(cfg.SecretRef.Name) != ""
	hasWebID := cfg.WebIdentity != nil
	if hasSecret == hasWebID {
		return nil, configError(name, "s3 sink must configure exactly one of secretRef or webIdentity")
	}

	hosts := []string{endpoint.Hostname()}
	if !pathStyle {
		hosts = append(hosts, bucket+"."+endpoint.Hostname())
	}
	var (
		stsEP       *url.URL
		customSTSEP bool
	)
	if hasWebID {
		stsEP, customSTSEP, err = parseSTSEndpoint(cfg.WebIdentity.STSEndpoint, region, policy)
		if err != nil {
			return nil, configError(name, err.Error())
		}
		if customSTSEP {
			// Enforce allowed-hosts on custom STS endpoints before reusing S3's CA/mTLS material.
			hosts = append(hosts, stsEP.Hostname())
		}
	}
	timeout := SinkTimeout(cfg.Timeout, defaultS3Timeout)
	httpClient, err := newDynamicHTTPClient(
		ctx, name, meterName, hosts, cfg.CASecretRef, cfg.TLSSecretRef, tlsResolve,
		policy, cfg.InsecureSkipVerify, timeout,
	)
	if err != nil {
		return nil, err
	}

	var (
		secretReq *SecretRequest
		sts       *stsWebIdentityProvider
	)
	if hasSecret {
		req := SecretRequest{Name: cfg.SecretRef.Name, MeterName: meterName, TargetHosts: hosts, RequireOpaque: true}
		creds, err := resolveSecretCredentials(ctx, name, req, resolve)
		if err != nil {
			return nil, err
		}
		if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
			return nil, &ExportError{
				Sink:   name,
				Class:  ClassCredentials,
				Detail: fmt.Sprintf("secret %q must provide accessKeyId and secretAccessKey", cfg.SecretRef.Name),
			}
		}
		secretReq = &req
	} else {
		wi := cfg.WebIdentity
		stsClient := httpClient
		if !customSTSEP {
			// Default public AWS STS must use system root CAs and never send S3's private mTLS cert.
			stsClient, err = newDynamicHTTPClient(
				ctx, name, meterName, []string{stsEP.Hostname()}, nil, nil, nil,
				policy, false, min(timeout, MaxSinkTimeout),
			)
			if err != nil {
				return nil, err
			}
		}
		sts, err = newSTSWebIdentityProvider(
			name, wi.RoleARN, wi.TokenFile, stsEP, wi.RoleSessionName, stsClient, timeout,
		)
		if err != nil {
			return nil, err
		}
	}

	return &S3Sink{
		name:        name,
		endpoint:    endpoint,
		region:      region,
		bucket:      bucket,
		prefix:      prefix,
		pathStyle:   pathStyle,
		format:      format,
		compression: compression,
		gzip:        useGzip,
		secretReq:   secretReq,
		resolve:     resolve,
		sts:         sts,
		client:      httpClient.staticClient,
		httpClient:  httpClient,
		now:         time.Now,
	}, nil
}

func buildFileSink(name string, cfg *meteringv1alpha1.FileSinkSpec, policy Policy) (*FileSink, error) {
	if name == "" {
		name = SinkFile
	}
	if strings.TrimSpace(policy.FileRoot) == "" {
		return nil, configError(name, "file sink is disabled (controller started without --export-file-root)")
	}
	format, err := exporter.NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(name, err.Error())
	}
	if format == exporter.FormatParquet && !exporter.HasParquetEncoder() {
		return nil, configError(name, "parquet encoder plugin is not registered in this binary")
	}
	switch cfg.Compression {
	case "", meteringv1alpha1.ExportCompressionNone, meteringv1alpha1.ExportCompressionGzip:
	case meteringv1alpha1.ExportCompressionZstd, meteringv1alpha1.ExportCompressionSnappy:
		if format != exporter.FormatParquet {
			return nil, configError(name, fmt.Sprintf("compression %q is only supported for parquet format", cfg.Compression))
		}
	default:
		return nil, configError(name, fmt.Sprintf("unsupported compression %q", cfg.Compression))
	}
	dir, err := validateFileDirectory(cfg.Directory)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	return &FileSink{
		name:        name,
		root:        policy.FileRoot,
		directory:   dir,
		format:      format,
		compression: string(cfg.Compression),
	}, nil
}

func buildOTLPSink(
	ctx context.Context,
	meterName string,
	name string,
	cfg *meteringv1alpha1.OTLPSinkSpec,
	resolve SecretResolverFunc,
	tlsResolve TLSResolverFunc,
	policy Policy,
) (*OTLPSink, error) {
	if name == "" {
		name = SinkOTLP
	}
	u, err := ParseSinkURL(cfg.Endpoint, policy)
	if err != nil {
		return nil, configError(name, "invalid endpoint: "+err.Error())
	}
	headers, err := validateHeaders(cfg.Headers)
	if err != nil {
		return nil, configError(name, err.Error())
	}
	useGzip := cfg.Compression == "" || cfg.Compression == meteringv1alpha1.ExportCompressionGzip
	if !useGzip && cfg.Compression != meteringv1alpha1.ExportCompressionNone {
		return nil, configError(name, fmt.Sprintf("unsupported otlp compression %q", cfg.Compression))
	}
	hosts := []string{u.Hostname()}
	httpClient, err := newDynamicHTTPClient(
		ctx, name, meterName, hosts, cfg.CASecretRef, cfg.TLSSecretRef, tlsResolve,
		policy, cfg.InsecureSkipVerify, SinkTimeout(cfg.Timeout, defaultOTLPTimeout),
	)
	if err != nil {
		return nil, err
	}
	var secretReq *SecretRequest
	if cfg.SecretRef != nil {
		req := SecretRequest{Name: cfg.SecretRef.Name, MeterName: meterName, TargetHosts: hosts, RequireOpaque: true}
		creds, err := resolveSecretCredentials(ctx, name, req, resolve)
		if err != nil {
			return nil, err
		}
		if creds.BearerToken == "" {
			return nil, &ExportError{
				Sink:   name,
				Class:  ClassCredentials,
				Detail: fmt.Sprintf("secret %q must provide bearerToken", cfg.SecretRef.Name),
			}
		}
		secretReq = &req
	}
	return &OTLPSink{
		name:       name,
		endpoint:   u,
		headers:    headers,
		gzip:       useGzip,
		secretReq:  secretReq,
		resolve:    resolve,
		client:     httpClient.staticClient,
		httpClient: httpClient,
	}, nil
}

// Reserved headers that webhook.headers and otlp.headers must never set (case-insensitive), plus
// hop-by-hop framing, reverse-proxy spoofing and cloud-metadata headers. Kept in 1-to-1 parity
// with api/v1alpha1 CRD CEL validation rules and docs/crd.md (VULN-05).
var (
	deniedHeaders = map[string]struct{}{
		"authorization": {}, "proxy-authorization": {}, "cookie": {}, "set-cookie": {}, "host": {},
		"x-metering-signature": {}, "x-metering-timestamp": {},
		"forwarded": {}, "x-real-ip": {}, "true-client-ip": {}, "cf-connecting-ip": {},
		"x-original-url": {}, "x-rewrite-url": {},
		"content-length": {}, "transfer-encoding": {}, "connection": {}, "upgrade": {}, "te": {},
		"content-type": {}, "content-encoding": {}, "content-md5": {}, "accept-encoding": {},
	}
	deniedHeaderPrefixes = []string{"x-forwarded-", "proxy-", "metadata", "x-amz-", "x-aws-", "x-google-", "x-azure-"}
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
	lower := strings.ToLower(strings.TrimSpace(name))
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
