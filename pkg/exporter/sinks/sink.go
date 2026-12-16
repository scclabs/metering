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

// Package sinks implements server-side metering export sinks (Webhook, S3 SigV4 with static
// credentials or STS WebIdentity, atomic os.Root File, OTLP/HTTP Logs, and Kafka plugin hook),
// SSRF egress protection, custom CA/mTLS transport pooling, dynamic Secret caching, and a
// two-phase Peek/Ack spillover WAL.
package sinks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

// Stable sink type names returned by Sink.Name() and stored in status.exportedSinks.
const (
	SinkWebhook = "webhook"
	SinkS3      = "s3"
	SinkFile    = "file"
	SinkOTLP    = "otlp"
	SinkKafka   = "kafka"

	// MaxSinkTimeout caps every per-sink network timeout (including Kafka) so misconfigured
	// CRs cannot stall export workers indefinitely (VULN-04).
	MaxSinkTimeout = 5 * time.Minute
)

// SinkTimeout returns d clamped to MaxSinkTimeout, or def when d is nil or non-positive.
func SinkTimeout(d *metav1.Duration, def time.Duration) time.Duration {
	if d == nil || d.Duration <= 0 {
		return def
	}
	return min(d.Duration, MaxSinkTimeout)
}

// SecretRequest describes a scoped lookup of a Secret in the controller Namespace.
// MeterName and TargetHosts allow the backing Secret fetcher to enforce explicit
// opt-in labels and optional allowed-meters / allowed-hosts annotations (AUTH-02).
type SecretRequest struct {
	Name          string
	MeterName     string
	TargetHosts   []string
	RequireOpaque bool
}

// SecretFetchFunc retrieves raw Secret.Data for req from the controller Namespace.
type SecretFetchFunc func(ctx context.Context, req SecretRequest) (map[string][]byte, error)

// SecretResolverFunc resolves sink authentication credentials for req.
type SecretResolverFunc func(ctx context.Context, req SecretRequest) (Credentials, error)

// TLSResolverFunc resolves custom CA bundle / mTLS keypair material for req.
type TLSResolverFunc func(ctx context.Context, req SecretRequest) (TLSMaterial, error)

// TLSMaterial carries optional custom CA PEM and/or mTLS client certificate + key PEM.
type TLSMaterial struct {
	CACertPEM     []byte
	ClientCertPEM []byte
	ClientKeyPEM  []byte
}

// IsEmpty reports whether no custom CA or client certificate material is present.
func (m TLSMaterial) IsEmpty() bool {
	return len(m.CACertPEM) == 0 && len(m.ClientCertPEM) == 0 && len(m.ClientKeyPEM) == 0
}

// Fingerprint returns a short hex SHA-256 digest identifying the exact TLS material set.
func (m TLSMaterial) Fingerprint() string {
	if m.IsEmpty() {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write(m.CACertPEM)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(m.ClientCertPEM)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(m.ClientKeyPEM)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// String redacts private key bytes from formatting.
func (m TLSMaterial) String() string {
	return fmt.Sprintf("TLSMaterial{ca=%t, clientCert=%t, clientKey=%t}",
		len(m.CACertPEM) > 0, len(m.ClientCertPEM) > 0, len(m.ClientKeyPEM) > 0)
}

// GoString redacts private key bytes from %#v formatting.
func (m TLSMaterial) GoString() string { return m.String() }

// KafkaSinkBuilder constructs a Kafka Sink; registered by importing pkg/exporter/kafka so
// lightweight consumers such as kubectl-metering do not link the Kafka client library.
type KafkaSinkBuilder func(
	ctx context.Context,
	meterName string,
	name string,
	cfg *meteringv1alpha1.KafkaSinkSpec,
	resolve SecretResolverFunc,
	tlsResolve TLSResolverFunc,
	policy Policy,
) (Sink, error)

var (
	kafkaBuilderMu sync.RWMutex
	kafkaBuilder   KafkaSinkBuilder
)

// RegisterKafkaSinkBuilder registers the Kafka sink factory (called from pkg/exporter/kafka init).
func RegisterKafkaSinkBuilder(fn KafkaSinkBuilder) {
	kafkaBuilderMu.Lock()
	kafkaBuilder = fn
	kafkaBuilderMu.Unlock()
}

func getKafkaSinkBuilder() KafkaSinkBuilder {
	kafkaBuilderMu.RLock()
	defer kafkaBuilderMu.RUnlock()
	return kafkaBuilder
}

// Sink exports sealed metering records to a downstream destination. Export must be idempotent
// for the same record set so that retries never duplicate data downstream.
type Sink interface {
	Name() string
	Export(ctx context.Context, records []exporter.ExportRecord) error
}

// CloseSink calls Close() on s if it implements Close() or io.Closer.
func CloseSink(s Sink) {
	if s == nil {
		return
	}
	if c, ok := s.(interface{ Close() }); ok {
		c.Close()
	} else if c, ok := s.(interface{ Close() error }); ok {
		_ = c.Close()
	}
}

// CloseSinks closes every sink in slice.
func CloseSinks(list []Sink) {
	for _, s := range list {
		CloseSink(s)
	}
}

// FilteredSink wraps a Sink with a custom name and optional recordTypes filter.
type FilteredSink struct {
	name        string
	inner       Sink
	recordTypes map[string]struct{}
}

// NewFilteredSink wraps inner with an optional custom name and recordTypes allowlist.
func NewFilteredSink(name string, inner Sink, recordTypes []string) Sink {
	var allowed map[string]struct{}
	if len(recordTypes) > 0 {
		allowed = make(map[string]struct{}, len(recordTypes))
		for _, rt := range recordTypes {
			allowed[rt] = struct{}{}
		}
	}
	if name == "" && len(allowed) == 0 {
		return inner
	}
	return &FilteredSink{name: name, inner: inner, recordTypes: allowed}
}

// Name returns the configured sink name or falls back to the inner sink name.
func (f *FilteredSink) Name() string {
	if f.name != "" {
		return f.name
	}
	return f.inner.Name()
}

// AcceptsRecordType reports whether f allows records of recordType through.
func (f *FilteredSink) AcceptsRecordType(recordType string) bool {
	if len(f.recordTypes) == 0 {
		return true
	}
	_, ok := f.recordTypes[recordType]
	return ok
}

// Export filters records by recordTypes (when configured) and delegates to the inner sink.
func (f *FilteredSink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(f.recordTypes) == 0 {
		return f.inner.Export(ctx, records)
	}
	filtered := make([]exporter.ExportRecord, 0, len(records))
	for _, r := range records {
		if _, ok := f.recordTypes[r.RecordType]; ok {
			filtered = append(filtered, r)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return f.inner.Export(ctx, filtered)
}

// SupportsManifest reports whether sink genuinely supports per-window ResourceUsage manifests (BUG-03).
// Nested FilteredSinks are unwrapped arbitrarily and only qualify when every layer accepts
// ResourceUsage records and the innermost sink implements exporter.ManifestSink.
func SupportsManifest(sink Sink) (exporter.ManifestSink, bool) {
	cur := sink
	for cur != nil {
		fs, ok := cur.(*FilteredSink)
		if !ok {
			ms, ok := cur.(exporter.ManifestSink)
			if !ok || ms == nil {
				return nil, false
			}
			// Return the outermost wrapper (sink) if it implements ManifestSink so filtering applies.
			if outer, ok := sink.(exporter.ManifestSink); ok {
				return outer, true
			}
			return ms, true
		}
		if !fs.AcceptsRecordType(exporter.RecordTypeUsage) {
			return nil, false
		}
		cur = fs.inner
	}
	return nil, false
}

// ExportManifest delegates manifest delivery if ResourceUsage is allowed and inner supports manifests.
func (f *FilteredSink) ExportManifest(ctx context.Context, manifest exporter.WindowManifest) error {
	if !f.AcceptsRecordType(exporter.RecordTypeUsage) {
		return nil
	}
	if ms, ok := f.inner.(exporter.ManifestSink); ok {
		return ms.ExportManifest(ctx, manifest)
	}
	return nil
}

// Close closes the inner sink if it implements Close().
func (f *FilteredSink) Close() {
	CloseSink(f.inner)
}

// Credentials holds authentication material resolved from a Kubernetes Secret or STS.
type Credentials struct {
	BearerToken     string
	HMACSecret      string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	SASLUsername    string
	SASLPassword    string
}

// String redacts secret material from string formatting.
func (c Credentials) String() string {
	return fmt.Sprintf(
		"Credentials{bearer=%t, hmac=%t, accessKey=%t, secretKey=%t, sessionToken=%t, sasl=%t}",
		c.BearerToken != "",
		c.HMACSecret != "",
		c.AccessKeyID != "",
		c.SecretAccessKey != "",
		c.SessionToken != "",
		c.SASLUsername != "" && c.SASLPassword != "",
	)
}

// GoString redacts secret material from %#v formatting.
func (c Credentials) GoString() string {
	return c.String()
}
