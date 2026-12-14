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
	"fmt"
	"sync"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// KafkaSinkBuilder constructs a Kafka Sink; registered by importing pkg/exporter/kafka so
// lightweight consumers such as kubectl-metering do not link the Kafka client library.
type KafkaSinkBuilder func(
	ctx context.Context,
	name string,
	cfg *meteringv1alpha1.KafkaSinkSpec,
	resolve SecretResolverFunc,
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

// Stable sink type names returned by Sink.Name() and stored in status.exportedSinks.
const (
	SinkWebhook = "webhook"
	SinkS3      = "s3"
	SinkFile    = "file"
	SinkOTLP    = "otlp"
	SinkKafka   = "kafka"
)

// Sink exports sealed metering records to a downstream destination. Export must be idempotent
// for the same record set so that retries never duplicate data downstream (objects/files are
// overwritten by deterministic names; webhook receivers should deduplicate by record UID).
type Sink interface {
	Name() string
	Export(ctx context.Context, records []ExportRecord) error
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

// Export filters records by recordTypes (when configured) and delegates to the inner sink.
func (f *FilteredSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(f.recordTypes) == 0 {
		return f.inner.Export(ctx, records)
	}
	filtered := make([]ExportRecord, 0, len(records))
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
// FilteredSinks only qualify when their underlying sink implements ManifestSink and their recordTypes
// filter accepts ResourceUsage records.
func SupportsManifest(sink Sink) (ManifestSink, bool) {
	if sink == nil {
		return nil, false
	}
	if fs, ok := sink.(*FilteredSink); ok {
		if len(fs.recordTypes) > 0 {
			if _, acceptsUsage := fs.recordTypes[RecordTypeUsage]; !acceptsUsage {
				return nil, false
			}
		}
		ms, ok := fs.inner.(ManifestSink)
		if !ok {
			return nil, false
		}
		return fs, ms != nil
	}
	ms, ok := sink.(ManifestSink)
	return ms, ok
}

// ExportManifest delegates manifest delivery if the inner sink implements ManifestSink.
func (f *FilteredSink) ExportManifest(ctx context.Context, manifest WindowManifest) error {
	if ms, ok := f.inner.(ManifestSink); ok {
		return ms.ExportManifest(ctx, manifest)
	}
	return nil
}

// Close closes the inner sink if it implements Close().
func (f *FilteredSink) Close() {
	if c, ok := f.inner.(interface{ Close() }); ok {
		c.Close()
	}
}

// Credentials holds authentication material resolved from a Kubernetes Secret.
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
