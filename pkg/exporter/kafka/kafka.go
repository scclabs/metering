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

// Package kafka registers the optional Apache Kafka / Redpanda streaming Sink backed by franz-go.
// Import it with a blank import in the controller manager; CLI binaries omit it to stay minimal.
package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	defaultKafkaTimeout = 15 * time.Second
	maxKafkaBatchSize   = 5000
	maxKafkaRecordBytes = 1 << 20 // 1 MiB safety cap per record
)

func init() {
	exporter.RegisterKafkaSinkBuilder(Build)
}

// Sink streams sealed metering records to Apache Kafka / Redpanda.
// Records are keyed by "<cluster>/<namespace>" to preserve per-tenant partition order.
type Sink struct {
	name    string
	topic   string
	format  string
	timeout time.Duration
	client  *kgo.Client
}

// Name returns the sink identifier.
func (k *Sink) Name() string {
	if k.name != "" {
		return k.name
	}
	return exporter.SinkKafka
}

// Close closes the underlying Kafka client connections.
func (k *Sink) Close() {
	if k != nil && k.client != nil {
		k.client.Close()
	}
}

// Export produces Kafka messages in bounded batches synchronously with timeout.
func (k *Sink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	for chunk := range slices.Chunk(records, maxKafkaBatchSize) {
		if err := k.produceChunk(ctx, chunk); err != nil {
			return err
		}
	}
	return nil
}

func (k *Sink) produceChunk(ctx context.Context, records []exporter.ExportRecord) error {
	pctx := ctx
	var cancel context.CancelFunc
	if k.timeout > 0 {
		pctx, cancel = context.WithTimeout(ctx, k.timeout)
		defer cancel()
	}
	krecs := make([]*kgo.Record, 0, len(records))
	for _, r := range records {
		payload, _, err := exporter.FormatRecord(k.format, r)
		if err != nil {
			return &exporter.ExportError{Sink: k.Name(), Class: exporter.ClassEncode, Detail: err.Error()}
		}
		if len(payload) > maxKafkaRecordBytes {
			return &exporter.ExportError{
				Sink:   k.Name(),
				Class:  exporter.ClassEncode,
				Detail: "kafka record payload exceeds 1 MiB limit",
			}
		}
		cluster := strings.TrimSpace(r.ClusterName)
		if cluster == "" {
			cluster = "unknown"
		}
		krecs = append(krecs, &kgo.Record{
			Topic: k.topic,
			Key:   []byte(cluster + "/" + r.Namespace),
			Value: payload,
			Headers: []kgo.RecordHeader{
				{Key: "x-metering-record-uid", Value: []byte(r.UID)},
				{Key: "x-metering-record-type", Value: []byte(r.RecordType)},
				{Key: "x-metering-meter", Value: []byte(r.MeterRef)},
			},
		})
	}
	res := k.client.ProduceSync(pctx, krecs...)
	if err := res.FirstErr(); err != nil {
		return &exporter.ExportError{
			Sink:   k.Name(),
			Class:  exporter.ClassNetwork,
			Detail: "kafka produce failed",
			Err:    err,
		}
	}
	return nil
}

// Build validates cfg against policy and constructs a Kafka Sink.
func Build(
	ctx context.Context,
	name string,
	cfg *meteringv1alpha1.KafkaSinkSpec,
	resolve exporter.SecretResolverFunc,
	policy exporter.Policy,
) (exporter.Sink, error) {
	if name == "" {
		name = exporter.SinkKafka
	}
	if len(cfg.Brokers) == 0 {
		return nil, &exporter.ExportError{Sink: name, Class: exporter.ClassConfig, Detail: "kafka.brokers must not be empty"}
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return nil, &exporter.ExportError{Sink: name, Class: exporter.ClassConfig, Detail: "kafka.topic is required"}
	}
	format, err := exporter.NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, &exporter.ExportError{Sink: name, Class: exporter.ClassConfig, Detail: err.Error()}
	}
	if format != exporter.FormatJSON && format != exporter.FormatCloudEvents && format != exporter.FormatFOCUS {
		return nil, &exporter.ExportError{
			Sink: name, Class: exporter.ClassConfig, Detail: fmt.Sprintf("kafka format %q is not supported", format),
		}
	}

	// SEC-01 & SEC-03: Refuse cleartext Kafka connections by default unless insecure transport
	// is explicitly enabled on the controller (--export-allow-insecure-http).
	mech := cfg.SASLMechanism
	if !cfg.TLS && !policy.AllowInsecureHTTP {
		return nil, &exporter.ExportError{
			Sink:   name,
			Class:  exporter.ClassConfig,
			Detail: "cleartext kafka requires tls=true (or --export-allow-insecure-http)",
		}
	}

	brokers := make([]string, 0, len(cfg.Brokers))
	for _, b := range cfg.Brokers {
		b = strings.TrimSpace(b)
		if b == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(b); err != nil {
			return nil, &exporter.ExportError{
				Sink: name, Class: exporter.ClassConfig, Detail: "invalid kafka broker (expected host:port)",
			}
		}
		brokers = append(brokers, b)
	}
	if len(brokers) == 0 {
		return nil, &exporter.ExportError{
			Sink: name, Class: exporter.ClassConfig, Detail: "kafka.brokers must contain at least one host:port",
		}
	}

	timeout := defaultKafkaTimeout
	if cfg.Timeout != nil && cfg.Timeout.Duration > 0 {
		timeout = cfg.Timeout.Duration
	}

	dialer := &net.Dialer{
		Timeout:   min(timeout, 10*time.Second),
		KeepAlive: 30 * time.Second,
		Control:   policy.DialControl,
	}

	dialFn := dialer.DialContext
	if cfg.TLS {
		// SEC-03: Bind ServerName dynamically to the dialed broker host on every connection
		// (including dynamic brokers returned by Kafka MetadataResponse), while dialer.Control
		// enforces the SSRF egress policy right before connect(2).
		dialFn = func(dctx context.Context, network, host string) (net.Conn, error) {
			serverName, _, splitErr := net.SplitHostPort(host)
			if splitErr != nil {
				serverName = host
			}
			td := &tls.Dialer{
				NetDialer: dialer,
				Config: &tls.Config{
					MinVersion:         tls.VersionTLS12,
					ServerName:         serverName,
					InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicitly configured by operator
				},
			}
			return td.DialContext(dctx, network, host)
		}
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.Dialer(dialFn),
		kgo.ProduceRequestTimeout(timeout),
		kgo.ProducerBatchCompression(kafkaCompressionCodec(string(cfg.Compression))),
	}

	if mech != "" && mech != meteringv1alpha1.KafkaSASLNone {
		if cfg.SecretRef == nil || resolve == nil {
			return nil, &exporter.ExportError{
				Sink: name, Class: exporter.ClassConfig, Detail: "kafka.secretRef is required when saslMechanism is enabled",
			}
		}
		creds, err := resolve(ctx, *cfg.SecretRef)
		if err != nil {
			return nil, &exporter.ExportError{
				Sink: name, Class: exporter.ClassCredentials, Detail: "credentials unavailable", Err: err,
			}
		}
		if creds.SASLUsername == "" || creds.SASLPassword == "" {
			return nil, &exporter.ExportError{
				Sink: name, Class: exporter.ClassConfig, Detail: "kafka secret must provide saslUsername and saslPassword",
			}
		}
		switch mech {
		case meteringv1alpha1.KafkaSASLPlain:
			opts = append(opts, kgo.SASL(plain.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsMechanism()))
		case meteringv1alpha1.KafkaSASLSCRAMSHA256:
			opts = append(opts, kgo.SASL(scram.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsSha256Mechanism()))
		case meteringv1alpha1.KafkaSASLSCRAMSHA512:
			opts = append(opts, kgo.SASL(scram.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsSha512Mechanism()))
		default:
			return nil, &exporter.ExportError{
				Sink: name, Class: exporter.ClassConfig, Detail: fmt.Sprintf("unsupported kafka saslMechanism %q", mech),
			}
		}
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, &exporter.ExportError{
			Sink: name, Class: exporter.ClassConfig, Detail: "kafka client initialization failed",
		}
	}
	return &Sink{name: name, topic: topic, format: format, timeout: timeout, client: cl}, nil
}

func kafkaCompressionCodec(c string) kgo.CompressionCodec {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "none":
		return kgo.NoCompression()
	case "gzip":
		return kgo.GzipCompression()
	case "zstd":
		return kgo.ZstdCompression()
	default:
		return kgo.SnappyCompression()
	}
}
