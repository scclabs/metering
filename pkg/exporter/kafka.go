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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const defaultKafkaTimeout = 15 * time.Second

// KafkaSink streams sealed metering records to Apache Kafka / Redpanda using a pure-Go client.
// Records are keyed by "<cluster>/<namespace>" so all windows of a tenant preserve partition order,
// and carry an "x-metering-record-uid" header for downstream idempotent deduplication.
type KafkaSink struct {
	name    string
	topic   string
	format  string
	timeout time.Duration
	client  *kgo.Client
}

// Name returns the sink identifier.
func (k *KafkaSink) Name() string {
	if k.name != "" {
		return k.name
	}
	return SinkKafka
}

// Close closes the underlying Kafka client connections.
func (k *KafkaSink) Close() {
	if k != nil && k.client != nil {
		k.client.Close()
	}
}

// Export produces one Kafka message per ExportRecord (or per FOCUS row) synchronously with timeout.
func (k *KafkaSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	pctx := ctx
	var cancel context.CancelFunc
	if k.timeout > 0 {
		pctx, cancel = context.WithTimeout(ctx, k.timeout)
		defer cancel()
	}
	krecs := make([]*kgo.Record, 0, len(records))
	for _, r := range records {
		payload, _, err := FormatRecord(k.format, r)
		if err != nil {
			return &ExportError{Sink: k.Name(), Class: ClassEncode, Detail: err.Error()}
		}
		key := []byte(effectiveClusterName(r) + "/" + r.Namespace)
		krecs = append(krecs, &kgo.Record{
			Topic: k.topic,
			Key:   key,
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
		return &ExportError{Sink: k.Name(), Class: classifyError(err), Detail: "kafka produce failed", Err: err}
	}
	return nil
}

func buildKafkaSink(
	ctx context.Context,
	name string,
	cfg *meteringv1alpha1.KafkaSinkSpec,
	resolve SecretResolverFunc,
	policy Policy,
) (*KafkaSink, error) {
	if name == "" {
		name = SinkKafka
	}
	if len(cfg.Brokers) == 0 {
		return nil, configError(name, "kafka.brokers must not be empty")
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return nil, configError(name, "kafka.topic is required")
	}
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, configError(name, err.Error())
	}
	if format != FormatJSON && format != FormatCloudEvents && format != FormatFOCUS {
		return nil, configError(name, fmt.Sprintf("kafka format %q is not supported", format))
	}

	brokers := make([]string, 0, len(cfg.Brokers))
	for _, b := range cfg.Brokers {
		b = strings.TrimSpace(b)
		if b == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(b); err != nil {
			return nil, configError(name, fmt.Sprintf("invalid kafka broker %q (expected host:port)", b))
		}
		brokers = append(brokers, b)
	}
	if len(brokers) == 0 {
		return nil, configError(name, "kafka.brokers must contain at least one host:port")
	}

	timeout := defaultKafkaTimeout
	if cfg.Timeout != nil && cfg.Timeout.Duration > 0 {
		timeout = cfg.Timeout.Duration
	}

	dialer := &net.Dialer{
		Timeout:   min(timeout, 10*time.Second),
		KeepAlive: 30 * time.Second,
		Control:   policy.dialControl,
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.Dialer(dialer.DialContext),
		kgo.ProduceRequestTimeout(timeout),
		kgo.ProducerBatchCompression(kafkaCompressionCodec(string(cfg.Compression))),
	}

	if cfg.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicitly configured by operator
		}))
	}

	mech := cfg.SASLMechanism
	if mech != "" && mech != meteringv1alpha1.KafkaSASLNone {
		if cfg.SecretRef == nil || resolve == nil {
			return nil, configError(name, "kafka.secretRef is required when saslMechanism is enabled")
		}
		creds, err := resolve(ctx, *cfg.SecretRef)
		if err != nil {
			return nil, &ExportError{Sink: name, Class: ClassCredentials, Detail: err.Error(), Err: err}
		}
		if creds.SASLUsername == "" || creds.SASLPassword == "" {
			return nil, configError(name, "kafka secret must provide saslUsername and saslPassword")
		}
		switch mech {
		case meteringv1alpha1.KafkaSASLPlain:
			opts = append(opts, kgo.SASL(plain.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsMechanism()))
		case meteringv1alpha1.KafkaSASLSCRAMSHA256:
			opts = append(opts, kgo.SASL(scram.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsSha256Mechanism()))
		case meteringv1alpha1.KafkaSASLSCRAMSHA512:
			opts = append(opts, kgo.SASL(scram.Auth{User: creds.SASLUsername, Pass: creds.SASLPassword}.AsSha512Mechanism()))
		default:
			return nil, configError(name, fmt.Sprintf("unsupported kafka saslMechanism %q", mech))
		}
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, &ExportError{
			Sink: name, Class: ClassConfig, Detail: "init kafka client: " + err.Error(), Err: errors.Unwrap(err),
		}
	}
	return &KafkaSink{name: name, topic: topic, format: format, timeout: timeout, client: cl}, nil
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
