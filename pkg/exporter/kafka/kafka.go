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
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
)

const (
	defaultKafkaTimeout = 15 * time.Second
	maxKafkaBatchSize   = 5000
	maxKafkaBatchBytes  = 4 << 20   // 4 MiB uncompressed batch safety cap
	maxKafkaRecordBytes = 900 << 10 // safely below Kafka's 1,000,012B default ProducerBatchMaxBytes
	kafkaHeaderOverhead = 256
)

func init() {
	sinks.RegisterKafkaSinkBuilder(Build)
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
	return sinks.SinkKafka
}

// Close closes the underlying Kafka client connections.
func (k *Sink) Close() {
	if k != nil && k.client != nil {
		k.client.Close()
	}
}

// Export produces Kafka messages in bounded record-count and byte-size batches synchronously.
func (k *Sink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	krecs := make([]*kgo.Record, 0, min(len(records), maxKafkaBatchSize))
	batchBytes := 0

	flush := func() error {
		if len(krecs) == 0 {
			return nil
		}
		err := k.produceBatch(ctx, krecs)
		krecs = krecs[:0]
		batchBytes = 0
		return err
	}

	for i := range records {
		if err := ctx.Err(); err != nil {
			return &sinks.ExportError{Sink: k.Name(), Class: sinks.ClassifyError(err), Err: err}
		}
		r := records[i]
		payload, _, err := exporter.FormatRecord(k.format, r)
		if err != nil {
			return &sinks.ExportError{Sink: k.Name(), Class: sinks.ClassEncode, Detail: err.Error()}
		}
		// Skip empty FOCUS arrays ("[]") consistently with Webhook/S3/File semantics.
		if k.format == exporter.FormatFOCUS && bytes.Equal(payload, []byte("[]")) {
			continue
		}
		if len(payload) > maxKafkaRecordBytes {
			return &sinks.ExportError{
				Sink:   k.Name(),
				Class:  sinks.ClassEncode,
				Detail: "kafka record payload exceeds 1 MiB limit",
			}
		}
		cluster := exporter.EffectiveClusterName(r)
		keyBytes := []byte(cluster + "/" + r.Namespace)
		recSize := len(payload) + len(keyBytes) + kafkaHeaderOverhead
		if len(krecs) > 0 && (len(krecs) >= maxKafkaBatchSize || batchBytes+recSize > maxKafkaBatchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		krecs = append(krecs, &kgo.Record{
			Topic: k.topic,
			Key:   keyBytes,
			Value: payload,
			Headers: []kgo.RecordHeader{
				{Key: "x-metering-record-uid", Value: []byte(r.UID)},
				{Key: "x-metering-record-type", Value: []byte(r.RecordType)},
				{Key: "x-metering-meter", Value: []byte(r.MeterRef)},
			},
		})
		batchBytes += recSize
	}
	return flush()
}

func (k *Sink) produceBatch(ctx context.Context, krecs []*kgo.Record) error {
	pctx := ctx
	var cancel context.CancelFunc
	if k.timeout > 0 {
		pctx, cancel = context.WithTimeout(ctx, k.timeout)
		defer cancel()
	}
	res := k.client.ProduceSync(pctx, krecs...)
	if err := res.FirstErr(); err != nil {
		class := sinks.ClassifyError(err)
		if errors.Is(err, kerr.MessageTooLarge) {
			class = sinks.ClassEncode
		} else if class == sinks.ClassUnknown {
			class = sinks.ClassNetwork
		}
		return &sinks.ExportError{
			Sink:   k.Name(),
			Class:  class,
			Detail: "kafka produce failed",
			Err:    err,
		}
	}
	return nil
}

// Build validates cfg against policy and constructs a Kafka Sink supporting custom CA/mTLS (ADD-01)
// and capped timeouts (VULN-04).
func Build(
	ctx context.Context,
	meterName string,
	name string,
	cfg *meteringv1alpha1.KafkaSinkSpec,
	resolve sinks.SecretResolverFunc,
	tlsResolve sinks.TLSResolverFunc,
	policy sinks.Policy,
) (sinks.Sink, error) {
	if name == "" {
		name = sinks.SinkKafka
	}
	if len(cfg.Brokers) == 0 {
		return nil, &sinks.ExportError{Sink: name, Class: sinks.ClassConfig, Detail: "kafka.brokers must not be empty"}
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return nil, &sinks.ExportError{Sink: name, Class: sinks.ClassConfig, Detail: "kafka.topic is required"}
	}
	format, err := exporter.NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, &sinks.ExportError{Sink: name, Class: sinks.ClassConfig, Detail: err.Error()}
	}
	if format != exporter.FormatJSON && format != exporter.FormatCloudEvents && format != exporter.FormatFOCUS {
		return nil, &sinks.ExportError{
			Sink: name, Class: sinks.ClassConfig, Detail: fmt.Sprintf("kafka format %q is not supported", format),
		}
	}

	// SEC-01 & SEC-03: Refuse cleartext Kafka connections by default unless insecure transport
	// is explicitly enabled on the controller (--export-allow-insecure-http).
	mech := cfg.SASLMechanism
	if !cfg.TLS && !policy.AllowInsecureHTTP {
		return nil, &sinks.ExportError{
			Sink:   name,
			Class:  sinks.ClassConfig,
			Detail: "cleartext kafka requires tls=true (or --export-allow-insecure-http)",
		}
	}

	brokers, hosts, err := parseKafkaBrokers(name, cfg.Brokers)
	if err != nil {
		return nil, err
	}

	timeout := sinks.SinkTimeout(cfg.Timeout, defaultKafkaTimeout)

	var baseTLS *tls.Config
	if cfg.TLS {
		tlsMat, err := sinks.ResolveSinkTLS(ctx, name, meterName, hosts, cfg.CASecretRef, cfg.TLSSecretRef, tlsResolve)
		if err != nil {
			return nil, err
		}
		baseTLS, err = sinks.BuildTLSConfig(cfg.InsecureSkipVerify, tlsMat)
		if err != nil {
			return nil, &sinks.ExportError{Sink: name, Class: sinks.ClassConfig, Detail: err.Error()}
		}
	}

	dialer := &net.Dialer{
		Timeout:   min(timeout, 10*time.Second),
		KeepAlive: 30 * time.Second,
		Control:   policy.DialControl,
	}

	dialFn := dialer.DialContext
	if cfg.TLS {
		caRef, tlsRef := cfg.CASecretRef, cfg.TLSSecretRef
		insecure := cfg.InsecureSkipVerify
		// SEC-03 & ADD-01: Bind ServerName dynamically to the dialed broker host and refresh
		// rotated CA/mTLS bundles dynamically from tlsResolve on each new broker connection.
		dialFn = func(dctx context.Context, network, host string) (net.Conn, error) {
			serverName, _, splitErr := net.SplitHostPort(host)
			if splitErr != nil {
				serverName = host
			}
			tlsCfg := baseTLS.Clone()
			if caRef != nil || tlsRef != nil {
				if mat, err := sinks.ResolveSinkTLS(dctx, name, meterName, hosts, caRef, tlsRef, tlsResolve); err == nil {
					if fresh, bErr := sinks.BuildTLSConfig(insecure, mat); bErr == nil {
						tlsCfg = fresh
					}
				}
			}
			tlsCfg.ServerName = serverName
			td := &tls.Dialer{
				NetDialer: dialer,
				Config:    tlsCfg,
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
		saslOpt, err := buildKafkaSASLOpt(ctx, name, meterName, mech, cfg.SecretRef, hosts, resolve)
		if err != nil {
			return nil, err
		}
		opts = append(opts, saslOpt)
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, &sinks.ExportError{
			Sink: name, Class: sinks.ClassConfig, Detail: "kafka client initialization failed",
		}
	}
	return &Sink{name: name, topic: topic, format: format, timeout: timeout, client: cl}, nil
}

func parseKafkaBrokers(name string, raw []string) ([]string, []string, error) {
	brokers := make([]string, 0, len(raw))
	hosts := make([]string, 0, len(raw))
	for _, b := range raw {
		b = strings.TrimSpace(b)
		if b == "" {
			continue
		}
		h, pStr, splitErr := net.SplitHostPort(b)
		port, portErr := strconv.Atoi(pStr)
		if splitErr != nil || strings.TrimSpace(h) == "" || portErr != nil || port < 1 || port > 65535 {
			return nil, nil, &sinks.ExportError{
				Sink: name, Class: sinks.ClassConfig, Detail: "invalid kafka broker (expected host:port)",
			}
		}
		brokers = append(brokers, b)
		hosts = append(hosts, h)
	}
	if len(brokers) == 0 {
		return nil, nil, &sinks.ExportError{
			Sink: name, Class: sinks.ClassConfig, Detail: "kafka.brokers must contain at least one host:port",
		}
	}
	return brokers, hosts, nil
}

func buildKafkaSASLOpt(
	ctx context.Context,
	name, meterName string,
	mech meteringv1alpha1.KafkaSASLMechanism,
	secretRef *meteringv1alpha1.SecretRef,
	hosts []string,
	resolve sinks.SecretResolverFunc,
) (kgo.Opt, error) {
	if secretRef == nil || resolve == nil {
		return nil, &sinks.ExportError{
			Sink: name, Class: sinks.ClassConfig, Detail: "kafka.secretRef is required when saslMechanism is enabled",
		}
	}
	secretReq := sinks.SecretRequest{
		Name:          secretRef.Name,
		MeterName:     meterName,
		TargetHosts:   hosts,
		RequireOpaque: true,
	}
	fetchSASL := func(sctx context.Context) (string, string, error) {
		creds, err := resolve(sctx, secretReq)
		if err != nil {
			return "", "", &sinks.ExportError{
				Sink: name, Class: sinks.ClassCredentials, Detail: "credentials unavailable", Err: err,
			}
		}
		if creds.SASLUsername == "" || creds.SASLPassword == "" {
			return "", "", &sinks.ExportError{
				Sink: name, Class: sinks.ClassCredentials, Detail: "kafka secret must provide saslUsername and saslPassword",
			}
		}
		return creds.SASLUsername, creds.SASLPassword, nil
	}
	// Validate credentials eagerly at build time; callbacks refresh rotated SASL credentials dynamically.
	if _, _, err := fetchSASL(ctx); err != nil {
		return nil, err
	}
	switch mech {
	case meteringv1alpha1.KafkaSASLPlain:
		return kgo.SASL(plain.Plain(func(sctx context.Context) (plain.Auth, error) {
			u, p, err := fetchSASL(sctx)
			return plain.Auth{User: u, Pass: p}, err
		})), nil
	case meteringv1alpha1.KafkaSASLSCRAMSHA256:
		return kgo.SASL(scram.Sha256(func(sctx context.Context) (scram.Auth, error) {
			u, p, err := fetchSASL(sctx)
			return scram.Auth{User: u, Pass: p}, err
		})), nil
	case meteringv1alpha1.KafkaSASLSCRAMSHA512:
		return kgo.SASL(scram.Sha512(func(sctx context.Context) (scram.Auth, error) {
			u, p, err := fetchSASL(sctx)
			return scram.Auth{User: u, Pass: p}, err
		})), nil
	default:
		return nil, &sinks.ExportError{
			Sink: name, Class: sinks.ClassConfig, Detail: fmt.Sprintf("unsupported kafka saslMechanism %q", mech),
		}
	}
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
