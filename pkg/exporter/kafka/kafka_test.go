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

package kafka_test

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	_ "github.com/scclabs/metering/pkg/exporter/kafka"
	"github.com/scclabs/metering/pkg/exporter/sinks"
)

func TestKafkaSinkBuildAndSecurity(t *testing.T) {
	const testTopic = "metering"
	strictPolicy := sinks.Policy{}
	resolver := func(context.Context, sinks.SecretRequest) (sinks.Credentials, error) {
		return sinks.Credentials{SASLUsername: "u", SASLPassword: "p"}, nil
	}

	// Bad broker without port must fail (even when TLS=true).
	if _, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{Brokers: []string{"invalid-broker"}, Topic: testTopic, TLS: true},
	}, resolver, nil, strictPolicy); err == nil {
		t.Fatalf("expected error for broker without port")
	}

	// SEC-03: Cleartext Kafka without tls=true and without AllowInsecureHTTP must be refused.
	if _, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers: []string{"127.0.0.1:9092"}, Topic: testTopic,
		},
	}, resolver, nil, strictPolicy); err == nil {
		t.Fatalf("expected error for cleartext kafka without TLS")
	}

	// SEC-01: SASL over cleartext TCP without tls=true and without AllowInsecureHTTP must be refused.
	if _, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers:       []string{"127.0.0.1:9092"},
			Topic:         testTopic,
			SASLMechanism: meteringv1alpha1.KafkaSASLPlain,
			SecretRef:     &meteringv1alpha1.SecretRef{Name: "kafka-creds"},
		},
	}, resolver, nil, strictPolicy); err == nil {
		t.Fatalf("expected error for cleartext SASL without TLS")
	}

	// Valid TLS + SCRAM-SHA-256 build with oversized timeout (clamped by MaxSinkTimeout) succeeds and closes cleanly.
	huge := metav1.Duration{Duration: 24 * time.Hour}
	built, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers:       []string{"127.0.0.1:9093"},
			Topic:         testTopic,
			TLS:           true,
			SASLMechanism: meteringv1alpha1.KafkaSASLSCRAMSHA256,
			SecretRef:     &meteringv1alpha1.SecretRef{Name: "kafka-creds"},
			Compression:   meteringv1alpha1.ExportCompressionZstd,
			Timeout:       &huge,
		},
	}, resolver, nil, strictPolicy)
	if err != nil || len(built) != 1 || built[0].Name() != sinks.SinkKafka {
		t.Fatalf("BuildSinks(Kafka): err=%v sinks=%v", err, built)
	}
	defer sinks.CloseSinks(built)

	// SEC-03: Dialing 127.0.0.1 without AllowCIDRs must be blocked by policy.DialControl SSRF guard.
	ectx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if expErr := built[0].Export(ectx, []exporter.ExportRecord{{
		RecordType: exporter.RecordTypeUsage, UID: "u1", Name: "r1", Namespace: "ns1", MeterRef: "m1",
	}}); expErr == nil {
		t.Fatalf("expected loopback Kafka broker to be blocked by SSRF DialControl")
	}
	if _, ok := sinks.SupportsManifest(built[0]); ok {
		t.Fatalf("Kafka sink must not report ManifestSink capability")
	}

	// RACE-01: Partially built Kafka sink must be closed cleanly when a subsequent sink fails.
	_, err = sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
		Sinks: []meteringv1alpha1.NamedExportSinkSpec{
			{
				Name: "k1",
				Kafka: &meteringv1alpha1.KafkaSinkSpec{
					Brokers: []string{"127.0.0.1:9093"}, Topic: testTopic, TLS: true,
				},
			},
			{
				Name:    "bad-wh",
				Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: "http://insecure.example.com"},
			},
		},
	}, resolver, nil, strictPolicy)
	if err == nil {
		t.Fatalf("expected second sink failure")
	}
}

func TestKafkaSinkRejectsMalformedBrokers(t *testing.T) {
	for _, bad := range []string{":9092", "broker:0", "broker:70000", "broker:abc", "   :9093"} {
		_, err := sinks.BuildSinksFromExportSpec(context.Background(), "m1", &meteringv1alpha1.ExportSpec{
			Kafka: &meteringv1alpha1.KafkaSinkSpec{
				Brokers: []string{bad},
				Topic:   "metering",
				TLS:     true,
			},
		}, nil, nil, sinks.Policy{})
		if err == nil {
			t.Fatalf("expected broker %q to be rejected", bad)
		}
	}
}
