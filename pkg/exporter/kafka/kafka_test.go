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

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	_ "github.com/scclabs/metering/pkg/exporter/kafka"
)

func TestKafkaSinkBuildAndSecurity(t *testing.T) {
	const testTopic = "metering"
	strictPolicy := exporter.Policy{}
	resolver := func(context.Context, meteringv1alpha1.SecretRef) (exporter.Credentials, error) {
		return exporter.Credentials{SASLUsername: "u", SASLPassword: "p"}, nil
	}

	// Bad broker without port must fail (even when TLS=true).
	if _, err := exporter.BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{Brokers: []string{"invalid-broker"}, Topic: testTopic, TLS: true},
	}, resolver, strictPolicy); err == nil {
		t.Fatalf("expected error for broker without port")
	}

	// SEC-03: Cleartext Kafka (even with SASL=NONE) without tls=true and without AllowInsecureHTTP must be refused.
	if _, err := exporter.BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers: []string{"127.0.0.1:9092"},
			Topic:   testTopic,
		},
	}, resolver, strictPolicy); err == nil {
		t.Fatalf("expected error for cleartext kafka without TLS")
	}

	// SEC-01: SASL over cleartext TCP without tls=true and without AllowInsecureHTTP must be refused.
	if _, err := exporter.BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers:       []string{"127.0.0.1:9092"},
			Topic:         testTopic,
			SASLMechanism: meteringv1alpha1.KafkaSASLPlain,
			SecretRef:     &meteringv1alpha1.SecretRef{Name: "kafka-creds"},
		},
	}, resolver, strictPolicy); err == nil {
		t.Fatalf("expected error for cleartext SASL without TLS")
	}

	// Valid TLS + SCRAM-SHA-256 build succeeds and closes cleanly.
	sinks, err := exporter.BuildSinksFromExportSpec(context.Background(), &meteringv1alpha1.ExportSpec{
		Kafka: &meteringv1alpha1.KafkaSinkSpec{
			Brokers:       []string{"127.0.0.1:9093"},
			Topic:         testTopic,
			TLS:           true,
			SASLMechanism: meteringv1alpha1.KafkaSASLSCRAMSHA256,
			SecretRef:     &meteringv1alpha1.SecretRef{Name: "kafka-creds"},
			Compression:   meteringv1alpha1.ExportCompressionZstd,
		},
	}, resolver, strictPolicy)
	if err != nil || len(sinks) != 1 || sinks[0].Name() != exporter.SinkKafka {
		t.Fatalf("BuildSinks(Kafka): err=%v sinks=%v", err, sinks)
	}
	// SEC-03: Dialing 127.0.0.1 without AllowCIDRs must be blocked by policy.DialControl SSRF guard.
	if expErr := sinks[0].Export(context.Background(), []exporter.ExportRecord{{
		RecordType: exporter.RecordTypeUsage, UID: "u1", Name: "r1", Namespace: "ns1", MeterRef: "m1",
	}}); expErr == nil {
		t.Fatalf("expected loopback Kafka broker to be blocked by SSRF DialControl")
	}
	if _, ok := exporter.SupportsManifest(sinks[0]); ok {
		t.Fatalf("Kafka sink must not report ManifestSink capability")
	}
	if c, ok := sinks[0].(interface{ Close() }); ok {
		c.Close()
	}
}
