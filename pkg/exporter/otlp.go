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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
)

const defaultOTLPTimeout = 15 * time.Second

// OTLPSink exports sealed metering records as OpenTelemetry OTLP/HTTP JSON Logs
// (ExportLogsServiceRequest) over the SSRF-hardened HTTP client.
type OTLPSink struct {
	name     string
	endpoint *url.URL
	headers  map[string]string
	gzip     bool
	creds    Credentials
	client   *http.Client
}

// Name returns the sink identifier.
func (o *OTLPSink) Name() string {
	if o.name != "" {
		return o.name
	}
	return SinkOTLP
}

// Export serializes records in batches as OTLP/HTTP JSON Logs and POSTs them to the collector.
func (o *OTLPSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	for chunk := range slices.Chunk(records, maxBatchRecords) {
		payload, err := encodeOTLPLogsJSON(chunk)
		if err != nil {
			return &ExportError{Sink: o.Name(), Class: ClassEncode, Detail: err.Error()}
		}
		if o.gzip {
			if payload, err = gzipBytes(payload); err != nil {
				return &ExportError{Sink: o.Name(), Class: ClassEncode, Detail: err.Error()}
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint.String(), bytes.NewReader(payload))
		if err != nil {
			return &ExportError{Sink: o.Name(), Class: ClassConfig, Detail: "build request: " + redactURL(o.endpoint)}
		}
		req.Header.Set(headerContentType, ContentTypeJSON)
		if o.gzip {
			req.Header.Set(headerContentEncoding, "gzip")
		}
		for k, v := range o.headers {
			req.Header.Set(k, v)
		}
		if o.creds.BearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+o.creds.BearerToken)
		}
		if err := doRequest(o.client, req, o.Name()); err != nil {
			return err
		}
	}
	return nil
}

type otlpExportLogsRequest struct {
	ResourceLogs []otlpResourceLogs `json:"resourceLogs"`
}

type otlpResourceLogs struct {
	Resource  otlpResource    `json:"resource"`
	ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeLogs struct {
	Scope      otlpScope       `json:"scope"`
	LogRecords []otlpLogRecord `json:"logRecords"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpLogRecord struct {
	TimeUnixNano         string         `json:"timeUnixNano"`
	ObservedTimeUnixNano string         `json:"observedTimeUnixNano"`
	SeverityText         string         `json:"severityText"`
	Body                 otlpAnyValue   `json:"body"`
	Attributes           []otlpKeyValue `json:"attributes"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
}

func otlpStr(k, v string) otlpKeyValue {
	return otlpKeyValue{Key: k, Value: otlpAnyValue{StringValue: &v}}
}

func otlpInt(k string, v int64) otlpKeyValue {
	s := strconv.FormatInt(v, 10)
	return otlpKeyValue{Key: k, Value: otlpAnyValue{IntValue: &s}}
}

func encodeOTLPLogsJSON(records []ExportRecord) ([]byte, error) {
	// Group by (cluster, meter, namespace) so each OTLP Resource carries tenant context cleanly.
	parts := partitionRecords(records, func(r ExportRecord) string {
		return effectiveClusterName(r) + "\x00" + r.MeterRef + "\x00" + r.Namespace
	})
	resLogs := make([]otlpResourceLogs, 0, len(parts))
	for _, part := range parts {
		first := part[0]
		logRecs := make([]otlpLogRecord, 0, len(part))
		for _, r := range part {
			raw, err := json.Marshal(r)
			if err != nil {
				return nil, fmt.Errorf("marshal otlp record body: %w", err)
			}
			bodyStr := string(raw)
			attrs := []otlpKeyValue{
				otlpStr("metering.record.type", r.RecordType),
				otlpStr("metering.record.uid", r.UID),
				otlpStr("metering.record.name", r.Name),
				otlpStr("metering.window.start", r.WindowStart.UTC().Format(time.RFC3339)),
				otlpStr("metering.window.end", r.WindowEnd.UTC().Format(time.RFC3339)),
				otlpInt("metering.active_seconds", r.ActiveSeconds),
			}
			if r.Usage.CPUMilliCoreSeconds > 0 {
				attrs = append(attrs, otlpInt("metering.usage.cpu_millicore_seconds", r.Usage.CPUMilliCoreSeconds))
			}
			if r.Usage.MemoryByteSeconds > 0 {
				attrs = append(attrs, otlpInt("metering.usage.memory_byte_seconds", r.Usage.MemoryByteSeconds))
			}
			if r.Usage.StorageByteSeconds > 0 {
				attrs = append(attrs, otlpInt("metering.usage.storage_byte_seconds", r.Usage.StorageByteSeconds))
			}
			logRecs = append(logRecs, otlpLogRecord{
				TimeUnixNano:         strconv.FormatInt(r.WindowEnd.UTC().UnixNano(), 10),
				ObservedTimeUnixNano: strconv.FormatInt(r.ExportedAt.UTC().UnixNano(), 10),
				SeverityText:         "INFO",
				Body:                 otlpAnyValue{StringValue: &bodyStr},
				Attributes:           attrs,
			})
		}
		resLogs = append(resLogs, otlpResourceLogs{
			Resource: otlpResource{
				Attributes: []otlpKeyValue{
					otlpStr("service.name", "metering"),
					otlpStr("k8s.cluster.name", effectiveClusterName(first)),
					otlpStr("k8s.namespace.name", first.Namespace),
					otlpStr("metering.meter.name", first.MeterRef),
				},
			},
			ScopeLogs: []otlpScopeLogs{{
				Scope:      otlpScope{Name: "metering.scclabs.dev/v1alpha1"},
				LogRecords: logRecs,
			}},
		})
	}
	return json.Marshal(otlpExportLogsRequest{ResourceLogs: resLogs})
}
