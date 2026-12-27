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
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	defaultOTLPTimeout  = 15 * time.Second
	maxOTLPBatchRecords = 5000
	maxOTLPBatchBytes   = 4 << 20 // 4 MiB uncompressed safety cap (VULN-04)
)

// OTLPSink exports sealed metering records as OpenTelemetry OTLP/HTTP JSON Logs
// (ExportLogsServiceRequest) over the SSRF-hardened HTTP client using zero-reflection
// streaming encoding with rich structured metering attributes (ADD-05).
type OTLPSink struct {
	name       string
	endpoint   *url.URL
	headers    http.Header
	gzip       bool
	secretReq  *SecretRequest
	resolve    SecretResolverFunc
	client     *http.Client
	httpClient *dynamicHTTPClient
}

// Name returns the sink identifier.
func (o *OTLPSink) Name() string {
	if o.name != "" {
		return o.name
	}
	return SinkOTLP
}

func (o *OTLPSink) currentCreds(ctx context.Context) (Credentials, error) {
	if o.secretReq == nil {
		return Credentials{}, nil
	}
	creds, err := resolveSecretCredentials(ctx, o.Name(), *o.secretReq, o.resolve)
	if err != nil {
		return Credentials{}, err
	}
	if creds.BearerToken == "" {
		return Credentials{}, &ExportError{
			Sink:   o.Name(),
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("secret %q must provide bearerToken", o.secretReq.Name),
		}
	}
	return creds, nil
}

// Export serializes records in bounded chunks (<= 5,000 records and <= 4 MiB uncompressed)
// as OTLP/HTTP JSON Logs and POSTs them to the collector.
func (o *OTLPSink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	creds, err := o.currentCreds(ctx)
	if err != nil {
		return err
	}

	parts := partitionRecords(records, func(r exporter.ExportRecord) string {
		return exporter.EffectiveClusterName(r) + "\x00" + r.MeterRef + "\x00" + r.Namespace
	})

	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)
	recScratch := make([]byte, 0, 2048)
	bodyScratch := make([]byte, 0, 1024)
	var keyScratch []string

	var (
		batchRecs   int
		hasResLog   bool
		openResLog  bool
		currentMeta struct{ cluster, ns, meter string }
	)

	startBatch := func() {
		buf.Reset()
		buf.WriteString(`{"resourceLogs":[`)
		batchRecs = 0
		hasResLog = false
		openResLog = false
	}

	openResource := func(cluster, ns, meter string) {
		if hasResLog {
			buf.WriteByte(',')
		}
		dst := buf.AvailableBuffer()
		dst = append(dst, `{"resource":{"attributes":[`...)
		dst = appendOTLPStrAttr(dst, "service.name", "metering", false)
		dst = appendOTLPStrAttr(dst, "k8s.cluster.name", cluster, true)
		dst = appendOTLPStrAttr(dst, "k8s.namespace.name", ns, true)
		dst = appendOTLPStrAttr(dst, "metering.meter.name", meter, true)
		dst = append(dst, `]},"scopeLogs":[{"scope":{"name":"metering.scclabs.dev/v1alpha1"},"logRecords":[`...)
		_, _ = buf.Write(dst)
		hasResLog = true
		openResLog = true
		currentMeta.cluster, currentMeta.ns, currentMeta.meter = cluster, ns, meter
	}

	closeResource := func() {
		if openResLog {
			buf.WriteString(`]}]}`)
			openResLog = false
		}
	}

	flush := func() error {
		if batchRecs == 0 {
			return nil
		}
		closeResource()
		buf.WriteString(`]}`)
		if err := o.postPayload(ctx, buf.Bytes(), creds); err != nil {
			return err
		}
		startBatch()
		return nil
	}

	startBatch()
	now := time.Now().UTC()
	for _, part := range parts {
		first := part[0]
		cluster := exporter.EffectiveClusterName(first)
		ns := first.Namespace
		meter := first.MeterRef
		resRecords := 0

		for i := range part {
			if err := ctx.Err(); err != nil {
				return &ExportError{Sink: o.Name(), Class: ClassifyError(err), Err: err}
			}
			bodyScratch = part[i].AppendJSON(bodyScratch[:0])
			recScratch, keyScratch = appendOTLPLogRecord(recScratch[:0], keyScratch[:0], part[i], bodyScratch, now)

			if batchRecs > 0 && (batchRecs >= maxOTLPBatchRecords || buf.Len()+len(recScratch)+128 > maxOTLPBatchBytes) {
				if err := flush(); err != nil {
					return err
				}
				resRecords = 0
			}
			if !openResLog || currentMeta.cluster != cluster || currentMeta.ns != ns || currentMeta.meter != meter {
				closeResource()
				openResource(cluster, ns, meter)
				resRecords = 0
			}
			if resRecords > 0 {
				buf.WriteByte(',')
			}
			_, _ = buf.Write(recScratch)
			resRecords++
			batchRecs++
		}
		closeResource()
	}
	return flush()
}

func (o *OTLPSink) postPayload(ctx context.Context, payload []byte, creds Credentials) error {
	var sendBuf *bytes.Buffer
	wire := payload
	if o.gzip {
		sendBuf = exporter.GetChunkBuffer()
		defer exporter.PutChunkBuffer(sendBuf)
		zw := borrowGzipWriter(sendBuf)
		_, wErr := zw.Write(payload)
		cErr := zw.Close()
		releaseGzipWriter(zw)
		if wErr != nil {
			return &ExportError{Sink: o.Name(), Class: ClassEncode, Detail: wErr.Error()}
		}
		if cErr != nil {
			return &ExportError{Sink: o.Name(), Class: ClassEncode, Detail: cErr.Error()}
		}
		wire = sendBuf.Bytes()
	}

	cl := o.client
	if o.httpClient != nil && o.httpClient.hasDynamicTLS() {
		var err error
		if cl, err = o.httpClient.get(ctx); err != nil {
			return err
		}
	}
	body := newRevocableBody(wire)
	defer body.revoke()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint.String(), body)
	if err != nil {
		return &ExportError{Sink: o.Name(), Class: ClassConfig, Detail: "build request: " + RedactURL(o.endpoint)}
	}
	req.ContentLength = int64(len(wire))
	req.Header = o.headers.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	req.Header.Set(headerContentType, exporter.ContentTypeJSON)
	if o.gzip {
		req.Header.Set(headerContentEncoding, "gzip")
	}
	if creds.BearerToken != "" {
		req.Header.Set(headerAuthorization, "Bearer "+creds.BearerToken)
	}
	return DoRequest(cl, req, o.Name())
}

func appendOTLPLogRecord(
	dst []byte, keyScratch []string, r exporter.ExportRecord, bodyJSON []byte, fallbackNow time.Time,
) ([]byte, []string) {
	tLog := r.WindowEnd.UTC()
	if tLog.IsZero() {
		tLog = r.WindowStart.UTC()
	}
	if tLog.IsZero() {
		tLog = fallbackNow
	}
	tObs := r.ExportedAt.UTC()
	if tObs.IsZero() {
		tObs = tLog
	}

	dst = append(dst, `{"timeUnixNano":"`...)
	dst = strconv.AppendInt(dst, tLog.UnixNano(), 10)
	dst = append(dst, `","observedTimeUnixNano":"`...)
	dst = strconv.AppendInt(dst, tObs.UnixNano(), 10)
	dst = append(dst, `","severityText":"INFO","body":{"stringValue":`...)
	dst = appendJSONQuotedBytes(dst, bodyJSON)
	dst = append(dst, `},"attributes":[`...)

	dst = appendOTLPStrAttr(dst, "metering.record.type", r.RecordType, false)
	dst = appendOTLPStrAttr(dst, "metering.record.uid", r.UID, true)
	dst = appendOTLPStrAttr(dst, "metering.record.name", r.Name, true)
	dst = appendOTLPTimeAttr(dst, "metering.window.start", r.WindowStart)
	dst = appendOTLPTimeAttr(dst, "metering.window.end", r.WindowEnd)
	dst = appendOTLPIntAttr(dst, "metering.active_seconds", r.ActiveSeconds)

	if r.ResourceRef.Kind != "" {
		dst = appendOTLPStrAttr(dst, "metering.resource.kind", r.ResourceRef.Kind, true)
	}
	if r.ResourceRef.Name != "" {
		dst = appendOTLPStrAttr(dst, "metering.resource.name", r.ResourceRef.Name, true)
	}
	if r.WorkloadRef.Kind != "" {
		dst = appendOTLPStrAttr(dst, "metering.workload.kind", r.WorkloadRef.Kind, true)
	}
	if r.WorkloadRef.Name != "" {
		dst = appendOTLPStrAttr(dst, "metering.workload.name", r.WorkloadRef.Name, true)
	}

	if r.Usage.CPUMilliCoreSeconds > 0 {
		dst = appendOTLPIntAttr(dst, "metering.usage.cpu_millicore_seconds", r.Usage.CPUMilliCoreSeconds)
	}
	if r.Usage.MemoryByteSeconds > 0 {
		dst = appendOTLPIntAttr(dst, "metering.usage.memory_byte_seconds", r.Usage.MemoryByteSeconds)
	}
	if r.Usage.EphemeralStorageByteSeconds > 0 {
		dst = appendOTLPIntAttr(dst, "metering.usage.ephemeral_storage_byte_seconds", r.Usage.EphemeralStorageByteSeconds)
	}
	if r.Usage.StorageByteSeconds > 0 {
		dst = appendOTLPIntAttr(dst, "metering.usage.storage_byte_seconds", r.Usage.StorageByteSeconds)
	}
	if r.Usage.SnapshotStorageByteSeconds > 0 {
		dst = appendOTLPIntAttr(dst, "metering.usage.snapshot_storage_byte_seconds", r.Usage.SnapshotStorageByteSeconds)
	}
	if len(r.Usage.ExtendedSeconds) > 0 {
		keyScratch = keyScratch[:0]
		for k, sec := range r.Usage.ExtendedSeconds {
			if sec > 0 {
				keyScratch = append(keyScratch, k)
			}
		}
		slices.Sort(keyScratch)
		for _, k := range keyScratch {
			dst = appendOTLPPrefixedIntAttr(dst, "metering.usage.extended.", k, r.Usage.ExtendedSeconds[k])
		}
	}
	if len(r.Dimensions) > 0 {
		keyScratch = keyScratch[:0]
		for k := range r.Dimensions {
			keyScratch = append(keyScratch, k)
		}
		slices.Sort(keyScratch)
		for _, k := range keyScratch {
			dst = appendOTLPPrefixedStrAttr(dst, "metering.dimension.", k, r.Dimensions[k])
		}
	}
	dst = append(dst, `]}`...)
	return dst, keyScratch
}

func appendOTLPTimeAttr(dst []byte, k string, t time.Time) []byte {
	dst = append(dst, `,{"key":`...)
	dst = exporter.AppendJSONString(dst, k)
	dst = append(dst, `,"value":{"stringValue":"`...)
	dst = t.UTC().AppendFormat(dst, time.RFC3339)
	dst = append(dst, `"}}`...)
	return dst
}

func appendOTLPPrefixedStrAttr(dst []byte, prefix, k, v string) []byte {
	dst = append(dst, `,{"key":"`...)
	dst = append(dst, prefix...)
	dst = appendJSONUnquotedString(dst, k)
	dst = append(dst, `","value":{"stringValue":`...)
	dst = exporter.AppendJSONString(dst, v)
	dst = append(dst, `}}`...)
	return dst
}

func appendOTLPPrefixedIntAttr(dst []byte, prefix, k string, v int64) []byte {
	dst = append(dst, `,{"key":"`...)
	dst = append(dst, prefix...)
	dst = appendJSONUnquotedString(dst, k)
	dst = append(dst, `","value":{"intValue":"`...)
	dst = strconv.AppendInt(dst, v, 10)
	dst = append(dst, `"}}`...)
	return dst
}

// appendJSONQuotedBytes appends a JSON string literal for raw UTF-8 JSON bytes without allocation.
func appendJSONQuotedBytes(dst, src []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i := range src {
		c := src[i]
		if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
			continue
		}
		dst = append(dst, src[start:i]...)
		switch c {
		case '"':
			dst = append(dst, `\"`...)
		case '\\':
			dst = append(dst, `\\`...)
		case '\n':
			dst = append(dst, `\n`...)
		case '\r':
			dst = append(dst, `\r`...)
		case '\t':
			dst = append(dst, `\t`...)
		default:
			const hexDigits = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		start = i + 1
	}
	dst = append(dst, src[start:]...)
	return append(dst, '"')
}

func appendJSONUnquotedString(dst []byte, s string) []byte {
	n := len(dst)
	quoted := exporter.AppendJSONString(dst, s)
	copy(quoted[n:], quoted[n+1:len(quoted)-1])
	return quoted[:len(quoted)-2]
}

func appendOTLPStrAttr(dst []byte, k, v string, comma bool) []byte {
	if comma {
		dst = append(dst, ',')
	}
	dst = append(dst, `{"key":`...)
	dst = exporter.AppendJSONString(dst, k)
	dst = append(dst, `,"value":{"stringValue":`...)
	dst = exporter.AppendJSONString(dst, v)
	dst = append(dst, `}}`...)
	return dst
}

func appendOTLPIntAttr(dst []byte, k string, v int64) []byte {
	dst = append(dst, `,{"key":`...)
	dst = exporter.AppendJSONString(dst, k)
	dst = append(dst, `,"value":{"intValue":"`...)
	dst = strconv.AppendInt(dst, v, 10)
	dst = append(dst, `"}}`...)
	return dst
}
