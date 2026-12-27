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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	defaultWebhookTimeout = 10 * time.Second

	// maxBatchRecords and maxBatchBytes bound a single webhook POST.
	maxBatchRecords = 10000
	maxBatchBytes   = 8 << 20

	headerContentType   = "Content-Type"
	headerAuthorization = "Authorization"
	headerMeteringSig   = "X-Metering-Signature"
	headerMeteringTS    = "X-Metering-Timestamp"
)

// WebhookSink POSTs records in JSON, CloudEvents, or FOCUS format. Instances are built by
// BuildSinksFromExportSpec, which validates the URL, headers, and TLS against the egress Policy.
//
// Batching: records are streamed directly into bounded chunks of at most maxBatchRecords records
// / ~maxBatchBytes without pre-materializing the whole batch in RAM.
type WebhookSink struct {
	name       string
	url        *url.URL
	format     string
	headers    http.Header
	secretReq  *SecretRequest
	resolve    SecretResolverFunc
	client     *http.Client
	httpClient *dynamicHTTPClient
	now        func() time.Time
}

// Name returns the sink identifier.
func (w *WebhookSink) Name() string {
	if w.name != "" {
		return w.name
	}
	return SinkWebhook
}

// Export streams records into bounded JSON chunks and POSTs each chunk sequentially.
func (w *WebhookSink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	creds, err := w.currentCreds(ctx)
	if err != nil {
		return err
	}

	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)
	elemBuf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(elemBuf)

	buf.WriteByte('[')
	var recs, items int
	flush := func() error {
		defer func() {
			buf.Reset() // safe: post revokes the transport's access to the payload
			buf.WriteByte('[')
			recs, items = 0, 0
		}()
		if items == 0 {
			return nil
		}
		if recs == 1 && w.format != exporter.FormatFOCUS {
			ct := exporter.ContentTypeJSON
			if w.format == exporter.FormatCloudEvents {
				ct = exporter.ContentTypeCloudEvents
			}
			return w.post(ctx, buf.Bytes()[1:], ct, creds)
		}
		buf.WriteByte(']')
		ct := exporter.ContentTypeJSON
		if w.format == exporter.FormatCloudEvents {
			ct = exporter.ContentTypeCloudEventsBatch
		}
		return w.post(ctx, buf.Bytes(), ct, creds)
	}

	for i := range records {
		if err := ctx.Err(); err != nil {
			return &ExportError{Sink: w.Name(), Class: ClassifyError(err), Err: err}
		}
		elemBuf.Reset()
		n := exporter.AppendElements(elemBuf, w.format, records[i])
		elem := elemBuf.Bytes()
		if recs > 0 && (recs >= maxBatchRecords || buf.Len()+len(elem)+2 > maxBatchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		if n > 0 {
			if items > 0 {
				buf.WriteByte(',')
			}
			buf.Write(elem)
			items += n
		}
		recs++
	}
	return flush()
}

func (w *WebhookSink) currentCreds(ctx context.Context) (Credentials, error) {
	if w.secretReq == nil {
		return Credentials{}, nil
	}
	creds, err := resolveSecretCredentials(ctx, w.Name(), *w.secretReq, w.resolve)
	if err != nil {
		return Credentials{}, err
	}
	if creds.BearerToken == "" && creds.HMACSecret == "" {
		return Credentials{}, &ExportError{
			Sink:   w.Name(),
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("secret %q must provide bearerToken and/or hmacSecret", w.secretReq.Name),
		}
	}
	return creds, nil
}

func (w *WebhookSink) post(ctx context.Context, payload []byte, contentType string, creds Credentials) error {
	cl := w.client
	if w.httpClient != nil && w.httpClient.hasDynamicTLS() {
		var err error
		if cl, err = w.httpClient.get(ctx); err != nil {
			return err
		}
	}
	body := newRevocableBody(payload)
	defer body.revoke()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url.String(), body)
	if err != nil {
		return &ExportError{Sink: w.Name(), Class: ClassConfig, Detail: "build request: " + RedactURL(w.url)}
	}
	req.ContentLength = int64(len(payload))
	req.Header = w.headers.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	req.Header.Set(headerContentType, contentType)
	if creds.BearerToken != "" {
		req.Header.Set(headerAuthorization, "Bearer "+creds.BearerToken)
	}
	if creds.HMACSecret != "" {
		ts := strconv.FormatInt(w.now().UTC().Unix(), 10)
		req.Header.Set(headerMeteringTS, ts)
		req.Header.Set(headerMeteringSig, ComputeHMACSignature(ts, payload, creds.HMACSecret))
	}
	return DoRequest(cl, req, w.Name())
}

// ExportManifest POSTs a WindowManifest wrapped as a CloudEvents v1.0 envelope to the webhook.
func (w *WebhookSink) ExportManifest(ctx context.Context, manifest exporter.WindowManifest) error {
	creds, err := w.currentCreds(ctx)
	if err != nil {
		return err
	}
	cluster := strings.TrimSpace(manifest.ClusterName)
	if cluster == "" {
		cluster = exporter.DefaultUnknownValue
	}
	genAt := manifest.GeneratedAt.UTC()
	if genAt.IsZero() {
		genAt = w.now().UTC()
	}

	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)
	dst := buf.AvailableBuffer()
	dst = append(dst, `{"specversion":`...)
	dst = exporter.AppendJSONString(dst, exporter.CloudEventSpecVersion)
	dst = append(dst, `,"id":`...)
	dst = exporter.AppendJSONString(dst, fmt.Sprintf("%s/%s/shard-%d/%d",
		cluster, manifest.MeterRef, manifest.ShardIndex, manifest.WindowStart.UTC().Unix()))
	dst = append(dst, `,"source":`...)
	dst = exporter.AppendJSONString(dst, "urn:k8s:cluster:"+url.PathEscape(cluster))
	dst = append(dst, `,"type":`...)
	dst = exporter.AppendJSONString(dst, exporter.CloudEventTypeManifest)
	dst = append(dst, `,"datacontenttype":`...)
	dst = exporter.AppendJSONString(dst, exporter.ContentTypeJSON)
	dst = append(dst, `,"time":`...)
	dst = exporter.AppendJSONTime(dst, genAt)
	dst = append(dst, `,"data":`...)
	dst = appendWindowManifestJSON(dst, manifest, genAt)
	dst = append(dst, '}')
	_, _ = buf.Write(dst)
	return w.post(ctx, buf.Bytes(), exporter.ContentTypeCloudEvents, creds)
}

func appendWindowManifestJSON(dst []byte, m exporter.WindowManifest, genAt time.Time) []byte {
	dst = append(dst, `{"manifestVersion":`...)
	dst = exporter.AppendJSONString(dst, m.ManifestVersion)
	if c := strings.TrimSpace(m.ClusterName); c != "" {
		dst = append(dst, `,"clusterName":`...)
		dst = exporter.AppendJSONString(dst, c)
	}
	dst = append(dst, `,"meterRef":`...)
	dst = exporter.AppendJSONString(dst, m.MeterRef)
	dst = append(dst, `,"shardIndex":`...)
	dst = strconv.AppendInt(dst, int64(m.ShardIndex), 10)
	dst = append(dst, `,"shardTotal":`...)
	dst = strconv.AppendInt(dst, int64(max(m.ShardTotal, 1)), 10)
	dst = append(dst, `,"windowStart":`...)
	dst = exporter.AppendJSONTime(dst, m.WindowStart)
	dst = append(dst, `,"windowEnd":`...)
	dst = exporter.AppendJSONTime(dst, m.WindowEnd)
	dst = append(dst, `,"recordCount":`...)
	dst = strconv.AppendInt(dst, int64(m.RecordCount), 10)
	dst = append(dst, `,"totals":`...)
	dst = exporter.AppendInt64MapJSON(dst, m.Totals)
	if m.SaturatedCount > 0 {
		dst = append(dst, `,"saturatedCount":`...)
		dst = strconv.AppendInt(dst, int64(m.SaturatedCount), 10)
	}
	if m.TotalsSaturated {
		dst = append(dst, `,"totalsSaturated":true`...)
	}
	if len(m.BatchHashes) > 0 {
		dst = append(dst, `,"batchHashes":[`...)
		for i, h := range m.BatchHashes {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = exporter.AppendJSONString(dst, h)
		}
		dst = append(dst, ']')
	}
	dst = append(dst, `,"generatedAt":`...)
	dst = exporter.AppendJSONTime(dst, genAt)
	dst = append(dst, '}')
	return dst
}

// ComputeHMACSignature computes the replay-protected Webhook signature header value
// `sha256=<HMAC-SHA256(secret, "<timestamp>.<payload>")>` (VULN-05).
func ComputeHMACSignature(timestamp string, payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte{'.'})
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
