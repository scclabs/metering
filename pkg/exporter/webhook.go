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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	defaultWebhookTimeout = 10 * time.Second

	// maxBatchRecords and maxBatchBytes bound a single webhook POST.
	maxBatchRecords = 10000
	maxBatchBytes   = 8 << 20

	headerContentType   = "Content-Type"
	headerAuthorization = "Authorization"
	headerMeteringSig   = "X-Metering-Signature"
)

// WebhookSink POSTs records in JSON, CloudEvents, or FOCUS format. Instances are built by
// BuildSinksFromExportSpec, which validates the URL and headers against the egress Policy.
//
// Batching: records are sent as JSON arrays of at most maxBatchRecords records / ~maxBatchBytes.
// A chunk holding exactly one record is sent in single form (a JSON object, or a structured
// CloudEvent with Content-Type application/cloudevents+json); larger chunks use arrays (CloudEvents
// use application/cloudevents-batch+json). FOCUS payloads are always row arrays, and chunks that
// produce zero FOCUS rows are skipped.
type WebhookSink struct {
	url     *url.URL
	format  string
	headers http.Header
	creds   Credentials
	client  *http.Client
}

var chunkBufferPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// Name returns the sink identifier.
func (w *WebhookSink) Name() string { return SinkWebhook }

// Export encodes records (in parallel for large batches) into bounded chunks and POSTs each chunk.
func (w *WebhookSink) Export(ctx context.Context, records []ExportRecord) error {
	segments, err := encodeSegments(w.format, records)
	defer releaseSegments(segments)
	if err != nil {
		return &ExportError{Sink: SinkWebhook, Class: ClassEncode, Detail: err.Error()}
	}

	buf := chunkBufferPool.Get().(*bytes.Buffer) // '[' + comma separated elements
	defer chunkBufferPool.Put(buf)
	buf.Reset()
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
		if recs == 1 && w.format != FormatFOCUS {
			ct := ContentTypeJSON
			if w.format == FormatCloudEvents {
				ct = ContentTypeCloudEvents
			}
			return w.post(ctx, buf.Bytes()[1:], ct)
		}
		buf.WriteByte(']')
		ct := ContentTypeJSON
		if w.format == FormatCloudEvents {
			ct = ContentTypeCloudEventsBatch
		}
		return w.post(ctx, buf.Bytes(), ct)
	}

	remaining := len(records)
	for _, seg := range segments {
		start := 0
		for i, end := range seg.ends {
			elem := seg.buf.Bytes()[start:end]
			start = end
			if recs > 0 && (recs >= maxBatchRecords || buf.Len()+len(elem)+2 > maxBatchBytes) {
				if err := flush(); err != nil {
					return err
				}
			}
			if buf.Len() == 1 {
				// Pre-size the chunk from the first record to avoid repeated growth.
				buf.Grow(min(maxBatchBytes, (len(elem)+1)*min(remaining, maxBatchRecords)) + 2)
			}
			if n := seg.items[i]; n > 0 {
				if items > 0 {
					buf.WriteByte(',')
				}
				buf.Write(elem)
				items += n
			}
			recs++
			remaining--
		}
	}
	return flush()
}

func (w *WebhookSink) post(ctx context.Context, payload []byte, contentType string) error {
	body := newRevocableBody(payload)
	defer body.revoke()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url.String(), body)
	if err != nil {
		return &ExportError{Sink: SinkWebhook, Class: ClassConfig, Detail: "build request: " + redactURL(w.url)}
	}
	req.ContentLength = int64(len(payload))
	req.Header = w.headers.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	req.Header.Set(headerContentType, contentType)
	if w.creds.BearerToken != "" {
		req.Header.Set(headerAuthorization, "Bearer "+w.creds.BearerToken)
	}
	if w.creds.HMACSecret != "" {
		req.Header.Set(headerMeteringSig, computeHMACSignature(payload, w.creds.HMACSecret))
	}
	return doRequest(w.client, req, SinkWebhook)
}

// ExportManifest POSTs a WindowManifest wrapped as a CloudEvents v1.0 envelope to the webhook.
func (w *WebhookSink) ExportManifest(ctx context.Context, manifest WindowManifest) error {
	cluster := manifest.ClusterName
	if cluster == "" {
		cluster = defaultUnknownValue
	}
	evt := map[string]any{
		"specversion": cloudEventSpecVersion,
		"id": fmt.Sprintf("%s/%s/shard-%d/%d",
			cluster, manifest.MeterRef, manifest.ShardIndex, manifest.WindowStart.UTC().Unix()),
		"source":          fmt.Sprintf("urn:k8s:cluster:%s", cluster),
		"type":            CloudEventTypeManifest,
		"datacontenttype": ContentTypeJSON,
		"time":            manifest.GeneratedAt.UTC().Format(time.RFC3339),
		"data":            manifest,
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return &ExportError{Sink: SinkWebhook, Class: ClassEncode, Detail: err.Error()}
	}
	return w.post(ctx, payload, ContentTypeCloudEvents)
}

func computeHMACSignature(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
