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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const (
	defaultWebhookTimeout = 10 * time.Second
	headerContentType     = "Content-Type"
	headerAuthorization   = "Authorization"
	headerMeteringSig     = "X-Metering-Signature"
)

// WebhookSink exports metering records via HTTP POST in JSON, CloudEvents, or FOCUS format.
type WebhookSink struct {
	URL                string
	Format             ExportFormat
	Headers            map[string]string
	Timeout            time.Duration
	InsecureSkipVerify bool
	Credentials        Credentials
	HTTPClient         *http.Client
}

// Name returns the sink identifier.
func (w *WebhookSink) Name() string {
	return "webhook"
}

// Export formats records and POSTs them to the configured webhook URL.
func (w *WebhookSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}

	rawURL := strings.TrimSpace(w.URL)
	if rawURL == "" {
		return errors.New("webhook URL is required")
	}
	if _, err := parseHTTPURL(rawURL); err != nil {
		return fmt.Errorf("invalid webhook URL: %w", err)
	}

	var (
		payload     []byte
		contentType string
		err         error
	)
	if len(records) == 1 {
		payload, contentType, err = FormatRecord(w.Format, records[0])
	} else {
		payload, contentType, err = FormatBatch(w.Format, records)
	}
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rawURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build webhook request: %w", err)
	}

	for k, v := range w.Headers {
		if trimmedKey := strings.TrimSpace(k); trimmedKey != "" {
			req.Header.Set(trimmedKey, v)
		}
	}
	req.Header.Set(headerContentType, contentType)

	if w.Credentials.BearerToken != "" {
		req.Header.Set(headerAuthorization, "Bearer "+w.Credentials.BearerToken)
	}
	if w.Credentials.HMACSecret != "" {
		req.Header.Set(headerMeteringSig, computeHMACSignature(payload, w.Credentials.HMACSecret))
	}

	httpClient, cleanup := resolveHTTPClient(w.HTTPClient, w.Timeout, defaultWebhookTimeout, w.InsecureSkipVerify)
	defer cleanup()

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("webhook POST failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		drainResponseBody(resp.Body)
		return nil
	}

	snippet := readErrorSnippet(resp.Body)
	if snippet == "" {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	return fmt.Errorf("webhook returned HTTP %d: %s", resp.StatusCode, snippet)
}

func computeHMACSignature(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}
