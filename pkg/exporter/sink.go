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
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	maxErrorBodyBytes = 512
	maxDrainBodyBytes = 4096

	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// Sink exports sealed metering records to a downstream destination.
type Sink interface {
	Name() string
	Export(ctx context.Context, records []ExportRecord) error
}

// Credentials holds authentication material resolved from a Kubernetes Secret.
type Credentials struct {
	BearerToken     string
	HMACSecret      string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

// String redacts secret material from string formatting.
func (c Credentials) String() string {
	return fmt.Sprintf(
		"Credentials{bearer=%t, hmac=%t, accessKey=%t, secretKey=%t, sessionToken=%t}",
		c.BearerToken != "",
		c.HMACSecret != "",
		c.AccessKeyID != "",
		c.SecretAccessKey != "",
		c.SessionToken != "",
	)
}

// GoString redacts secret material from %#v formatting.
func (c Credentials) GoString() string {
	return c.String()
}

// MultiSink fans out Export calls to all configured child sinks and joins any errors.
type MultiSink struct {
	Sinks []Sink
}

// NewMultiSink builds a MultiSink filtering out nil sinks.
func NewMultiSink(sinks ...Sink) *MultiSink {
	filtered := make([]Sink, 0, len(sinks))
	for _, s := range sinks {
		if s != nil {
			filtered = append(filtered, s)
		}
	}
	return &MultiSink{Sinks: filtered}
}

// Name returns the sink identifier.
func (m *MultiSink) Name() string {
	return "multi"
}

// Export delivers records to every configured sink, returning joined per-sink errors if any fail.
func (m *MultiSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 || len(m.Sinks) == 0 {
		return nil
	}
	var errs []error
	for _, s := range m.Sinks {
		if s == nil {
			continue
		}
		if err := s.Export(ctx, records); err != nil {
			errs = append(errs, fmt.Errorf("sink %s: %w", s.Name(), err))
		}
	}
	return errors.Join(errs...)
}

type recordGroup struct {
	key     string
	records []ExportRecord
}

func groupRecordsBy(recs []ExportRecord, keyFn func(ExportRecord) string) []recordGroup {
	groups := make([]recordGroup, 0, len(recs))
	index := make(map[string]int, len(recs))
	for _, rec := range recs {
		k := keyFn(rec)
		if idx, ok := index[k]; ok {
			groups[idx].records = append(groups[idx].records, rec)
			continue
		}
		index[k] = len(groups)
		groups = append(groups, recordGroup{
			key:     k,
			records: []ExportRecord{rec},
		})
	}
	return groups
}

func resolveHTTPClient(
	custom *http.Client,
	timeout, defaultTimeout time.Duration,
	insecureSkipVerify bool,
) (*http.Client, func()) {
	if custom != nil {
		return custom, func() {}
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	if !insecureSkipVerify {
		return &http.Client{Timeout: timeout}, func() {}
	}
	tr := &http.Transport{
		// #nosec G402 -- InsecureSkipVerify is explicitly opt-in via sink configuration.
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	return &http.Client{Timeout: timeout, Transport: tr}, tr.CloseIdleConnections
}

func readErrorSnippet(body io.Reader) string {
	if body == nil {
		return ""
	}
	raw, err := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes+1))
	if err != nil && len(raw) == 0 {
		return fmt.Sprintf("<read error: %v>", err)
	}
	truncated := len(raw) > maxErrorBodyBytes
	if truncated {
		raw = raw[:maxErrorBodyBytes]
	}
	snippet := strings.TrimSpace(string(raw))
	if truncated {
		snippet += "..."
	}
	return snippet
}

func drainResponseBody(body io.Reader) {
	if body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBodyBytes))
	}
}

func parseHTTPURL(rawURL string) (*url.URL, error) {
	parsedURL, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (parsedURL.Scheme != schemeHTTP && parsedURL.Scheme != schemeHTTPS) || parsedURL.Host == "" {
		return nil, fmt.Errorf("invalid HTTP(S) URL %q", rawURL)
	}
	return parsedURL, nil
}
