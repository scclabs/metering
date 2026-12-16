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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"strconv"
	"time"
)

// Error classes used by ExportError and SanitizeError.
const (
	ClassStatus      = "status"
	ClassTimeout     = "timeout"
	ClassCanceled    = "canceled"
	ClassDNS         = "dns"
	ClassTLS         = "tls"
	ClassBlocked     = "blocked"
	ClassNetwork     = "network"
	ClassConfig      = "config"
	ClassCredentials = "credentials"
	ClassEncode      = "encode"
	ClassIO          = "io"
	ClassUnknown     = "unknown"
)

var classMessages = map[string]string{
	ClassTimeout:     "timeout",
	ClassCanceled:    "canceled",
	ClassDNS:         "dns resolution error",
	ClassTLS:         "tls error",
	ClassBlocked:     "destination blocked by egress policy",
	ClassNetwork:     "connection error",
	ClassConfig:      "invalid configuration",
	ClassCredentials: "credentials unavailable",
	ClassEncode:      "encoding error",
	ClassIO:          "io error",
	ClassUnknown:     "error",
}

// ExportError is the typed error returned by sinks and sink builders. Error() is meant for
// operator logs only: it never embeds response bodies, credentials, or URL query strings/userinfo.
// Use SanitizeError for anything written to tenant-visible status or Events.
type ExportError struct {
	// Sink is the sink name (e.g. SinkWebhook, SinkS3, or named sink).
	Sink string
	// Class is one of the Class* constants.
	Class string
	// StatusCode is the upstream HTTP status for ClassStatus.
	StatusCode int
	// RetryAfter holds an optional server-suggested backoff parsed from HTTP 429/503 Retry-After.
	RetryAfter time.Duration
	// Detail is a redacted operator diagnostic.
	Detail string
	// Err is the underlying cause (URL wrappers stripped), if any.
	Err error
}

func (e *ExportError) Error() string {
	msg := e.Sink + " export failed: " + e.summary()
	if e.Detail != "" {
		msg += ": " + e.Detail
	}
	return msg
}

// Unwrap returns the underlying cause.
func (e *ExportError) Unwrap() error { return e.Err }

func (e *ExportError) summary() string {
	if e.Class == ClassStatus {
		return "status " + strconv.Itoa(e.StatusCode)
	}
	if msg, ok := classMessages[e.Class]; ok {
		return msg
	}
	return classMessages[ClassUnknown]
}

// RetryAfterFrom extracts a positive Retry-After hint from err if it wraps an *ExportError.
func RetryAfterFrom(err error) time.Duration {
	if ee, ok := errors.AsType[*ExportError](err); ok && ee.RetryAfter > 0 {
		return ee.RetryAfter
	}
	return 0
}

func configError(sink, detail string) error {
	return &ExportError{Sink: sink, Class: ClassConfig, Detail: detail}
}

// SanitizeError returns a tenant-safe fixed classification of err (at most 256 bytes), e.g.
// "webhook export failed: status 502" or "s3 export failed: timeout". It never includes URLs,
// hosts, IPs, query strings, headers, credentials or response bodies.
func SanitizeError(sink string, err error) string {
	if err == nil {
		return ""
	}
	if !isKnownSink(sink) {
		sink = "sink"
	}
	if ee, ok := errors.AsType[*ExportError](err); ok {
		safe := ExportError{Sink: sink, Class: ee.Class, StatusCode: ee.StatusCode}
		if ee.Class == ClassStatus && (ee.StatusCode < 100 || ee.StatusCode > 999) {
			safe.Class = ClassUnknown
		}
		return safe.Error()
	}
	return (&ExportError{Sink: sink, Class: ClassifyError(err)}).Error()
}

func isKnownSink(name string) bool {
	switch name {
	case SinkWebhook, SinkS3, SinkFile, SinkOTLP, SinkKafka:
		return true
	}
	if len(name) == 0 || len(name) > 63 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (c == '-' && i > 0 && i < len(name)-1)
		if !ok {
			return false
		}
	}
	return true
}

// ClassifyError maps transport, TLS, DNS, EOF, context, and egress errors onto a fixed Class* constant.
func ClassifyError(err error) string {
	var (
		dnsErr      *net.DNSError
		netErr      net.Error
		verifyErr   *tls.CertificateVerificationError
		headerErr   tls.RecordHeaderError
		alertErr    tls.AlertError
		unknownAuth x509.UnknownAuthorityError
		hostErr     x509.HostnameError
		invalidErr  x509.CertificateInvalidError
	)
	switch {
	case err == nil:
		return ""
	case errors.Is(err, errEgressBlocked):
		return ClassBlocked
	case errors.Is(err, context.Canceled):
		return ClassCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return ClassTimeout
	case errors.As(err, &dnsErr):
		return ClassDNS
	case errors.As(err, &verifyErr), errors.As(err, &headerErr), errors.As(err, &alertErr),
		errors.As(err, &unknownAuth), errors.As(err, &hostErr), errors.As(err, &invalidErr):
		return ClassTLS
	case errors.As(err, &netErr) && netErr.Timeout():
		return ClassTimeout
	case errors.As(err, &netErr), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return ClassNetwork
	}
	return ClassUnknown
}
