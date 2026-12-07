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
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	defaultS3Region  = "us-east-1"
	defaultS3Timeout = 30 * time.Second
	s3ServiceName    = "s3"
	sigV4Algorithm   = "AWS4-HMAC-SHA256"
	sigV4Terminator  = "aws4_request"

	amzDateFormat      = "20060102T150405Z"
	amzDateStampFormat = "20060102"

	headerAmzDate          = "X-Amz-Date"
	headerAmzContentSHA256 = "X-Amz-Content-Sha256"
	headerAmzSecurityToken = "X-Amz-Security-Token"
	headerHostLower        = "host"
)

// S3Sink uploads JSONL/NDJSON objects to S3-compatible object storage using zero-dependency AWS SigV4.
type S3Sink struct {
	Endpoint     string
	Region       string
	Bucket       string
	Prefix       string
	UsePathStyle bool
	Format       ExportFormat
	Credentials  Credentials
	Timeout      time.Duration
	HTTPClient   *http.Client
	Now          func() time.Time
}

// Name returns the sink identifier.
func (s *S3Sink) Name() string {
	return "s3"
}

// Export partitions records by cluster and UTC hour and uploads each partition as a JSONL object.
func (s *S3Sink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}

	bucket := strings.TrimSpace(s.Bucket)
	if bucket == "" {
		return errors.New("s3 bucket is required")
	}
	if strings.ContainsAny(bucket, "/\\\x00") || bucket == "." || bucket == ".." {
		return fmt.Errorf("invalid s3 bucket %q", s.Bucket)
	}
	if s.Credentials.AccessKeyID == "" || s.Credentials.SecretAccessKey == "" {
		return errors.New("s3 accessKeyID and secretAccessKey are required")
	}
	if _, err := NormalizeFormat(s.Format); err != nil {
		return err
	}

	region := strings.TrimSpace(s.Region)
	if region == "" {
		region = defaultS3Region
	}

	endpointURL, err := resolveS3Endpoint(s.Endpoint, region)
	if err != nil {
		return err
	}

	prefixSegments, err := sanitizeS3Prefix(s.Prefix)
	if err != nil {
		return err
	}

	groups := groupRecordsBy(records, func(rec ExportRecord) string {
		cluster := sanitizeKeyComponent(effectiveClusterName(rec))
		ts := effectiveRecordTimestamp(rec)
		return cluster + "/" + ts.Format("2006/01/02/15")
	})

	httpClient, cleanup := resolveHTTPClient(s.HTTPClient, s.Timeout, defaultS3Timeout, false)
	defer cleanup()

	nowFn := s.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	for _, g := range groups {
		payload, err := FormatJSONL(s.Format, g.records)
		if err != nil {
			return err
		}
		if len(payload) == 0 {
			continue
		}

		objectKey := buildS3ObjectKey(prefixSegments, g.key, buildPartitionFileStem(g.records)+jsonlExtension)
		if err := s.putObject(ctx, httpClient, endpointURL, region, bucket, objectKey, payload, nowFn()); err != nil {
			return err
		}
	}
	return nil
}

func (s *S3Sink) putObject(
	ctx context.Context,
	httpClient *http.Client,
	endpointURL *url.URL,
	region, bucket, objectKey string,
	payload []byte,
	now time.Time,
) error {
	targetURL := buildS3TargetURL(endpointURL, bucket, objectKey, s.UsePathStyle)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpointURL.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build s3 PUT request: %w", err)
	}
	req.URL = targetURL
	req.Host = targetURL.Host
	req.Header.Set(headerContentType, ContentTypeNDJSON)

	signS3Request(req, payload, region, s.Credentials, now)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("s3 PUT %s failed: %w", objectKey, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		drainResponseBody(resp.Body)
		return nil
	}

	snippet := readErrorSnippet(resp.Body)
	if snippet == "" {
		return fmt.Errorf("s3 PUT %s returned HTTP %d", objectKey, resp.StatusCode)
	}
	return fmt.Errorf("s3 PUT %s returned HTTP %d: %s", objectKey, resp.StatusCode, snippet)
}

func resolveS3Endpoint(rawEndpoint, region string) (*url.URL, error) {
	ep := strings.TrimSpace(rawEndpoint)
	if ep == "" {
		ep = fmt.Sprintf("%s://s3.%s.amazonaws.com", schemeHTTPS, region)
	} else if !strings.Contains(ep, "://") {
		ep = schemeHTTPS + "://" + ep
	}

	parsedURL, err := parseHTTPURL(ep)
	if err != nil {
		return nil, fmt.Errorf("invalid s3 endpoint %q: %w", rawEndpoint, err)
	}
	return parsedURL, nil
}

func sanitizeS3Prefix(prefix string) ([]string, error) {
	trimmed := strings.Trim(strings.TrimSpace(prefix), "/")
	if trimmed == "" {
		return nil, nil
	}
	rawParts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == "." || part == ".." || strings.Contains(part, "..") || strings.ContainsAny(part, "\\\x00") {
			return nil, fmt.Errorf("unsafe s3 prefix segment %q", part)
		}
		out = append(out, sanitizeKeyComponent(part))
	}
	return out, nil
}

func buildS3ObjectKey(prefixSegments []string, partitionPath, fileName string) string {
	parts := make([]string, 0, len(prefixSegments)+2)
	parts = append(parts, prefixSegments...)
	parts = append(parts, partitionPath, fileName)
	return strings.Join(parts, "/")
}

func buildS3TargetURL(endpointURL *url.URL, bucket, objectKey string, usePathStyle bool) *url.URL {
	targetURL := *endpointURL
	basePath := strings.TrimSuffix(endpointURL.Path, "/")
	if usePathStyle {
		targetURL.Host = endpointURL.Host
		targetURL.Path = basePath + "/" + bucket + "/" + objectKey
	} else {
		targetURL.Host = bucket + "." + endpointURL.Host
		targetURL.Path = basePath + "/" + objectKey
	}
	encoded := awsURIEncode(targetURL.Path, false)
	if encoded != targetURL.Path {
		targetURL.RawPath = encoded
	} else {
		targetURL.RawPath = ""
	}
	return &targetURL
}

func signS3Request(
	req *http.Request,
	payload []byte,
	region string,
	creds Credentials,
	now time.Time,
) {
	utcNow := now.UTC()
	amzDate := utcNow.Format(amzDateFormat)
	dateStamp := utcNow.Format(amzDateStampFormat)

	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}

	req.Header.Set(headerAmzDate, amzDate)
	req.Header.Set(headerAmzContentSHA256, payloadHash)
	if creds.SessionToken != "" {
		req.Header.Set(headerAmzSecurityToken, creds.SessionToken)
	}

	canonicalReq, signedHeaders := buildCanonicalRequest(req, host, payloadHash)
	canonicalHash := sha256.Sum256([]byte(canonicalReq))

	scope := dateStamp + "/" + region + "/" + s3ServiceName + "/" + sigV4Terminator
	stringToSign := sigV4Algorithm + "\n" +
		amzDate + "\n" +
		scope + "\n" +
		hex.EncodeToString(canonicalHash[:])

	signingKey := deriveSigV4Key(creds.SecretAccessKey, dateStamp, region, s3ServiceName)
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	authHeader := fmt.Sprintf(
		"%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, creds.AccessKeyID, scope, signedHeaders, signature,
	)
	req.Header.Set(headerAuthorization, authHeader)
}

func buildCanonicalRequest(req *http.Request, host, payloadHash string) (canonicalReq, signedHeaders string) {
	canonicalURI := awsCanonicalURI(req.URL)
	canonicalQuery := awsCanonicalQuery(req.URL.RawQuery)
	canonicalHeaders, signedHeaders := buildCanonicalHeaders(host, req.Header)

	canonicalReq = req.Method + "\n" +
		canonicalURI + "\n" +
		canonicalQuery + "\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		payloadHash
	return canonicalReq, signedHeaders
}

func awsCanonicalURI(parsedURL *url.URL) string {
	if parsedURL == nil || parsedURL.Path == "" {
		return "/"
	}
	return awsURIEncode(parsedURL.Path, false)
}

func awsCanonicalQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil || len(values) == 0 {
		return ""
	}
	pairs := make([]string, 0, len(values))
	for k, vals := range values {
		encK := awsURIEncode(k, true)
		if len(vals) == 0 {
			pairs = append(pairs, encK+"=")
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, encK+"="+awsURIEncode(v, true))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

func buildCanonicalHeaders(host string, headers http.Header) (canonicalHeaders, signedHeaders string) {
	norm := make(map[string][]string, len(headers)+1)
	keys := make([]string, 0, len(headers)+1)

	for k, vals := range headers {
		lower := strings.ToLower(strings.TrimSpace(k))
		if lower == "" || lower == headerHostLower || lower == "authorization" {
			continue
		}
		if _, exists := norm[lower]; !exists {
			keys = append(keys, lower)
		}
		for _, v := range vals {
			norm[lower] = append(norm[lower], collapseSpaces(v))
		}
	}

	norm[headerHostLower] = []string{collapseSpaces(host)}
	keys = append(keys, headerHostLower)
	slices.Sort(keys)

	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(':')
		b.WriteString(strings.Join(norm[k], ","))
		b.WriteByte('\n')
	}
	return b.String(), strings.Join(keys, ";")
}

func deriveSigV4Key(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte(sigV4Terminator))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func awsURIEncode(input string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(input))
	for i := range len(input) {
		c := input[i]
		if isAWSUnreserved(c) || (c == '/' && !encodeSlash) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0F])
	}
	return b.String()
}

func isAWSUnreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

func collapseSpaces(s string) string {
	return strings.Join(strings.Fields(s), " ")
}
