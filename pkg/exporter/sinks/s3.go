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
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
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
	headerContentEncoding  = "Content-Encoding"
	headerHostLower        = "host"

	jsonlExtension   = ".jsonl"
	parquetExtension = ".parquet"
	csvExtension     = ".csv"
	gzipExtension    = ".gz"
)

// S3Sink uploads partitioned JSONL, CSV, or Parquet objects to S3-compatible object storage
// (AWS S3, MinIO, Ceph RGW, SeaweedFS, ...) using dependency-free AWS SigV4 with either
// dynamically resolved Secret credentials or projected JWT WebIdentity STS credentials.
type S3Sink struct {
	name        string
	endpoint    *url.URL
	region      string
	bucket      string
	prefix      []string
	pathStyle   bool
	format      string
	compression string
	gzip        bool
	secretReq   *SecretRequest
	resolve     SecretResolverFunc
	sts         *stsWebIdentityProvider
	client      *http.Client
	httpClient  *dynamicHTTPClient
	now         func() time.Time
}

// Name returns the sink identifier.
func (s *S3Sink) Name() string {
	if s.name != "" {
		return s.name
	}
	return SinkS3
}

func (s *S3Sink) currentCreds(ctx context.Context) (Credentials, error) {
	if s.sts != nil {
		return s.sts.Resolve(ctx)
	}
	creds, err := resolveSecretCredentials(ctx, s.Name(), *s.secretReq, s.resolve)
	if err != nil {
		return Credentials{}, err
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return Credentials{}, &ExportError{
			Sink:   s.Name(),
			Class:  ClassCredentials,
			Detail: fmt.Sprintf("secret %q must provide accessKeyId and secretAccessKey", s.secretReq.Name),
		}
	}
	return creds, nil
}

// Export partitions records and PUTs one object per partition chunk.
func (s *S3Sink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	creds, err := s.currentCreds(ctx)
	if err != nil {
		return err
	}
	for _, part := range partitionRecords(records, func(rec exporter.ExportRecord) string {
		return exporter.SanitizeKeyComponent(exporter.EffectiveClusterName(rec)) + "\x00" +
			exporter.RecordKind(rec) + "\x00" + exporter.WindowStamp(rec)
	}) {
		slices.SortFunc(part, exporter.CompareRecords)
		for chunk := range slices.Chunk(part, maxBatchRecords) {
			if err := ctx.Err(); err != nil {
				return &ExportError{Sink: s.Name(), Class: ClassifyError(err), Err: err}
			}
			if err := s.putChunk(ctx, chunk, creds); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *S3Sink) putChunk(ctx context.Context, chunk []exporter.ExportRecord, creds Credentials) error {
	var (
		payload     []byte
		contentType = exporter.ContentTypeNDJSON
		err         error
	)
	useGzip := s.gzip && s.format != exporter.FormatParquet
	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)

	switch s.format {
	case exporter.FormatParquet:
		payload, err = exporter.EncodeParquet(chunk, s.compression)
		contentType = exporter.ContentTypeParquet
	case exporter.FormatCSV:
		contentType = exporter.ContentTypeCSV
		err = writeCSVToBuffer(buf, chunk, useGzip)
		payload = buf.Bytes()
	default:
		err = writeJSONLToBuffer(buf, s.format, chunk, useGzip)
		payload = buf.Bytes()
	}
	if err != nil {
		return &ExportError{Sink: s.Name(), Class: ClassEncode, Detail: err.Error()}
	}
	if len(payload) == 0 {
		return nil
	}
	key := s.objectKey(chunk)

	cl := s.client
	if s.httpClient != nil && s.httpClient.hasDynamicTLS() {
		if cl, err = s.httpClient.get(ctx); err != nil {
			return err
		}
	}
	body := newRevocableBody(payload)
	defer body.revoke()
	target := s.targetURL(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), body)
	if err != nil {
		return &ExportError{Sink: s.Name(), Class: ClassConfig, Detail: "build request: " + RedactURL(target)}
	}
	req.URL = target
	req.Host = target.Host
	req.ContentLength = int64(len(payload))
	req.Header.Set(headerContentType, contentType)
	if useGzip {
		req.Header.Set(headerContentEncoding, "gzip")
	}
	signS3Request(req, payload, s.region, creds, s.now())
	return DoRequest(cl, req, s.Name())
}

// ExportManifest uploads a per-shard UTC window reconciliation manifest JSON to S3 under _manifests/.
func (s *S3Sink) ExportManifest(ctx context.Context, manifest exporter.WindowManifest) error {
	creds, err := s.currentCreds(ctx)
	if err != nil {
		return err
	}
	cl := s.client
	if s.httpClient != nil && s.httpClient.hasDynamicTLS() {
		if cl, err = s.httpClient.get(ctx); err != nil {
			return err
		}
	}
	genAt := manifest.GeneratedAt.UTC()
	if genAt.IsZero() {
		genAt = s.now().UTC()
	}
	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)
	_, _ = buf.Write(appendWindowManifestJSON(buf.AvailableBuffer(), manifest, genAt))
	payload := buf.Bytes()

	parts := append(slices.Clone(s.prefix), exporter.ManifestRelativeSegments(manifest)...)
	key := strings.Join(parts, "/")
	target := s.targetURL(key)
	body := newRevocableBody(payload)
	defer body.revoke()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), body)
	if err != nil {
		return &ExportError{Sink: s.Name(), Class: ClassConfig, Detail: "build manifest request: " + RedactURL(target)}
	}
	req.URL = target
	req.Host = target.Host
	req.ContentLength = int64(len(payload))
	req.Header.Set(headerContentType, exporter.ContentTypeJSON)
	signS3Request(req, payload, s.region, creds, s.now())
	return DoRequest(cl, req, s.Name())
}

// objectKey builds the deterministic partition object key for chunk using RecordIdentity so
// initial exports and GC retries always hash identically (ROB-05).
func (s *S3Sink) objectKey(chunk []exporter.ExportRecord) string {
	first := chunk[0]
	ts := exporter.EffectiveRecordTimestamp(first)
	h := sha256.New()
	for i := range chunk {
		_, _ = h.Write([]byte(exporter.RecordIdentity(chunk[i])))
		_, _ = h.Write([]byte{'\n'})
	}
	ext := jsonlExtension
	switch s.format {
	case exporter.FormatParquet:
		ext = parquetExtension
	case exporter.FormatCSV:
		ext = csvExtension
	}
	name := exporter.RecordKind(first) + "-" + exporter.WindowStamp(first) + "-" + hex.EncodeToString(h.Sum(nil)[:8]) + ext
	if s.gzip && s.format != exporter.FormatParquet {
		name += gzipExtension
	}
	parts := append(slices.Clone(s.prefix),
		"cluster="+exporter.SanitizeKeyComponent(exporter.EffectiveClusterName(first)),
		"date="+ts.Format(time.DateOnly),
		"hour="+ts.Format("15"),
		name,
	)
	return strings.Join(parts, "/")
}

func (s *S3Sink) targetURL(key string) *url.URL {
	target := *s.endpoint
	base := strings.TrimSuffix(s.endpoint.Path, "/")
	if s.pathStyle {
		target.Path = base + "/" + s.bucket + "/" + key
	} else {
		target.Host = s.bucket + "." + s.endpoint.Host
		target.Path = base + "/" + key
	}
	target.RawPath = ""
	if encoded := awsURIEncode(target.Path, false); encoded != target.Path {
		target.RawPath = encoded
	}
	return &target
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		zw, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return zw
	},
}

func borrowGzipWriter(w io.Writer) *gzip.Writer {
	zw := gzipWriterPool.Get().(*gzip.Writer)
	zw.Reset(w)
	return zw
}

func releaseGzipWriter(zw *gzip.Writer) {
	// Reset to io.Discard before pooling so the previous destination buffer is not retained.
	zw.Reset(io.Discard)
	gzipWriterPool.Put(zw)
}

func writeJSONLToBuffer(buf *bytes.Buffer, format string, chunk []exporter.ExportRecord, useGzip bool) error {
	var (
		w       io.Writer = buf
		zw      *gzip.Writer
		scratch []byte
		lines   int
	)
	for i := range chunk {
		scratch = scratch[:0]
		var n int
		var err error
		scratch, n, err = exporter.AppendJSONL(scratch, format, chunk[i])
		if err != nil {
			if zw != nil {
				releaseGzipWriter(zw)
			}
			return err
		}
		if n == 0 {
			continue
		}
		if lines == 0 && useGzip {
			zw = borrowGzipWriter(buf)
			w = zw
		}
		if _, err := w.Write(scratch); err != nil {
			if zw != nil {
				releaseGzipWriter(zw)
			}
			return err
		}
		lines += n
	}
	if zw != nil {
		err := zw.Close()
		releaseGzipWriter(zw)
		return err
	}
	return nil
}

func writeCSVToBuffer(buf *bytes.Buffer, chunk []exporter.ExportRecord, useGzip bool) error {
	// Check whether any record has non-zero rows before opening gzip framing so zero-usage batches stay empty.
	var hasAny bool
	var probe [8]exporter.UsageMetricEntry
	for i := range chunk {
		if len(exporter.AppendUsageEntries(probe[:0], chunk[i])) > 0 {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return nil
	}
	var (
		w  io.Writer = buf
		zw *gzip.Writer
	)
	if useGzip {
		zw = borrowGzipWriter(buf)
		defer releaseGzipWriter(zw)
		w = zw
	}
	sw := exporter.NewCSVStreamWriter(w)
	for i := range chunk {
		if err := sw.WriteRecord(chunk[i]); err != nil {
			return err
		}
	}
	if err := sw.Flush(); err != nil {
		return err
	}
	if zw != nil {
		return zw.Close()
	}
	return nil
}

// resolveS3Endpoint returns the endpoint URL, signing region and whether path-style addressing is
// mandatory. An empty endpoint selects the AWS regional endpoint (region required); an explicit
// endpoint defaults the signing region to us-east-1. IP-literal hosts force path-style addressing.
func resolveS3Endpoint(rawEndpoint, rawRegion string, p Policy) (*url.URL, string, bool, error) {
	region := strings.TrimSpace(rawRegion)
	if region != "" && !isS3Name(region, false) {
		return nil, "", false, errors.New("invalid s3 region")
	}
	ep := strings.TrimSpace(rawEndpoint)
	switch {
	case ep == "" && region == "":
		return nil, "", false, errors.New("s3 region is required when endpoint is empty")
	case ep == "":
		ep = schemeHTTPS + "://s3." + region + ".amazonaws.com"
	case !strings.Contains(ep, "://"):
		ep = schemeHTTPS + "://" + ep
	}
	if region == "" {
		region = defaultS3Region
	}
	u, err := ParseSinkURL(ep, p)
	if err != nil {
		return nil, "", false, fmt.Errorf("invalid s3 endpoint: %w", err)
	}
	if u.RawQuery != "" {
		return nil, "", false, errors.New("invalid s3 endpoint: query string not allowed")
	}
	_, ipErr := netip.ParseAddr(u.Hostname())
	return u, region, ipErr == nil, nil
}

// isS3Name validates bucket/region names against a conservative S3-compatible character set,
// rejecting bare/leading/trailing dots and ".." to prevent host injection (VULN-05).
func isS3Name(name string, allowDots bool) bool {
	if name == "" || len(name) > 255 || strings.Contains(name, "..") {
		return false
	}
	if name[0] == '.' || name[len(name)-1] == '.' || name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for i := range len(name) {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || (allowDots && c == '.')
		if !ok {
			return false
		}
	}
	return true
}

func sanitizeS3Prefix(prefix string) ([]string, error) {
	var out []string
	for part := range strings.SplitSeq(strings.TrimSpace(prefix), "/") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == "." || strings.Contains(part, "..") || strings.ContainsAny(part, "\\\x00") {
			return nil, fmt.Errorf("unsafe s3 prefix segment %q", part)
		}
		out = append(out, exporter.SanitizeKeyComponent(part))
	}
	return out, nil
}

// partitionRecords groups records by key preserving first-appearance order.
func partitionRecords(
	recs []exporter.ExportRecord, keyFn func(exporter.ExportRecord) string,
) [][]exporter.ExportRecord {
	var groups [][]exporter.ExportRecord
	index := make(map[string]int)
	for _, rec := range recs {
		k := keyFn(rec)
		if i, ok := index[k]; ok {
			groups[i] = append(groups[i], rec)
			continue
		}
		index[k] = len(groups)
		groups = append(groups, []exporter.ExportRecord{rec})
	}
	return groups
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
	canonicalHeaders, signedHeaders := buildCanonicalHeaders(host, req.Header)

	canonicalReq = req.Method + "\n" +
		canonicalURI + "\n\n" +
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
