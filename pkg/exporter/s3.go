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
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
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
	headerContentEncoding  = "Content-Encoding"
	headerHostLower        = "host"

	gzipExtension = ".gz"
)

// S3Sink uploads JSONL objects to S3-compatible object storage (AWS S3, MinIO, Ceph RGW,
// SeaweedFS, ...) using dependency-free AWS SigV4. Instances are built by BuildSinksFromExportSpec.
//
// Each Export call writes one object per partition (cluster, record kind, window start), split
// into chunks of at most maxBatchRecords records, under
//
//	<prefix>/cluster=<cluster>/date=YYYY-MM-DD/hour=HH/<kind>-<windowStamp>-<batchhash>.jsonl[.gz]
//
// where batchhash is derived from the sorted record UIDs, so retrying the same batch overwrites
// the same object (idempotent). Chunks producing no lines (zero-usage FOCUS) are skipped.
type S3Sink struct {
	endpoint    *url.URL
	region      string
	bucket      string
	prefix      []string
	pathStyle   bool
	format      string
	compression string
	gzip        bool
	creds       Credentials
	client      *http.Client
	now         func() time.Time
}

// Name returns the sink identifier.
func (s *S3Sink) Name() string { return SinkS3 }

// Export partitions records and PUTs one object per partition chunk.
func (s *S3Sink) Export(ctx context.Context, records []ExportRecord) error {
	for _, part := range partitionRecords(records, func(rec ExportRecord) string {
		return sanitizeKeyComponent(effectiveClusterName(rec)) + "\x00" + recordKind(rec) + "\x00" + windowStamp(rec)
	}) {
		slices.SortFunc(part, func(a, b ExportRecord) int {
			return strings.Compare(a.UID+"/"+a.Namespace+"/"+a.Name, b.UID+"/"+b.Namespace+"/"+b.Name)
		})
		for chunk := range slices.Chunk(part, maxBatchRecords) {
			if err := s.putChunk(ctx, chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *S3Sink) putChunk(ctx context.Context, chunk []ExportRecord) error {
	var (
		payload     []byte
		contentType = ContentTypeNDJSON
		err         error
	)
	switch s.format {
	case FormatParquet:
		payload, err = EncodeParquet(chunk, s.compression)
		contentType = ContentTypeParquet
	case FormatCSV:
		payload, err = EncodeCSV(chunk)
		contentType = ContentTypeCSV
	default:
		payload, err = FormatJSONL(s.format, chunk)
	}
	if err != nil {
		return &ExportError{Sink: SinkS3, Class: ClassEncode, Detail: err.Error()}
	}
	if len(payload) == 0 {
		return nil
	}
	key := s.objectKey(chunk)
	useGzip := s.gzip && s.format != FormatParquet
	if useGzip {
		if payload, err = gzipBytes(payload); err != nil {
			return &ExportError{Sink: SinkS3, Class: ClassEncode, Detail: err.Error()}
		}
	}

	target := s.targetURL(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), bytes.NewReader(payload))
	if err != nil {
		return &ExportError{Sink: SinkS3, Class: ClassConfig, Detail: "build request: " + redactURL(target)}
	}
	req.URL = target
	req.Host = target.Host
	req.Header.Set(headerContentType, contentType)
	if useGzip {
		req.Header.Set(headerContentEncoding, "gzip")
	}
	signS3Request(req, payload, s.region, s.creds, s.now())
	return doRequest(s.client, req, SinkS3)
}

// ExportManifest uploads a per-shard UTC window reconciliation manifest JSON to S3 under _manifests/.
func (s *S3Sink) ExportManifest(ctx context.Context, manifest WindowManifest) error {
	payload, err := json.Marshal(manifest)
	if err != nil {
		return &ExportError{Sink: SinkS3, Class: ClassEncode, Detail: err.Error()}
	}
	parts := append(slices.Clone(s.prefix), manifestRelativeSegments(manifest)...)
	key := strings.Join(parts, "/")
	target := s.targetURL(key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target.String(), bytes.NewReader(payload))
	if err != nil {
		return &ExportError{Sink: SinkS3, Class: ClassConfig, Detail: "build manifest request: " + redactURL(target)}
	}
	req.URL = target
	req.Host = target.Host
	req.Header.Set(headerContentType, ContentTypeJSON)
	signS3Request(req, payload, s.region, s.creds, s.now())
	return doRequest(s.client, req, SinkS3)
}

// objectKey builds the deterministic partition object key for chunk (all records share a partition).
func (s *S3Sink) objectKey(chunk []ExportRecord) string {
	first := chunk[0]
	ts := effectiveRecordTimestamp(first)
	h := sha256.New()
	for _, rec := range chunk {
		id := rec.UID
		if id == "" {
			id = rec.Namespace + "/" + rec.Name
		}
		_, _ = h.Write([]byte(id))
		_, _ = h.Write([]byte{'\n'})
	}
	ext := jsonlExtension
	switch s.format {
	case FormatParquet:
		ext = parquetExtension
	case FormatCSV:
		ext = csvExtension
	}
	name := recordKind(first) + "-" + windowStamp(first) + "-" + hex.EncodeToString(h.Sum(nil)[:8]) + ext
	if s.gzip && s.format != FormatParquet {
		name += gzipExtension
	}
	parts := append(slices.Clone(s.prefix),
		"cluster="+sanitizeKeyComponent(effectiveClusterName(first)),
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
		zw, _ := gzip.NewWriterLevel(nil, gzip.BestSpeed)
		return zw
	},
}

func gzipBytes(payload []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.Grow(len(payload) / 4)
	zw := gzipWriterPool.Get().(*gzip.Writer)
	zw.Reset(&buf)
	defer gzipWriterPool.Put(zw)
	if _, err := zw.Write(payload); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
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
	u, err := parseSinkURL(ep, p)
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
// which also prevents host injection in virtual-hosted-style URLs.
func isS3Name(name string, allowDots bool) bool {
	if name == "" || len(name) > 255 || strings.Contains(name, "..") {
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
		out = append(out, sanitizeKeyComponent(part))
	}
	return out, nil
}

// partitionRecords groups records by key preserving first-appearance order.
func partitionRecords(recs []ExportRecord, keyFn func(ExportRecord) string) [][]ExportRecord {
	var groups [][]ExportRecord
	index := make(map[string]int)
	for _, rec := range recs {
		k := keyFn(rec)
		if i, ok := index[k]; ok {
			groups[i] = append(groups[i], rec)
			continue
		}
		index[k] = len(groups)
		groups = append(groups, []ExportRecord{rec})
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
