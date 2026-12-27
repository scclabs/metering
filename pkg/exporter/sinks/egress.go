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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"

	// maxDrainBodyBytes bounds how much of any response body is read (and discarded) so
	// keep-alive connections can be reused without buffering arbitrary upstream payloads.
	maxDrainBodyBytes = 64 << 10

	// maxTransportPoolEntries bounds cached http.Transport instances so rotated CA/mTLS bundles
	// cannot grow transportPool without bound.
	maxTransportPoolEntries = 64

	// maxRetryAfter caps parsed Retry-After values so hostile servers cannot stall workers forever.
	maxRetryAfter = 5 * time.Minute
)

// errEgressBlocked is returned by the dialer when the resolved destination IP is denied by Policy.
var errEgressBlocked = errors.New("destination blocked by egress policy")

// Policy is the controller-wide egress policy applied to every sink (from manager flags).
type Policy struct {
	// AllowInsecureHTTP permits plain http:// destinations (--export-allow-insecure-http).
	// When false only https:// is accepted.
	AllowInsecureHTTP bool
	// AllowCIDRs explicitly re-allows private/internal destination ranges (--export-allow-cidrs),
	// e.g. the in-cluster MinIO Service CIDR. Any denied range may be re-allowed.
	AllowCIDRs []netip.Prefix
	// FileRoot is the sandbox root for FileSink (--export-file-root). Empty disables FileSink.
	FileRoot string
}

// ParseCIDRList parses a comma separated CIDR list (bare IPs become single-host prefixes).
// Empty input returns nil.
func ParseCIDRList(raw string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for item := range strings.SplitSeq(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if !strings.Contains(item, "/") {
			addr, err := netip.ParseAddr(item)
			if err != nil {
				return nil, fmt.Errorf("invalid CIDR %q: %w", item, err)
			}
			out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
			continue
		}
		pfx, err := netip.ParsePrefix(item)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", item, err)
		}
		out = append(out, pfx.Masked())
	}
	return out, nil
}

// deniedPrefixes lists internal, reserved and special-purpose ranges that are not covered by the
// netip.Addr Is* helpers (loopback, link-local, multicast, unspecified, RFC1918/fc00::/7).
var deniedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // carrier-grade NAT (also Alibaba IMDS 100.100.100.200)
	netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, incl. 255.255.255.255 broadcast
	netip.MustParsePrefix("::/96"),           // deprecated IPv4-compatible IPv6
	netip.MustParsePrefix("::ffff:0:0:0/96"), // RFC 2765 / RFC 6145 SIIT IPv4-translated IPv6
	netip.MustParsePrefix("100::/64"),        // discard-only
	netip.MustParsePrefix("2001::/32"),       // Teredo (embeds arbitrary IPv4)
	netip.MustParsePrefix("2001:db8::/32"),   // documentation
	netip.MustParsePrefix("fec0::/10"),       // deprecated site-local
	netip.MustParsePrefix("64:ff9b:1::/48"),  // local-use NAT64
}

var (
	nat64Prefix = netip.MustParsePrefix("64:ff9b::/96")
	sixToFour   = netip.MustParsePrefix("2002::/16")
)

// isDeniedIP reports whether ip belongs to a range that sinks must never reach by default.
func isDeniedIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return true
	}
	ip = ip.WithZone("").Unmap()
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() || ip.IsPrivate() {
		return true
	}
	for _, p := range deniedPrefixes {
		if p.Contains(ip) {
			return true
		}
	}
	if ip.Is6() {
		b := ip.As16()
		switch {
		case nat64Prefix.Contains(ip):
			return isDeniedIP(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
		case sixToFour.Contains(ip):
			return isDeniedIP(netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]}))
		}
	}
	return false
}

// allowsIP reports whether the policy permits connecting to ip.
func (p Policy) allowsIP(ip netip.Addr) bool {
	ip = ip.WithZone("")
	for _, pfx := range p.AllowCIDRs {
		if pfx.Contains(ip) || pfx.Contains(ip.Unmap()) {
			return true
		}
	}
	return !isDeniedIP(ip)
}

// DialControl returns a net.Dialer Control function enforcing the SSRF egress Policy right before connect(2).
func (p Policy) DialControl(network, address string, c syscall.RawConn) error {
	return p.dialControl(network, address, c)
}

func (p Policy) dialControl(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("%w: unparsable address", errEgressBlocked)
	}
	if !p.allowsIP(ap.Addr()) {
		return errEgressBlocked
	}
	return nil
}

// BuildTLSConfig constructs a TLS 1.2+ tls.Config honoring InsecureSkipVerify, optional custom CA
// bundle (ca.crt), and optional mTLS client certificate/key pair (tls.crt + tls.key) (ADD-01).
func BuildTLSConfig(insecureSkipVerify bool, mat TLSMaterial) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		// #nosec G402 -- InsecureSkipVerify is an explicit per-sink opt-in.
		InsecureSkipVerify: insecureSkipVerify,
	}
	if len(mat.CACertPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(mat.CACertPEM) {
			return nil, errors.New("caSecretRef ca.crt contains no valid PEM certificates")
		}
		cfg.RootCAs = pool
	}
	if len(mat.ClientCertPEM) > 0 || len(mat.ClientKeyPEM) > 0 {
		if len(mat.ClientCertPEM) == 0 || len(mat.ClientKeyPEM) == 0 {
			return nil, errors.New("tlsSecretRef must provide both tls.crt and tls.key")
		}
		cert, err := tls.X509KeyPair(mat.ClientCertPEM, mat.ClientKeyPEM)
		if err != nil {
			return nil, fmt.Errorf("invalid mTLS client keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func (p Policy) poolKey(insecureSkipVerify bool, tlsFP string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%t|%s", insecureSkipVerify, tlsFP)
	if len(p.AllowCIDRs) > 0 {
		strs := make([]string, len(p.AllowCIDRs))
		for i, pfx := range p.AllowCIDRs {
			strs[i] = pfx.String()
		}
		slices.Sort(strs)
		for _, s := range strs {
			b.WriteByte('|')
			b.WriteString(s)
		}
	}
	return b.String()
}

var (
	transportMu    sync.Mutex
	transportPool  = map[string]*http.Transport{}
	transportOrder []string
)

// sharedTransport returns a pooled keep-alive transport for (insecureSkipVerify, TLSMaterial, AllowCIDRs).
// Transports are bounded to maxTransportPoolEntries; proxies from the environment are disabled so
// the egress check always applies to the real destination.
func sharedTransport(p Policy, insecureSkipVerify bool, mat TLSMaterial) (*http.Transport, error) {
	key := p.poolKey(insecureSkipVerify, mat.Fingerprint())
	transportMu.Lock()
	defer transportMu.Unlock()
	if tr, ok := transportPool[key]; ok {
		return tr, nil
	}
	tlsCfg, err := BuildTLSConfig(insecureSkipVerify, mat)
	if err != nil {
		return nil, err
	}
	if len(transportPool) >= maxTransportPoolEntries && len(transportOrder) > 0 {
		evictKey := transportOrder[0]
		transportOrder = transportOrder[1:]
		if old, ok := transportPool[evictKey]; ok {
			old.CloseIdleConnections()
			delete(transportPool, evictKey)
		}
	}
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   p.dialControl,
	}
	tr := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	transportPool[key] = tr
	transportOrder = append(transportOrder, key)
	return tr, nil
}

// newHTTPClient returns a client on the pooled transport that never follows redirects.
func newHTTPClient(p Policy, insecureSkipVerify bool, mat TLSMaterial, timeout time.Duration) (*http.Client, error) {
	tr, err := sharedTransport(p, insecureSkipVerify, mat)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

// dynamicHTTPClient resolves custom CA/mTLS Secrets dynamically on each request (hitting the
// 30s TLS cache and sharedTransport fingerprint pool) so rotated CA/mTLS certs take effect
// automatically without restarting or mutating ResourceMeters.
type dynamicHTTPClient struct {
	sinkName           string
	meterName          string
	hosts              []string
	caRef              *meteringv1alpha1.SecretRef
	tlsRef             *meteringv1alpha1.SecretRef
	tlsResolve         TLSResolverFunc
	policy             Policy
	insecureSkipVerify bool
	timeout            time.Duration
	staticClient       *http.Client
}

func newDynamicHTTPClient(
	ctx context.Context,
	sinkName, meterName string,
	hosts []string,
	caRef, tlsRef *meteringv1alpha1.SecretRef,
	tlsResolve TLSResolverFunc,
	policy Policy,
	insecureSkipVerify bool,
	timeout time.Duration,
) (*dynamicHTTPClient, error) {
	d := &dynamicHTTPClient{
		sinkName:           sinkName,
		meterName:          meterName,
		hosts:              slices.Clone(hosts),
		caRef:              caRef,
		tlsRef:             tlsRef,
		tlsResolve:         tlsResolve,
		policy:             policy,
		insecureSkipVerify: insecureSkipVerify,
		timeout:            timeout,
	}
	if caRef == nil && tlsRef == nil {
		cl, err := newHTTPClient(policy, insecureSkipVerify, TLSMaterial{}, timeout)
		if err != nil {
			return nil, configError(sinkName, err.Error())
		}
		d.staticClient = cl
		return d, nil
	}
	// Validate TLS secrets eagerly at sink build time.
	if _, err := d.get(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *dynamicHTTPClient) hasDynamicTLS() bool {
	return d != nil && (d.caRef != nil || d.tlsRef != nil)
}

func (d *dynamicHTTPClient) get(ctx context.Context) (*http.Client, error) {
	if d.staticClient != nil {
		return d.staticClient, nil
	}
	mat, err := ResolveSinkTLS(ctx, d.sinkName, d.meterName, d.hosts, d.caRef, d.tlsRef, d.tlsResolve)
	if err != nil {
		return nil, err
	}
	cl, err := newHTTPClient(d.policy, d.insecureSkipVerify, mat, d.timeout)
	if err != nil {
		return nil, configError(d.sinkName, err.Error())
	}
	return cl, nil
}

// ParseSinkURL validates a sink URL against the policy scheme rules.
func ParseSinkURL(raw string, p Policy) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, errors.New("unparsable URL")
	}
	switch u.Scheme {
	case schemeHTTPS:
	case schemeHTTP:
		if !p.AllowInsecureHTTP {
			return nil, errors.New("plain http:// is disabled (use https:// or --export-allow-insecure-http)")
		}
	default:
		return nil, errors.New("URL scheme must be https")
	}
	if u.Host == "" || u.Hostname() == "" {
		return nil, errors.New("URL host is required")
	}
	if u.User != nil {
		return nil, errors.New("URL must not embed userinfo credentials")
	}
	u.Fragment, u.RawFragment = "", ""
	return u, nil
}

// RedactURL renders scheme://host/path without userinfo, query string or fragment.
func RedactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// DoRequest sends req and converts every failure into an *ExportError. Response bodies are
// always drained (bounded) and never surfaced in errors; 3xx responses are failures; HTTP 429/503
// Retry-After headers are parsed into ExportError.RetryAfter.
func DoRequest(client *http.Client, req *http.Request, sink string) error {
	resp, err := client.Do(req)
	if err != nil {
		return transportError(sink, req.URL, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBodyBytes))
	_ = resp.Body.Close()
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}
	var retryAfter time.Duration
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	return &ExportError{
		Sink:       sink,
		Class:      ClassStatus,
		StatusCode: resp.StatusCode,
		RetryAfter: retryAfter,
		Detail:     fmt.Sprintf("%s %s returned HTTP %d", req.Method, RedactURL(req.URL), resp.StatusCode),
	}
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		if secs >= int(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if d := time.Until(t); d > 0 {
			return min(d, maxRetryAfter)
		}
	}
	return 0
}

// revocableBody exposes a reusable payload buffer to the transport and revokes access once the
// request completed, so the buffer can be recycled even if the transport still holds the body.
// Intentionally does NOT implement io.WriterTo so b.mu is never held across blocking network writes.
type revocableBody struct {
	mu sync.Mutex
	r  *bytes.Reader
}

var errBodyRevoked = errors.New("request body no longer available")

func newRevocableBody(payload []byte) *revocableBody {
	return &revocableBody{r: bytes.NewReader(payload)}
}

func (b *revocableBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.r == nil {
		return 0, errBodyRevoked
	}
	return b.r.Read(p)
}

func (b *revocableBody) Close() error { return nil }

func (b *revocableBody) revoke() {
	b.mu.Lock()
	b.r = nil
	b.mu.Unlock()
}

func transportError(sink string, target *url.URL, err error) error {
	class := ClassifyError(err)
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err // drop the full URL (may carry a query string)
	}
	return &ExportError{
		Sink:   sink,
		Class:  class,
		Detail: fmt.Sprintf("request to %s failed: %v", RedactURL(target), err),
		Err:    err,
	}
}
