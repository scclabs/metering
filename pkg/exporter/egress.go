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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"

	// maxDrainBodyBytes bounds how much of any response body is read (and discarded) so
	// keep-alive connections can be reused without buffering arbitrary upstream payloads.
	maxDrainBodyBytes = 64 << 10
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
	netip.MustParsePrefix("0.0.0.0/8"),      // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),  // carrier-grade NAT (also Alibaba IMDS 100.100.100.200)
	netip.MustParsePrefix("192.0.0.0/24"),   // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"),  // benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),    // reserved, incl. 255.255.255.255 broadcast
	netip.MustParsePrefix("::/96"),          // deprecated IPv4-compatible IPv6
	netip.MustParsePrefix("100::/64"),       // discard-only
	netip.MustParsePrefix("2001::/32"),      // Teredo (embeds arbitrary IPv4)
	netip.MustParsePrefix("2001:db8::/32"),  // documentation
	netip.MustParsePrefix("fec0::/10"),      // deprecated site-local
	netip.MustParsePrefix("64:ff9b:1::/48"), // local-use NAT64
}

var (
	nat64Prefix = netip.MustParsePrefix("64:ff9b::/96")
	sixToFour   = netip.MustParsePrefix("2002::/16")
)

// isDeniedIP reports whether ip belongs to a range that sinks must never reach by default.
// IPv4-mapped IPv6 addresses are classified by their IPv4 form, and IPv6 transition prefixes
// that embed an IPv4 address (NAT64 64:ff9b::/96, 6to4 2002::/16) inherit its classification.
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

// dialControl validates the already-resolved destination right before connect(2), so DNS
// rebinding or hostnames resolving to internal addresses cannot bypass the policy.
// DialControl returns a net.Dialer Control function enforcing the SSRF egress Policy.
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

func (p Policy) poolKey(insecureSkipVerify bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%t", insecureSkipVerify)
	for _, pfx := range p.AllowCIDRs {
		b.WriteByte('|')
		b.WriteString(pfx.String())
	}
	return b.String()
}

var (
	transportMu   sync.Mutex
	transportPool = map[string]*http.Transport{}
)

// sharedTransport returns a pooled keep-alive transport for (insecureSkipVerify, AllowCIDRs).
// Transports are never created per request; proxies from the environment are disabled so the
// egress check always applies to the real destination.
func sharedTransport(p Policy, insecureSkipVerify bool) *http.Transport {
	key := p.poolKey(insecureSkipVerify)
	transportMu.Lock()
	defer transportMu.Unlock()
	if tr, ok := transportPool[key]; ok {
		return tr
	}
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   p.dialControl,
	}
	tr := &http.Transport{
		Proxy:       nil,
		DialContext: dialer.DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			// #nosec G402 -- InsecureSkipVerify is an explicit per-sink opt-in.
			InsecureSkipVerify: insecureSkipVerify,
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	transportPool[key] = tr
	return tr
}

// newHTTPClient returns a client on the pooled transport that never follows redirects.
func newHTTPClient(p Policy, insecureSkipVerify bool, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: sharedTransport(p, insecureSkipVerify),
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// parseSinkURL validates a sink URL against the policy scheme rules.
func parseSinkURL(raw string, p Policy) (*url.URL, error) {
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

// redactURL renders scheme://host/path without userinfo, query string or fragment.
func redactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// doRequest sends req and converts every failure into an *ExportError. Response bodies are
// always drained (bounded) and never surfaced in errors; 3xx responses are failures.
func doRequest(client *http.Client, req *http.Request, sink string) error {
	resp, err := client.Do(req)
	if err != nil {
		return transportError(sink, req.URL, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBodyBytes))
	_ = resp.Body.Close()
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}
	return &ExportError{
		Sink:       sink,
		Class:      ClassStatus,
		StatusCode: resp.StatusCode,
		Detail:     fmt.Sprintf("%s %s returned HTTP %d", req.Method, redactURL(req.URL), resp.StatusCode),
	}
}

// revocableBody exposes a reusable payload buffer to the transport and revokes access once the
// request completed, so the buffer can be recycled even if the transport still holds the body
// (http.RoundTripper may read or close it after Do returns).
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

// WriteTo keeps the zero-copy large-write path of bytes.Reader.
func (b *revocableBody) WriteTo(w io.Writer) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.r == nil {
		return 0, errBodyRevoked
	}
	return b.r.WriteTo(w)
}

func (b *revocableBody) Close() error { return nil }

// revoke waits for any in-flight read to finish and blocks all further access.
func (b *revocableBody) revoke() {
	b.mu.Lock()
	b.r = nil
	b.mu.Unlock()
}

func transportError(sink string, target *url.URL, err error) error {
	class := classifyError(err)
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err // drop the full URL (may carry a query string)
	}
	return &ExportError{
		Sink:   sink,
		Class:  class,
		Detail: fmt.Sprintf("request to %s failed: %v", redactURL(target), err),
		Err:    err,
	}
}
