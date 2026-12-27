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
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	webIdentityTokenRoot    = "/var/run/secrets"
	defaultWebIdentityToken = "/var/run/secrets/eks.amazonaws.com/serviceaccount/token"
	forbiddenK8sSATokenPath = "kubernetes.io/serviceaccount"
	defaultSTSSessionName   = "metering-controller"
	defaultSTSTimeout       = 15 * time.Second
	maxWebIdentityTokenSize = 64 << 10
	maxSTSResponseBytes     = 64 << 10
	stsRefreshSafetyMargin  = 5 * time.Minute
	minSTSCacheTTL          = 30 * time.Second
)

// stsWebIdentityProvider exchanges a projected Kubernetes ServiceAccount JWT for temporary AWS
// S3 credentials via STS AssumeRoleWithWebIdentity using zero third-party SDKs (ADD-04).
type stsWebIdentityProvider struct {
	sinkName    string
	roleARN     string
	tokenRoot   string
	tokenRel    string
	sessionName string
	endpoint    *url.URL
	httpClient  *dynamicHTTPClient
	timeout     time.Duration
	now         func() time.Time

	mu      sync.Mutex
	cached  Credentials
	expires time.Time
	flight  *stsFlight
}

type stsFlight struct {
	done  chan struct{}
	creds Credentials
	err   error
}

type stsAssumeRoleResponse struct {
	Result struct {
		Credentials struct {
			AccessKeyID     string `xml:"AccessKeyId"`
			SecretAccessKey string `xml:"SecretAccessKey"`
			SessionToken    string `xml:"SessionToken"`
			Expiration      string `xml:"Expiration"`
		} `xml:"Credentials"`
	} `xml:"AssumeRoleWithWebIdentityResult"`
}

func newSTSWebIdentityProvider(
	sinkName string,
	roleARN string,
	tokenFile string,
	stsEndpoint *url.URL,
	sessionName string,
	httpClient *dynamicHTTPClient,
	timeout time.Duration,
) (*stsWebIdentityProvider, error) {
	roleARN = strings.TrimSpace(roleARN)
	if roleARN == "" {
		return nil, configError(sinkName, "s3.webIdentity.roleARN is required")
	}
	tokenRel, err := validateWebIdentityTokenPath(tokenFile)
	if err != nil {
		return nil, configError(sinkName, err.Error())
	}
	if stsEndpoint == nil {
		return nil, configError(sinkName, "invalid stsEndpoint: endpoint is required")
	}
	sessionName = strings.TrimSpace(sessionName)
	if sessionName == "" {
		sessionName = defaultSTSSessionName
	}
	if timeout <= 0 {
		timeout = defaultSTSTimeout
	}
	return &stsWebIdentityProvider{
		sinkName:    sinkName,
		roleARN:     roleARN,
		tokenRoot:   webIdentityTokenRoot,
		tokenRel:    tokenRel,
		sessionName: sessionName,
		endpoint:    stsEndpoint,
		httpClient:  httpClient,
		timeout:     min(timeout, MaxSinkTimeout),
		now:         time.Now,
	}, nil
}

func parseSTSEndpoint(stsEndpointRaw, region string, policy Policy) (*url.URL, bool, error) {
	epRaw := strings.TrimSpace(stsEndpointRaw)
	custom := epRaw != ""
	if !custom {
		epRaw = fmt.Sprintf("%s://sts.%s.amazonaws.com", schemeHTTPS, region)
	}
	ep, err := ParseSinkURL(epRaw, policy)
	if err != nil {
		return nil, custom, fmt.Errorf("invalid stsEndpoint: %w", err)
	}
	if ep.RawQuery != "" {
		return nil, custom, errors.New("invalid stsEndpoint: query string not allowed")
	}
	return ep, custom, nil
}

// validateWebIdentityTokenPath enforces that tokenFile lives strictly under /var/run/secrets/,
// defaults empty paths to the dedicated projected token path, and forbids reading the controller's
// own Kubernetes API ServiceAccount mount (/var/run/secrets/kubernetes.io/serviceaccount/).
func validateWebIdentityTokenPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" {
		p = defaultWebIdentityToken
	}
	if strings.ContainsRune(p, 0) || strings.Contains(p, "..") {
		return "", errors.New("s3.webIdentity.tokenFile must not contain '..' or NUL bytes")
	}
	prefix := webIdentityTokenRoot + "/"
	if !strings.HasPrefix(p, prefix) {
		return "", fmt.Errorf("s3.webIdentity.tokenFile must be under %s", prefix)
	}
	rel := strings.TrimPrefix(p, prefix)
	cleaned := filepath.Clean(rel)
	if cleaned == "" || cleaned == "." || !filepath.IsLocal(cleaned) {
		return "", errors.New("s3.webIdentity.tokenFile must be a valid local path under /var/run/secrets/")
	}
	slash := filepath.ToSlash(cleaned)
	if slash == forbiddenK8sSATokenPath || strings.HasPrefix(slash, forbiddenK8sSATokenPath+"/") {
		return "", errors.New("s3.webIdentity.tokenFile must not reference the controller Kubernetes SA token mount")
	}
	return cleaned, nil
}

// Resolve returns cached temporary STS credentials or exchanges the projected JWT via singleflight.
func (p *stsWebIdentityProvider) Resolve(ctx context.Context) (Credentials, error) {
	now := p.now()
	p.mu.Lock()
	if p.cached.AccessKeyID != "" && now.Before(p.expires) {
		c := p.cached
		p.mu.Unlock()
		return c, nil
	}
	if p.flight != nil {
		fl := p.flight
		p.mu.Unlock()
		select {
		case <-fl.done:
			return fl.creds, fl.err
		case <-ctx.Done():
			return Credentials{}, &ExportError{
				Sink: p.sinkName, Class: ClassifyError(ctx.Err()), Detail: "wait for STS exchange", Err: ctx.Err(),
			}
		}
	}
	fl := &stsFlight{done: make(chan struct{})}
	p.flight = fl
	p.mu.Unlock()

	exCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(p.timeout, defaultSTSTimeout))
	defer cancel()

	var (
		creds Credentials
		exp   time.Time
		err   error
	)
	completed := false
	defer func() {
		p.mu.Lock()
		if completed && err == nil {
			p.cached = creds
			refreshAt := exp.Add(-stsRefreshSafetyMargin)
			minAt := p.now().Add(minSTSCacheTTL)
			if refreshAt.Before(minAt) {
				refreshAt = minAt
			}
			// Never cache credentials past their actual STS Expiration timestamp.
			if refreshAt.After(exp) {
				refreshAt = exp
			}
			p.expires = refreshAt
		}
		if !completed {
			fl.err = &ExportError{Sink: p.sinkName, Class: ClassUnknown, Detail: "STS exchange aborted"}
		} else {
			fl.creds, fl.err = creds, err
		}
		p.flight = nil
		close(fl.done)
		p.mu.Unlock()
	}()

	creds, exp, err = p.exchange(exCtx)
	completed = true
	return creds, err
}

func (p *stsWebIdentityProvider) exchange(ctx context.Context) (Credentials, time.Time, error) {
	token, err := p.readToken()
	if err != nil {
		return Credentials{}, time.Time{}, &ExportError{
			Sink: p.sinkName, Class: ClassCredentials, Detail: "read web identity token failed", Err: err,
		}
	}
	cl, err := p.httpClient.get(ctx)
	if err != nil {
		return Credentials{}, time.Time{}, err
	}
	form := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {p.roleARN},
		"RoleSessionName":  {p.sessionName},
		"WebIdentityToken": {token},
	}
	encoded := form.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint.String(), strings.NewReader(encoded))
	if err != nil {
		return Credentials{}, time.Time{}, &ExportError{
			Sink: p.sinkName, Class: ClassConfig, Detail: "build STS request: " + RedactURL(p.endpoint),
		}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	req.Header.Set("Accept", "application/xml")

	resp, err := cl.Do(req)
	if err != nil {
		return Credentials{}, time.Time{}, transportError(p.sinkName, p.endpoint, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBodyBytes))
	_ = resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		var retryAfter time.Duration
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
		}
		return Credentials{}, time.Time{}, &ExportError{
			Sink:       p.sinkName,
			Class:      ClassCredentials,
			StatusCode: resp.StatusCode,
			RetryAfter: retryAfter,
			Detail: fmt.Sprintf("STS AssumeRoleWithWebIdentity at %s returned HTTP %d",
				RedactURL(p.endpoint), resp.StatusCode),
		}
	}
	if readErr != nil {
		return Credentials{}, time.Time{}, &ExportError{
			Sink: p.sinkName, Class: ClassNetwork, Detail: "read STS response failed", Err: readErr,
		}
	}
	var parsed stsAssumeRoleResponse
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return Credentials{}, time.Time{}, &ExportError{
			Sink: p.sinkName, Class: ClassCredentials, Detail: "parse STS XML response failed", Err: err,
		}
	}
	c := parsed.Result.Credentials
	ak := strings.TrimSpace(c.AccessKeyID)
	sk := strings.TrimSpace(c.SecretAccessKey)
	st := strings.TrimSpace(c.SessionToken)
	if ak == "" || sk == "" {
		return Credentials{}, time.Time{}, &ExportError{
			Sink: p.sinkName, Class: ClassCredentials, Detail: "STS response missing AccessKeyId or SecretAccessKey",
		}
	}
	exp, err := time.Parse(time.RFC3339, strings.TrimSpace(c.Expiration))
	if err != nil || exp.IsZero() {
		exp = p.now().Add(15 * time.Minute)
	}
	return Credentials{
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    st,
	}, exp.UTC(), nil
}

func (p *stsWebIdentityProvider) readToken() (string, error) {
	root, err := os.OpenRoot(p.tokenRoot)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(p.tokenRel)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxWebIdentityTokenSize+1))
	if err != nil {
		return "", err
	}
	if len(raw) > maxWebIdentityTokenSize {
		return "", errors.New("web identity token exceeds 64 KiB limit")
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("web identity token file is empty")
	}
	return tok, nil
}
