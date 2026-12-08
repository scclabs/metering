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

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const apiPrefix = "/apis/metering.scclabs.dev/v1alpha1/"

// fakeAPIServer is a minimal Kubernetes API stub serving metering list calls with label
// selector filtering, limit and continue-token pagination.
type fakeAPIServer struct {
	t         *testing.T
	usages    []meteringv1alpha1.ResourceUsage
	summaries []meteringv1alpha1.ResourceUsageSummary

	mu       sync.Mutex
	requests []url.URL
}

func (f *fakeAPIServer) requestLog() []url.URL {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]url.URL(nil), f.requests...)
}

func (f *fakeAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, *r.URL)
	f.mu.Unlock()

	path, ok := strings.CutPrefix(r.URL.Path, apiPrefix)
	if !ok || r.Method != http.MethodGet {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	namespace := ""
	if scoped, isNS := strings.CutPrefix(path, "namespaces/"); isNS {
		namespace, path, _ = strings.Cut(scoped, "/")
	}
	selector, err := labels.Parse(r.URL.Query().Get("labelSelector"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	match := func(m metav1.ObjectMeta) bool {
		return (namespace == "" || m.Namespace == namespace) && selector.Matches(labels.Set(m.Labels))
	}

	var all []any
	kind := ""
	switch path {
	case resourceUsages:
		kind = "ResourceUsageList"
		for i := range f.usages {
			if match(f.usages[i].ObjectMeta) {
				all = append(all, f.usages[i])
			}
		}
	case resourceUsageSummaries:
		kind = "ResourceUsageSummaryList"
		for i := range f.summaries {
			if match(f.summaries[i].ObjectMeta) {
				all = append(all, f.summaries[i])
			}
		}
	default:
		http.Error(w, "unknown resource", http.StatusNotFound)
		return
	}

	start, _ := strconv.Atoi(r.URL.Query().Get("continue"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	end := len(all)
	next := ""
	if limit > 0 && start+limit < end {
		end = start + limit
		next = strconv.Itoa(end)
	}
	body := map[string]any{
		"apiVersion": meteringv1alpha1.SchemeGroupVersion.String(),
		"kind":       kind,
		"metadata":   map[string]any{"continue": next},
		"items":      append([]any{}, all[start:end]...),
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(body); err != nil {
		f.t.Errorf("encode list: %v", err)
	}
}

func newTestServer(t *testing.T, srv *fakeAPIServer) Options {
	t.Helper()
	srv.t = t
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return Options{
		LoadConfig: func(_, _ string) (*rest.Config, string, error) {
			return &rest.Config{Host: ts.URL}, testNSAlpha, nil
		},
		Out:    &bytes.Buffer{},
		ErrOut: &bytes.Buffer{},
		Now:    fixedTestNow,
	}
}

func runCLI(t *testing.T, opts Options, args ...string) (string, error) {
	t.Helper()
	out := &bytes.Buffer{}
	opts.Out = out
	err := Run(context.Background(), opts, args)
	return out.String(), err
}

func fixedTestNow() time.Time {
	return time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
}

type usageFixture struct {
	ns, name, meter, kind, resName, wlKind, wlName, cluster string
	start                                                   time.Time
	closed                                                  bool
	active                                                  int64
	usage                                                   meteringv1alpha1.UsageQuantities
	dims                                                    map[string]string
}

func (u usageFixture) build() meteringv1alpha1.ResourceUsage {
	if u.start.IsZero() {
		u.start = fixedTestNow().Add(-2 * time.Hour)
	}
	end := u.start.Add(time.Hour)
	lbls := map[string]string{
		meteringv1alpha1.LabelMeterName:    u.meter,
		meteringv1alpha1.LabelResourceKind: u.kind,
		meteringv1alpha1.LabelWindowClosed: strconv.FormatBool(u.closed),
	}
	if u.cluster != "" {
		lbls[meteringv1alpha1.LabelClusterName] = u.cluster
	}
	if len(u.meter) > 63 {
		lbls[meteringv1alpha1.LabelMeterName] = "hashed-meter"
	}
	return meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: u.ns, Name: u.name, UID: types.UID("uid-" + u.name), Labels: lbls,
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef:    u.meter,
			ClusterName: u.cluster,
			ResourceRef: meteringv1alpha1.ObjectReference{Kind: u.kind, Name: u.resName},
			WorkloadRef: meteringv1alpha1.ObjectReference{Kind: u.wlKind, Name: u.wlName},
			WindowStart: metav1.NewTime(u.start),
			WindowEnd:   metav1.NewTime(end),
		},
		Status: meteringv1alpha1.ResourceUsageStatus{
			ActiveSeconds:      u.active,
			Usage:              u.usage,
			Dimensions:         u.dims,
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{WindowClosed: u.closed},
		},
	}
}
