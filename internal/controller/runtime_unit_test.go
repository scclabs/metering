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

package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
)

type closableTestSink struct {
	closed atomic.Bool
}

func (c *closableTestSink) Name() string                                          { return "test" }
func (c *closableTestSink) Export(context.Context, []exporter.ExportRecord) error { return nil }
func (c *closableTestSink) Close() error                                          { c.closed.Store(true); return nil }

func TestSinkSetRefCountDefersCloseUntilInFlightRelease(t *testing.T) {
	ts := &closableTestSink{}
	ss := newSinkSet([]sinks.Sink{ts})
	if !ss.retain() {
		t.Fatal("expected retain to succeed while owner holds initial ref")
	}
	// Owner replaces sinks and releases its ownership reference while an export holds a ref.
	ss.release()
	if ts.closed.Load() {
		t.Fatal("sink closed prematurely while in-flight export still held reference")
	}
	// In-flight export finishes and releases the final reference.
	ss.release()
	if !ts.closed.Load() {
		t.Fatal("sink was not closed after final reference was released")
	}
	if ss.retain() {
		t.Fatal("retain must fail once sinkSet refcount reaches zero")
	}
}

func TestEnqueueAndFlushSealsRetainsOnError(t *testing.T) {
	sc := runtime.NewScheme()
	if err := meteringv1alpha1.AddToScheme(sc); err != nil {
		t.Fatalf("add scheme: %v", err)
	}
	var failCreate atomic.Bool
	failCreate.Store(true)
	fc := fake.NewClientBuilder().
		WithScheme(sc).
		WithStatusSubresource(&meteringv1alpha1.ResourceUsage{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if failCreate.Load() {
					return errors.New("simulated 429 throttle")
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()

	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	m := &Metering{
		opts:   Options{ClusterName: "test", Clock: func() time.Time { return now }, DisableTimer: true},
		client: fc,
		reader: fc,
		meters: map[string]*meterState{},
	}

	st := &meterState{
		name:     "m1",
		meter:    &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: "m1"}},
		engine:   metering.NewEngine(time.Hour),
		pending:  map[string]metering.RollupContribution{},
		nsGroups: map[int64]map[string]map[string]struct{}{},
	}

	seal := metering.Sealed{
		ID:          metering.ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns1", Name: "p1", UID: "u1"},
		WindowStart: now.Add(-time.Hour).Unix(),
		WindowEnd:   now.Unix(),
		Active:      3600,
		Usage:       metering.Vec{CPU: 3600000},
	}

	// First flush fails -> seal MUST remain in pendingSeals (ROB-01).
	if err := m.enqueueAndFlushSeals(context.Background(), st, []metering.Sealed{seal}); err == nil {
		t.Fatal("expected error from simulated 429 throttle")
	}
	if !st.hasPendingSeals() {
		t.Fatal("expected failed seal to remain in pendingSeals")
	}

	// Second flush succeeds without re-supplying the seal -> pendingSeals drains and CR is persisted.
	failCreate.Store(false)
	if err := m.enqueueAndFlushSeals(context.Background(), st, nil); err != nil {
		t.Fatalf("retry flush failed: %v", err)
	}
	if st.hasPendingSeals() {
		t.Fatal("expected pendingSeals empty after successful retry")
	}
	var list meteringv1alpha1.ResourceUsageList
	if err := fc.List(context.Background(), &list, client.InNamespace("ns1")); err != nil {
		t.Fatalf("list persisted usages: %v", err)
	}
	if len(list.Items) != 1 || !list.Items[0].Status.WindowClosed {
		t.Fatalf("expected 1 closed ResourceUsage persisted after retry, got %+v", list.Items)
	}
}
