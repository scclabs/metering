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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	auditC04NS   = "t-c04"
	auditCtrlNS  = "metering-system"
	auditSpillA  = "audit-spill-a"
	auditSpillB  = "audit-spill-b"
	auditGCMeter = "m-gc"
)

func TestReconcileResourceDoesNotDropMatchingUIDTombstone(t *testing.T) {
	// C-04: If DeleteFunc records a tombstone matching the cached obj's UID, doReconcileResource
	// must seal the tombstone rather than discarding it and continuing to meter a deleted Pod.
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = meteringv1alpha1.AddToScheme(s)

	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: auditC04NS}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "p1", Namespace: auditC04NS, UID: "uid-c04-1", CreationTimestamp: metav1.NewTime(base),
		},
		Spec: corev1.PodSpec{
			NodeName: "n1",
			Containers: []corev1.Container{{
				Name: "c",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	meter := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: "m-c04", UID: "m-uid"},
		Spec:       meteringv1alpha1.ResourceMeterSpec{Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{auditC04NS}}},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, pod, meter).
		WithStatusSubresource(&meteringv1alpha1.ResourceUsage{}).Build()
	now := base.Add(10 * time.Second)
	m := &Metering{
		opts:      Options{Workers: 1, ShardTotal: 1, Clock: func() time.Time { return now }, ControllerNamespace: auditCtrlNS},
		client:    cl,
		reader:    cl,
		resolver:  metering.NewWorkloadResolver(),
		meters:    map[string]*meterState{},
		deleted:   metering.NewTombstones[resKey, client.Object](100, nil),
		firstSeen: metering.NewFirstSeen(),
		exportQ:   make(chan exportItem, 16),
	}
	m.nodesEnabled.Store(true)
	m.servicesEnabled.Store(true)
	m.quotasEnabled.Store(true)

	eng := metering.NewEngine(time.Hour)
	eng.SetFloor(base.Unix())
	eng.MarkSynced(base.Unix())
	st := &meterState{
		name:      meter.Name,
		uid:       meter.UID,
		engine:    eng,
		meter:     meter,
		nsSel:     metering.CompileLabelSelector(nil),
		objSel:    metering.CompileLabelSelector(nil),
		nodeSel:   metering.CompileLabelSelector(nil),
		ready:     true,
		attrsCurr: map[string]*metering.Attribution{},
		pending:   map[string]metering.RollupContribution{},
	}
	m.meters[meter.Name] = st

	// Observe live pod first.
	if err := m.observe(context.Background(), st, m.adapterFor(meteringv1alpha1.MeteredKindPod), pod, nil); err != nil {
		t.Fatal(err)
	}
	if !eng.Has(string(pod.UID)) {
		t.Fatal("expected pod tracked in engine")
	}

	// Simulate TOCTOU: pod is still returned by stale cache Get, while DeleteEvent already put its tombstone in m.deleted.
	k := resKey{Kind: meteringv1alpha1.MeteredKindPod, Namespace: auditC04NS, Name: "p1"}
	m.deleted.Record(k, pod, base.Add(10*time.Second))
	if err := m.doReconcileResource(context.Background(), k); err != nil {
		t.Fatalf("doReconcileResource: %v", err)
	}
	if eng.Has(string(pod.UID)) {
		t.Fatal("tombstone matching cached UID was dropped; deleted pod remained tracked in engine")
	}
	var usages meteringv1alpha1.ResourceUsageList
	if err := cl.List(context.Background(), &usages, client.InNamespace(auditC04NS)); err != nil {
		t.Fatal(err)
	}
	if len(usages.Items) != 1 || !usages.Items[0].Status.WindowClosed {
		t.Fatalf("expected 1 sealed ResourceUsage from tombstone, got %+v", usages.Items)
	}
}

func TestPendingSealsDeadLetterTerminalErrorAndIsolateHealthyTenant(t *testing.T) {
	// C-05: A 403 Forbidden (ResourceQuota) on tenant-bad must be dead-lettered and never block tenant-good.
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = meteringv1alpha1.AddToScheme(s)

	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cl := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&meteringv1alpha1.ResourceUsage{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetNamespace() == "tenant-bad" {
					return apierrors.NewForbidden(schema.GroupResource{Group: "metering.scclabs.dev", Resource: "resourceusages"},
						obj.GetName(), errors.New("exceeded quota"))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()

	meter := &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: "m-c05"}}
	m := &Metering{
		opts:   Options{Workers: 1, ShardTotal: 1, Clock: func() time.Time { return base.Add(time.Hour) }},
		client: cl,
		reader: cl,
	}
	st := &meterState{
		name:    meter.Name,
		meter:   meter,
		pending: map[string]metering.RollupContribution{},
	}

	seals := []metering.Sealed{
		{
			ID:          metering.ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "tenant-bad", Name: "p-bad", UID: "u-bad"},
			WindowStart: base.Unix(), WindowEnd: base.Add(time.Hour).Unix(),
			First: base.Unix(), Last: base.Add(time.Hour).Unix(), Active: 3600, Usage: metering.Vec{CPU: 100}, Final: true,
		},
		{
			ID:          metering.ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "tenant-good", Name: "p-good", UID: "u-good"},
			WindowStart: base.Unix(), WindowEnd: base.Add(time.Hour).Unix(),
			First: base.Unix(), Last: base.Add(time.Hour).Unix(), Active: 3600, Usage: metering.Vec{CPU: 100}, Final: true,
		},
	}

	if err := m.enqueueAndFlushSeals(context.Background(), st, seals); err != nil {
		t.Fatalf("expected terminal error dead-lettered cleanly, got err=%v", err)
	}
	if st.hasPendingSeals() {
		t.Fatal("terminal Forbidden seal should not stay stuck in pendingSeals")
	}
	var good meteringv1alpha1.ResourceUsageList
	if err := cl.List(context.Background(), &good, client.InNamespace("tenant-good")); err != nil {
		t.Fatal(err)
	}
	if len(good.Items) != 1 {
		t.Fatalf("expected tenant-good sealed record persisted, got %d", len(good.Items))
	}
}

func TestLeaseSettledKeyValidForLongMeterName(t *testing.T) {
	// M-10: Lease annotation key name part must always pass Kubernetes IsQualifiedName (<= 63 chars).
	longName := strings.Repeat("a", 80) + "-meter"
	key := leaseSettledKey(longName)
	if errs := validation.IsQualifiedName(key); len(errs) > 0 {
		t.Fatalf("leaseSettledKey(%q) = %q invalid: %v", longName, key, errs)
	}
	if key == leaseSettledKey(strings.Repeat("a", 80)+"-other") {
		t.Fatal("distinct long meter names collided on leaseSettledKey")
	}
}

func TestPodSemanticChangedDetectsPodResourcesAndInitStateAndVSValue(t *testing.T) {
	// M-10: podSemanticChanged must detect KEP-2837 Spec.Resources, InitContainerStatuses.State,
	// DisruptionTarget, and VolumeSnapshotInfo must compare RestoreSize by value.
	p1 := &corev1.Pod{
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
			},
		},
	}
	p2 := p1.DeepCopy()
	p2.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
	if !podSemanticChanged(p1, p2) {
		t.Fatal("podSemanticChanged missed KEP-2837 pod.Spec.Resources change")
	}

	p3 := &corev1.Pod{
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "sidecar"}},
		},
	}
	p4 := p3.DeepCopy()
	p4.Status.InitContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{}
	if !podSemanticChanged(p3, p4) {
		t.Fatal("podSemanticChanged missed InitContainerStatuses.State change")
	}

	vs1 := &unstructured.Unstructured{Object: map[string]any{
		"spec":   map[string]any{"volumeSnapshotClassName": "csi"},
		"status": map[string]any{"readyToUse": true, "restoreSize": "10Gi"},
	}}
	vs2 := vs1.DeepCopy()
	if hasSemanticChange(meteringv1alpha1.MeteredKindVolumeSnapshot, vs1, vs2) {
		t.Fatal("identical VolumeSnapshots should not report semantic change due to pointer inequality")
	}
}

func TestFetchSecretAllowedHostsRejectsEmptyTargetHosts(t *testing.T) {
	// L-03: Secret with allowed-hosts annotation must fail closed when TargetHosts is empty.
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "scoped-sec", Namespace: auditCtrlNS,
			Labels:      map[string]string{meteringv1alpha1.LabelExportSecret: labelTrue},
			Annotations: map[string]string{meteringv1alpha1.AnnotationAllowedHosts: "allowed.example.com"},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"bearerToken": []byte("tok")},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(sec).Build()
	m := &Metering{opts: Options{ControllerNamespace: auditCtrlNS}, reader: cl}
	if _, err := m.fetchSecret(context.Background(), sinks.SecretRequest{
		Name: "scoped-sec", MeterName: "m", RequireOpaque: true, TargetHosts: nil,
	}); err == nil {
		t.Fatal("expected fetchSecret to reject empty TargetHosts when allowed-hosts is set")
	}
}

func TestWALReplayPersistsPartialMultiSinkDoneAndPrunesDeletedMeter(t *testing.T) {
	// H-06 & H-07: Multi-sink WAL replay must persist healthy sink Done progress and never suppress unrelated meter manifests.
	dir := t.TempDir()
	wal, err := sinks.NewSpilloverWAL(dir, 1<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)

	healthyCount := 0
	healthySink := &stubSink{name: "healthy", fn: func(context.Context, []exporter.ExportRecord) error {
		healthyCount++
		return nil
	}}
	brokenSink := &stubSink{name: "broken", fn: func(context.Context, []exporter.ExportRecord) error {
		return errors.New("upstream 503")
	}}
	meterBManifests := 0
	meterBSink := &stubManifestSink{
		stubSink: stubSink{name: "s-b"},
		mfn: func(context.Context, exporter.WindowManifest) error {
			meterBManifests++
			return nil
		},
	}

	m := &Metering{
		opts:        Options{Clock: func() time.Time { return now }, ExportBatchSize: 100},
		meters:      map[string]*meterState{},
		sinkBackoff: map[string]*sinkBackoffState{},
		spill:       wal,
	}
	m.meters[auditSpillA] = &meterState{
		name: auditSpillA,
		meter: &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: auditSpillA},
			Spec: meteringv1alpha1.ResourceMeterSpec{Export: &meteringv1alpha1.ExportSpec{
				Sinks: []meteringv1alpha1.NamedExportSinkSpec{{Name: "healthy"}, {Name: "broken"}},
			}},
		},
		sinkSet: newSinkSet([]sinks.Sink{healthySink, brokenSink}),
	}
	m.meters[auditSpillB] = &meterState{
		name:    auditSpillB,
		meter:   &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: auditSpillB}},
		sinkSet: newSinkSet([]sinks.Sink{meterBSink}),
	}

	recA := exporter.ExportRecord{
		RecordType: exporter.RecordTypeUsage, MeterRef: auditSpillA, Namespace: "ns", Name: "r1",
		WindowStart: now.Add(-time.Hour), WindowEnd: now,
	}
	if err := wal.Append([]sinks.SpillEntry{{Meter: auditSpillA, Record: recA}}); err != nil {
		t.Fatal(err)
	}
	// Also append a dead-meter entry.
	if err := wal.Append([]sinks.SpillEntry{{Meter: "deleted-meter", Record: recA}}); err != nil {
		t.Fatal(err)
	}

	// First flush: healthySink succeeds, brokenSink fails -> Done=["healthy"] persisted to WAL; deleted-meter pruned;
	// AND unrelated meter-b WindowManifest must STILL succeed despite meter-a having WAL data!
	batches, _ := wal.PeekOldest(4)
	var items []exportItem
	for _, wb := range batches {
		for _, e := range wb.Entries {
			items = append(items, exportItem{meter: e.Meter, rec: e.Record, done: e.Done, spillSeg: wb.Segment})
		}
	}
	manB := exporter.WindowManifest{MeterRef: auditSpillB, WindowStart: now.Add(-time.Hour), WindowEnd: now, RecordCount: 1}
	items = append(items, exportItem{meter: auditSpillB, manifest: &manB})

	m.flushExports(context.Background(), items, false)
	if healthyCount != 1 {
		t.Fatalf("healthyCount = %d, want 1", healthyCount)
	}
	if meterBManifests != 1 {
		t.Fatalf("meter-b WindowManifest was suppressed by meter-a WAL: got %d, want 1", meterBManifests)
	}
	if wal.HasMeter("deleted-meter") {
		t.Fatal("deleted-meter WAL segment was not pruned")
	}

	// Second flush: clear backoff and replay -> healthySink must NOT receive duplicate delivery!
	m.clearSinkBackoffForMeter(auditSpillA)
	batches2, _ := wal.PeekOldest(4)
	var items2 []exportItem
	for _, wb := range batches2 {
		for _, e := range wb.Entries {
			items2 = append(items2, exportItem{meter: e.Meter, rec: e.Record, done: e.Done, spillSeg: wb.Segment})
		}
	}
	m.flushExports(context.Background(), items2, false)
	if healthyCount != 1 {
		t.Fatalf("healthySink received duplicate WAL replay: healthyCount=%d, want 1", healthyCount)
	}
}

func TestGCClosesStaleOpenCheckpointAndRepairsTornLabels(t *testing.T) {
	// H-09: gcUsageMeta/gcUsage must close stale open checkpoints past settledWindowEnd and repair torn labels.
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = meteringv1alpha1.AddToScheme(s)

	ws := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	we := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	now := time.Date(2026, 12, 1, 11, 30, 0, 0, time.UTC)

	meter := &meteringv1alpha1.ResourceMeter{ObjectMeta: metav1.ObjectMeta{Name: auditGCMeter}}
	podKind := string(meteringv1alpha1.MeteredKindPod)
	staleOpen := &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			Name: "stale-open", Namespace: "t1", UID: "u-stale",
			Labels: map[string]string{
				meteringv1alpha1.LabelMeterName:    auditGCMeter,
				meteringv1alpha1.LabelWindowClosed: "false",
				meteringv1alpha1.LabelWindowEnd:    metering.WindowStamp(we),
			},
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef: auditGCMeter, WindowStart: metav1.NewTime(ws), WindowEnd: metav1.NewTime(we),
			ResourceRef: meteringv1alpha1.ObjectReference{Kind: podKind, Name: "p1", UID: "p1"},
			WorkloadRef: meteringv1alpha1.ObjectReference{Kind: podKind, Name: "p1", UID: "p1"},
		},
		Status: meteringv1alpha1.ResourceUsageStatus{
			ActiveRange: &meteringv1alpha1.ActiveTimeRange{
				StartTime: metav1.NewTime(ws), LastSampleTime: metav1.NewTime(ws.Add(30 * time.Minute)),
			},
			ActiveSeconds: 1800,
		},
	}
	tornClosed := staleOpen.DeepCopy()
	tornClosed.Name = "torn-closed"
	tornClosed.UID = "u-torn"
	tornClosed.Status.WindowClosed = true

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(meter, staleOpen, tornClosed).
		WithStatusSubresource(&meteringv1alpha1.ResourceUsage{}).Build()
	m := &Metering{
		opts:   Options{Workers: 1, ShardTotal: 1, Clock: func() time.Time { return now }},
		client: cl,
		reader: cl,
		meters: map[string]*meterState{
			auditGCMeter: {name: auditGCMeter, meter: meter, settled: we, engine: metering.NewEngine(time.Hour)},
		},
	}

	byName := map[string]*meteringv1alpha1.ResourceMeter{auditGCMeter: meter}
	byLabel := map[string]*meteringv1alpha1.ResourceMeter{auditGCMeter: meter}
	for _, u := range []*meteringv1alpha1.ResourceUsage{staleOpen, tornClosed} {
		meta := &metav1.PartialObjectMetadata{ObjectMeta: u.ObjectMeta}
		_ = m.gcUsageMeta(context.Background(), byName, byLabel, nil, meta, now)
	}

	var gotStale meteringv1alpha1.ResourceUsage
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "t1", Name: "stale-open"}, &gotStale); err != nil {
		t.Fatal(err)
	}
	if !gotStale.Status.WindowClosed || gotStale.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
		t.Fatalf("stale open checkpoint was not closed: status=%v label=%q",
			gotStale.Status.WindowClosed, gotStale.Labels[meteringv1alpha1.LabelWindowClosed])
	}

	var gotTorn meteringv1alpha1.ResourceUsage
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "t1", Name: "torn-closed"}, &gotTorn); err != nil {
		t.Fatal(err)
	}
	if gotTorn.Labels[meteringv1alpha1.LabelWindowClosed] != labelTrue {
		t.Fatalf("torn window-closed label was not repaired: label=%q", gotTorn.Labels[meteringv1alpha1.LabelWindowClosed])
	}
}

type stubSink struct {
	name string
	fn   func(context.Context, []exporter.ExportRecord) error
}

func (s *stubSink) Name() string { return s.name }
func (s *stubSink) Export(ctx context.Context, recs []exporter.ExportRecord) error {
	if s.fn != nil {
		return s.fn(ctx, recs)
	}
	return nil
}

type stubManifestSink struct {
	stubSink
	mfn func(context.Context, exporter.WindowManifest) error
}

func (s *stubManifestSink) ExportManifest(ctx context.Context, m exporter.WindowManifest) error {
	if s.mfn != nil {
		return s.mfn(ctx, m)
	}
	return nil
}
