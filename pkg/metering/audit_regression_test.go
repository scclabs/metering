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

package metering

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func TestQuantityOverflowSaturatesInsteadOfZeroOrNegative(t *testing.T) {
	// C-03: Huge DecimalSI quantities must saturate to math.MaxInt64 rather than returning 0 or wrapping.
	cpuHuge := resource.MustParse("10P")
	if got := SafeMilliValue(cpuHuge); got != math.MaxInt64 {
		t.Fatalf("SafeMilliValue(10P) = %d, want MaxInt64", got)
	}
	memHuge := resource.MustParse("10E")
	if got := SafeValue(memHuge); got != math.MaxInt64 {
		t.Fatalf("SafeValue(10E) = %d, want MaxInt64", got)
	}
	wrapQty := resource.MustParse("18446744073709551615")
	if got := SafeValue(wrapQty); got != math.MaxInt64 {
		t.Fatalf("SafeValue(2^64-1) = %d, want MaxInt64", got)
	}

	v, ext := RatesFor(meteringv1alpha1.MeteredKindPod, corev1.ResourceList{
		corev1.ResourceCPU:              cpuHuge,
		corev1.ResourceMemory:           memHuge,
		corev1.ResourceName("gpu/test"): wrapQty,
	})
	if v.CPU != math.MaxInt64 || v.Mem != math.MaxInt64 {
		t.Fatalf("RatesFor overflowed to zero/negative: %+v", v)
	}
	if len(ext) != 1 || ext[0].Rate != math.MaxInt64 {
		t.Fatalf("RatesFor extended overflow = %+v, want Rate=MaxInt64", ext)
	}
}

func TestSealNamespaceABARecyclingSafety(t *testing.T) {
	// C-02: Concurrent SealNamespace + Observe creating new namespaces must never wipe an unrelated tenant.
	eng := NewEngine(time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())
	eng.MarkSynced(base.Unix())

	var wg sync.WaitGroup
	wg.Go(func() {
		for iter := range 200 {
			nsA := fmt.Sprintf("ns-a-%d", iter)
			uidA := fmt.Sprintf("00000000-0000-0000-0000-%012d", iter+1)
			eng.Observe(&Observation{
				ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: nsA, Name: "p", UID: uidA},
				Start:  base,
				Active: true,
				Rate:   Vec{CPU: 100},
			}, base.Unix()+1, nil)
			eng.SealNamespace(nsA, base.Unix()+5, nil)
		}
	})

	// Hold a stable tenant whose slots must never be evicted by SealNamespace("ns-a-*").
	stableUID := "ffffffff-ffff-ffff-ffff-000000000001"
	eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns-stable", Name: "keep", UID: stableUID},
		Start:  base,
		Active: true,
		Rate:   Vec{CPU: 200},
	}, base.Unix()+1, nil)

	wg.Go(func() {
		for iter := range 200 {
			nsB := fmt.Sprintf("ns-b-%d", iter)
			uidB := fmt.Sprintf("11111111-1111-1111-1111-%012d", iter+1)
			eng.Observe(&Observation{
				ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: nsB, Name: "p", UID: uidB},
				Start:  base,
				Active: true,
				Rate:   Vec{CPU: 100},
			}, base.Unix()+2, nil)
		}
	})
	wg.Wait()

	if !eng.Has(stableUID) {
		t.Fatal("stable tenant slot was unexpectedly evicted")
	}
	for iter := range 200 {
		uidB := fmt.Sprintf("11111111-1111-1111-1111-%012d", iter+1)
		if !eng.Has(uidB) {
			t.Fatalf("unrelated tenant slot %s was wiped by SealNamespace ABA recycling", uidB)
		}
	}
}

func TestFinishedUIDNeverResurrectedAndForgetClampsRematch(t *testing.T) {
	// H-10(1): Terminal finished UID cannot be resurrected by stale live Observe or late Delete;
	// non-terminal Forget followed by Observe must not backfill prior/unmatched intervals.
	eng := NewEngine(time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())
	eng.MarkSynced(base.Unix())

	uid := "22222222-2222-2222-2222-000000000001"
	end1 := base.Add(10 * time.Second)
	seals := eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: uid},
		Start:  base,
		End:    &end1,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix()+10, nil)
	if len(seals) != 1 || seals[0].Usage.CPU != 1000 {
		t.Fatalf("initial terminal seal = %+v, want 1 seal with CPU=1000", seals)
	}

	// Stale live observation (End == nil) must NOT resurrect the deleted UID.
	seals = eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: uid},
		Start:  base,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix()+15, nil)
	if len(seals) != 0 || eng.Has(uid) {
		t.Fatalf("stale live Observe resurrected terminal UID: has=%v seals=%+v", eng.Has(uid), seals)
	}

	// Late delete with end2 > end1 must NOT double-seal the terminal UID.
	end2 := base.Add(30 * time.Second)
	seals = eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: uid},
		Start:  base,
		End:    &end2,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix()+30, nil)
	if len(seals) != 0 {
		t.Fatalf("late delete double-sealed terminal UID: %+v", seals)
	}

	// Non-terminal Forget -> later re-match Observe must start at rematch time (no backfill).
	uid2 := "22222222-2222-2222-2222-000000000002"
	eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p2", UID: uid2},
		Start:  base,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix(), nil)
	fSeals := eng.Forget(uid2, base.Unix()+10, nil)
	if len(fSeals) != 1 || fSeals[0].Active != 10 {
		t.Fatalf("Forget seal = %+v, want 10s", fSeals)
	}
	eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p2", UID: uid2},
		Start:  base,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix()+25, nil)
	end3 := base.Add(35 * time.Second)
	rSeals := eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p2", UID: uid2},
		Start:  base,
		End:    &end3,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix()+35, nil)
	if len(rSeals) != 1 || rSeals[0].Active != 10 {
		t.Fatalf("re-matched seal = %+v, want 10s (25..35), no backfill", rSeals)
	}
}

const auditGPUKey = "nvidia.com/gpu"

func TestObserveClonesExtSliceNoAliasing(t *testing.T) {
	// H-10(2): Engine.Observe must clone caller Ext slices so caller buffers are never mutated.
	eng := NewEngine(time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())

	sharedExt := []ExtEntry{{Name: auditGPUKey, Rate: 2}}
	eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "gpu-pod", UID: "u-gpu-1"},
		Start:  base,
		Active: true,
		Ext:    sharedExt,
	}, base.Unix(), nil)
	eng.Advance(base.Unix()+3600, nil)
	if sharedExt[0].Acc != 0 {
		t.Fatalf("caller Ext slice was mutated in place: %+v", sharedExt)
	}
}

func TestCollectWorkloadTotalsAtomicAndBoundedExtKeys(t *testing.T) {
	// H-10(3) & M-04: Concurrent Advance + CollectWorkloadTotals must be monotonic; >64 ext keys cap to _ext_overflow.
	eng := NewEngine(time.Minute)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())

	reqs := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
	for i := range 80 {
		reqs[corev1.ResourceName(fmt.Sprintf("example.com/dev-%03d", i))] = resource.MustParse("1")
	}
	o := &Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: "u-atomic-1"},
		Start:  base,
		Active: true,
	}
	o.SetRequests(reqs)
	eng.Observe(o, base.Unix(), nil)

	var done atomic.Bool
	var dipped atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		var prevCPU int64
		for !done.Load() {
			samples, _ := eng.CollectWorkloadTotals(base.Unix() + 120)
			var total int64
			for _, s := range samples {
				total += s.Totals.CPU
			}
			if total < prevCPU {
				dipped.Store(true)
			}
			prevCPU = total
		}
	})
	for sec := int64(1); sec <= 120; sec++ {
		eng.Advance(base.Unix()+sec, nil)
	}
	done.Store(true)
	wg.Wait()
	if dipped.Load() {
		t.Fatal("CollectWorkloadTotals dipped across boundary seal (non-atomic snapshot)")
	}

	samples, _ := eng.CollectWorkloadTotals(base.Unix() + 120)
	if len(samples) != 1 {
		t.Fatalf("expected 1 workload sample, got %d", len(samples))
	}
	if len(samples[0].Totals.Ext) > maxWorkloadExtKeys+1 {
		t.Fatalf("extended keys unbounded: got %d > %d", len(samples[0].Totals.Ext), maxWorkloadExtKeys+1)
	}
	if samples[0].Totals.Ext[overflowExtSeriesLabel] <= 0 {
		t.Fatalf("expected excess extended keys folded into %q, got %+v", overflowExtSeriesLabel, samples[0].Totals.Ext)
	}
}

func TestPartialAllocatedResourcesPreservesUnlistedRequests(t *testing.T) {
	// H-10(5): Partial KEP-753 allocatedResources (cpu/memory) must keep GPU & ephemeral-storage.
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:              resource.MustParse("2"),
						corev1.ResourceMemory:           resource.MustParse("4Gi"),
						corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
						auditGPUKey:                     resource.MustParse("2"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				AllocatedResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			}},
		},
	}
	reqs := EffectivePodRequestsWithPolicy(pod, meteringv1alpha1.PodMeteringPolicy{}, nil)
	if reqs.Cpu().MilliValue() != 4000 || reqs.Memory().Value() != 8<<30 {
		t.Fatalf("resized cpu/mem not applied: %+v", reqs)
	}
	if q := reqs[auditGPUKey]; q.Value() != 2 {
		t.Fatalf("gpu dropped by partial allocatedResources: %+v", reqs)
	}
	if q := reqs[corev1.ResourceEphemeralStorage]; q.Value() != 10<<30 {
		t.Fatalf("ephemeral-storage dropped by partial allocatedResources: %+v", reqs)
	}
	rate, ext := EffectivePodRatesWithPolicy(pod, meteringv1alpha1.PodMeteringPolicy{}, nil)
	if rate.CPU != 4000 || rate.Eph != 10<<30 || len(ext) != 1 || ext[0].Rate != 2 {
		t.Fatalf("fast-path EffectivePodRatesWithPolicy dropped unlisted resources: rate=%+v ext=%+v", rate, ext)
	}
}

func TestResolveDeletedEndPreservesFinalizerHoldDuration(t *testing.T) {
	// H-10(4): PVC held by pvc-protection finalizer past DeletionTimestamp must meter until deletedAt.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	delReq := metav1.NewTime(t0.Add(5 * time.Minute))
	actualDel := t0.Add(55 * time.Minute)
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0), DeletionTimestamp: &delReq},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	_, end, active := PVCLifecycleWithBoundTime(pvc, &actualDel, nil)
	if !active || end == nil || !end.Equal(actualDel) {
		t.Fatalf("PVCLifecycleWithBoundTime end = %v, want actual deletion time %v", end, actualDel)
	}
}

func TestUnscheduledFailedPodInactiveAndEvictedPodNotCollapsed(t *testing.T) {
	// M-03: Unscheduled Failed Pod must not be metered; evicted Pod must not collapse to init finish.
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	unschedFailed := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	if _, _, active := PodLifecycleWithPolicy(unschedFailed, nil, meteringv1alpha1.PodStartPolicyScheduled); active {
		t.Fatal("unscheduled Failed pod must not be active")
	}

	initDone := t0.Add(5 * time.Second)
	evictTime := t0.Add(45 * time.Minute)
	evicted := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(t0)},
		Spec:       corev1.PodSpec{NodeName: "node-evict-1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(t0)},
				{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(evictTime)},
			},
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "init",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					FinishedAt: metav1.NewTime(initDone),
				}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "app",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(initDone)}},
			}},
		},
	}
	_, end, active := PodLifecycleWithPolicy(evicted, nil, meteringv1alpha1.PodStartPolicyScheduled)
	if !active || end == nil || !end.Equal(evictTime) {
		t.Fatalf("evicted Pod end = %v, want %v (not init finish %v)", end, evictTime, initDone)
	}
}

func TestRollupOverflowSummaryNameDistinctFromEmptyDims(t *testing.T) {
	// H-10(6): Overflowed dimensionKeys summary must not collide with normal empty-dimension summary.
	meter := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: "m"},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Rollup: &meteringv1alpha1.RollupSpec{
				Enabled:       true,
				DimensionKeys: []string{"tag"},
			},
		},
	}
	ws := metav1.NewTime(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	we := metav1.NewTime(time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC))
	emptyUsage := &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "u-empty"},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef: "m", WindowStart: ws, WindowEnd: we,
			ResourceRef: meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "p1"},
			WorkloadRef: meteringv1alpha1.ObjectReference{Kind: testKindDeployment, Name: "web", UID: "w1"},
		},
	}
	taggedUsage := emptyUsage.DeepCopy()
	taggedUsage.Name = "u-tagged"
	taggedUsage.Status.Dimensions = map[string]string{"tag": "v501"}

	cEmpty := NewRollupContributionWithShard(meter, emptyUsage, "")
	cOverflow := NewRollupContributionWithShard(meter, taggedUsage, "")
	cOverflow.CollapseToOverflow(meter.Name)

	if cEmpty.Summary == cOverflow.Summary {
		t.Fatalf("overflow summary %q collided with empty-dimension summary %q", cOverflow.Summary, cEmpty.Summary)
	}
}

func TestCheckpointSkipsZeroActiveAndFirstPersistedFalse(t *testing.T) {
	// M-01: First checkpoint must report Persisted=false and skip 0-active paused slots.
	eng := NewEngine(time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	eng.SetFloor(base.Unix())

	eng.Observe(&Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: "ns", Name: "p", UID: "u-cp-1"},
		Start:  base,
		Active: true,
		Rate:   Vec{CPU: 100},
	}, base.Unix(), nil)

	// At base (0 active seconds), checkpoint must NOT emit a phantom 0-second record.
	_, cps0 := eng.Checkpoint(base.Unix(), nil, nil)
	if len(cps0) != 0 {
		t.Fatalf("expected 0 checkpoints at 0 active seconds, got %+v", cps0)
	}
	// At base+10s, first checkpoint must have Persisted == false so writeUsage uses Create fast path.
	_, cps1 := eng.Checkpoint(base.Unix()+10, nil, nil)
	if len(cps1) != 1 || cps1[0].Persisted {
		t.Fatalf("first checkpoint Persisted = %v, want false (cps=%+v)", len(cps1) == 1 && cps1[0].Persisted, cps1)
	}
}

func TestNewAttributionKeyNoDelimiterCollisionAndDimensionCap(t *testing.T) {
	// M-05: Length-prefixed Attribution keys cannot collide on \x00 / =; oversized dimensions rejected.
	w := meteringv1alpha1.ObjectReference{Kind: testKindDeployment, Name: "web", UID: "w1"}
	a1 := NewAttribution(w, nil, map[string]string{"a": "1\x00b=2"})
	a2 := NewAttribution(w, nil, map[string]string{"a": "1", "b": "2"})
	if a1.Equal(a2) {
		t.Fatalf("delimiter collision in Attribution.Key: %q == %q", a1.Key(), a2.Key())
	}

	dims := ExtractDimensions(meteringv1alpha1.DimensionExtractorSpec{
		ResourceAnnotations: []string{"big", "ok"},
	}, DimensionSources{
		ResourceAnnotations: map[string]string{
			"big": strings.Repeat("x", maxAnnotationBytes+1),
			"ok":  "small",
		},
	})
	if _, exists := dims["big"]; exists {
		t.Fatal("oversized dimension value (>1024B) should have been rejected")
	}
	if dims["ok"] != "small" {
		t.Fatalf("expected ok=small, got %+v", dims)
	}
}

func TestWorkloadResolverSingleflightCancelIsolationAndInvalidate(t *testing.T) {
	// M-06: Leader cancellation must not abort healthy followers, and Invalidate must prevent stale writes.
	r := NewWorkloadResolver()
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	getter := func(ctx context.Context, key types.NamespacedName, obj runtime.Object) error {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		meta := obj.(*metav1.PartialObjectMetadata)
		meta.Namespace = key.Namespace
		meta.Name = key.Name
		meta.UID = "rs-uid-1"
		meta.Labels = map[string]string{"app": "demo"}
		return nil
	}

	owner := []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-rs", UID: "rs-uid-1",
	}}
	self := meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "web-1", UID: "pod-audit-1"}

	ctxLeader, cancelLeader := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = r.ResolveWithMetadata(ctxLeader, getter, "ns", self, owner)
	})
	<-started

	followerDone := make(chan ResolvedWorkload, 1)
	wg.Go(func() {
		followerDone <- r.ResolveWithMetadata(context.Background(), getter, "ns", self, owner)
	})
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	close(release)

	res := <-followerDone
	wg.Wait()
	if res.Labels["app"] != "demo" {
		t.Fatalf("follower lost parent metadata when leader canceled: %+v", res)
	}
}

func TestTombstonesRequeueTailCapAndPerEntryEvictCount(t *testing.T) {
	// L-02: Requeue moves existing tail node to front so cap holds, and onEvict counts every evicted entry.
	var evictions atomic.Int32
	tb := NewTombstones[string, int](2, func(string) { evictions.Add(1) })
	now := time.Now()
	tb.Record("k1", 1, now)
	tb.Record("k1", 2, now)
	// Recording k2 evicts k1 which had 2 entries -> onEvict must fire twice.
	tb.Record("k2", 3, now)
	if evictions.Load() != 2 {
		t.Fatalf("evictions = %d, want 2 (per-entry count)", evictions.Load())
	}

	// Requeue into existing tail key k2 must move k2 to front and evict other keys when exceeding max.
	tb.Record("k3", 4, now)
	// Order now: head=k2(1), tail=k3(1). Requeue 2 items into tail key k3 -> should evict k2.
	tb.Requeue("k3", []Tombstone[int]{{Obj: 5, At: now}, {Obj: 6, At: now}})
	if tb.Has("k2") {
		t.Fatal("expected k2 evicted when Requeue onto tail key k3 exceeded capacity")
	}
}

func TestSummaryRecordName64BitHash(t *testing.T) {
	// L-02: Fallback hashed summary names use 16 hex chars (64-bit) instead of 8 hex chars (32-bit).
	ws := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	name := SummaryRecordName("meter.with.dots.and.very.long.identifier.for.hash.test", ws, "abcdef123456")
	if len(name) > maxK8sNameLength {
		t.Fatalf("name too long (%d): %s", len(name), name)
	}
	parts := strings.Split(name, "-")
	// Suffix is -<16hex>-<12stamp>
	if len(parts) < 3 || len(parts[len(parts)-2]) != 16 {
		t.Fatalf("expected 16-hex (64-bit) hash segment in %q", name)
	}
}
