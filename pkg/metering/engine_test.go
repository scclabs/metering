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
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const testBase = int64(1_767_225_600) // 2026-01-01T00:00:00Z

func cpuReq(milli int64) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: *resource.NewMilliQuantity(milli, resource.DecimalSI)}
}

func podObs(uid string, start int64, milli int64) *Observation {
	o := &Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1", Namespace: "ns", Name: uid, UID: uid},
		Start:  time.Unix(start, 0),
		Active: true,
	}
	o.SetRequests(cpuReq(milli))
	return o
}

func endAt(o *Observation, t int64) *Observation {
	c := *o
	e := time.Unix(t, 0)
	c.End = &e
	return &c
}

func TestEngineSealsAtBoundaryAndOnDelete(t *testing.T) {
	e := NewEngine(time.Minute)
	t0 := testBase + 30
	out := e.Observe(podObs("a", t0, 500), t0, nil)
	if len(out) != 0 {
		t.Fatalf("unexpected seals %v", out)
	}
	out = e.Advance(testBase+60, nil)
	if len(out) != 1 || out[0].Active != 30 || out[0].Usage.CPU != 15000 || out[0].Ended || !out[0].Final {
		t.Fatalf("boundary seal mismatch: %+v", out)
	}
	if out[0].First != t0 || out[0].Last != testBase+60 || out[0].WindowStart != testBase {
		t.Fatalf("active range mismatch: %+v", out[0])
	}
	out = e.Observe(endAt(podObs("a", t0, 500), testBase+90), testBase+91, nil)
	if len(out) != 1 || !out[0].Ended || out[0].Active != 30 || out[0].Last != testBase+90 {
		t.Fatalf("delete seal mismatch: %+v", out)
	}
	if e.Len() != 0 {
		t.Fatalf("slot not released")
	}
}

func TestEngineResizeIsMultiSegment(t *testing.T) {
	e := NewEngine(time.Minute)
	e.Observe(podObs("a", testBase, 1000), testBase, nil)
	e.Observe(podObs("a", testBase, 3000), testBase+20, nil)
	out := e.Advance(testBase+60, nil)
	if want := int64(20*1000 + 40*3000); out[0].Usage.CPU != want {
		t.Fatalf("got %d want %d", out[0].Usage.CPU, want)
	}
}

func TestEngineInactiveStopsAndResumesAtObservation(t *testing.T) {
	e := NewEngine(time.Minute)
	lb := &Observation{
		ID:     ResourceID{Kind: meteringv1alpha1.MeteredKindService, Namespace: "ns", Name: "lb", UID: "lb"},
		Start:  time.Unix(testBase, 0),
		Active: true,
	}
	lb.SetRequests(corev1.ResourceList{ResourceLoadBalancer: *resource.NewQuantity(1, resource.DecimalSI)})
	e.Observe(lb, testBase, nil)
	down := *lb
	down.Active = false
	e.Observe(&down, testBase+10, nil)
	e.Observe(lb, testBase+40, nil)
	out := e.Advance(testBase+60, nil)
	if len(out) != 1 || out[0].Active != 30 || out[0].Ext[0].Acc != 30 {
		t.Fatalf("downgrade/upgrade mismatch: %+v", out)
	}
}

func TestEngineNewMatchAfterSyncStartsNow(t *testing.T) {
	e := NewEngine(time.Minute)
	e.SetFloor(testBase)
	e.MarkSynced(testBase + 10)
	e.Observe(podObs("old", testBase, 1000), testBase+30, nil)
	out := e.Advance(testBase+60, nil)
	if out[0].Active != 30 {
		t.Fatalf("newly matched resource should start at observation, got %d", out[0].Active)
	}
}

func TestEngineFloorPreventsBackfill(t *testing.T) {
	e := NewEngine(time.Minute)
	e.SetFloor(testBase + 120)
	e.Observe(podObs("a", testBase, 1000), testBase+150, nil)
	out := e.Advance(testBase+180, nil)
	if len(out) != 1 || out[0].WindowStart != testBase+120 || out[0].Active != 60 {
		t.Fatalf("floor not honoured: %+v", out)
	}
}

func TestEngineTenantChangeReopens(t *testing.T) {
	e := NewEngine(time.Minute)
	o := podObs("n", testBase, 1000)
	o.ID.Kind = meteringv1alpha1.MeteredKindNode
	e.Observe(o, testBase, nil)
	moved := *o
	moved.ID.Namespace = "tenant-moved"
	out := e.Observe(&moved, testBase+20, nil)
	if len(out) != 1 || out[0].ID.Namespace != "ns" || out[0].Active != 20 || !out[0].Ended {
		t.Fatalf("old tenant not sealed: %+v", out)
	}
	out = e.Advance(testBase+60, nil)
	if len(out) != 1 || out[0].ID.Namespace != "tenant-moved" || out[0].Active != 40 {
		t.Fatalf("new tenant mismatch: %+v", out)
	}
}

func TestEnginePauseSealsAtBoundary(t *testing.T) {
	e := NewEngine(time.Minute)
	e.Observe(podObs("a", testBase, 1000), testBase, nil)
	if out := e.Pause(testBase+15, nil); len(out) != 0 {
		t.Fatalf("pause must not seal early: %+v", out)
	}
	out := e.Advance(testBase+60, nil)
	if len(out) != 1 || out[0].Active != 15 {
		t.Fatalf("paused window mismatch: %+v", out)
	}
	e.Resume()
	e.Observe(podObs("a", testBase, 1000), testBase+100, nil)
	out = e.Advance(testBase+120, nil)
	if len(out) != 1 || out[0].Active != 20 {
		t.Fatalf("resume mismatch: %+v", out)
	}
}

func TestEngineSealNamespace(t *testing.T) {
	e := NewEngine(time.Minute)
	e.Observe(podObs("a", testBase, 1000), testBase, nil)
	out := e.SealNamespace("ns", testBase+7, nil)
	if len(out) != 1 || out[0].Active != 7 || !out[0].Ended || e.Len() != 0 {
		t.Fatalf("namespace seal mismatch: %+v", out)
	}
}

func TestEngineCheckpointRestoreResumesLossless(t *testing.T) {
	e := NewEngine(time.Minute)
	e.Observe(podObs("a", testBase+5, 1000), testBase+5, nil)
	_, cps := e.Checkpoint(testBase+20, nil, nil)
	if len(cps) != 1 || cps[0].Final || cps[0].Active != 15 {
		t.Fatalf("checkpoint mismatch: %+v", cps)
	}
	r := NewEngine(time.Minute)
	r.SetFloor(testBase)
	r.Restore(&cps[0])
	r.Observe(podObs("a", testBase+5, 1000), testBase+40, nil)
	r.MarkSynced(testBase + 40)
	if out := r.ReapUnseen(nil); len(out) != 0 {
		t.Fatalf("live slot reaped: %+v", out)
	}
	out := r.Advance(testBase+60, nil)
	if len(out) != 1 || out[0].Active != 55 || out[0].First != testBase+5 {
		t.Fatalf("restore mismatch: %+v", out)
	}
}

func TestEngineReapUnseenClosesAtWatermark(t *testing.T) {
	e := NewEngine(time.Minute)
	e.Observe(podObs("a", testBase, 1000), testBase, nil)
	_, cps := e.Checkpoint(testBase+20, nil, nil)
	r := NewEngine(time.Minute)
	r.Restore(&cps[0])
	r.MarkSynced(testBase + 30)
	out := r.ReapUnseen(nil)
	if len(out) != 1 || !out[0].Ended || out[0].Last != testBase+20 || out[0].Active != 20 {
		t.Fatalf("reap mismatch: %+v", out)
	}
}

func TestEngineSaturates(t *testing.T) {
	e := NewEngine(24 * time.Hour)
	o := podObs("a", testBase, 1)
	o.SetRequests(corev1.ResourceList{corev1.ResourceMemory: *resource.NewQuantity(math.MaxInt64/2, resource.BinarySI)})
	e.Observe(o, testBase, nil)
	before := SaturatedEvents()
	out := e.Advance(testBase+86400, nil)
	if out[0].Usage.Mem != math.MaxInt64 || SaturatedEvents() == before {
		t.Fatalf("expected saturation, got %d", out[0].Usage.Mem)
	}
}

func TestEngineExtendedResourcesSurviveRemoval(t *testing.T) {
	e := NewEngine(time.Minute)
	o := podObs("a", testBase, 1000)
	o.SetRequests(corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(2, resource.DecimalSI)})
	e.Observe(o, testBase, nil)
	e.Observe(podObs("a", testBase, 1000), testBase+10, nil)
	out := e.Advance(testBase+60, nil)
	u := out[0].UsageQuantities()
	if u.ExtendedSeconds["nvidia.com/gpu"] != 20 || u.CPUMilliCoreSeconds != 50000 {
		t.Fatalf("ext mismatch: %+v", u)
	}
}

// ---- property-based conservation test against a per-second oracle ----

type simRes struct {
	uid     string
	start   int64
	rate    int64
	active  bool
	deleted bool
}

type simKey struct {
	uid string
	win int64
}

type sim struct {
	t      *testing.T
	rng    *rand.Rand
	step   int64
	eng    *Engine
	res    []*simRes
	paused bool
	seed   uint64
	store  map[string]Sealed // persisted open checkpoints (API state)
	log    string
	got    map[simKey][2]int64
	want   map[simKey][2]int64
}

func (s *sim) obs(r *simRes) *Observation {
	o := podObs(r.uid, r.start, r.rate)
	o.Active = r.active
	return o
}

func (s *sim) collect(out []Sealed) {
	for _, x := range out {
		if !x.Final {
			continue
		}
		if cp, ok := s.store[x.ID.UID]; ok && cp.WindowStart == x.WindowStart {
			delete(s.store, x.ID.UID)
		}
		k := simKey{x.ID.UID, x.WindowStart}
		v := s.got[k]
		s.got[k] = [2]int64{v[0] + x.Active, v[1] + x.Usage.CPU}
	}
}

func (s *sim) run(steps int) {
	now := testBase
	for range steps {
		// oracle: accrue the second [now, now+1)
		op := s.rng.IntN(20)
		if testing.Verbose() {
			s.log += fmt.Sprintf("t=%d op=%d n=%d\n", now-testBase, op, len(s.res))
		}
		switch {
		case op < 3:
			r := &simRes{uid: fmt.Sprintf("r%d", len(s.res)), start: now, rate: int64(1 + s.rng.IntN(4000)), active: true}
			s.res = append(s.res, r)
			s.collect(s.eng.Observe(s.obs(r), now, nil))
		case op < 6 && len(s.res) > 0:
			r := s.res[s.rng.IntN(len(s.res))]
			if !r.deleted {
				r.rate = int64(1 + s.rng.IntN(4000))
				s.collect(s.eng.Observe(s.obs(r), now, nil))
			}
		case op < 8 && len(s.res) > 0:
			r := s.res[s.rng.IntN(len(s.res))]
			if !r.deleted {
				r.active = !r.active
				s.collect(s.eng.Observe(s.obs(r), now, nil))
			}
		case op < 10 && len(s.res) > 0:
			r := s.res[s.rng.IntN(len(s.res))]
			if !r.deleted {
				r.deleted = true
				s.collect(s.eng.Observe(endAt(s.obs(r), now), now, nil))
			}
		case op == 10:
			s.collect(s.eng.Advance(now, nil))
		case op == 11:
			if s.paused {
				s.paused = false
				s.eng.Resume()
				s.resync(now)
			} else {
				s.paused = true
				s.collect(s.eng.Pause(now, nil))
			}
		case op == 12:
			s.crash(now)
		}
		for _, r := range s.res {
			if r.deleted || !r.active || s.paused || r.start > now {
				continue
			}
			k := simKey{r.uid, now - now%s.step}
			v := s.want[k]
			s.want[k] = [2]int64{v[0] + 1, v[1] + r.rate}
		}
		now++
	}
	s.collect(s.eng.SealAll(now, nil))
}

func (s *sim) resync(now int64) {
	for _, r := range s.res {
		if !r.deleted {
			s.collect(s.eng.Observe(s.obs(r), now, nil))
		}
	}
}

// crash flushes dirty checkpoints, discards the engine and restarts from settled + checkpoints.
func (s *sim) crash(now int64) {
	seals, cps := s.eng.Checkpoint(now, nil, nil)
	s.collect(seals)
	for _, cp := range cps {
		s.store[cp.ID.UID] = cp
	}
	n := NewEngine(time.Duration(s.step) * time.Second)
	n.SetFloor(n.Align(now))
	for _, cp := range s.store {
		n.Restore(&cp)
	}
	if s.paused {
		s.collect(n.Pause(now, nil))
	}
	s.eng = n
	s.resync(now)
	n.MarkSynced(now)
	s.collect(n.ReapUnseen(nil))
}

func (s *sim) verify() {
	for k, w := range s.want {
		if g := s.got[k]; g != w {
			s.t.Fatalf("seed %d: conservation broken for %v: got %v want %v\n%s", s.seed, k, g, w, s.log)
		}
	}
	for k, g := range s.got {
		if _, ok := s.want[k]; !ok && (g[0] != 0 || g[1] != 0) {
			s.t.Fatalf("phantom usage for %v: %v", k, g)
		}
	}
}

func runSim(t *testing.T, seed uint64, steps int, step int64) {
	s := &sim{
		t: t, seed: seed, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), step: step,
		eng: NewEngine(time.Duration(step) * time.Second),
		got: map[simKey][2]int64{}, store: map[string]Sealed{}, want: map[simKey][2]int64{},
	}
	s.run(steps)
	s.verify()
}

func TestEngineConservationProperty(t *testing.T) {
	for seed := uint64(1); seed <= 200; seed++ {
		runSim(t, seed, 400, []int64{10, 30, 60}[seed%3])
	}
}

func FuzzSliceAndIntegrate(f *testing.F) {
	f.Add(uint64(1), uint16(300), uint8(0))
	f.Add(uint64(42), uint16(1000), uint8(1))
	f.Fuzz(func(t *testing.T, seed uint64, steps uint16, stepSel uint8) {
		runSim(t, seed, int(steps%2000), []int64{5, 10, 60, 120}[stepSel%4])
	})
}

func TestEngineConcurrentRace(t *testing.T) {
	e := NewEngine(time.Minute)
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[string]int64{}
	sink := func(out []Sealed) {
		mu.Lock()
		for _, x := range out {
			if x.Final {
				got[x.ID.UID] += x.Usage.CPU
			}
		}
		mu.Unlock()
	}
	for g := range 50 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for k := range 20 {
				uid := fmt.Sprintf("g%d-%d", g, k)
				o := podObs(uid, testBase+int64(k), 1000)
				sink(e.Observe(o, testBase+int64(k), nil))
				sink(e.Advance(testBase+int64(k*7), nil))
				seals, _ := e.Checkpoint(testBase+int64(k*7), nil, nil)
				sink(seals)
				sink(e.Observe(endAt(o, testBase+int64(k)+200), testBase+int64(k)+200, nil))
			}
		}(g)
	}
	wg.Wait()
	sink(e.SealAll(testBase+1000, nil))
	for uid, v := range got {
		if v != 200*1000 {
			t.Fatalf("%s: got %d want %d", uid, v, 200*1000)
		}
	}
	if len(got) != 1000 {
		t.Fatalf("missing resources: %d", len(got))
	}
}

// ---- benchmarks ----

func fillEngine(n int) *Engine {
	e := NewEngine(24 * time.Hour)
	req := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(250, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(256<<20, resource.BinarySI),
	}
	attrs := make([]*Attribution, 0, n/10+1)
	for i := range n {
		if i%10 == 0 {
			wl := meteringv1alpha1.ObjectReference{Kind: "Deployment", Name: fmt.Sprintf("d%d", i)}
			attrs = append(attrs, NewAttribution(wl, nil, nil))
		}
		uid := fmt.Sprintf("%08x-0000-4000-8000-%012x", i, i)
		o := &Observation{
			ID: ResourceID{Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1", Namespace: fmt.Sprintf("tenant-%d", i%50),
				Name: fmt.Sprintf("pod-%d", i), UID: uid},
			Start: time.Unix(testBase, 0), Active: true, Attr: attrs[len(attrs)-1],
		}
		o.SetRequests(req)
		e.Observe(o, testBase, nil)
	}
	return e
}

func BenchmarkSlotEngineIntegrate10000(b *testing.B) {
	e := fillEngine(10000)
	dst := make([]Sealed, 0, 16)
	now := testBase
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		now++
		if now >= testBase+86399 {
			now = testBase + 1
		}
		dst = e.Advance(now, dst[:0])
	}
}

func BenchmarkSlotEngineSingleEvent(b *testing.B) {
	e := fillEngine(10000)
	o := &Observation{
		ID: ResourceID{Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1", Namespace: "tenant-0", Name: "pod-0",
			UID: "00000000-0000-4000-8000-000000000000"},
		Start: time.Unix(testBase, 0), Active: true,
	}
	o.SetRequests(corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(250, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(256<<20, resource.BinarySI),
	})
	e.Observe(o, testBase, nil)
	dst := make([]Sealed, 0, 4)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst = e.Observe(o, testBase+10, dst[:0])
	}
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

func BenchmarkSlotEngineMemory100kPods(b *testing.B) {
	for b.Loop() {
		before := heapInUse()
		e := fillEngine(100000)
		after := heapInUse()
		b.ReportMetric(float64(after-before)/(1<<20), "MiB")
		runtime.KeepAlive(e)
	}
}

func TestSlotEngineMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("memory budget measurement")
	}
	before := heapInUse()
	e := fillEngine(100000)
	after := heapInUse()
	runtime.KeepAlive(e)
	if mib := float64(after-before) / (1 << 20); mib > 32 {
		t.Fatalf("engine uses %.1f MiB for 100k pods, budget 32 MiB", mib)
	}
}

func BenchmarkSlotEngineConcurrentObserve(b *testing.B) {
	e := fillEngine(10000)
	const workers = 64
	obs := make([]*Observation, workers)
	for i := range workers {
		o := &Observation{
			ID: ResourceID{
				Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
				Namespace: fmt.Sprintf("tenant-%d", i%16), Name: fmt.Sprintf("pod-%d", i),
				UID: fmt.Sprintf("00000000-0000-4000-8000-%012x", i),
			},
			Start: time.Unix(testBase, 0), Active: true,
		}
		o.SetRequests(corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewMilliQuantity(250, resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity(256<<20, resource.BinarySI),
		})
		e.Observe(o, testBase, nil)
		obs[i] = o
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var dst []Sealed
		idx := 0
		for pb.Next() {
			o := obs[idx%workers]
			idx++
			dst = e.Observe(o, testBase+10, dst[:0])
		}
	})
}

func TestSlotEngineFinishedDedupAndRestoredRateChange(t *testing.T) {
	const testNS = "ns1"
	// ROB-02: Late Update/Delete for an already-finished UID must not double-seal.
	e := NewEngine(time.Hour)
	end := time.Unix(testBase+120, 0)
	o := &Observation{
		ID: ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: testNS, Name: "p1", UID: "11111111-1111-4111-8111-111111111111",
		},
		Start: time.Unix(testBase, 0), End: &end, Active: true,
		Rate: Vec{CPU: 1000},
	}
	seals1 := e.Observe(o, testBase+120, nil)
	if len(seals1) != 1 || seals1[0].Usage.CPU != 120000 {
		t.Fatalf("first finish = %+v, want 1 seal with 120000", seals1)
	}
	seals2 := e.Observe(o, testBase+125, nil)
	if len(seals2) != 0 {
		t.Fatalf("duplicate stale event produced %d seals, want 0 (ROB-02)", len(seals2))
	}

	// ROB-04: Restored checkpoint with a rate change on restart must integrate downtime at old rate first.
	e2 := NewEngine(time.Hour)
	p2ID := ResourceID{
		Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
		Namespace: testNS, Name: "p2", UID: "22222222-2222-4222-8222-222222222222",
	}
	e2.Restore(&Sealed{
		ID:          p2ID,
		WindowStart: testBase, WindowEnd: testBase + 3600,
		First: testBase, Last: testBase + 60, Active: 60,
		Usage: Vec{CPU: 60000}, Rate: Vec{CPU: 1000},
	})
	// Restarted at testBase+160 with a resized pod (CPU=2000).
	seals := e2.Observe(&Observation{
		ID:    p2ID,
		Start: time.Unix(testBase, 0), Active: true, Rate: Vec{CPU: 2000},
	}, testBase+160, nil)
	if len(seals) != 0 {
		t.Fatalf("unexpected early seal: %+v", seals)
	}
	final := e2.Advance(testBase+3600, nil)
	// 60s*1000 (restored) + 100s*1000 (downtime gap [60,160)) + 3440s*2000 (resized [160,3600)) = 7,040,000
	wantCPU := int64(60*1000 + 100*1000 + 3440*2000)
	if len(final) != 1 || final[0].Usage.CPU != wantCPU {
		t.Fatalf("restored rate-change seal CPU = %d, want %d (ROB-04)", final[0].Usage.CPU, wantCPU)
	}

	// RACE-04: Deleting old pod with same ns/name must not clobber new pod's peak lookup index.
	e3 := NewEngine(time.Hour)
	uidOld := "33333333-3333-4333-8333-333333333333"
	uidNew := "44444444-4444-4444-8444-444444444444"
	e3.Observe(&Observation{
		ID: ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: testNS, Name: "web-0", UID: uidOld,
		},
		Start: time.Unix(testBase, 0), Active: true, Rate: Vec{CPU: 500},
	}, testBase, nil)
	// Trigger lazy initialization of podNameIdx.
	e3.RecordPeakByName(testNS, "web-0", 100, 128)
	e3.Observe(&Observation{
		ID: ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: testNS, Name: "web-0", UID: uidNew,
		},
		Start: time.Unix(testBase+10, 0), Active: true, Rate: Vec{CPU: 500},
	}, testBase+10, nil)
	e3.Forget(uidOld, testBase+15, nil)
	e3.RecordPeakByName(testNS, "web-0", 900, 1024)
	closed := e3.Advance(testBase+3600, nil)
	if len(closed) != 1 || closed[0].ID.UID != uidNew || closed[0].PeakCPU != 900 || closed[0].PeakMem != 1024 {
		t.Fatalf("expected new pod web-0 peak=(900,1024) intact after old pod Forget (RACE-04), got %+v", closed)
	}
}
