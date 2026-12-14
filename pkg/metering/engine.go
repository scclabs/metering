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
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// noEnd marks a resource that has not ended yet.
const (
	noEnd                   = math.MaxInt64
	standaloneWorkloadName  = "_standalone"
	overflowSeriesLabel     = "_overflow"
	maxEngineWorkloadSeries = 10000
)

// Vec holds the well-known per-second rates or accumulated resource-seconds of a slot.
type Vec struct {
	CPU     int64 // millicores
	Mem     int64 // bytes
	Eph     int64 // bytes
	Storage int64 // bytes (snapshot storage for VolumeSnapshot slots)
}

func (v *Vec) addScaled(r Vec, dt int64) {
	v.CPU = satAdd(v.CPU, satMul(r.CPU, dt))
	v.Mem = satAdd(v.Mem, satMul(r.Mem, dt))
	v.Eph = satAdd(v.Eph, satMul(r.Eph, dt))
	v.Storage = satAdd(v.Storage, satMul(r.Storage, dt))
}

// IsZero reports whether every component is zero.
func (v Vec) IsZero() bool { return v == Vec{} }

// ExtEntry tracks one extended resource (GPU, RDMA, LoadBalancer, Gateway, DRA device class, ...).
type ExtEntry struct {
	Name string
	Rate int64
	Acc  int64
}

// ResourceID identifies a metered object.
type ResourceID struct {
	Kind       meteringv1alpha1.MeteredResourceKind
	APIVersion string
	Namespace  string
	Name       string
	UID        string
}

// Ref returns the API ObjectReference of the resource.
func (id ResourceID) Ref() meteringv1alpha1.ObjectReference {
	return meteringv1alpha1.ObjectReference{
		APIVersion: id.APIVersion, Kind: string(id.Kind), Name: id.Name, UID: id.UID,
	}
}

// Attribution carries the immutable workload attribution and dimensions shared by many slots.
type Attribution struct {
	Workload   meteringv1alpha1.ObjectReference
	OwnerChain []meteringv1alpha1.ObjectReference
	Dims       map[string]string
	key        string
}

// NewAttribution builds an Attribution with a precomputed equality key.
func NewAttribution(
	workload meteringv1alpha1.ObjectReference,
	chain []meteringv1alpha1.ObjectReference,
	dims map[string]string,
) *Attribution {
	var b strings.Builder
	writeRef := func(r meteringv1alpha1.ObjectReference) {
		b.WriteString(r.APIVersion)
		b.WriteByte('|')
		b.WriteString(r.Kind)
		b.WriteByte('|')
		b.WriteString(r.Name)
		b.WriteByte('|')
		b.WriteString(r.UID)
		b.WriteByte(';')
	}
	writeRef(workload)
	for _, r := range chain {
		writeRef(r)
	}
	if len(dims) > 0 {
		keys := make([]string, 0, len(dims))
		for k := range dims {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			b.WriteByte(0)
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(dims[k])
		}
	}
	return &Attribution{Workload: workload, OwnerChain: chain, Dims: dims, key: b.String()}
}

// Key returns the canonical content key of the attribution.
func (a *Attribution) Key() string {
	if a == nil {
		return ""
	}
	return a.key
}

// Equal reports content equality.
func (a *Attribution) Equal(b *Attribution) bool {
	if a == b {
		return true
	}
	return a != nil && b != nil && a.key == b.key
}

// Observation is the desired metering state of one resource derived from a live or deleted object.
type Observation struct {
	ID ResourceID
	// Start is the beginning of the metered lifecycle.
	Start time.Time
	// End is set once the resource terminated or was deleted.
	End *time.Time
	// Active reports whether the resource currently accrues usage (e.g. LoadBalancer provisioned).
	Active bool
	// Rate and Ext are the per-second request rates (see SetRequests).
	Rate Vec
	Ext  []ExtEntry
	Attr *Attribution
}

// SetRequests converts a ResourceList into the observation's compact rates.
func (o *Observation) SetRequests(reqs corev1.ResourceList) {
	o.Rate, o.Ext = RatesFor(o.ID.Kind, reqs)
}

const (
	flagUsed uint8 = 1 << iota
	flagRunning
	flagDirty
	flagLive
	flagRestored
	flagPersisted
	flagExt
)

// Slot is the pointer-free (noscan) integration state of one resource inside its current window.
// MarkOff stores the watermark offset from WinStart in whole seconds (bounded by 24h = 86400s).
type Slot struct {
	WinStart int64
	MarkOff  int32 // usage is integrated up to WinStart + MarkOff (exclusive)
	First    int32 // first accrued second as offset from WinStart, -1 when none
	Active   int32 // accrued seconds in this window (bounded by the window length)
	Flags    uint8
	Rate     Vec
	Acc      Vec
}

func (s *Slot) mark() int64       { return s.WinStart + int64(s.MarkOff) }
func (s *Slot) setMark(sec int64) { s.MarkOff = int32(sec - s.WinStart) }

// peakSample stores optional observed peak usage in a sparse side table so slots pay zero memory
// overhead when peak observation is disabled.
type peakSample struct {
	cpuMilli int64
	memBytes int64
	samples  int32
}

// slotMeta is the compact identity of a slot: namespace is interned as a 32-bit ID and canonical
// 36-char RFC 4122 UUIDs are stored inline in uidKey without allocating a 36-byte heap string.
type slotMeta struct {
	nsID         uint32
	typ          uint16
	canonicalUID bool
	uidKey       UIDKey
	rawUID       string // empty when canonicalUID is true
	name         string
	Attr         *Attribution
}

type slotType struct {
	kind meteringv1alpha1.MeteredResourceKind
	apiv string
}

// WorkloadSeriesKey identifies one tenant workload series for lazy real-time Prometheus scraping.
type WorkloadSeriesKey struct {
	Namespace    string
	WorkloadKind string
	WorkloadName string
}

// WorkloadTotals holds monotonic cumulative resource-seconds (sealed windows + live slot integral).
type WorkloadTotals struct {
	CPU             int64
	Mem             int64
	Eph             int64
	Storage         int64
	SnapshotStorage int64
	Ext             map[string]int64
}

// WorkloadSeriesSample pairs a workload key with its cumulative totals at scrape time.
type WorkloadSeriesSample struct {
	Key    WorkloadSeriesKey
	Totals WorkloadTotals
}

func kindOrd(k meteringv1alpha1.MeteredResourceKind) int {
	switch k {
	case meteringv1alpha1.MeteredKindPod:
		return 1
	case meteringv1alpha1.MeteredKindPVC:
		return 2
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		return 3
	case meteringv1alpha1.MeteredKindService:
		return 4
	case meteringv1alpha1.MeteredKindNode:
		return 5
	case meteringv1alpha1.MeteredKindResourceQuota:
		return 6
	case meteringv1alpha1.MeteredKindGateway:
		return 7
	default:
		return 0
	}
}

func (e *Engine) internNS(ns string) uint32 {
	if ns == "" {
		return 0
	}
	if id, ok := e.nsIDs[ns]; ok {
		return id
	}
	id := uint32(len(e.nsNames))
	e.nsNames = append(e.nsNames, ns)
	e.nsIDs[ns] = id
	return id
}

func (e *Engine) uidOf(m *slotMeta) string {
	if m.canonicalUID {
		return FormatUUID(m.uidKey)
	}
	return m.rawUID
}

func (e *Engine) id(i int32) ResourceID {
	m := &e.meta[i]
	t := e.types[m.typ]
	return ResourceID{
		Kind: t.kind, APIVersion: t.apiv,
		Namespace: e.nsNames[m.nsID], Name: m.name, UID: e.uidOf(m),
	}
}

func (e *Engine) setMeta(i int32, id ResourceID, uidKey UIDKey, canonical bool, attr *Attribution) {
	typ := -1
	for k, t := range e.types {
		if t.kind == id.Kind && t.apiv == id.APIVersion {
			typ = k
			break
		}
	}
	if typ < 0 {
		e.types = append(e.types, slotType{kind: id.Kind, apiv: id.APIVersion})
		typ = len(e.types) - 1
	}
	nsID := e.internNS(id.Namespace)
	ns := e.nsNames[nsID]
	m := &e.meta[i]
	hadSlot := m.uidKey != (UIDKey{}) || m.rawUID != "" || m.nsID != 0
	if hadSlot {
		oldKind := e.types[m.typ].kind
		if oldKind != id.Kind {
			e.kindCounts[kindOrd(oldKind)]--
			e.kindCounts[kindOrd(id.Kind)]++
		}
	} else {
		e.kindCounts[kindOrd(id.Kind)]++
	}
	if m.nsID != nsID {
		if m.nsID != 0 {
			oldNS := e.nsNames[m.nsID]
			if e.nsCounts[oldNS]--; e.nsCounts[oldNS] <= 0 {
				delete(e.nsCounts, oldNS)
			}
		}
		if ns != "" {
			e.nsCounts[ns]++
		}
	}
	if e.podByName != nil && hadSlot && e.types[m.typ].kind == meteringv1alpha1.MeteredKindPod &&
		(m.nsID != nsID || m.name != id.Name) {
		delete(e.podByName, e.nsNames[m.nsID]+"\x00"+m.name)
	}
	m.nsID, m.typ, m.Attr = nsID, uint16(typ), attr
	m.uidKey, m.canonicalUID = uidKey, canonical
	if canonical {
		m.rawUID = ""
	} else {
		m.rawUID = id.UID
	}
	if m.name != id.Name {
		m.name = id.Name
	}
	if e.podByName != nil && id.Kind == meteringv1alpha1.MeteredKindPod {
		e.podByName[ns+"\x00"+m.name] = i
	}
}

func (e *Engine) setExt(i int32, ext []ExtEntry) {
	if len(ext) == 0 {
		delete(e.ext, i)
		e.slots[i].Flags &^= flagExt
		return
	}
	e.ext[i] = ext
	e.slots[i].Flags |= flagExt
}

func (e *Engine) getExt(i int32) []ExtEntry {
	if e.slots[i].Flags&flagExt == 0 {
		return nil
	}
	return e.ext[i]
}

// Sealed is an immutable snapshot of one slot window (sealed record or open checkpoint).
type Sealed struct {
	ID          ResourceID
	Attr        *Attribution
	WindowStart int64
	WindowEnd   int64
	First       int64
	Last        int64
	Active      int64
	Ended       bool
	Final       bool
	Usage       Vec
	Rate        Vec
	Ext         []ExtEntry
	PeakCPU     int64
	PeakMem     int64
	PeakSamples int32
}

// Engine integrates resource-seconds for every resource matched by one ResourceMeter on an
// integer-second grid aligned to UTC windows. It is safe for concurrent use.
type Engine struct {
	mu              sync.Mutex
	step            int64
	floor           int64
	synced          bool
	syncedAt        int64
	paused          bool
	index           map[UIDKey]int32
	podByName       map[string]int32
	nsCounts        map[string]int32
	kindCounts      [8]int32
	nsNames         []string
	nsIDs           map[string]uint32
	slots           []Slot
	meta            []slotMeta
	ext             map[int32][]ExtEntry
	peaks           map[int32]peakSample
	types           []slotType
	free            []int32
	sealedWorkloads map[WorkloadSeriesKey]*WorkloadTotals
	workloadOverflw uint64
}

// NewEngine creates an engine with the given window duration (whole seconds dividing 24h).
func NewEngine(window time.Duration) *Engine {
	step := int64(window / time.Second)
	if step <= 0 {
		step = int64(meteringv1alpha1.DefaultWindowDuration / time.Second)
	}
	return &Engine{
		step:            step,
		index:           make(map[UIDKey]int32),
		nsCounts:        make(map[string]int32),
		nsNames:         []string{""},
		nsIDs:           make(map[string]uint32),
		ext:             make(map[int32][]ExtEntry),
		sealedWorkloads: make(map[WorkloadSeriesKey]*WorkloadTotals),
	}
}

// Step returns the window length in seconds.
func (e *Engine) Step() int64 { return e.step }

// Align returns the window start containing t.
func (e *Engine) Align(t int64) int64 {
	r := t % e.step
	if r < 0 {
		r += e.step
	}
	return t - r
}

// SetFloor sets the earliest second the engine may integrate for newly observed resources.
func (e *Engine) SetFloor(sec int64) {
	e.mu.Lock()
	e.floor = sec
	e.mu.Unlock()
}

// MarkSynced records that the initial listing finished at now. Resources first observed afterwards
// with a lifecycle start before now are metered from the observation time (newly matched).
func (e *Engine) MarkSynced(now int64) {
	e.mu.Lock()
	e.synced, e.syncedAt = true, now
	e.mu.Unlock()
}

// Synced reports whether MarkSynced has been called.
func (e *Engine) Synced() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.synced
}

// Len returns the number of tracked slots in O(1).
func (e *Engine) Len() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.index)
}

// TrackedByKind returns the number of active slots of kind in O(1) without allocating.
func (e *Engine) TrackedByKind(kind meteringv1alpha1.MeteredResourceKind) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.kindCounts[kindOrd(kind)])
}

// Namespaces returns the number of distinct namespaces with tracked slots in O(1).
func (e *Engine) Namespaces() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.nsCounts)
}

// FloorSec converts a time to whole seconds rounding down.
func FloorSec(t time.Time) int64 { return t.Unix() }

// CeilSec converts a time to whole seconds rounding up.
func CeilSec(t time.Time) int64 {
	s := t.Unix()
	if t.Nanosecond() > 0 {
		s++
	}
	return s
}

// Observe applies the desired state of one resource at wall-clock second now and appends any
// windows sealed as a consequence to dst.
func (e *Engine) Observe(o *Observation, now int64, dst []Sealed) []Sealed {
	uidKey, canonical := ParseUIDKey(o.ID.UID)
	e.mu.Lock()
	defer e.mu.Unlock()
	i, ok := e.index[uidKey]
	moved := false
	if ok && e.nsNames[e.meta[i].nsID] != o.ID.Namespace {
		// Attribution moved to another tenant (e.g. Node tenant label change): close and reopen.
		dst = e.finish(i, now, dst)
		ok, moved = false, true
	}
	end := int64(noEnd)
	if o.End != nil {
		end = max(CeilSec(*o.End), FloorSec(o.Start))
	}
	if !o.Active {
		if ok {
			dst = e.advance(i, min(now, end), dst)
			if s := &e.slots[i]; s.Flags&flagRunning != 0 {
				s.Flags = (s.Flags &^ flagRunning) | flagDirty
			}
			e.slots[i].Flags |= flagLive
			if end != noEnd {
				dst = e.finish(i, end, dst)
			}
		}
		return dst
	}
	start := FloorSec(o.Start)
	rate, ext := o.Rate, o.Ext
	if !ok {
		begin := max(start, e.floor)
		if moved || (e.synced && start < e.syncedAt) {
			begin = max(begin, now)
		}
		if end <= begin {
			return dst
		}
		i = e.alloc()
		flags := flagUsed | flagDirty | flagLive
		if !e.paused {
			flags |= flagRunning
		}
		ws := e.Align(begin)
		e.slots[i] = Slot{
			WinStart: ws, MarkOff: int32(begin - ws), First: -1,
			Rate: rate, Flags: flags,
		}
		e.setMeta(i, o.ID, uidKey, canonical, o.Attr)
		e.setExt(i, ext)
		e.index[uidKey] = i
	} else {
		s := &e.slots[i]
		curMark := s.mark()
		if s.Rate != rate || !extRatesEqual(e.getExt(i), ext) {
			dst = e.advance(i, max(min(now, end), curMark), dst)
			s.Rate = rate
			e.setExt(i, mergeExtRates(e.getExt(i), ext))
			s.Flags |= flagDirty
		}
		attr := e.meta[i].Attr
		if !attr.Equal(o.Attr) {
			attr = o.Attr
			s.Flags |= flagDirty
		}
		if e.meta[i].name != o.ID.Name || e.meta[i].Attr != attr {
			e.setMeta(i, o.ID, uidKey, canonical, attr)
		}
		if s.Flags&flagRunning == 0 && !e.paused {
			resume := now
			if s.Flags&flagRestored != 0 && s.Flags&flagLive == 0 {
				resume = max(s.mark(), start)
			}
			if resume < end {
				dst = e.advance(i, max(resume, s.mark()), dst)
				s.setMark(max(s.mark(), resume))
				s.Flags |= flagRunning | flagDirty
			}
		}
		s.Flags |= flagLive
	}
	if end != noEnd {
		dst = e.finish(i, end, dst)
	}
	return dst
}

// Forget closes the slot of uid at second t (resource no longer matched by the meter).
func (e *Engine) Forget(uid string, t int64, dst []Sealed) []Sealed {
	uidKey, _ := ParseUIDKey(uid)
	e.mu.Lock()
	defer e.mu.Unlock()
	if i, ok := e.index[uidKey]; ok {
		dst = e.finish(i, t, dst)
	}
	return dst
}

// Has reports whether uid is tracked.
func (e *Engine) Has(uid string) bool {
	uidKey, _ := ParseUIDKey(uid)
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.index[uidKey]
	return ok
}

// Advance integrates every slot up to now and seals each elapsed window boundary.
func (e *Engine) Advance(now int64, dst []Sealed) []Sealed {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range e.slots {
		if e.slots[i].Flags&flagUsed != 0 {
			dst = e.advance(int32(i), now, dst)
		}
	}
	return dst
}

// Checkpoint advances all slots to now and appends open snapshots of dirty slots to cps.
// Elapsed windows are appended to seals.
func (e *Engine) Checkpoint(now int64, seals, cps []Sealed) ([]Sealed, []Sealed) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for idx := range e.slots {
		s := &e.slots[idx]
		if s.Flags&flagUsed == 0 {
			continue
		}
		seals = e.advance(int32(idx), now, seals)
		if s.Flags&flagDirty == 0 {
			continue
		}
		s.Flags = (s.Flags &^ flagDirty) | flagPersisted
		cps = append(cps, e.snapshot(int32(idx), false, false))
	}
	return seals, cps
}

// MarkDirty re-marks uid dirty so the next Checkpoint retries persisting it.
func (e *Engine) MarkDirty(uid string) {
	uidKey, _ := ParseUIDKey(uid)
	e.mu.Lock()
	defer e.mu.Unlock()
	if i, ok := e.index[uidKey]; ok {
		e.slots[i].Flags |= flagDirty
	}
}

// Restore loads an open checkpoint. The slot stays stopped until the live object is observed,
// at which point it resumes from its checkpoint watermark.
func (e *Engine) Restore(cp *Sealed) {
	uidKey, canonical := ParseUIDKey(cp.ID.UID)
	e.mu.Lock()
	defer e.mu.Unlock()
	if j, ok := e.index[uidKey]; ok {
		if e.slots[j].WinStart >= cp.WindowStart {
			return
		}
		e.release(j)
	}
	i := e.alloc()
	mark := min(max(cp.Last, cp.WindowStart), cp.WindowStart+e.step)
	e.slots[i] = Slot{
		WinStart: cp.WindowStart,
		MarkOff:  int32(mark - cp.WindowStart),
		First:    int32(cp.First - cp.WindowStart),
		Active:   int32(cp.Active),
		Rate:     cp.Rate, Acc: cp.Usage,
		Flags: flagUsed | flagRestored | flagPersisted,
	}
	if cp.Active == 0 {
		e.slots[i].First = -1
	}
	e.setMeta(i, cp.ID, uidKey, canonical, cp.Attr)
	e.setExt(i, append([]ExtEntry(nil), cp.Ext...))
	e.index[uidKey] = i
}

// ReapUnseen closes restored slots whose live object was not observed during the initial sync,
// at their checkpoint watermark.
func (e *Engine) ReapUnseen(dst []Sealed) []Sealed {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, i := range e.index {
		s := &e.slots[i]
		if s.Flags&flagRestored != 0 && s.Flags&flagLive == 0 {
			dst = e.finish(i, s.mark(), dst)
		}
	}
	return dst
}

// SealNamespace closes every slot in namespace ns at second t.
func (e *Engine) SealNamespace(ns string, t int64, dst []Sealed) []Sealed {
	e.mu.Lock()
	defer e.mu.Unlock()
	nsID, ok := e.nsIDs[ns]
	if !ok || nsID == 0 {
		return dst
	}
	for _, i := range e.index {
		if e.meta[i].nsID == nsID {
			dst = e.finish(i, t, dst)
		}
	}
	return dst
}

// SealAll closes every slot at second t (meter deleted).
func (e *Engine) SealAll(t int64, dst []Sealed) []Sealed {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, i := range e.index {
		dst = e.finish(i, t, dst)
	}
	return dst
}

// Pause stops accrual of every slot at second t. Windows keep sealing at their normal boundary.
func (e *Engine) Pause(t int64, dst []Sealed) []Sealed {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.paused = true
	for _, i := range e.index {
		dst = e.advance(i, t, dst)
		if s := &e.slots[i]; s.Flags&flagRunning != 0 {
			s.Flags = (s.Flags &^ flagRunning) | flagDirty
		}
	}
	return dst
}

// Resume re-enables accrual; slots restart on their next observation.
func (e *Engine) Resume() {
	e.mu.Lock()
	e.paused = false
	e.mu.Unlock()
}

// Paused reports whether accrual is paused.
func (e *Engine) Paused() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.paused
}

// RecordPeak records an optional observed actual CPU/Memory sample for uid inside its current window.
// Peak values are informational only and never alter deterministic request-based integration.
func (e *Engine) RecordPeak(uid string, cpuMilli, memBytes int64) {
	uidKey, _ := ParseUIDKey(uid)
	e.mu.Lock()
	defer e.mu.Unlock()
	i, ok := e.index[uidKey]
	if !ok {
		return
	}
	e.recordPeakLocked(i, cpuMilli, memBytes)
}

// RecordPeakByName records an optional observed peak for a Pod identified by (namespace, name),
// avoiding Kubernetes API Get calls in the metrics sampler. The name index is built lazily on
// first call so engines without peak observation pay zero memory overhead.
func (e *Engine) RecordPeakByName(ns, name string, cpuMilli, memBytes int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.podByName == nil {
		e.podByName = make(map[string]int32, len(e.index))
		for _, idx := range e.index {
			m := &e.meta[idx]
			if e.types[m.typ].kind == meteringv1alpha1.MeteredKindPod {
				e.podByName[e.nsNames[m.nsID]+"\x00"+m.name] = idx
			}
		}
	}
	i, ok := e.podByName[ns+"\x00"+name]
	if !ok {
		return
	}
	e.recordPeakLocked(i, cpuMilli, memBytes)
}

func (e *Engine) recordPeakLocked(i int32, cpuMilli, memBytes int64) {
	if e.peaks == nil {
		e.peaks = make(map[int32]peakSample)
	}
	p := e.peaks[i]
	if cpuMilli > p.cpuMilli {
		p.cpuMilli = cpuMilli
	}
	if memBytes > p.memBytes {
		p.memBytes = memBytes
	}
	if p.samples < math.MaxInt32 {
		p.samples++
	}
	e.peaks[i] = p
}

// NamespaceSlotStats returns total active slots and the maximum share held by any single Namespace
// without allocating, using the incrementally maintained nsCounts map.
func (e *Engine) NamespaceSlotStats() (total int, topRatio float64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	total = len(e.index)
	if total == 0 {
		return 0, 0
	}
	var maxNS int32
	for _, c := range e.nsCounts {
		if c > maxNS {
			maxNS = c
		}
	}
	return total, float64(maxNS) / float64(total)
}

// UIDs returns the tracked UIDs of one kind (all kinds when kind is empty).
func (e *Engine) UIDs(kind meteringv1alpha1.MeteredResourceKind) []ResourceID {
	e.mu.Lock()
	defer e.mu.Unlock()
	capHint := len(e.index)
	if kind != "" {
		capHint = int(e.kindCounts[kindOrd(kind)])
	}
	out := make([]ResourceID, 0, capHint)
	for _, i := range e.index {
		if kind == "" || e.types[e.meta[i].typ].kind == kind {
			out = append(out, e.id(i))
		}
	}
	return out
}

// CollectWorkloadTotals lazily computes real-time cumulative resource-seconds per workload at
// wall-clock second now by summing atomically folded sealed windows and every live slot's
// current integral (Acc + runningRate * max(0, now - Mark)) without mutating slot state.
func (e *Engine) CollectWorkloadTotals(now int64) (samples []WorkloadSeriesSample, overflows uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	acc := make(map[WorkloadSeriesKey]*WorkloadTotals, len(e.sealedWorkloads)+min(len(e.index), 256))
	for k, v := range e.sealedWorkloads {
		cp := *v
		cp.Ext = maps.Clone(v.Ext)
		acc[k] = &cp
	}
	for idx := range e.slots {
		s := &e.slots[idx]
		if s.Flags&flagUsed == 0 {
			continue
		}
		var dt int64
		if s.Flags&flagRunning != 0 && !e.paused && now > s.mark() {
			dt = now - s.mark()
		}
		u := s.Acc
		if dt > 0 {
			u.addScaled(s.Rate, dt)
		}
		ext := e.getExt(int32(idx))
		if u.IsZero() && len(ext) == 0 {
			continue
		}
		k := e.slotWorkloadKeyLocked(int32(idx))
		dst, ok := acc[k]
		if !ok {
			if len(acc) >= maxEngineWorkloadSeries {
				k = WorkloadSeriesKey{
					Namespace:    k.Namespace,
					WorkloadKind: overflowSeriesLabel,
					WorkloadName: overflowSeriesLabel,
				}
				dst = acc[k]
			}
			if dst == nil {
				dst = &WorkloadTotals{}
				acc[k] = dst
			}
		}
		isSnap := e.types[e.meta[idx].typ].kind == meteringv1alpha1.MeteredKindVolumeSnapshot
		addVecToWorkloadTotals(dst, u, isSnap)
		for j := range ext {
			val := ext[j].Acc
			if dt > 0 && ext[j].Rate > 0 {
				val = satAdd(val, satMul(ext[j].Rate, dt))
			}
			if val > 0 {
				if dst.Ext == nil {
					dst.Ext = make(map[string]int64, len(ext))
				}
				dst.Ext[ext[j].Name] = satAdd(dst.Ext[ext[j].Name], val)
			}
		}
	}
	out := make([]WorkloadSeriesSample, 0, len(acc))
	for k, v := range acc {
		out = append(out, WorkloadSeriesSample{Key: k, Totals: *v})
	}
	return out, e.workloadOverflw
}

func (e *Engine) slotWorkloadKeyLocked(i int32) WorkloadSeriesKey {
	m := &e.meta[i]
	ns := e.nsNames[m.nsID]
	kind := string(e.types[m.typ].kind)
	wk, wn := kind, standaloneWorkloadName
	if m.Attr != nil && m.Attr.Workload.Name != "" {
		w := m.Attr.Workload
		uid := e.uidOf(m)
		isSelf := (w.UID != "" && w.UID == uid) || (w.UID == "" && w.Kind == kind && w.Name == m.name)
		if !isSelf {
			wk, wn = w.Kind, w.Name
		}
	}
	return WorkloadSeriesKey{Namespace: ns, WorkloadKind: wk, WorkloadName: wn}
}

func (e *Engine) foldSealedWorkloadLocked(i int32) {
	s := &e.slots[i]
	ext := e.getExt(i)
	if s.Acc.IsZero() && len(ext) == 0 {
		return
	}
	k := e.slotWorkloadKeyLocked(i)
	dst, ok := e.sealedWorkloads[k]
	if !ok {
		if len(e.sealedWorkloads) >= maxEngineWorkloadSeries {
			e.workloadOverflw++
			k = WorkloadSeriesKey{
				Namespace:    k.Namespace,
				WorkloadKind: overflowSeriesLabel,
				WorkloadName: overflowSeriesLabel,
			}
			dst = e.sealedWorkloads[k]
		}
		if dst == nil {
			dst = &WorkloadTotals{}
			e.sealedWorkloads[k] = dst
		}
	}
	isSnap := e.types[e.meta[i].typ].kind == meteringv1alpha1.MeteredKindVolumeSnapshot
	addVecToWorkloadTotals(dst, s.Acc, isSnap)
	for j := range ext {
		if ext[j].Acc > 0 {
			if dst.Ext == nil {
				dst.Ext = make(map[string]int64, len(ext))
			}
			dst.Ext[ext[j].Name] = satAdd(dst.Ext[ext[j].Name], ext[j].Acc)
		}
	}
}

func addVecToWorkloadTotals(dst *WorkloadTotals, u Vec, isSnapshot bool) {
	dst.CPU = satAdd(dst.CPU, u.CPU)
	dst.Mem = satAdd(dst.Mem, u.Mem)
	dst.Eph = satAdd(dst.Eph, u.Eph)
	if isSnapshot {
		dst.SnapshotStorage = satAdd(dst.SnapshotStorage, u.Storage)
	} else {
		dst.Storage = satAdd(dst.Storage, u.Storage)
	}
}

func (e *Engine) alloc() int32 {
	if n := len(e.free); n > 0 {
		i := e.free[n-1]
		e.free = e.free[:n-1]
		return i
	}
	e.slots = append(e.slots, Slot{})
	e.meta = append(e.meta, slotMeta{})
	return int32(len(e.slots) - 1)
}

func (e *Engine) release(i int32) {
	m := &e.meta[i]
	hadSlot := m.uidKey != (UIDKey{}) || m.rawUID != "" || m.nsID != 0
	if hadSlot {
		e.kindCounts[kindOrd(e.types[m.typ].kind)]--
	}
	if m.nsID != 0 {
		ns := e.nsNames[m.nsID]
		if e.nsCounts[ns]--; e.nsCounts[ns] <= 0 {
			delete(e.nsCounts, ns)
		}
	}
	if e.podByName != nil && hadSlot && e.types[m.typ].kind == meteringv1alpha1.MeteredKindPod {
		delete(e.podByName, e.nsNames[m.nsID]+"\x00"+m.name)
	}
	delete(e.index, m.uidKey)
	delete(e.ext, i)
	if e.peaks != nil {
		delete(e.peaks, i)
	}
	e.slots[i] = Slot{}
	e.meta[i] = slotMeta{}
	e.free = append(e.free, i)
}

// settle integrates slot i up to t, which must not cross the current window end.
func (e *Engine) settle(i int32, t int64) {
	s := &e.slots[i]
	curMark := s.mark()
	if t <= curMark {
		return
	}
	if s.Flags&flagRunning != 0 {
		dt := t - curMark
		if s.First < 0 {
			s.First = s.MarkOff
		}
		s.Active += int32(dt)
		s.Acc.addScaled(s.Rate, dt)
		ext := e.getExt(i)
		for k := range ext {
			ext[k].Acc = satAdd(ext[k].Acc, satMul(ext[k].Rate, dt))
		}
	}
	s.setMark(t)
}

// advance integrates slot i up to t, sealing each window boundary crossed on the way.
func (e *Engine) advance(i int32, t int64, dst []Sealed) []Sealed {
	s := &e.slots[i]
	for {
		b := s.WinStart + e.step
		if t < b {
			e.settle(i, t)
			return dst
		}
		e.settle(i, b)
		if s.Active > 0 || s.Flags&flagPersisted != 0 {
			dst = append(dst, e.snapshot(i, true, false))
		}
		if s.Active > 0 {
			e.foldSealedWorkloadLocked(i)
		}
		s.WinStart, s.MarkOff, s.Acc, s.Active, s.First = b, 0, Vec{}, 0, -1
		if e.peaks != nil {
			delete(e.peaks, i)
		}
		ext := e.getExt(i)
		for k := range ext {
			ext[k].Acc = 0
		}
		s.Flags &^= flagPersisted | flagDirty
		if s.Flags&flagRunning == 0 && t >= b+e.step {
			ws := e.Align(t)
			s.WinStart = ws
			s.MarkOff = 0
		}
	}
}

// finish integrates slot i up to end, seals its final partial window and releases it.
func (e *Engine) finish(i int32, end int64, dst []Sealed) []Sealed {
	s := &e.slots[i]
	end = max(end, s.mark())
	dst = e.advance(i, end, dst)
	s.Flags &^= flagRunning
	if s.Active > 0 || s.Flags&flagPersisted != 0 {
		dst = append(dst, e.snapshot(i, true, true))
	}
	if s.Active > 0 {
		e.foldSealedWorkloadLocked(i)
	}
	e.release(i)
	return dst
}

func (e *Engine) snapshot(i int32, final, ended bool) Sealed {
	s := &e.slots[i]
	curMark := s.mark()
	out := Sealed{
		ID: e.id(i), Attr: e.meta[i].Attr,
		WindowStart: s.WinStart, WindowEnd: s.WinStart + e.step,
		First: s.WinStart + int64(s.First), Last: curMark, Active: int64(s.Active),
		Ended: ended, Final: final, Usage: s.Acc, Rate: s.Rate,
	}
	if e.peaks != nil {
		if p, ok := e.peaks[i]; ok {
			out.PeakCPU, out.PeakMem, out.PeakSamples = p.cpuMilli, p.memBytes, p.samples
		}
	}
	if s.First < 0 {
		out.First = min(curMark, out.WindowEnd)
	}
	if ext := e.getExt(i); len(ext) > 0 {
		out.Ext = append([]ExtEntry(nil), ext...)
	}
	return out
}

// RatesFor maps requests to engine rates: cpu to millicores, memory and ephemeral-storage to bytes,
// storage to PVC/quota storage, snapshot storage or ephemeral storage depending on kind, and every
// other resource (extended devices, LoadBalancers, Gateways, DRA device classes) to extended rates.
func RatesFor(kind meteringv1alpha1.MeteredResourceKind, reqs corev1.ResourceList) (Vec, []ExtEntry) {
	var v Vec
	var ext []ExtEntry
	for name, q := range reqs {
		if q.Sign() <= 0 {
			continue
		}
		switch name {
		case corev1.ResourceCPU:
			v.CPU = satAdd(v.CPU, q.MilliValue())
		case corev1.ResourceMemory:
			v.Mem = satAdd(v.Mem, q.Value())
		case corev1.ResourceEphemeralStorage:
			v.Eph = satAdd(v.Eph, q.Value())
		case corev1.ResourceStorage:
			switch kind {
			case meteringv1alpha1.MeteredKindPVC, meteringv1alpha1.MeteredKindResourceQuota,
				meteringv1alpha1.MeteredKindVolumeSnapshot:
				v.Storage = satAdd(v.Storage, q.Value())
			default:
				v.Eph = satAdd(v.Eph, q.Value())
			}
		default:
			ext = append(ext, ExtEntry{Name: string(name), Rate: q.Value()})
		}
	}
	if len(ext) > 1 {
		slices.SortFunc(ext, func(a, b ExtEntry) int { return strings.Compare(a.Name, b.Name) })
	}
	return v, ext
}

func extRatesEqual(cur, want []ExtEntry) bool {
	n := 0
	for _, c := range cur {
		if c.Rate != 0 {
			n++
		}
	}
	if n != len(want) {
		return false
	}
	for _, w := range want {
		found := false
		for _, c := range cur {
			if c.Name == w.Name {
				found = c.Rate == w.Rate
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// mergeExtRates applies new rates while keeping accumulators of resources that disappeared.
func mergeExtRates(cur, want []ExtEntry) []ExtEntry {
	out := make([]ExtEntry, 0, len(cur)+len(want))
	for _, c := range cur {
		if c.Acc > 0 {
			c.Rate = 0
			out = append(out, c)
		}
	}
	for _, w := range want {
		found := false
		for k := range out {
			if out[k].Name == w.Name {
				out[k].Rate, found = w.Rate, true
				break
			}
		}
		if !found {
			out = append(out, w)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// UsageQuantities converts accumulated seconds to the API representation.
func (s *Sealed) UsageQuantities() meteringv1alpha1.UsageQuantities {
	u := meteringv1alpha1.UsageQuantities{
		CPUMilliCoreSeconds:         s.Usage.CPU,
		MemoryByteSeconds:           s.Usage.Mem,
		EphemeralStorageByteSeconds: s.Usage.Eph,
	}
	if s.ID.Kind == meteringv1alpha1.MeteredKindVolumeSnapshot {
		u.SnapshotStorageByteSeconds = s.Usage.Storage
	} else {
		u.StorageByteSeconds = s.Usage.Storage
	}
	for _, x := range s.Ext {
		if x.Acc > 0 {
			if u.ExtendedSeconds == nil {
				u.ExtendedSeconds = make(map[string]int64, len(s.Ext))
			}
			u.ExtendedSeconds[x.Name] = x.Acc
		}
	}
	return u
}

// Requests reconstructs the effective request rates as a ResourceList.
func (s *Sealed) Requests() corev1.ResourceList {
	out := corev1.ResourceList{}
	put := func(name corev1.ResourceName, v int64) {
		if v > 0 {
			out[name] = unitsToQuantity(name, v, resource.DecimalSI)
		}
	}
	put(corev1.ResourceCPU, s.Rate.CPU)
	put(corev1.ResourceMemory, s.Rate.Mem)
	put(corev1.ResourceEphemeralStorage, s.Rate.Eph)
	put(corev1.ResourceStorage, s.Rate.Storage)
	for _, x := range s.Ext {
		put(corev1.ResourceName(x.Name), x.Rate)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// SealedFromStatus rebuilds an open checkpoint from a persisted ResourceUsage.
func SealedFromStatus(u *meteringv1alpha1.ResourceUsage, attr *Attribution) Sealed {
	kind := meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind)
	rate, ext := RatesFor(kind, u.Status.Requests)
	cp := Sealed{
		ID: ResourceID{
			Kind: kind, APIVersion: u.Spec.ResourceRef.APIVersion, Namespace: u.Namespace,
			Name: u.Spec.ResourceRef.Name, UID: u.Spec.ResourceRef.UID,
		},
		Attr:        attr,
		WindowStart: FloorSec(u.Spec.WindowStart.Time),
		WindowEnd:   FloorSec(u.Spec.WindowEnd.Time),
		Active:      u.Status.ActiveSeconds,
		Rate:        rate,
		Usage: Vec{
			CPU: u.Status.Usage.CPUMilliCoreSeconds, Mem: u.Status.Usage.MemoryByteSeconds,
			Eph:     u.Status.Usage.EphemeralStorageByteSeconds,
			Storage: u.Status.Usage.StorageByteSeconds + u.Status.Usage.SnapshotStorageByteSeconds,
		},
	}
	cp.First, cp.Last = cp.WindowStart, cp.WindowStart
	if ar := u.Status.ActiveRange; ar != nil {
		cp.First, cp.Last = FloorSec(ar.StartTime.Time), FloorSec(ar.LastSampleTime.Time)
	}
	for _, x := range ext {
		x.Acc = u.Status.Usage.ExtendedSeconds[x.Name]
		cp.Ext = append(cp.Ext, x)
	}
	for name, v := range u.Status.Usage.ExtendedSeconds {
		if v > 0 && !extHas(cp.Ext, name) {
			cp.Ext = append(cp.Ext, ExtEntry{Name: name, Acc: v})
		}
	}
	return cp
}

func extHas(ext []ExtEntry, name string) bool {
	for _, x := range ext {
		if x.Name == name {
			return true
		}
	}
	return false
}
