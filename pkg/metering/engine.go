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
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	noEnd                   = math.MaxInt64
	standaloneWorkloadName  = "_standalone"
	overflowSeriesLabel     = "_overflow"
	overflowExtSeriesLabel  = "_ext_overflow"
	maxEngineWorkloadSeries = 10000
	maxWorkloadExtKeys      = 64
	numEngineStripes        = 32
	maxFinishedPerStripe    = 4096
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

// NewAttribution builds an Attribution with a precomputed collision-free length-prefixed equality key.
func NewAttribution(
	workload meteringv1alpha1.ObjectReference,
	chain []meteringv1alpha1.ObjectReference,
	dims map[string]string,
) *Attribution {
	var b strings.Builder
	writeStr := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
		b.WriteByte(';')
	}
	writeRef := func(r meteringv1alpha1.ObjectReference) {
		writeStr(r.APIVersion)
		writeStr(r.Kind)
		writeStr(r.Name)
		writeStr(r.UID)
	}
	writeRef(workload)
	b.WriteString(strconv.Itoa(len(chain)))
	b.WriteByte('#')
	for _, r := range chain {
		writeRef(r)
	}
	b.WriteString(strconv.Itoa(len(dims)))
	b.WriteByte('#')
	if len(dims) > 0 {
		keys := make([]string, 0, len(dims))
		for k := range dims {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			writeStr(k)
			writeStr(dims[k])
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
	flagRunning uint8 = 1 << iota
	flagDirty
	flagLive
	flagRestored
	flagPersisted
	flagExt
)

// Slot is the pointer-free (noscan) integration state of one active resource inside its current window.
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

type peakSample struct {
	cpuMilli int64
	memBytes int64
	samples  int32
}

// slotMeta is the compact 48-byte aligned identity of an active slot: uidKey is 8B-aligned at offset 0
// and non-canonical UID strings live in a sparse side map so canonical K8s UUIDs pay zero heap cost.
type slotMeta struct {
	uidKey       UIDKey
	nsID         uint32
	typ          uint16
	canonicalUID bool
	name         string
	Attr         *Attribution
}

type slotType struct {
	kind meteringv1alpha1.MeteredResourceKind
	apiv string
}

type podNameKey struct {
	nsID uint32
	name string
}

// EngineStats is a single-pass snapshot of active slot counts per kind and Namespace skew.
type EngineStats struct {
	Total             int
	Namespaces        int
	TopNamespaceRatio float64
	ByKind            [8]int
}

// CountFor returns the active slot count for kind from a snapshot.
func (s EngineStats) CountFor(kind meteringv1alpha1.MeteredResourceKind) int {
	return s.ByKind[kindOrd(kind)]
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

// Sealed is an immutable snapshot of one slot window (sealed record or open checkpoint).
type Sealed struct {
	ID          ResourceID
	Attr        *Attribution
	WindowStart int64
	WindowEnd   int64
	First       int64
	Last        int64
	Active      int64
	Usage       Vec
	Rate        Vec
	Ext         []ExtEntry
	PeakCPU     int64
	PeakMem     int64
	PeakSamples int32
	Ended       bool
	Final       bool
	Persisted   bool
}

type finishedRecord struct {
	end      int64
	terminal bool
}

type engineStripe struct {
	mu              sync.RWMutex
	index           map[UIDKey]int32
	slots           []Slot
	meta            []slotMeta
	rawUIDs         map[int32]string
	ext             map[int32][]ExtEntry
	peaks           map[int32]peakSample
	nsCounts        map[uint32]int32
	kindCounts      [8]int32
	finishedCurr    map[UIDKey]finishedRecord
	finishedPrev    map[UIDKey]finishedRecord
	sealedWorkloads map[WorkloadSeriesKey]*WorkloadTotals
	workloadOverflw uint64
}

// Engine integrates resource-seconds for every resource matched by one ResourceMeter on an
// integer-second grid aligned to UTC windows. Internal state is partitioned into 32 lock-striped
// dense-swap arenas for multi-core scalability and automatic high-water memory reclamation.
type Engine struct {
	step     int64
	floor    atomic.Int64
	synced   atomic.Bool
	syncedAt atomic.Int64
	paused   atomic.Bool

	stripes [numEngineStripes]engineStripe

	nsMu    sync.RWMutex
	nsNames []string
	nsSnap  atomic.Pointer[[]string]
	nsRef   []int32
	nsFree  []uint32
	nsIDs   map[string]uint32

	typeMu    sync.RWMutex
	types     []slotType
	typesSnap atomic.Pointer[[]slotType]

	peakInitOnce    sync.Once
	peakIndexActive atomic.Bool
	podNameMu       sync.RWMutex
	podNameIdx      map[podNameKey]UIDKey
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

// NewEngine creates an engine with the given window duration (whole seconds dividing 24h).
func NewEngine(window time.Duration) *Engine {
	step := int64(window / time.Second)
	if step <= 0 {
		step = int64(meteringv1alpha1.DefaultWindowDuration / time.Second)
	}
	e := &Engine{
		step:    step,
		nsNames: []string{""},
		nsRef:   []int32{0},
		nsIDs:   make(map[string]uint32),
		types:   make([]slotType, 0, 8),
	}
	nsInit := []string{""}
	e.nsSnap.Store(&nsInit)
	typesInit := make([]slotType, 0, 8)
	e.typesSnap.Store(&typesInit)
	for i := range e.stripes {
		e.stripes[i].index = make(map[UIDKey]int32)
		e.stripes[i].nsCounts = make(map[uint32]int32)
		e.stripes[i].sealedWorkloads = make(map[WorkloadSeriesKey]*WorkloadTotals)
	}
	return e
}

func (e *Engine) stripeFor(k UIDKey) *engineStripe {
	return &e.stripes[k[0]&(numEngineStripes-1)]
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
	e.floor.Store(sec)
}

// AdvanceFloor monotonically raises the engine floor to at least sec (used when settledWindowEnd advances).
func (e *Engine) AdvanceFloor(sec int64) {
	for {
		cur := e.floor.Load()
		if sec <= cur {
			return
		}
		if e.floor.CompareAndSwap(cur, sec) {
			return
		}
	}
}

// MarkSynced records that the initial listing finished at now. Resources first observed afterwards
// with a lifecycle start before now are metered from the observation time (newly matched).
func (e *Engine) MarkSynced(now int64) {
	e.syncedAt.Store(now)
	e.synced.Store(true)
}

// Synced reports whether MarkSynced has been called.
func (e *Engine) Synced() bool { return e.synced.Load() }

// Len returns the number of tracked slots across all stripes.
func (e *Engine) Len() int {
	total := 0
	for i := range e.stripes {
		st := &e.stripes[i]
		st.mu.RLock()
		total += len(st.slots)
		st.mu.RUnlock()
	}
	return total
}

// TrackedByKind returns the number of active slots of kind without allocating.
func (e *Engine) TrackedByKind(kind meteringv1alpha1.MeteredResourceKind) int {
	ord := kindOrd(kind)
	total := 0
	for i := range e.stripes {
		st := &e.stripes[i]
		st.mu.RLock()
		total += int(st.kindCounts[ord])
		st.mu.RUnlock()
	}
	return total
}

// Namespaces returns the number of distinct namespaces with active tracked slots.
func (e *Engine) Namespaces() int {
	e.nsMu.RLock()
	n := len(e.nsIDs)
	e.nsMu.RUnlock()
	return n
}

// ActiveNamespaces returns a snapshot of distinct namespace names currently holding active slots.
func (e *Engine) ActiveNamespaces() []string {
	e.nsMu.RLock()
	out := make([]string, 0, len(e.nsIDs))
	for ns := range e.nsIDs {
		out = append(out, ns)
	}
	e.nsMu.RUnlock()
	return out
}

// Stats returns a consistent single-pass snapshot of total slots, per-kind counts, namespace count,
// and maximum single-namespace share without allocating per-slot slices.
func (e *Engine) Stats() EngineStats {
	var out EngineStats
	var maxNS int32
	for i := range e.stripes {
		st := &e.stripes[i]
		st.mu.RLock()
		out.Total += len(st.slots)
		for k := range out.ByKind {
			out.ByKind[k] += int(st.kindCounts[k])
		}
		st.mu.RUnlock()
	}
	e.nsMu.RLock()
	out.Namespaces = len(e.nsIDs)
	for _, id := range e.nsIDs {
		if int(id) < len(e.nsRef) && e.nsRef[id] > maxNS {
			maxNS = e.nsRef[id]
		}
	}
	e.nsMu.RUnlock()
	if out.Total > 0 {
		out.TopNamespaceRatio = min(float64(maxNS)/float64(out.Total), 1.0)
	}
	return out
}

// NamespaceSlotStats returns total active slots and the maximum share held by any single Namespace.
func (e *Engine) NamespaceSlotStats() (total int, topRatio float64) {
	st := e.Stats()
	return st.Total, st.TopNamespaceRatio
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

func (e *Engine) acquireNS(ns string) uint32 {
	if ns == "" {
		return 0
	}
	e.nsMu.Lock()
	defer e.nsMu.Unlock()
	if id, ok := e.nsIDs[ns]; ok {
		e.nsRef[id]++
		return id
	}
	var id uint32
	if n := len(e.nsFree); n > 0 {
		id = e.nsFree[n-1]
		e.nsFree = e.nsFree[:n-1]
		e.nsNames[id] = ns
		e.nsRef[id] = 1
	} else {
		id = uint32(len(e.nsNames))
		e.nsNames = append(e.nsNames, ns)
		e.nsRef = append(e.nsRef, 1)
	}
	e.nsIDs[ns] = id
	snap := slices.Clone(e.nsNames)
	e.nsSnap.Store(&snap)
	return id
}

func (e *Engine) releaseNS(id uint32) {
	if id == 0 {
		return
	}
	e.nsMu.Lock()
	if int(id) < len(e.nsRef) {
		e.nsRef[id]--
		if e.nsRef[id] <= 0 {
			delete(e.nsIDs, e.nsNames[id])
			e.nsNames[id] = ""
			e.nsRef[id] = 0
			e.nsFree = append(e.nsFree, id)
			snap := slices.Clone(e.nsNames)
			e.nsSnap.Store(&snap)
		}
	}
	e.nsMu.Unlock()
}

func (e *Engine) lookupNSID(ns string) (uint32, bool) {
	if ns == "" {
		return 0, false
	}
	e.nsMu.RLock()
	id, ok := e.nsIDs[ns]
	e.nsMu.RUnlock()
	return id, ok
}

func (e *Engine) nsName(id uint32) string {
	if id == 0 {
		return ""
	}
	snap := *e.nsSnap.Load()
	if int(id) < len(snap) {
		return snap[id]
	}
	return ""
}

func (e *Engine) internType(kind meteringv1alpha1.MeteredResourceKind, apiv string) uint16 {
	if snap := *e.typesSnap.Load(); len(snap) > 0 {
		for i, t := range snap {
			if t.kind == kind && t.apiv == apiv {
				return uint16(i)
			}
		}
	}

	e.typeMu.Lock()
	defer e.typeMu.Unlock()
	for i, t := range e.types {
		if t.kind == kind && t.apiv == apiv {
			return uint16(i)
		}
	}
	e.types = append(e.types, slotType{kind: kind, apiv: apiv})
	snap := slices.Clone(e.types)
	e.typesSnap.Store(&snap)
	return uint16(len(e.types) - 1)
}

func (e *Engine) typeOf(typ uint16) slotType {
	snap := *e.typesSnap.Load()
	return snap[typ]
}

func (e *Engine) uidOf(st *engineStripe, i int32) string {
	m := &st.meta[i]
	if m.canonicalUID {
		return FormatUUID(m.uidKey)
	}
	return st.rawUIDs[i]
}

func (e *Engine) idOf(st *engineStripe, i int32) ResourceID {
	m := &st.meta[i]
	t := e.typeOf(m.typ)
	return ResourceID{
		Kind:       t.kind,
		APIVersion: t.apiv,
		Namespace:  e.nsName(m.nsID),
		Name:       m.name,
		UID:        e.uidOf(st, i),
	}
}

func (st *engineStripe) markFinishedLocked(k UIDKey, end int64, terminal bool) {
	if st.finishedCurr == nil {
		st.finishedCurr = make(map[UIDKey]finishedRecord, 64)
	}
	if prev, ok := st.finishedCurr[k]; ok {
		if prev.terminal && (!terminal || prev.end >= end) {
			return
		}
		if prev.terminal == terminal && prev.end >= end {
			return
		}
	}
	if len(st.finishedCurr) >= maxFinishedPerStripe {
		st.finishedPrev = st.finishedCurr
		st.finishedCurr = make(map[UIDKey]finishedRecord, 256)
	}
	st.finishedCurr[k] = finishedRecord{end: end, terminal: terminal}
}

func (st *engineStripe) lookupFinishedLocked(k UIDKey) (finishedRecord, bool) {
	if st.finishedCurr != nil {
		if rec, ok := st.finishedCurr[k]; ok {
			return rec, true
		}
	}
	if st.finishedPrev != nil {
		if rec, ok := st.finishedPrev[k]; ok {
			return rec, true
		}
	}
	return finishedRecord{}, false
}

func (e *Engine) setMetaLocked(
	st *engineStripe, i int32, id ResourceID, uidKey UIDKey, canonical bool, attr *Attribution, isNew bool,
) {
	typ := e.internType(id.Kind, id.APIVersion)
	m := &st.meta[i]
	oldNSID := m.nsID
	oldName := m.name
	oldKind := meteringv1alpha1.MeteredResourceKind("")
	if !isNew {
		oldKind = e.typeOf(m.typ).kind
		if oldKind != id.Kind {
			st.kindCounts[kindOrd(oldKind)]--
			st.kindCounts[kindOrd(id.Kind)]++
		}
	} else {
		st.kindCounts[kindOrd(id.Kind)]++
	}

	var nsID uint32
	if !isNew && oldNSID != 0 && e.nsName(oldNSID) == id.Namespace {
		nsID = oldNSID
	} else {
		nsID = e.acquireNS(id.Namespace)
		if !isNew && oldNSID != 0 {
			if st.nsCounts[oldNSID]--; st.nsCounts[oldNSID] <= 0 {
				delete(st.nsCounts, oldNSID)
			}
			e.releaseNS(oldNSID)
		}
		if nsID != 0 {
			st.nsCounts[nsID]++
		}
	}

	if e.peakIndexActive.Load() {
		if !isNew && oldKind == meteringv1alpha1.MeteredKindPod && (oldNSID != nsID || oldName != id.Name) {
			e.removePodNameIdx(podNameKey{nsID: oldNSID, name: oldName}, uidKey)
		}
		if id.Kind == meteringv1alpha1.MeteredKindPod && (isNew || oldNSID != nsID || oldName != id.Name) {
			e.setPodNameIdx(podNameKey{nsID: nsID, name: id.Name}, uidKey)
		}
	}

	m.uidKey, m.nsID, m.typ, m.canonicalUID, m.Attr = uidKey, nsID, typ, canonical, attr
	if canonical {
		if st.rawUIDs != nil {
			delete(st.rawUIDs, i)
		}
	} else {
		if st.rawUIDs == nil {
			st.rawUIDs = make(map[int32]string)
		}
		st.rawUIDs[i] = id.UID
	}
	if m.name != id.Name {
		m.name = id.Name
	}
}

func (e *Engine) setPodNameIdx(k podNameKey, uid UIDKey) {
	e.podNameMu.Lock()
	if e.podNameIdx != nil {
		e.podNameIdx[k] = uid
	}
	e.podNameMu.Unlock()
}

func (e *Engine) removePodNameIdx(k podNameKey, uid UIDKey) {
	e.podNameMu.Lock()
	if e.podNameIdx != nil {
		if cur, ok := e.podNameIdx[k]; ok && cur == uid {
			delete(e.podNameIdx, k)
		}
	}
	e.podNameMu.Unlock()
}

func (st *engineStripe) setExtLocked(i int32, ext []ExtEntry) {
	if len(ext) == 0 {
		if st.ext != nil {
			delete(st.ext, i)
		}
		st.slots[i].Flags &^= flagExt
		return
	}
	if st.ext == nil {
		st.ext = make(map[int32][]ExtEntry)
	}
	st.ext[i] = ext
	st.slots[i].Flags |= flagExt
}

func (st *engineStripe) getExtLocked(i int32) []ExtEntry {
	if st.slots[i].Flags&flagExt == 0 {
		return nil
	}
	return st.ext[i]
}

// Observe applies the desired state of one resource at wall-clock second now and appends any
// windows sealed as a consequence to dst.
func (e *Engine) Observe(o *Observation, now int64, dst []Sealed) []Sealed {
	uidKey, canonical := ParseUIDKey(o.ID.UID)
	st := e.stripeFor(uidKey)
	floor := e.floor.Load()
	synced := e.synced.Load()
	syncedAt := e.syncedAt.Load()
	paused := e.paused.Load()

	st.mu.Lock()
	defer st.mu.Unlock()

	i, ok := st.index[uidKey]
	moved := false
	if ok && e.nsName(st.meta[i].nsID) != o.ID.Namespace {
		// Attribution moved to another tenant (e.g. Node tenant label change): close and reopen.
		dst = e.finishLocked(st, i, now, dst, false, false)
		ok, moved = false, true
	}
	end := int64(noEnd)
	if o.End != nil {
		end = max(CeilSec(*o.End), FloorSec(o.Start))
	}
	if !o.Active {
		if ok {
			dst = e.advanceLocked(st, i, min(now, end), dst)
			if s := &st.slots[i]; s.Flags&flagRunning != 0 {
				s.Flags = (s.Flags &^ flagRunning) | flagDirty
			}
			st.slots[i].Flags |= flagLive
			if end != noEnd {
				dst = e.finishLocked(st, i, end, dst, true, true)
			}
		}
		return dst
	}
	start := FloorSec(o.Start)
	rate, ext := o.Rate, o.Ext
	if !ok {
		// ROB-02: Never resurrect or double-seal an already-finished UID when a stale Update or
		// late Delete arrives; for non-terminal Forget->Observe re-matches, clamp begin >= prevEnd.
		var minBegin int64
		if rec, done := st.lookupFinishedLocked(uidKey); done {
			if rec.terminal {
				return dst
			}
			minBegin = max(rec.end, now)
		}
		begin := max(start, floor, minBegin)
		if moved || (synced && start < syncedAt) {
			begin = max(begin, now)
		}
		if end <= begin {
			return dst
		}
		i = st.allocLocked()
		flags := flagDirty | flagLive
		if !paused {
			flags |= flagRunning
		}
		ws := e.Align(begin)
		st.slots[i] = Slot{
			WinStart: ws, MarkOff: int32(begin - ws), First: -1,
			Rate: rate, Flags: flags,
		}
		e.setMetaLocked(st, i, o.ID, uidKey, canonical, o.Attr, true)
		st.setExtLocked(i, cloneExtRates(ext))
		st.index[uidKey] = i
	} else {
		s := &st.slots[i]
		// ROB-04: Resume restored checkpoints BEFORE applying rate changes so downtime usage
		// between the checkpoint watermark and restart is never dropped, while clamping to floor.
		if s.Flags&flagRunning == 0 && !paused {
			resume := now
			if s.Flags&flagRestored != 0 && s.Flags&flagLive == 0 {
				resume = max(max(s.mark(), start), floor)
			}
			if resume < end {
				if resume > s.mark() {
					dst = e.advanceLocked(st, i, resume, dst)
				}
				s.Flags |= flagRunning | flagDirty
			}
		}
		curMark := s.mark()
		if s.Rate != rate || !extRatesEqual(st.getExtLocked(i), ext) {
			dst = e.advanceLocked(st, i, max(min(now, end), curMark), dst)
			s.Rate = rate
			st.setExtLocked(i, mergeExtRates(st.getExtLocked(i), ext))
			s.Flags |= flagDirty
		}
		attr := st.meta[i].Attr
		if !attr.Equal(o.Attr) {
			attr = o.Attr
			s.Flags |= flagDirty
		}
		if st.meta[i].name != o.ID.Name || st.meta[i].Attr != attr {
			e.setMetaLocked(st, i, o.ID, uidKey, canonical, attr, false)
		}
		s.Flags |= flagLive
	}
	if end != noEnd {
		dst = e.finishLocked(st, i, end, dst, true, true)
	}
	return dst
}

// Forget closes the slot of uid at second t (resource no longer matched by the meter or deleted).
func (e *Engine) Forget(uid string, t int64, dst []Sealed) []Sealed {
	uidKey, _ := ParseUIDKey(uid)
	st := e.stripeFor(uidKey)
	st.mu.Lock()
	defer st.mu.Unlock()
	if i, ok := st.index[uidKey]; ok {
		dst = e.finishLocked(st, i, t, dst, true, false)
	}
	return dst
}

// Has reports whether uid is currently tracked in the engine.
func (e *Engine) Has(uid string) bool {
	uidKey, _ := ParseUIDKey(uid)
	st := e.stripeFor(uidKey)
	st.mu.RLock()
	_, ok := st.index[uidKey]
	st.mu.RUnlock()
	return ok
}

// Advance integrates every active slot up to now and seals each elapsed window boundary.
func (e *Engine) Advance(now int64, dst []Sealed) []Sealed {
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		for i := range len(st.slots) {
			dst = e.advanceLocked(st, int32(i), now, dst)
		}
		st.mu.Unlock()
	}
	return dst
}

// Checkpoint advances all active slots to now and appends open snapshots of dirty slots to cps.
// Elapsed windows are appended to seals.
func (e *Engine) Checkpoint(now int64, seals, cps []Sealed) ([]Sealed, []Sealed) {
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		for i := range len(st.slots) {
			idx := int32(i)
			seals = e.advanceLocked(st, idx, now, seals)
			sl := &st.slots[idx]
			if sl.Flags&flagDirty == 0 {
				continue
			}
			// Never emit a phantom 0-second checkpoint for a newly observed or paused slot.
			if sl.Active == 0 && sl.Flags&flagPersisted == 0 {
				continue
			}
			cps = append(cps, e.snapshotLocked(st, idx, false, false))
			sl.Flags = (sl.Flags &^ flagDirty) | flagPersisted
		}
		st.mu.Unlock()
	}
	return seals, cps
}

// MarkDirty re-marks uid dirty so the next Checkpoint retries persisting it.
func (e *Engine) MarkDirty(uid string) {
	uidKey, _ := ParseUIDKey(uid)
	st := e.stripeFor(uidKey)
	st.mu.Lock()
	if i, ok := st.index[uidKey]; ok {
		st.slots[i].Flags |= flagDirty
	}
	st.mu.Unlock()
}

// Restore loads an open checkpoint. The slot stays stopped until the live object is observed,
// at which point it resumes from its checkpoint watermark (clamped to floor).
func (e *Engine) Restore(cp *Sealed) {
	uidKey, canonical := ParseUIDKey(cp.ID.UID)
	st := e.stripeFor(uidKey)
	st.mu.Lock()
	defer st.mu.Unlock()
	if j, ok := st.index[uidKey]; ok {
		if st.slots[j].WinStart >= cp.WindowStart {
			return
		}
		e.releaseLocked(st, j)
	}
	i := st.allocLocked()
	mark := min(max(cp.Last, cp.WindowStart), cp.WindowStart+e.step)
	active := min(max(cp.Active, 0), e.step)
	firstOff := int32(-1)
	if active > 0 {
		firstSec := min(max(cp.First, cp.WindowStart), mark)
		firstOff = int32(firstSec - cp.WindowStart)
	}
	st.slots[i] = Slot{
		WinStart: cp.WindowStart,
		MarkOff:  int32(mark - cp.WindowStart),
		First:    firstOff,
		Active:   int32(active),
		Rate:     cp.Rate,
		Acc:      cp.Usage,
		Flags:    flagRestored | flagPersisted,
	}
	e.setMetaLocked(st, i, cp.ID, uidKey, canonical, cp.Attr, true)
	st.setExtLocked(i, append([]ExtEntry(nil), cp.Ext...))
	if cp.PeakSamples > 0 {
		if st.peaks == nil {
			st.peaks = make(map[int32]peakSample)
		}
		st.peaks[i] = peakSample{
			cpuMilli: cp.PeakCPU,
			memBytes: cp.PeakMem,
			samples:  cp.PeakSamples,
		}
	}
	st.index[uidKey] = i
}

// ReapUnseen closes restored slots whose live object was not observed during the initial sync,
// at their checkpoint watermark.
func (e *Engine) ReapUnseen(dst []Sealed) []Sealed {
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		for i := int32(len(st.slots)) - 1; i >= 0; i-- {
			sl := &st.slots[i]
			if sl.Flags&flagRestored != 0 && sl.Flags&flagLive == 0 {
				dst = e.finishLocked(st, i, sl.mark(), dst, true, true)
			}
		}
		st.mu.Unlock()
	}
	return dst
}

// SealNamespace closes every active slot in namespace ns at second t.
func (e *Engine) SealNamespace(ns string, t int64, dst []Sealed) []Sealed {
	nsID, ok := e.lookupNSID(ns)
	if !ok || nsID == 0 {
		return dst
	}
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		// Guard against ABA nsID recycling: once nsRef drops to 0 and nsID is reassigned to a
		// different namespace, zero slots remain for ns across all remaining stripes.
		if e.nsName(nsID) != ns {
			st.mu.Unlock()
			break
		}
		if st.nsCounts[nsID] > 0 {
			for i := int32(len(st.slots)) - 1; i >= 0; i-- {
				if st.meta[i].nsID == nsID {
					dst = e.finishLocked(st, i, t, dst, true, true)
				}
			}
		}
		st.mu.Unlock()
	}
	return dst
}

// SealAll closes every active slot at second t (meter deleted).
func (e *Engine) SealAll(t int64, dst []Sealed) []Sealed {
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		for i := int32(len(st.slots)) - 1; i >= 0; i-- {
			dst = e.finishLocked(st, i, t, dst, true, true)
		}
		st.mu.Unlock()
	}
	return dst
}

// Pause stops accrual of every slot at second t. Windows keep sealing at their normal boundary.
func (e *Engine) Pause(t int64, dst []Sealed) []Sealed {
	e.paused.Store(true)
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.Lock()
		for i := range len(st.slots) {
			idx := int32(i)
			dst = e.advanceLocked(st, idx, t, dst)
			if sl := &st.slots[idx]; sl.Flags&flagRunning != 0 {
				sl.Flags = (sl.Flags &^ flagRunning) | flagDirty
			}
		}
		st.mu.Unlock()
	}
	return dst
}

// Resume re-enables accrual; slots restart on their next observation.
func (e *Engine) Resume() { e.paused.Store(false) }

// Paused reports whether accrual is paused.
func (e *Engine) Paused() bool { return e.paused.Load() }

// RecordPeakByName records an optional observed peak for a Pod identified by (namespace, name),
// avoiding Kubernetes API Get calls in the metrics sampler. The name index is built lazily on
// first call so engines without peak observation pay zero memory overhead.
func (e *Engine) RecordPeakByName(ns, name string, cpuMilli, memBytes int64) {
	if !e.peakIndexActive.Load() {
		e.initPodNameIndex()
	}
	nsID, ok := e.lookupNSID(ns)
	if !ok || nsID == 0 {
		return
	}
	e.podNameMu.RLock()
	uidKey, found := e.podNameIdx[podNameKey{nsID: nsID, name: name}]
	e.podNameMu.RUnlock()
	if !found {
		return
	}
	st := e.stripeFor(uidKey)
	st.mu.Lock()
	if i, ok := st.index[uidKey]; ok && e.nsName(st.meta[i].nsID) == ns && st.meta[i].name == name {
		if st.peaks == nil {
			st.peaks = make(map[int32]peakSample)
		}
		p := st.peaks[i]
		if cpuMilli > p.cpuMilli {
			p.cpuMilli = cpuMilli
		}
		if memBytes > p.memBytes {
			p.memBytes = memBytes
		}
		if p.samples < math.MaxInt32 {
			p.samples++
		}
		st.peaks[i] = p
	}
	st.mu.Unlock()
}

func (e *Engine) initPodNameIndex() {
	e.peakInitOnce.Do(func() {
		e.podNameMu.Lock()
		e.podNameIdx = make(map[podNameKey]UIDKey, 256)
		e.peakIndexActive.Store(true)
		e.podNameMu.Unlock()

		// Scan stripes under st.mu.RLock -> podNameMu.Lock (matching setMetaLocked/releaseLocked
		// lock order) so concurrently added/removed Pods are never missed or leaked.
		for s := range e.stripes {
			st := &e.stripes[s]
			st.mu.RLock()
			e.podNameMu.Lock()
			for i := range st.meta {
				m := &st.meta[i]
				if e.typeOf(m.typ).kind == meteringv1alpha1.MeteredKindPod {
					k := podNameKey{nsID: m.nsID, name: m.name}
					if _, exists := e.podNameIdx[k]; !exists {
						e.podNameIdx[k] = m.uidKey
					}
				}
			}
			e.podNameMu.Unlock()
			st.mu.RUnlock()
		}
	})
}

// UIDs returns the tracked resource IDs of one kind (all kinds when kind is empty).
func (e *Engine) UIDs(kind meteringv1alpha1.MeteredResourceKind) []ResourceID {
	var out []ResourceID
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.RLock()
		for i := range st.meta {
			if kind == "" || e.typeOf(st.meta[i].typ).kind == kind {
				out = append(out, e.idOf(st, int32(i)))
			}
		}
		st.mu.RUnlock()
	}
	return out
}

// CollectWorkloadTotals lazily computes real-time cumulative resource-seconds per workload at
// wall-clock second now by summing each stripe's folded sealed windows and live slot integrals
// atomically under the same stripe read lock (preventing counter dips across seal boundaries).
func (e *Engine) CollectWorkloadTotals(now int64) (samples []WorkloadSeriesSample, overflows uint64) {
	acc := make(map[WorkloadSeriesKey]*WorkloadTotals, 64)
	getOrCreate := func(k WorkloadSeriesKey) *WorkloadTotals {
		dst, ok := acc[k]
		if !ok {
			if len(acc) >= maxEngineWorkloadSeries {
				k = WorkloadSeriesKey{
					Namespace:    overflowSeriesLabel,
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
		return dst
	}

	paused := e.paused.Load()
	for s := range e.stripes {
		st := &e.stripes[s]
		st.mu.RLock()
		overflows += st.workloadOverflw
		for k, v := range st.sealedWorkloads {
			dst := getOrCreate(k)
			dst.CPU = satAdd(dst.CPU, v.CPU)
			dst.Mem = satAdd(dst.Mem, v.Mem)
			dst.Eph = satAdd(dst.Eph, v.Eph)
			dst.Storage = satAdd(dst.Storage, v.Storage)
			dst.SnapshotStorage = satAdd(dst.SnapshotStorage, v.SnapshotStorage)
			for ek, ev := range v.Ext {
				addBoundedExt(dst, ek, ev)
			}
		}
		for idx := range st.slots {
			sl := &st.slots[idx]
			var dt int64
			if sl.Flags&flagRunning != 0 && !paused && now > sl.mark() {
				dt = now - sl.mark()
			}
			u := sl.Acc
			if dt > 0 {
				u.addScaled(sl.Rate, dt)
			}
			ext := st.getExtLocked(int32(idx))
			if u.IsZero() && len(ext) == 0 {
				continue
			}
			k := e.slotWorkloadKeyLocked(st, int32(idx))
			dst := getOrCreate(k)
			isSnap := e.typeOf(st.meta[idx].typ).kind == meteringv1alpha1.MeteredKindVolumeSnapshot
			addVecToWorkloadTotals(dst, u, isSnap)
			for j := range ext {
				val := ext[j].Acc
				if dt > 0 && ext[j].Rate > 0 {
					val = satAdd(val, satMul(ext[j].Rate, dt))
				}
				if val > 0 {
					addBoundedExt(dst, ext[j].Name, val)
				}
			}
		}
		st.mu.RUnlock()
	}
	out := make([]WorkloadSeriesSample, 0, len(acc))
	for k, v := range acc {
		out = append(out, WorkloadSeriesSample{Key: k, Totals: *v})
	}
	return out, overflows
}

func addBoundedExt(dst *WorkloadTotals, name string, val int64) {
	if val <= 0 {
		return
	}
	if dst.Ext == nil {
		dst.Ext = make(map[string]int64, 4)
	}
	if _, exists := dst.Ext[name]; !exists && len(dst.Ext) >= maxWorkloadExtKeys {
		name = overflowExtSeriesLabel
	}
	dst.Ext[name] = satAdd(dst.Ext[name], val)
}

func (e *Engine) slotWorkloadKeyLocked(st *engineStripe, i int32) WorkloadSeriesKey {
	m := &st.meta[i]
	ns := e.nsName(m.nsID)
	kind := string(e.typeOf(m.typ).kind)
	wk, wn := kind, standaloneWorkloadName
	if m.Attr != nil && m.Attr.Workload.Name != "" {
		w := m.Attr.Workload
		isSelf := false
		if w.Kind == kind && w.Name == m.name {
			if w.UID == "" {
				isSelf = true
			} else if wKey, _ := ParseUIDKey(w.UID); wKey == m.uidKey {
				isSelf = true
			}
		}
		if !isSelf {
			wk, wn = w.Kind, w.Name
		}
	}
	return WorkloadSeriesKey{Namespace: ns, WorkloadKind: wk, WorkloadName: wn}
}

func (e *Engine) foldSealedWorkloadLocked(st *engineStripe, i int32) {
	sl := &st.slots[i]
	ext := st.getExtLocked(i)
	if sl.Acc.IsZero() && len(ext) == 0 {
		return
	}
	k := e.slotWorkloadKeyLocked(st, i)
	isSnap := e.typeOf(st.meta[i].typ).kind == meteringv1alpha1.MeteredKindVolumeSnapshot

	dst, ok := st.sealedWorkloads[k]
	if !ok {
		if len(st.sealedWorkloads) >= maxEngineWorkloadSeries/numEngineStripes+1 {
			st.workloadOverflw++
			k = WorkloadSeriesKey{
				Namespace:    overflowSeriesLabel,
				WorkloadKind: overflowSeriesLabel,
				WorkloadName: overflowSeriesLabel,
			}
			dst = st.sealedWorkloads[k]
		}
		if dst == nil {
			dst = &WorkloadTotals{}
			st.sealedWorkloads[k] = dst
		}
	}
	addVecToWorkloadTotals(dst, sl.Acc, isSnap)
	for j := range ext {
		addBoundedExt(dst, ext[j].Name, ext[j].Acc)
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

func (st *engineStripe) allocLocked() int32 {
	st.slots = append(st.slots, Slot{})
	st.meta = append(st.meta, slotMeta{})
	return int32(len(st.slots) - 1)
}

func (e *Engine) releaseLocked(st *engineStripe, i int32) {
	m := &st.meta[i]
	kind := e.typeOf(m.typ).kind
	st.kindCounts[kindOrd(kind)]--
	if m.nsID != 0 {
		if st.nsCounts[m.nsID]--; st.nsCounts[m.nsID] <= 0 {
			delete(st.nsCounts, m.nsID)
		}
		e.releaseNS(m.nsID)
	}
	if e.peakIndexActive.Load() && kind == meteringv1alpha1.MeteredKindPod {
		e.removePodNameIdx(podNameKey{nsID: m.nsID, name: m.name}, m.uidKey)
	}
	delete(st.index, m.uidKey)
	if st.ext != nil {
		delete(st.ext, i)
	}
	if st.peaks != nil {
		delete(st.peaks, i)
	}
	if st.rawUIDs != nil {
		delete(st.rawUIDs, i)
	}

	last := int32(len(st.slots) - 1)
	if i < last {
		st.slots[i] = st.slots[last]
		st.meta[i] = st.meta[last]
		st.index[st.meta[i].uidKey] = i
		if st.slots[i].Flags&flagExt != 0 && st.ext != nil {
			st.ext[i] = st.ext[last]
			delete(st.ext, last)
		}
		if st.peaks != nil {
			if p, ok := st.peaks[last]; ok {
				st.peaks[i] = p
				delete(st.peaks, last)
			}
		}
		if !st.meta[i].canonicalUID && st.rawUIDs != nil {
			if raw, ok := st.rawUIDs[last]; ok {
				st.rawUIDs[i] = raw
				delete(st.rawUIDs, last)
			}
		}
	}
	st.slots[last] = Slot{}
	st.meta[last] = slotMeta{}
	st.slots = st.slots[:last]
	st.meta = st.meta[:last]

	// Reclaim high-water memory once active occupancy drops below 25%.
	if cap(st.slots) > 256 && len(st.slots) < cap(st.slots)/4 {
		newCap := max(len(st.slots)*2, 64)
		ns := make([]Slot, len(st.slots), newCap)
		copy(ns, st.slots)
		st.slots = ns
		nm := make([]slotMeta, len(st.meta), newCap)
		copy(nm, st.meta)
		st.meta = nm
	}
}

// settleLocked integrates slot i up to t, which must not cross the current window end.
func (st *engineStripe) settleLocked(i int32, t int64) {
	s := &st.slots[i]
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
		ext := st.getExtLocked(i)
		for k := range ext {
			ext[k].Acc = satAdd(ext[k].Acc, satMul(ext[k].Rate, dt))
		}
	}
	s.setMark(t)
}

// advanceLocked integrates slot i up to t, sealing each window boundary crossed on the way.
func (e *Engine) advanceLocked(st *engineStripe, i int32, t int64, dst []Sealed) []Sealed {
	s := &st.slots[i]
	for {
		b := s.WinStart + e.step
		if t < b {
			st.settleLocked(i, t)
			return dst
		}
		st.settleLocked(i, b)
		if s.Active > 0 || s.Flags&flagPersisted != 0 {
			dst = append(dst, e.snapshotLocked(st, i, true, false))
		}
		if s.Active > 0 {
			e.foldSealedWorkloadLocked(st, i)
		}
		s.WinStart, s.MarkOff, s.Acc, s.Active, s.First = b, 0, Vec{}, 0, -1
		if st.peaks != nil {
			delete(st.peaks, i)
		}
		if ext := st.getExtLocked(i); len(ext) > 0 {
			kept := ext[:0]
			for k := range ext {
				if ext[k].Rate > 0 {
					ext[k].Acc = 0
					kept = append(kept, ext[k])
				}
			}
			st.setExtLocked(i, kept)
		}
		s.Flags &^= flagPersisted | flagDirty
		if s.Flags&flagRunning == 0 && t >= b+e.step {
			ws := e.Align(t)
			s.WinStart = ws
			s.MarkOff = 0
		}
	}
}

// finishLocked integrates slot i up to end, seals its final partial window and releases it.
func (e *Engine) finishLocked(
	st *engineStripe, i int32, end int64, dst []Sealed, recordFinished, terminal bool,
) []Sealed {
	s := &st.slots[i]
	uidKey := st.meta[i].uidKey
	end = max(end, s.mark())
	dst = e.advanceLocked(st, i, end, dst)
	s.Flags &^= flagRunning
	if s.Active > 0 || s.Flags&flagPersisted != 0 {
		dst = append(dst, e.snapshotLocked(st, i, true, true))
	}
	if s.Active > 0 {
		e.foldSealedWorkloadLocked(st, i)
	}
	e.releaseLocked(st, i)
	if recordFinished {
		st.markFinishedLocked(uidKey, end, terminal)
	}
	return dst
}

func (e *Engine) snapshotLocked(st *engineStripe, i int32, final, ended bool) Sealed {
	s := &st.slots[i]
	curMark := s.mark()
	out := Sealed{
		ID:          e.idOf(st, i),
		Attr:        st.meta[i].Attr,
		WindowStart: s.WinStart,
		WindowEnd:   s.WinStart + e.step,
		First:       s.WinStart + int64(s.First),
		Last:        curMark,
		Active:      int64(s.Active),
		Ended:       ended,
		Final:       final,
		Persisted:   s.Flags&flagPersisted != 0,
		Usage:       s.Acc,
		Rate:        s.Rate,
	}
	if st.peaks != nil {
		if p, ok := st.peaks[i]; ok {
			out.PeakCPU, out.PeakMem, out.PeakSamples = p.cpuMilli, p.memBytes, p.samples
		}
	}
	if s.First < 0 {
		out.First = min(curMark, out.WindowEnd)
	}
	if ext := st.getExtLocked(i); len(ext) > 0 {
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
			v.CPU = satAdd(v.CPU, SafeMilliValue(q))
		case corev1.ResourceMemory:
			v.Mem = satAdd(v.Mem, SafeValue(q))
		case corev1.ResourceEphemeralStorage:
			v.Eph = satAdd(v.Eph, SafeValue(q))
		case corev1.ResourceStorage:
			switch kind {
			case meteringv1alpha1.MeteredKindPVC, meteringv1alpha1.MeteredKindResourceQuota,
				meteringv1alpha1.MeteredKindVolumeSnapshot:
				v.Storage = satAdd(v.Storage, SafeValue(q))
			default:
				v.Eph = satAdd(v.Eph, SafeValue(q))
			}
		default:
			if rate := SafeValue(q); rate > 0 {
				ext = append(ext, ExtEntry{Name: string(name), Rate: rate})
			}
		}
	}
	if len(ext) > 1 {
		slices.SortFunc(ext, func(a, b ExtEntry) int { return strings.Compare(a.Name, b.Name) })
	}
	return v, ext
}

// cloneExtRates copies caller-provided extended rates with Acc zeroed so Engine never aliases
// caller-owned slices or imports stale accumulators.
func cloneExtRates(in []ExtEntry) []ExtEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]ExtEntry, 0, len(in))
	for _, x := range in {
		if x.Rate > 0 {
			out = append(out, ExtEntry{Name: x.Name, Rate: x.Rate})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// extRatesEqual compares sorted extended rate slices in O(E) without nested loops.
func extRatesEqual(cur, want []ExtEntry) bool {
	ci, wi := 0, 0
	for ci < len(cur) && wi < len(want) {
		if cur[ci].Rate == 0 {
			ci++
			continue
		}
		if cur[ci].Name != want[wi].Name || cur[ci].Rate != want[wi].Rate {
			return false
		}
		ci++
		wi++
	}
	for ci < len(cur) {
		if cur[ci].Rate != 0 {
			return false
		}
		ci++
	}
	return wi == len(want)
}

// mergeExtRates applies new sorted rates while keeping accumulators of resources that disappeared,
// preserving sorted Name order for O(E) comparisons.
func mergeExtRates(cur, want []ExtEntry) []ExtEntry {
	out := make([]ExtEntry, 0, len(cur)+len(want))
	ci, wi := 0, 0
	for ci < len(cur) && wi < len(want) {
		cmpName := strings.Compare(cur[ci].Name, want[wi].Name)
		switch {
		case cmpName < 0:
			if cur[ci].Acc > 0 {
				c := cur[ci]
				c.Rate = 0
				out = append(out, c)
			}
			ci++
		case cmpName > 0:
			if want[wi].Rate > 0 {
				out = append(out, ExtEntry{Name: want[wi].Name, Rate: want[wi].Rate})
			}
			wi++
		default:
			out = append(out, ExtEntry{Name: want[wi].Name, Rate: want[wi].Rate, Acc: cur[ci].Acc})
			ci++
			wi++
		}
	}
	for ; ci < len(cur); ci++ {
		if cur[ci].Acc > 0 {
			c := cur[ci]
			c.Rate = 0
			out = append(out, c)
		}
	}
	for ; wi < len(want); wi++ {
		if want[wi].Rate > 0 {
			out = append(out, ExtEntry{Name: want[wi].Name, Rate: want[wi].Rate})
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

// SealedFromStatus rebuilds an open checkpoint from a persisted ResourceUsage, including observed peaks.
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
			Storage: satAdd(u.Status.Usage.StorageByteSeconds, u.Status.Usage.SnapshotStorageByteSeconds),
		},
	}
	if p := u.Status.ObservedPeak; p != nil && p.SampleCount > 0 {
		cp.PeakCPU, cp.PeakMem, cp.PeakSamples = p.CPUMillicores, p.MemoryBytes, p.SampleCount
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
	if len(cp.Ext) > 1 {
		slices.SortFunc(cp.Ext, func(a, b ExtEntry) int { return strings.Compare(a.Name, b.Name) })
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
