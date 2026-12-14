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

// Package controller wires the in-memory metering engine to Kubernetes: a ResourceMeter controller,
// a single typed resource controller with per-kind adapters, the ledger writer, the export flusher,
// the boundary timer and the TTL/export-retry garbage collector.
package controller

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages;resourceusagesummaries,verbs=get;list;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status;resourceusagesummaries/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;pods;persistentvolumeclaims;nodes;services;resourcequotas,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=replicasets;deployments;statefulsets;daemonsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs;cronjobs,verbs=get
// +kubebuilder:rbac:groups=resource.k8s.io,resources=resourceclaims,verbs=get
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshots,verbs=get;list;watch
// +kubebuilder:rbac:groups="",namespace=metering-system,resources=secrets,verbs=get

const (
	defaultCheckpointInterval    = 30 * time.Second
	defaultExportQueueSize       = 100000
	defaultMaxSummaryGroupsPerNS = 500
	defaultPeakSampleInterval    = 60 * time.Second
	maxBackfill                  = 24 * time.Hour
	maxAttrGenEntries            = 100000
	forbiddenEventCooldown       = 10 * time.Minute
)

// Options configures the metering runtime.
type Options struct {
	ClusterName                string
	Workers                    int
	ShardIndex                 int
	ShardTotal                 int
	SubshardNamespaces         string
	ControllerNamespace        string
	ExportPolicy               exporter.Policy
	ExportBatchSize            int
	ExportFlushInterval        time.Duration
	ExportQueueSize            int
	ExportSpillDir             string
	ExportSpillMaxBytes        int64
	MaxSummaryGroupsPerNS      int
	EnablePeakUsageObservation bool
	PeakSampleInterval         time.Duration
	GCInterval                 time.Duration
	CheckpointInterval         time.Duration
	// Clock returns the current time (injectable for tests).
	Clock func() time.Time
	// SecretResolver overrides the default controller-namespace Secret resolver.
	SecretResolver exporter.SecretResolverFunc
	// DisableTimer disables the internal boundary/checkpoint timer (tests drive Tick directly).
	DisableTimer bool
}

type winKey struct{ start, end int64 }

// Metering is the shared runtime state of all metering controllers.
type Metering struct {
	opts      Options
	client    client.Client
	reader    client.Reader
	recorder  events.EventRecorder
	resolver  *metering.WorkloadResolver
	draCache  *metering.LookupCache[[]metering.DRAClaimAllocation]
	pvCache   *metering.LookupCache[time.Time]
	secrets   exporter.SecretResolverFunc
	startedAt time.Time
	protected []string
	subshard  map[string]struct{}

	mu     sync.RWMutex
	meters map[string]*meterState

	forbiddenMu   sync.Mutex
	forbiddenSent map[string]time.Time

	nsAnnMu   sync.RWMutex
	nsLiveAnn map[string]map[string]string

	deleted   *metering.Tombstones[resKey, client.Object]
	firstSeen *metering.FirstSeen
	exportQ   chan exportItem
	spill     *exporter.SpilloverWAL
	spillMu   sync.Mutex
	spillBuf  []exporter.SpillEntry
	vsEnabled atomic.Bool
	gwEnabled atomic.Bool
}

// meterState is the in-memory runtime of one ResourceMeter.
type meterState struct {
	name   string
	engine *metering.Engine

	mu          sync.Mutex
	meter       *meteringv1alpha1.ResourceMeter
	gen         int64
	nsSel       labels.Selector
	objSel      labels.Selector
	nodeSel     labels.Selector
	sinks       []exporter.Sink
	sinkErr     error
	settled     time.Time
	lastCP      time.Time
	ready       bool
	attrsCurr   map[string]*metering.Attribution
	attrsPrev   map[string]*metering.Attribution
	pending     map[string]metering.RollupContribution
	nsGroups    map[int64]map[string]map[string]struct{} // bucketUnix -> ns -> set of summary names
	manifestAcc map[winKey]*exporter.ManifestAccumulator
}

func (s *meterState) spec() *meteringv1alpha1.ResourceMeter {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meter
}

// intern deduplicates attributions using a generational two-level cache (SEC-07) so label churn
// in one tenant never triggers a full-cache clear spike across other tenants.
func (s *meterState) intern(a *metering.Attribution) *metering.Attribution {
	k := a.Key()
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.attrsCurr[k]; ok {
		return cur
	}
	if s.attrsPrev != nil {
		if prev, ok := s.attrsPrev[k]; ok {
			if len(s.attrsCurr) >= maxAttrGenEntries {
				s.attrsPrev = s.attrsCurr
				s.attrsCurr = make(map[string]*metering.Attribution, 1024)
			}
			s.attrsCurr[k] = prev
			return prev
		}
	}
	if len(s.attrsCurr) >= maxAttrGenEntries {
		s.attrsPrev = s.attrsCurr
		s.attrsCurr = make(map[string]*metering.Attribution, 1024)
	}
	s.attrsCurr[k] = a
	return a
}

// recordManifestUsage records one sealed window into the per-window manifest accumulator (BUG-01)
// so both mid-window lifecycle terminations and boundary seals are accounted for.
func (s *meterState) recordManifestUsage(wsSec, weSec int64, rec exporter.ExportRecord) {
	k := winKey{start: wsSec, end: weSec}
	s.mu.Lock()
	if s.manifestAcc == nil {
		s.manifestAcc = make(map[winKey]*exporter.ManifestAccumulator)
	}
	acc := s.manifestAcc[k]
	if acc == nil {
		acc = exporter.NewManifestAccumulator(time.Unix(wsSec, 0).UTC(), time.Unix(weSec, 0).UTC())
		s.manifestAcc[k] = acc
	}
	s.mu.Unlock()
	acc.Add(rec)
}

// New creates the metering runtime.
func New(mgr manager.Manager, opts Options) *Metering {
	prommetrics.RegisterMetrics(ctrlmetrics.Registry)
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.Workers <= 0 {
		opts.Workers = 4
	}
	if opts.ShardTotal <= 0 {
		opts.ShardTotal = 1
	}
	if opts.ShardIndex < 0 {
		opts.ShardIndex = 0
	}
	if opts.CheckpointInterval <= 0 {
		opts.CheckpointInterval = defaultCheckpointInterval
	}
	if opts.ExportBatchSize <= 0 {
		opts.ExportBatchSize = 5000
	}
	if opts.ExportFlushInterval <= 0 {
		opts.ExportFlushInterval = 2 * time.Second
	}
	if opts.ExportQueueSize <= 0 {
		opts.ExportQueueSize = defaultExportQueueSize
	}
	if opts.GCInterval <= 0 {
		opts.GCInterval = 15 * time.Minute
	}
	if opts.MaxSummaryGroupsPerNS <= 0 {
		opts.MaxSummaryGroupsPerNS = defaultMaxSummaryGroupsPerNS
	}
	if opts.PeakSampleInterval <= 0 {
		opts.PeakSampleInterval = defaultPeakSampleInterval
	}
	if opts.ControllerNamespace == "" {
		opts.ControllerNamespace = "metering-system"
	}
	spill, err := exporter.NewSpilloverWAL(opts.ExportSpillDir, opts.ExportSpillMaxBytes, func(n int) {
		prommetrics.ExportSpillDroppedTotal.Add(float64(n))
	})
	if err != nil {
		ctrl.Log.WithName("setup").Error(err, "failed to initialize export spillover WAL; spillover disabled",
			"dir", opts.ExportSpillDir)
	}
	m := &Metering{
		opts:          opts,
		client:        mgr.GetClient(),
		reader:        mgr.GetAPIReader(),
		recorder:      mgr.GetEventRecorder("metering-controller"),
		resolver:      metering.NewWorkloadResolver(),
		draCache:      metering.NewLookupCache[[]metering.DRAClaimAllocation](time.Minute, 16384),
		pvCache:       metering.NewLookupCache[time.Time](10*time.Minute, 16384),
		meters:        make(map[string]*meterState),
		forbiddenSent: make(map[string]time.Time),
		nsLiveAnn:     make(map[string]map[string]string),
		deleted: metering.NewTombstones[resKey, client.Object](100000,
			func(k resKey) { prommetrics.RecordDeletedBufferEviction(string(k.Kind)) }),
		firstSeen: metering.NewFirstSeen(),
		exportQ:   make(chan exportItem, opts.ExportQueueSize),
		spill:     spill,
		protected: append(slices.Clone(meteringv1alpha1.ProtectedSystemNamespaces), opts.ControllerNamespace),
		subshard:  metering.ParseSubshardNamespaces(opts.SubshardNamespaces),
	}
	if spill != nil {
		prommetrics.ExportSpillBytesGauge.Set(float64(spill.Bytes()))
	}
	m.secrets = opts.SecretResolver
	if m.secrets == nil {
		m.secrets = exporter.NewCachingSecretResolver(m.fetchSecret, 30*time.Second)
	}
	prommetrics.DefaultUsageCollector.SetProvider(m.liveEngineViews)
	return m
}

func (m *Metering) liveEngineViews() []prommetrics.MeterEngineView {
	nowSec := metering.FloorSec(m.now())
	states := m.readyStates()
	views := make([]prommetrics.MeterEngineView, 0, len(states))
	for _, s := range states {
		meter := s.spec()
		if meter == nil || meter.Spec.Paused || meter.Spec.DryRun {
			continue
		}
		views = append(views, prommetrics.MeterEngineView{
			Cluster: m.opts.ClusterName,
			Meter:   s.name,
			NowSec:  nowSec,
			Engine:  s.engine,
		})
	}
	return views
}

// SetupWithManager registers every controller and runnable with the manager.
func (m *Metering) SetupWithManager(mgr manager.Manager) error {
	m.startedAt = m.now()
	if err := m.setupMeterController(mgr); err != nil {
		return err
	}
	if err := m.setupResourceController(mgr); err != nil {
		return err
	}
	return mgr.Add(&leaderRunnable{m: m})
}

func (m *Metering) now() time.Time { return m.opts.Clock().UTC() }

func (m *Metering) objectGetter() metering.ObjectGetter {
	return func(ctx context.Context, key types.NamespacedName, obj runtime.Object) error {
		return m.reader.Get(ctx, key, obj.(client.Object))
	}
}

// ownsNamespace reports whether this shard owns tenant namespace ns under whole-namespace hashing.
func (m *Metering) ownsNamespace(ns string) bool {
	if ns == "" || slices.Contains(m.protected, ns) {
		return false
	}
	if m.opts.ShardTotal <= 1 {
		return true
	}
	return metering.ShardFor(ns, "", "", m.opts.ShardTotal, nil) == m.opts.ShardIndex
}

// ownsObject reports whether this shard owns an object of kind in tenant namespace ns.
// Oversized Namespaces configured in --subshard-namespaces distribute objects across all shards.
func (m *Metering) ownsObject(kind meteringv1alpha1.MeteredResourceKind, ns, name string) bool {
	if ns == "" || slices.Contains(m.protected, ns) {
		return false
	}
	if m.opts.ShardTotal <= 1 {
		return true
	}
	return metering.ShardFor(ns, kind, name, m.opts.ShardTotal, m.subshard) == m.opts.ShardIndex
}

// participatesInNamespace reports whether this shard tracks any object in ns (either whole-NS owner
// or object-level sub-sharded participant).
func (m *Metering) participatesInNamespace(ns string) bool {
	if ns == "" || slices.Contains(m.protected, ns) {
		return false
	}
	if m.opts.ShardTotal <= 1 {
		return true
	}
	if metering.IsSubshardedNamespace(ns, m.opts.ShardTotal, m.subshard) {
		return true
	}
	return m.ownsNamespace(ns)
}

func (m *Metering) state(name string) *meterState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.meters[name]
}

func (m *Metering) readyStates() []*meterState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*meterState, 0, len(m.meters))
	for _, s := range m.meters {
		s.mu.Lock()
		ok := s.ready
		s.mu.Unlock()
		if ok {
			out = append(out, s)
		}
	}
	return out
}

// Tick runs one boundary/checkpoint pass for every meter (driven by the timer or by tests).
func (m *Metering) Tick(ctx context.Context) {
	now := m.now()
	for _, s := range m.readyStates() {
		m.tickMeter(ctx, s, now)
	}
}

func (m *Metering) tickMeter(ctx context.Context, s *meterState, now time.Time) {
	if !s.engine.Synced() {
		return
	}
	nowSec := metering.FloorSec(now)
	boundary := time.Unix(s.engine.Align(nowSec), 0).UTC()
	s.mu.Lock()
	due := boundary.After(s.settled)
	cpDue := now.Sub(s.lastCP) >= m.opts.CheckpointInterval
	s.mu.Unlock()
	if due {
		start := time.Now()
		seals := s.engine.Advance(nowSec, nil)
		prommetrics.EngineSealDurationSeconds.WithLabelValues(metering.SanitizeLabelValue(s.name)).
			Observe(time.Since(start).Seconds())
		if err := m.handleSeals(ctx, s, seals); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "sealing windows failed", "meter", s.name)
			return
		}
		if err := m.foldRollup(ctx, s, boundary); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "rollup failed", "meter", s.name)
			return
		}
		m.emitWindowManifests(s, boundary, now)
		if err := m.persistSettled(ctx, s, boundary); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "persisting settled watermark failed", "meter", s.name)
			return
		}
	}
	if due || cpDue {
		m.checkpoint(ctx, s, now)
	}
}

// leaderRunnable drives the boundary timer, the export flusher, the GC loop and the shutdown
// checkpoint. It runs only on the elected leader and finishes before the lease is released.
type leaderRunnable struct{ m *Metering }

func (r *leaderRunnable) NeedLeaderElection() bool { return true }

func (r *leaderRunnable) Start(ctx context.Context) error {
	m := r.m
	var wg sync.WaitGroup
	flushCtx, stopFlush := context.WithCancel(context.WithoutCancel(ctx))
	wg.Go(func() { m.runExportFlusher(flushCtx) })
	wg.Go(func() { m.runGC(ctx) })
	if m.opts.EnablePeakUsageObservation {
		wg.Go(func() { m.runPeakObserver(ctx) })
	}
	if !m.opts.DisableTimer {
		t := time.NewTicker(time.Second)
		defer t.Stop()
	loop:
		for {
			select {
			case <-ctx.Done():
				break loop
			case <-t.C:
				m.Tick(ctx)
			}
		}
	} else {
		<-ctx.Done()
	}
	// Shutdown: flush dirty checkpoints, drain pending exports, then close sink connections.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	m.Shutdown(shutdownCtx)
	stopFlush()
	wg.Wait()
	m.CloseAllSinks()
	return nil
}

// Shutdown persists the open checkpoints of every dirty slot and flushes buffered spillover entries.
func (m *Metering) Shutdown(ctx context.Context) {
	now := m.now()
	for _, s := range m.readyStates() {
		s.mu.Lock()
		s.lastCP = time.Time{}
		s.mu.Unlock()
		m.checkpoint(ctx, s, now)
	}
	m.flushSpillBuffer()
}

// CloseAllSinks closes every active export sink (called after the export flusher finishes draining).
func (m *Metering) CloseAllSinks() {
	m.mu.RLock()
	states := make([]*meterState, 0, len(m.meters))
	for _, s := range m.meters {
		states = append(states, s)
	}
	m.mu.RUnlock()
	for _, s := range states {
		s.mu.Lock()
		closeSinks(s.sinks)
		s.sinks = nil
		s.mu.Unlock()
	}
}

func closeSinks(sinks []exporter.Sink) {
	for _, sink := range sinks {
		if c, ok := sink.(interface{ Close() }); ok {
			c.Close()
		}
	}
}
