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
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	maxOwnerClimbDepth = 5
	maxOwnerCacheSize  = 16384
	// negativeOwnerTTL bounds how long Forbidden/NotFound/mismatch owner lookups are cached.
	negativeOwnerTTL = 10 * time.Minute
	// positiveOwnerTTL ensures workload label/annotation mutations are picked up without restarts.
	positiveOwnerTTL      = 15 * time.Minute
	ownerSingleflightTime = 10 * time.Second
)

type ownerCacheKey struct {
	namespace  string
	apiVersion string
	kind       string
	name       string
	uid        types.UID
}

type visitKey struct {
	apiVersion string
	kind       string
	name       string
}

type parentEntry struct {
	exp            time.Time
	parent         *metav1.OwnerReference
	labels         map[string]string
	annotations    map[string]string
	forbiddenOwner *metav1.OwnerReference
	rejected       bool // true when UID mismatch or cross-namespace/cluster-scoped owner was blocked
}

type resolvedChainEntry struct {
	exp            time.Time
	workloadRef    meteringv1alpha1.ObjectReference
	chain          []meteringv1alpha1.ObjectReference
	labels         map[string]string
	annotations    map[string]string
	forbiddenOwner *metav1.OwnerReference
}

type parentFlight struct {
	done  chan struct{}
	entry parentEntry
	ok    bool
}

// ResolvedWorkload carries the resolved root WorkloadRef, intermediate OwnerChain,
// sanitized root workload metadata, and any ForbiddenOwner encountered during traversal.
type ResolvedWorkload struct {
	WorkloadRef    meteringv1alpha1.ObjectReference
	OwnerChain     []meteringv1alpha1.ObjectReference
	Labels         map[string]string
	Annotations    map[string]string
	ForbiddenOwner *metav1.OwnerReference
}

// WorkloadResolver resolves the top-level root workload of a Kubernetes object by
// walking metadata.ownerReferences via PartialObjectMetadata with bounded generational caching
// and singleflight deduplication.
type WorkloadResolver struct {
	mu           sync.RWMutex
	parentCurr   map[ownerCacheKey]parentEntry
	parentPrev   map[ownerCacheKey]parentEntry
	resolvedCurr map[ownerCacheKey]resolvedChainEntry
	resolvedPrev map[ownerCacheKey]resolvedChainEntry
	gen          atomic.Uint64

	flightMu sync.Mutex
	flights  map[ownerCacheKey]*parentFlight
}

// NewWorkloadResolver constructs an initialized WorkloadResolver.
func NewWorkloadResolver() *WorkloadResolver {
	return &WorkloadResolver{
		parentCurr:   make(map[ownerCacheKey]parentEntry),
		resolvedCurr: make(map[ownerCacheKey]resolvedChainEntry),
		flights:      make(map[ownerCacheKey]*parentFlight),
	}
}

// Invalidate drops cached owner metadata (e.g. after hot-widening the annotation whitelist).
func (r *WorkloadResolver) Invalidate() {
	r.gen.Add(1)
	r.mu.Lock()
	clear(r.parentCurr)
	r.parentPrev = nil
	clear(r.resolvedCurr)
	r.resolvedPrev = nil
	r.mu.Unlock()
}

// ResolveWithMetadata walks ownerReferences up to maxOwnerClimbDepth and returns the
// resolved root workload, owner chain, sanitized root labels/annotations, and any
// ForbiddenOwner that stopped traversal.
func (r *WorkloadResolver) ResolveWithMetadata(
	ctx context.Context,
	get ObjectGetter,
	namespace string,
	selfRef meteringv1alpha1.ObjectReference,
	owners []metav1.OwnerReference,
) ResolvedWorkload {
	cur := pickControllerOwner(owners)
	if isInvalidOwnerRef(cur) {
		return ResolvedWorkload{WorkloadRef: selfRef}
	}

	canCache := get != nil && namespace != "" && cur.UID != ""
	var rootKey ownerCacheKey
	if canCache {
		rootKey = makeOwnerCacheKey(namespace, cur)
		if cached, ok := r.lookupResolved(rootKey); ok {
			return ResolvedWorkload{
				WorkloadRef:    cached.workloadRef,
				OwnerChain:     slices.Clone(cached.chain),
				Labels:         maps.Clone(cached.labels),
				Annotations:    maps.Clone(cached.annotations),
				ForbiddenOwner: cloneOwnerRef(cached.forbiddenOwner),
			}
		}
	}

	startGen := r.gen.Load()
	var seen [maxOwnerClimbDepth]visitKey
	seenCount := 0
	chain := make([]meteringv1alpha1.ObjectReference, 0, 2)
	cacheable := canCache
	var rootLabels, rootAnnotations map[string]string
	var forbiddenOwner *metav1.OwnerReference
	var minExp time.Time

	for depth := 0; cur != nil && depth < maxOwnerClimbDepth; depth++ {
		if isInvalidOwnerRef(cur) {
			break
		}
		vk := visitKey{apiVersion: cur.APIVersion, kind: cur.Kind, name: cur.Name}
		if slices.Contains(seen[:seenCount], vk) {
			break
		}
		seen[seenCount] = vk
		seenCount++

		if get == nil || namespace == "" {
			chain = append(chain, meteringv1alpha1.ObjectReference{
				APIVersion: cur.APIVersion,
				Kind:       cur.Kind,
				Name:       cur.Name,
				UID:        string(cur.UID),
			})
			rootLabels = nil
			rootAnnotations = nil
			break
		}
		entry, stepCacheable := r.lookupParentOwner(ctx, get, namespace, cur)
		if !stepCacheable {
			cacheable = false
		}
		if !entry.exp.IsZero() && (minExp.IsZero() || entry.exp.Before(minExp)) {
			minExp = entry.exp
		}
		if entry.rejected {
			// Spoofed UID or cross-namespace/cluster-scoped target: stop before trusting cur.
			break
		}
		chain = append(chain, meteringv1alpha1.ObjectReference{
			APIVersion: cur.APIVersion,
			Kind:       cur.Kind,
			Name:       cur.Name,
			UID:        string(cur.UID),
		})
		rootLabels = entry.labels
		rootAnnotations = entry.annotations
		if entry.forbiddenOwner != nil {
			forbiddenOwner = entry.forbiddenOwner
		}
		cur = entry.parent
	}

	if len(chain) == 0 {
		return ResolvedWorkload{WorkloadRef: selfRef}
	}
	workloadRef := chain[len(chain)-1]
	if cacheable && r.gen.Load() == startGen {
		if minExp.IsZero() {
			minExp = time.Now().Add(positiveOwnerTTL)
		}
		r.storeResolved(rootKey, resolvedChainEntry{
			exp:            minExp,
			workloadRef:    workloadRef,
			chain:          slices.Clone(chain),
			labels:         maps.Clone(rootLabels),
			annotations:    maps.Clone(rootAnnotations),
			forbiddenOwner: cloneOwnerRef(forbiddenOwner),
		})
	}
	return ResolvedWorkload{
		WorkloadRef:    workloadRef,
		OwnerChain:     chain,
		Labels:         maps.Clone(rootLabels),
		Annotations:    maps.Clone(rootAnnotations),
		ForbiddenOwner: cloneOwnerRef(forbiddenOwner),
	}
}

func (r *WorkloadResolver) lookupParentOwner(
	ctx context.Context,
	get ObjectGetter,
	namespace string,
	owner *metav1.OwnerReference,
) (parentEntry, bool) {
	cacheKey := makeOwnerCacheKey(namespace, owner)
	if owner.UID != "" {
		if cached, ok := r.lookupParent(cacheKey); ok {
			return cached, true
		}
	}

	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil || owner.Kind == "" || owner.Name == "" {
		return parentEntry{rejected: true}, false
	}

	if owner.UID != "" {
		return r.lookupParentSingleflight(ctx, cacheKey, gv, get, namespace, owner)
	}
	return r.fetchParentOwner(ctx, cacheKey, gv, get, namespace, owner)
}

func (r *WorkloadResolver) lookupParentSingleflight(
	ctx context.Context,
	cacheKey ownerCacheKey,
	gv schema.GroupVersion,
	get ObjectGetter,
	namespace string,
	owner *metav1.OwnerReference,
) (parentEntry, bool) {
	r.flightMu.Lock()
	if fl, active := r.flights[cacheKey]; active {
		r.flightMu.Unlock()
		select {
		case <-fl.done:
			return fl.entry, fl.ok
		case <-ctx.Done():
			return parentEntry{}, false
		}
	}
	fl := &parentFlight{done: make(chan struct{})}
	r.flights[cacheKey] = fl
	r.flightMu.Unlock()

	// Detach from leader cancellation with a bounded timeout so one canceled caller never aborts
	// coalesced healthy followers, and always clean up the flight on panic.
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ownerSingleflightTime)
	defer cancel()
	defer func() {
		r.flightMu.Lock()
		delete(r.flights, cacheKey)
		r.flightMu.Unlock()
		close(fl.done)
	}()

	entry, ok := r.fetchParentOwner(fetchCtx, cacheKey, gv, get, namespace, owner)
	fl.entry, fl.ok = entry, ok
	return entry, ok
}

func (r *WorkloadResolver) fetchParentOwner(
	ctx context.Context,
	cacheKey ownerCacheKey,
	gv schema.GroupVersion,
	get ObjectGetter,
	namespace string,
	owner *metav1.OwnerReference,
) (parentEntry, bool) {
	startGen := r.gen.Load()
	metaObj := &metav1.PartialObjectMetadata{}
	metaObj.SetGroupVersionKind(gv.WithKind(owner.Kind))
	err := get(ctx, types.NamespacedName{Namespace: namespace, Name: owner.Name}, metaObj)
	if err != nil {
		if apierrors.IsForbidden(err) {
			entry := parentEntry{forbiddenOwner: cloneOwnerRef(owner), exp: time.Now().Add(negativeOwnerTTL)}
			if owner.UID != "" && r.gen.Load() == startGen {
				r.storeParent(cacheKey, entry)
			}
			return entry, true
		}
		if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
			entry := parentEntry{exp: time.Now().Add(negativeOwnerTTL)}
			if owner.UID != "" && r.gen.Load() == startGen {
				r.storeParent(cacheKey, entry)
			}
			return entry, true
		}
		return parentEntry{}, false
	}

	// AUTH-04 & VULN-03: strictly require same-namespace ownership (never follow cluster-scoped
	// objects like Node/PV/Namespace) and negatively cache UID spoofing mismatches.
	if metaObj.Namespace != namespace || (owner.UID != "" && metaObj.UID != "" && metaObj.UID != owner.UID) {
		entry := parentEntry{rejected: true, exp: time.Now().Add(negativeOwnerTTL)}
		if owner.UID != "" && r.gen.Load() == startGen {
			r.storeParent(cacheKey, entry)
		}
		return entry, true
	}

	entry := parentEntry{
		exp:         time.Now().Add(positiveOwnerTTL),
		parent:      cloneOwnerRef(pickControllerOwner(metaObj.OwnerReferences)),
		labels:      sanitizeLabels(metaObj.Labels),
		annotations: projectAnnotations(metaObj.Annotations),
	}
	if owner.UID != "" && r.gen.Load() == startGen {
		r.storeParent(cacheKey, entry)
	}
	return entry, true
}

func (r *WorkloadResolver) lookupParent(key ownerCacheKey) (parentEntry, bool) {
	now := time.Now()
	r.mu.RLock()
	if v, ok := r.parentCurr[key]; ok {
		r.mu.RUnlock()
		if !v.exp.IsZero() && now.After(v.exp) {
			return parentEntry{}, false
		}
		return v, true
	}
	var (
		v    parentEntry
		from bool
	)
	if r.parentPrev != nil {
		v, from = r.parentPrev[key]
	}
	r.mu.RUnlock()
	if !from || (!v.exp.IsZero() && now.After(v.exp)) {
		return parentEntry{}, false
	}
	// Promote warm hit into current generation so active deployments survive rotation.
	r.storeParent(key, v)
	return v, true
}

func (r *WorkloadResolver) storeParent(key ownerCacheKey, entry parentEntry) {
	if key.uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.parentCurr) >= maxOwnerCacheSize/2 {
		r.parentPrev = r.parentCurr
		r.parentCurr = make(map[ownerCacheKey]parentEntry, maxOwnerCacheSize/4)
	}
	r.parentCurr[key] = entry
}

func (r *WorkloadResolver) lookupResolved(key ownerCacheKey) (resolvedChainEntry, bool) {
	now := time.Now()
	r.mu.RLock()
	if v, ok := r.resolvedCurr[key]; ok {
		r.mu.RUnlock()
		if !v.exp.IsZero() && now.After(v.exp) {
			return resolvedChainEntry{}, false
		}
		return v, true
	}
	var (
		v    resolvedChainEntry
		from bool
	)
	if r.resolvedPrev != nil {
		v, from = r.resolvedPrev[key]
	}
	r.mu.RUnlock()
	if !from || (!v.exp.IsZero() && now.After(v.exp)) {
		return resolvedChainEntry{}, false
	}
	r.storeResolved(key, v)
	return v, true
}

func (r *WorkloadResolver) storeResolved(key ownerCacheKey, entry resolvedChainEntry) {
	if key.uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.resolvedCurr) >= maxOwnerCacheSize/2 {
		r.resolvedPrev = r.resolvedCurr
		r.resolvedCurr = make(map[ownerCacheKey]resolvedChainEntry, maxOwnerCacheSize/4)
	}
	r.resolvedCurr[key] = entry
}

func makeOwnerCacheKey(namespace string, owner *metav1.OwnerReference) ownerCacheKey {
	return ownerCacheKey{
		namespace:  namespace,
		apiVersion: owner.APIVersion,
		kind:       owner.Kind,
		name:       owner.Name,
		uid:        owner.UID,
	}
}

func cloneOwnerRef(ref *metav1.OwnerReference) *metav1.OwnerReference {
	if ref == nil {
		return nil
	}
	copied := *ref.DeepCopy()
	return &copied
}

func sanitizeLabels(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if k == "" {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isInvalidOwnerRef(ref *metav1.OwnerReference) bool {
	return ref == nil ||
		ref.Kind == "" ||
		ref.Name == "" ||
		ref.Name == "." ||
		ref.Name == ".." ||
		strings.ContainsAny(ref.Name, "/\\")
}

func pickControllerOwner(owners []metav1.OwnerReference) *metav1.OwnerReference {
	if len(owners) == 0 {
		return nil
	}
	for i := range owners {
		if owners[i].Controller != nil && *owners[i].Controller {
			return &owners[i]
		}
	}
	return &owners[0]
}
