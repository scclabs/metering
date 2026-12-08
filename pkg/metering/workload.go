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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	maxOwnerClimbDepth = 5
	maxOwnerCacheSize  = 16384
	// negativeOwnerTTL bounds how long Forbidden/NotFound owner lookups are cached, so RBAC
	// grants or late-created owners are picked up without a restart.
	negativeOwnerTTL = 10 * time.Minute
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
}

type resolvedChainEntry struct {
	exp            time.Time
	workloadRef    meteringv1alpha1.ObjectReference
	chain          []meteringv1alpha1.ObjectReference
	labels         map[string]string
	annotations    map[string]string
	forbiddenOwner *metav1.OwnerReference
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
// walking metadata.ownerReferences via PartialObjectMetadata with bounded generational caching.
type WorkloadResolver struct {
	mu           sync.RWMutex
	parentCurr   map[ownerCacheKey]parentEntry
	parentPrev   map[ownerCacheKey]parentEntry
	resolvedCurr map[ownerCacheKey]resolvedChainEntry
	resolvedPrev map[ownerCacheKey]resolvedChainEntry
}

// NewWorkloadResolver constructs an initialized WorkloadResolver.
func NewWorkloadResolver() *WorkloadResolver {
	return &WorkloadResolver{
		parentCurr:   make(map[ownerCacheKey]parentEntry),
		resolvedCurr: make(map[ownerCacheKey]resolvedChainEntry),
	}
}

// Resolve walks ownerReferences up to maxOwnerClimbDepth and returns the top-level
// WorkloadRef and the ordered OwnerChain (from immediate owner up to WorkloadRef).
// When owners is empty, selfRef is returned as WorkloadRef with a nil OwnerChain.
func (r *WorkloadResolver) Resolve(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	selfRef meteringv1alpha1.ObjectReference,
	owners []metav1.OwnerReference,
) (meteringv1alpha1.ObjectReference, []meteringv1alpha1.ObjectReference) {
	res := r.ResolveWithMetadata(ctx, reader, namespace, selfRef, owners)
	return res.WorkloadRef, res.OwnerChain
}

// ResolveWithMetadata walks ownerReferences up to maxOwnerClimbDepth and returns the
// resolved root workload, owner chain, sanitized root labels/annotations, and any
// ForbiddenOwner that stopped traversal.
func (r *WorkloadResolver) ResolveWithMetadata(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	selfRef meteringv1alpha1.ObjectReference,
	owners []metav1.OwnerReference,
) ResolvedWorkload {
	cur := pickControllerOwner(owners)
	if isInvalidOwnerRef(cur) {
		return ResolvedWorkload{WorkloadRef: selfRef}
	}

	canCache := reader != nil && namespace != "" && cur.UID != ""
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

	var seen [maxOwnerClimbDepth]visitKey
	seenCount := 0
	chain := make([]meteringv1alpha1.ObjectReference, 0, 2)
	cacheable := canCache
	var rootLabels, rootAnnotations map[string]string
	var forbiddenOwner *metav1.OwnerReference
	var negativeExp time.Time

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

		chain = append(chain, meteringv1alpha1.ObjectReference{
			APIVersion: cur.APIVersion,
			Kind:       cur.Kind,
			Name:       cur.Name,
			UID:        string(cur.UID),
		})

		if reader == nil || namespace == "" {
			rootLabels = nil
			rootAnnotations = nil
			break
		}
		entry, stepCacheable := r.lookupParentOwner(ctx, reader, namespace, cur)
		if !stepCacheable {
			cacheable = false
		}
		rootLabels = entry.labels
		rootAnnotations = entry.annotations
		if entry.forbiddenOwner != nil {
			forbiddenOwner = entry.forbiddenOwner
		}
		if !entry.exp.IsZero() && (negativeExp.IsZero() || entry.exp.Before(negativeExp)) {
			negativeExp = entry.exp
		}
		cur = entry.parent
	}

	if len(chain) == 0 {
		return ResolvedWorkload{WorkloadRef: selfRef}
	}
	workloadRef := chain[len(chain)-1]
	if cacheable {
		r.storeResolved(rootKey, resolvedChainEntry{
			exp:            negativeExp,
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
	reader client.Reader,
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
		return parentEntry{}, false
	}

	metaObj := &metav1.PartialObjectMetadata{}
	metaObj.SetGroupVersionKind(gv.WithKind(owner.Kind))
	err = reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: owner.Name}, metaObj)
	if err != nil {
		// When the parent is a custom CRD outside RBAC scope (Forbidden/NoMatch) or already deleted (NotFound),
		// gracefully treat the current owner as the resolved top-level root and cache that terminal decision.
		if apierrors.IsForbidden(err) {
			entry := parentEntry{forbiddenOwner: cloneOwnerRef(owner), exp: time.Now().Add(negativeOwnerTTL)}
			if owner.UID != "" {
				r.storeParent(cacheKey, entry)
			}
			return entry, true
		}
		if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
			entry := parentEntry{exp: time.Now().Add(negativeOwnerTTL)}
			if owner.UID != "" {
				r.storeParent(cacheKey, entry)
			}
			return entry, true
		}
		return parentEntry{}, false
	}

	// Cross-namespace and UID spoofing defenses: never follow an OwnerReference whose
	// resolved object lives in a different namespace or has a mismatched UID.
	if metaObj.Namespace != "" && metaObj.Namespace != namespace {
		return parentEntry{}, false
	}
	if owner.UID != "" && metaObj.UID != "" && metaObj.UID != owner.UID {
		return parentEntry{}, false
	}

	entry := parentEntry{
		parent:      cloneOwnerRef(pickControllerOwner(metaObj.OwnerReferences)),
		labels:      sanitizeLabels(metaObj.Labels),
		annotations: projectAnnotations(metaObj.Annotations),
	}
	if owner.UID != "" {
		r.storeParent(cacheKey, entry)
	}
	return entry, true
}

func (r *WorkloadResolver) lookupParent(key ownerCacheKey) (parentEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.parentCurr[key]
	if !ok && r.parentPrev != nil {
		v, ok = r.parentPrev[key]
	}
	if ok && !v.exp.IsZero() && time.Now().After(v.exp) {
		return parentEntry{}, false
	}
	return v, ok
}

func (r *WorkloadResolver) storeParent(key ownerCacheKey, entry parentEntry) {
	if key.uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.parentCurr) >= maxOwnerCacheSize/2 {
		r.parentPrev = r.parentCurr
		r.parentCurr = make(map[ownerCacheKey]parentEntry, maxOwnerCacheSize/2)
	}
	r.parentCurr[key] = entry
}

func (r *WorkloadResolver) lookupResolved(key ownerCacheKey) (resolvedChainEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.resolvedCurr[key]
	if !ok && r.resolvedPrev != nil {
		v, ok = r.resolvedPrev[key]
	}
	if ok && !v.exp.IsZero() && time.Now().After(v.exp) {
		return resolvedChainEntry{}, false
	}
	return v, ok
}

func (r *WorkloadResolver) storeResolved(key ownerCacheKey, entry resolvedChainEntry) {
	if key.uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.resolvedCurr) >= maxOwnerCacheSize/2 {
		r.resolvedPrev = r.resolvedCurr
		r.resolvedCurr = make(map[ownerCacheKey]resolvedChainEntry, maxOwnerCacheSize/2)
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
