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
	"slices"
	"strings"
	"sync"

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

type resolvedChainEntry struct {
	workloadRef meteringv1alpha1.ObjectReference
	chain       []meteringv1alpha1.ObjectReference
}

// WorkloadResolver resolves the top-level root workload of a Kubernetes object by
// walking metadata.ownerReferences via PartialObjectMetadata with bounded generational caching.
type WorkloadResolver struct {
	mu           sync.RWMutex
	parentCurr   map[ownerCacheKey]*metav1.OwnerReference
	parentPrev   map[ownerCacheKey]*metav1.OwnerReference
	resolvedCurr map[ownerCacheKey]resolvedChainEntry
	resolvedPrev map[ownerCacheKey]resolvedChainEntry
}

// NewWorkloadResolver constructs an initialized WorkloadResolver.
func NewWorkloadResolver() *WorkloadResolver {
	return &WorkloadResolver{
		parentCurr:   make(map[ownerCacheKey]*metav1.OwnerReference),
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
	cur := pickControllerOwner(owners)
	if isInvalidOwnerRef(cur) {
		return selfRef, nil
	}

	canCache := reader != nil && namespace != "" && cur.UID != ""
	var rootKey ownerCacheKey
	if canCache {
		rootKey = makeOwnerCacheKey(namespace, cur)
		if cached, ok := r.lookupResolved(rootKey); ok {
			return cached.workloadRef, slices.Clone(cached.chain)
		}
	}

	var seen [maxOwnerClimbDepth]visitKey
	seenCount := 0
	chain := make([]meteringv1alpha1.ObjectReference, 0, 2)
	cacheable := canCache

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
			break
		}
		next, stepCacheable := r.lookupParentOwner(ctx, reader, namespace, cur)
		if !stepCacheable {
			cacheable = false
		}
		cur = next
	}

	if len(chain) == 0 {
		return selfRef, nil
	}
	workloadRef := chain[len(chain)-1]
	if cacheable {
		r.storeResolved(rootKey, resolvedChainEntry{
			workloadRef: workloadRef,
			chain:       slices.Clone(chain),
		})
	}
	return workloadRef, chain
}

func (r *WorkloadResolver) lookupParentOwner(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	owner *metav1.OwnerReference,
) (*metav1.OwnerReference, bool) {
	cacheKey := makeOwnerCacheKey(namespace, owner)
	if owner.UID != "" {
		if cached, ok := r.lookupParent(cacheKey); ok {
			return cached, true
		}
	}

	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil || owner.Kind == "" || owner.Name == "" {
		return nil, false
	}

	metaObj := &metav1.PartialObjectMetadata{}
	metaObj.SetGroupVersionKind(gv.WithKind(owner.Kind))
	err = reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: owner.Name}, metaObj)
	if err != nil {
		// When the parent is a custom CRD outside RBAC scope (Forbidden/NoMatch) or already deleted (NotFound),
		// gracefully treat the current owner as the resolved top-level root and cache that terminal decision.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
			if owner.UID != "" {
				r.storeParent(cacheKey, nil)
			}
			return nil, true
		}
		return nil, false
	}

	// Cross-namespace and UID spoofing defenses: never follow an OwnerReference whose
	// resolved object lives in a different namespace or has a mismatched UID.
	if metaObj.Namespace != "" && metaObj.Namespace != namespace {
		return nil, false
	}
	if owner.UID != "" && metaObj.UID != "" && metaObj.UID != owner.UID {
		return nil, false
	}

	parent := pickControllerOwner(metaObj.OwnerReferences)
	if parent != nil {
		copied := *parent.DeepCopy()
		parent = &copied
	}
	if owner.UID != "" {
		r.storeParent(cacheKey, parent)
	}
	return parent, true
}

func (r *WorkloadResolver) lookupParent(key ownerCacheKey) (*metav1.OwnerReference, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if v, ok := r.parentCurr[key]; ok {
		return v, true
	}
	if r.parentPrev != nil {
		v, ok := r.parentPrev[key]
		return v, ok
	}
	return nil, false
}

func (r *WorkloadResolver) storeParent(key ownerCacheKey, parent *metav1.OwnerReference) {
	if key.uid == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.parentCurr) >= maxOwnerCacheSize/2 {
		r.parentPrev = r.parentCurr
		r.parentCurr = make(map[ownerCacheKey]*metav1.OwnerReference, maxOwnerCacheSize/2)
	}
	r.parentCurr[key] = parent
}

func (r *WorkloadResolver) lookupResolved(key ownerCacheKey) (resolvedChainEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if v, ok := r.resolvedCurr[key]; ok {
		return v, true
	}
	if r.resolvedPrev != nil {
		v, ok := r.resolvedPrev[key]
		return v, ok
	}
	return resolvedChainEntry{}, false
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
