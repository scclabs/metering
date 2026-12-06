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
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	maxOwnerClimbDepth = 5
	maxOwnerCacheSize  = 16384
)

// WorkloadResolver resolves the top-level root workload of a Kubernetes object by
// walking metadata.ownerReferences via PartialObjectMetadata with bounded caching.
type WorkloadResolver struct {
	mu          sync.RWMutex
	parentByUID map[string]*metav1.OwnerReference
}

// NewWorkloadResolver constructs an initialized WorkloadResolver.
func NewWorkloadResolver() *WorkloadResolver {
	return &WorkloadResolver{
		parentByUID: make(map[string]*metav1.OwnerReference),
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
	if cur == nil {
		return selfRef, nil
	}

	seen := make(map[string]struct{}, maxOwnerClimbDepth)
	chain := make([]meteringv1alpha1.ObjectReference, 0, 2)

	for depth := 0; cur != nil && depth < maxOwnerClimbDepth; depth++ {
		ref := meteringv1alpha1.ObjectReference{
			APIVersion: cur.APIVersion,
			Kind:       cur.Kind,
			Name:       cur.Name,
			UID:        string(cur.UID),
		}
		visitKey := ref.APIVersion + "/" + ref.Kind + "/" + ref.Name
		if _, dup := seen[visitKey]; dup {
			break
		}
		seen[visitKey] = struct{}{}
		chain = append(chain, ref)

		if reader == nil || namespace == "" {
			break
		}
		next := r.lookupParentOwner(ctx, reader, namespace, cur)
		cur = next
	}

	if len(chain) == 0 {
		return selfRef, nil
	}
	return chain[len(chain)-1], chain
}

func (r *WorkloadResolver) lookupParentOwner(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	owner *metav1.OwnerReference,
) *metav1.OwnerReference {
	cacheKey := ""
	if owner.UID != "" {
		cacheKey = namespace + "/" + string(owner.UID)
		r.mu.RLock()
		cached, ok := r.parentByUID[cacheKey]
		r.mu.RUnlock()
		if ok {
			return cached
		}
	}

	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil || owner.Kind == "" || owner.Name == "" {
		return nil
	}

	metaObj := &metav1.PartialObjectMetadata{}
	metaObj.SetGroupVersionKind(gv.WithKind(owner.Kind))
	err = reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: owner.Name}, metaObj)
	if err != nil {
		// When the parent is a custom CRD outside RBAC scope (Forbidden/NoMatch) or already deleted (NotFound),
		// gracefully treat the current owner as the resolved top-level root and cache that terminal decision.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
			r.storeCache(cacheKey, nil)
		}
		return nil
	}

	parent := pickControllerOwner(metaObj.OwnerReferences)
	if parent != nil {
		copied := *parent.DeepCopy()
		parent = &copied
	}
	r.storeCache(cacheKey, parent)
	return parent
}

func (r *WorkloadResolver) storeCache(key string, parent *metav1.OwnerReference) {
	if key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.parentByUID) >= maxOwnerCacheSize {
		clear(r.parentByUID)
	}
	r.parentByUID[key] = parent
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
