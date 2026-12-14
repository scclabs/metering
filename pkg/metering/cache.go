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
	"slices"
	"strings"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const maxAnnotationBytes = 1024

// annotationWhitelist holds the union of annotation keys referenced by any ResourceMeter
// dimension extractor. Every other annotation is dropped from cached objects.
var annotationWhitelist atomic.Pointer[map[string]struct{}]

// CachedObjectFilter reports whether a namespaced object belongs to this shard and is eligible
// for full metering projection in the Informer cache. Objects rejected by the filter are reduced
// to minimal identity stubs ({Namespace, Name, UID, ResourceVersion}) to save memory across shards.
type CachedObjectFilter func(ns string, kind meteringv1alpha1.MeteredResourceKind, name string) bool

var cacheObjectFilter atomic.Pointer[CachedObjectFilter]

// SetCacheObjectFilter installs an optional shard/protected-namespace filter for Informer cache transforms.
func SetCacheObjectFilter(fn CachedObjectFilter) {
	if fn == nil {
		cacheObjectFilter.Store(nil)
		return
	}
	cacheObjectFilter.Store(&fn)
}

func keepFullCachedObject(ns string, kind meteringv1alpha1.MeteredResourceKind, name string) bool {
	fn := cacheObjectFilter.Load()
	if fn == nil {
		return true
	}
	return (*fn)(ns, kind, name)
}

func stubObjectMeta(meta *metav1.ObjectMeta) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:              meta.Name,
		Namespace:         meta.Namespace,
		UID:               meta.UID,
		ResourceVersion:   meta.ResourceVersion,
		DeletionTimestamp: meta.DeletionTimestamp,
	}
}

// SetAnnotationWhitelist replaces the cached-annotation whitelist.
func SetAnnotationWhitelist(keys []string) {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if k = strings.TrimSpace(k); k != "" {
			m[k] = struct{}{}
		}
	}
	annotationWhitelist.Store(&m)
}

// AddAnnotationWhitelist atomically widens the cached-annotation whitelist in-place without
// restarting the controller process, returning true if at least one new key was added.
func AddAnnotationWhitelist(keys []string) bool {
	for {
		curPtr := annotationWhitelist.Load()
		var cur map[string]struct{}
		if curPtr != nil {
			cur = *curPtr
		}
		var missing []string
		for _, k := range keys {
			k = strings.TrimSpace(k)
			if k == "" {
				continue
			}
			if _, ok := cur[k]; !ok {
				missing = append(missing, k)
			}
		}
		if len(missing) == 0 {
			return false
		}
		next := make(map[string]struct{}, len(cur)+len(missing))
		for k := range cur {
			next[k] = struct{}{}
		}
		for _, k := range missing {
			next[k] = struct{}{}
		}
		if annotationWhitelist.CompareAndSwap(curPtr, &next) {
			return true
		}
	}
}

// HasWhitelistedAnnotationChange reports whether oldAnn and newAnn differ on any currently
// whitelisted annotation key, ignoring noisy non-metered annotations (e.g. last-applied-configuration).
func HasWhitelistedAnnotationChange(oldAnn, newAnn map[string]string) bool {
	wl := annotationWhitelist.Load()
	if wl == nil || len(*wl) == 0 {
		return false
	}
	for k := range *wl {
		if oldAnn[k] != newAnn[k] {
			return true
		}
	}
	return false
}

// AnnotationWhitelistCovers reports whether every key is already part of the whitelist.
func AnnotationWhitelistCovers(keys []string) bool {
	cur := annotationWhitelist.Load()
	for _, k := range keys {
		if k = strings.TrimSpace(k); k == "" {
			continue
		}
		if cur == nil {
			return false
		}
		if _, ok := (*cur)[k]; !ok {
			return false
		}
	}
	return true
}

// AnnotationKeysForMeters returns the sorted union of annotation keys referenced by meters.
func AnnotationKeysForMeters(meters []meteringv1alpha1.ResourceMeter) []string {
	set := map[string]struct{}{}
	for i := range meters {
		d := &meters[i].Spec.Dimensions
		for _, list := range [][]string{d.NamespaceAnnotations, d.ResourceAnnotations, d.WorkloadAnnotations} {
			for _, k := range list {
				if k = strings.TrimSpace(k); k != "" {
					set[k] = struct{}{}
				}
			}
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// ProjectAnnotations keeps only currently whitelisted annotations with bounded values.
func ProjectAnnotations(ann map[string]string) map[string]string {
	return projectAnnotations(ann)
}

// projectAnnotations keeps only whitelisted annotations with bounded values.
func projectAnnotations(ann map[string]string) map[string]string {
	if len(ann) == 0 {
		return nil
	}
	wl := annotationWhitelist.Load()
	if wl == nil || len(*wl) == 0 {
		return nil
	}
	var out map[string]string
	for k := range *wl {
		if v, ok := ann[k]; ok && len(v) <= maxAnnotationBytes {
			if out == nil {
				out = make(map[string]string, len(*wl))
			}
			out[k] = v
		}
	}
	return out
}

// StripMetadataForCache drops managedFields and non-whitelisted annotations from cached objects.
func StripMetadataForCache(obj any) (any, error) {
	if m, ok := obj.(metav1.Object); ok {
		m.SetManagedFields(nil)
		m.SetAnnotations(projectAnnotations(m.GetAnnotations()))
	}
	return obj, nil
}

// CompactPodForCache strips all Pod fields not used by metering before storing in the Informer cache,
// typically reducing per-Pod memory by 20x-50x in large clusters.
func CompactPodForCache(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod == nil {
		return obj, nil
	}
	if !keepFullCachedObject(pod.Namespace, meteringv1alpha1.MeteredKindPod, pod.Name) {
		pod.ObjectMeta = stubObjectMeta(&pod.ObjectMeta)
		pod.Spec = corev1.PodSpec{}
		pod.Status = corev1.PodStatus{}
		return pod, nil
	}
	stripObjectMeta(&pod.ObjectMeta)

	pod.Spec = corev1.PodSpec{
		NodeName:           pod.Spec.NodeName,
		PriorityClassName:  pod.Spec.PriorityClassName,
		RuntimeClassName:   pod.Spec.RuntimeClassName,
		SchedulerName:      pod.Spec.SchedulerName,
		ServiceAccountName: pod.Spec.ServiceAccountName,
		Resources:          compactResourceRequirements(pod.Spec.Resources, false),
		Overhead:           pod.Spec.Overhead,
		ResourceClaims:     pod.Spec.ResourceClaims,
		Containers:         compactContainers(pod.Spec.Containers, false, false),
		InitContainers:     compactContainers(pod.Spec.InitContainers, true, false),
	}

	pod.Status = corev1.PodStatus{
		Phase:                 pod.Status.Phase,
		QOSClass:              pod.Status.QOSClass,
		StartTime:             pod.Status.StartTime,
		Conditions:            compactPodConditions(pod.Status.Conditions),
		ResourceClaimStatuses: pod.Status.ResourceClaimStatuses,
		ContainerStatuses:     compactContainerStatuses(pod.Status.ContainerStatuses, false),
		InitContainerStatuses: compactContainerStatuses(pod.Status.InitContainerStatuses, false),
	}
	return pod, nil
}

// CompactPVCForCache strips unused PersistentVolumeClaim fields before storing in the Informer cache.
func CompactPVCForCache(obj any) (any, error) {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok || pvc == nil {
		return obj, nil
	}
	if !keepFullCachedObject(pvc.Namespace, meteringv1alpha1.MeteredKindPVC, pvc.Name) {
		pvc.ObjectMeta = stubObjectMeta(&pvc.ObjectMeta)
		pvc.Spec = corev1.PersistentVolumeClaimSpec{}
		pvc.Status = corev1.PersistentVolumeClaimStatus{}
		return pvc, nil
	}
	stripObjectMeta(&pvc.ObjectMeta)
	pvc.Spec = corev1.PersistentVolumeClaimSpec{
		VolumeName:       pvc.Spec.VolumeName,
		StorageClassName: pvc.Spec.StorageClassName,
		VolumeMode:       pvc.Spec.VolumeMode,
		Resources: corev1.VolumeResourceRequirements{
			Requests: pvc.Spec.Resources.Requests,
		},
	}
	pvc.Status = corev1.PersistentVolumeClaimStatus{
		Phase:    pvc.Status.Phase,
		Capacity: pvc.Status.Capacity,
	}
	return pvc, nil
}

// CompactNodeForCache strips heavy Node fields (such as Status.Images, Addresses, and Spec),
// retaining identity, CreationTimestamp, Labels, compact Annotations, Allocatable, and Ready condition.
func CompactNodeForCache(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok || node == nil {
		return obj, nil
	}
	node.ObjectMeta = metav1.ObjectMeta{
		Name:              node.Name,
		UID:               node.UID,
		ResourceVersion:   node.ResourceVersion,
		CreationTimestamp: node.CreationTimestamp,
		DeletionTimestamp: node.DeletionTimestamp,
		Labels:            node.Labels,
		Annotations:       projectAnnotations(node.Annotations),
	}
	node.Spec = corev1.NodeSpec{}
	node.Status = corev1.NodeStatus{
		Allocatable: node.Status.Allocatable,
		Conditions:  compactNodeConditions(node.Status.Conditions),
	}
	return node, nil
}

// CompactNamespaceForCache strips Namespace Spec, ManagedFields, and unused Status fields,
// preserving ResourceVersion, Labels, and compact Annotations.
func CompactNamespaceForCache(obj any) (any, error) {
	ns, ok := obj.(*corev1.Namespace)
	if !ok || ns == nil {
		return obj, nil
	}
	ns.ObjectMeta = metav1.ObjectMeta{
		Name:              ns.Name,
		UID:               ns.UID,
		ResourceVersion:   ns.ResourceVersion,
		CreationTimestamp: ns.CreationTimestamp,
		Labels:            ns.Labels,
		Annotations:       projectAnnotations(ns.Annotations),
		DeletionTimestamp: ns.DeletionTimestamp,
	}
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{
		Phase: ns.Status.Phase,
	}
	return ns, nil
}

// CompactServiceForCache strips unused Service fields before storing in the Informer cache.
func CompactServiceForCache(obj any) (any, error) {
	svc, ok := obj.(*corev1.Service)
	if !ok || svc == nil {
		return obj, nil
	}
	if !keepFullCachedObject(svc.Namespace, meteringv1alpha1.MeteredKindService, svc.Name) {
		svc.ObjectMeta = stubObjectMeta(&svc.ObjectMeta)
		svc.Spec = corev1.ServiceSpec{}
		svc.Status = corev1.ServiceStatus{}
		return svc, nil
	}
	stripObjectMeta(&svc.ObjectMeta)
	svc.Spec = corev1.ServiceSpec{
		Type:              svc.Spec.Type,
		LoadBalancerClass: svc.Spec.LoadBalancerClass,
	}
	svc.Status = corev1.ServiceStatus{
		LoadBalancer: corev1.LoadBalancerStatus{
			Ingress: svc.Status.LoadBalancer.Ingress,
		},
	}
	return svc, nil
}

// CompactResourceQuotaForCache strips unused ResourceQuota fields before storing in the Informer cache.
func CompactResourceQuotaForCache(obj any) (any, error) {
	rq, ok := obj.(*corev1.ResourceQuota)
	if !ok || rq == nil {
		return obj, nil
	}
	if !keepFullCachedObject(rq.Namespace, meteringv1alpha1.MeteredKindResourceQuota, rq.Name) {
		rq.ObjectMeta = stubObjectMeta(&rq.ObjectMeta)
		rq.Spec = corev1.ResourceQuotaSpec{}
		rq.Status = corev1.ResourceQuotaStatus{}
		return rq, nil
	}
	stripObjectMeta(&rq.ObjectMeta)
	rq.Spec = corev1.ResourceQuotaSpec{
		Hard: rq.Spec.Hard,
	}
	rq.Status = corev1.ResourceQuotaStatus{
		Hard: rq.Status.Hard,
	}
	return rq, nil
}

func stripObjectMeta(meta *metav1.ObjectMeta) {
	meta.ManagedFields = nil
	meta.Annotations = projectAnnotations(meta.Annotations)
	meta.Finalizers = nil
}

func compactContainers(in []corev1.Container, keepRestart, clone bool) []corev1.Container {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Container, len(in))
	for i := range in {
		c := &in[i]
		reqs := c.Resources.Requests
		limits := c.Resources.Limits
		if clone {
			reqs = cloneResourceList(reqs)
			limits = cloneResourceList(limits)
		}
		var rp *corev1.ContainerRestartPolicy
		if keepRestart && c.RestartPolicy != nil {
			if clone {
				v := *c.RestartPolicy
				rp = &v
			} else {
				rp = c.RestartPolicy
			}
		}
		out[i] = corev1.Container{
			Name:          c.Name,
			RestartPolicy: rp,
			Resources: corev1.ResourceRequirements{
				Requests: reqs,
				Limits:   limits,
			},
		}
	}
	return out
}

func compactResourceRequirements(in *corev1.ResourceRequirements, clone bool) *corev1.ResourceRequirements {
	if in == nil {
		return nil
	}
	if clone {
		return in.DeepCopy()
	}
	return &corev1.ResourceRequirements{
		Requests: in.Requests,
		Limits:   in.Limits,
		Claims:   in.Claims,
	}
}

func compactPodConditions(in []corev1.PodCondition) []corev1.PodCondition {
	if len(in) == 0 {
		return nil
	}
	var out []corev1.PodCondition
	for i := range in {
		c := &in[i]
		if c.Type == corev1.PodScheduled || c.Type == corev1.PodReady || c.Type == corev1.DisruptionTarget {
			out = append(out, corev1.PodCondition{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
			})
		}
	}
	return out
}

func compactNodeConditions(in []corev1.NodeCondition) []corev1.NodeCondition {
	for i := range in {
		c := &in[i]
		if c.Type == corev1.NodeReady {
			return []corev1.NodeCondition{{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
			}}
		}
	}
	return nil
}

func compactContainerStatuses(in []corev1.ContainerStatus, clone bool) []corev1.ContainerStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.ContainerStatus, 0, len(in))
	for i := range in {
		cs := &in[i]
		hasAlloc := len(cs.AllocatedResources) > 0
		hasRunning := cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero()
		hasTerminated := cs.State.Terminated != nil
		if !hasAlloc && !hasRunning && !hasTerminated {
			continue
		}
		var state corev1.ContainerState
		if hasRunning {
			state.Running = &corev1.ContainerStateRunning{
				StartedAt: cs.State.Running.StartedAt,
			}
		}
		if hasTerminated {
			state.Terminated = &corev1.ContainerStateTerminated{
				StartedAt:  cs.State.Terminated.StartedAt,
				FinishedAt: cs.State.Terminated.FinishedAt,
			}
		}
		alloc := cs.AllocatedResources
		if clone {
			alloc = cloneResourceList(alloc)
		}
		out = append(out, corev1.ContainerStatus{
			Name:               cs.Name,
			AllocatedResources: alloc,
			State:              state,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
