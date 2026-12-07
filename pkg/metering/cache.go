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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
	maxAnnotationBytes    = 1024
	maxAnnotationKeys     = 32
)

// StripMetadataForCache strips heavy managedFields and last-applied-configuration annotations
// from cached Kubernetes objects to minimize Informer RSS footprint.
func StripMetadataForCache(obj any) (any, error) {
	if metaObj, ok := obj.(metav1.Object); ok {
		metaObj.SetManagedFields(nil)
		if ann := metaObj.GetAnnotations(); ann != nil {
			if _, has := ann[lastAppliedAnnotation]; has {
				if len(ann) == 1 {
					metaObj.SetAnnotations(nil)
				} else {
					delete(ann, lastAppliedAnnotation)
				}
			}
		}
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
	stripObjectMeta(&pod.ObjectMeta)

	pod.Spec = corev1.PodSpec{
		NodeName:          pod.Spec.NodeName,
		PriorityClassName: pod.Spec.PriorityClassName,
		RuntimeClassName:  pod.Spec.RuntimeClassName,
		Resources:         compactResourceRequirements(pod.Spec.Resources, false),
		Overhead:          pod.Spec.Overhead,
		ResourceClaims:    pod.Spec.ResourceClaims,
		Containers:        compactContainers(pod.Spec.Containers, false, false),
		InitContainers:    compactContainers(pod.Spec.InitContainers, true, false),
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

// CompactPodSnapshot returns an independent, stripped deep-copy of pod for DeleteEvent buffering.
func CompactPodSnapshot(pod *corev1.Pod) *corev1.Pod {
	if pod == nil {
		return nil
	}
	var runtimeClass *string
	if pod.Spec.RuntimeClassName != nil {
		rc := *pod.Spec.RuntimeClassName
		runtimeClass = &rc
	}
	cp := &corev1.Pod{
		ObjectMeta: compactObjectMetaCopy(&pod.ObjectMeta),
		Spec: corev1.PodSpec{
			NodeName:          pod.Spec.NodeName,
			PriorityClassName: pod.Spec.PriorityClassName,
			RuntimeClassName:  runtimeClass,
			Resources:         compactResourceRequirements(pod.Spec.Resources, true),
			Overhead:          cloneResourceList(pod.Spec.Overhead),
			ResourceClaims:    clonePodResourceClaims(pod.Spec.ResourceClaims),
			Containers:        compactContainers(pod.Spec.Containers, false, true),
			InitContainers:    compactContainers(pod.Spec.InitContainers, true, true),
		},
		Status: corev1.PodStatus{
			Phase:                 pod.Status.Phase,
			QOSClass:              pod.Status.QOSClass,
			StartTime:             pod.Status.StartTime.DeepCopy(),
			Conditions:            compactPodConditions(pod.Status.Conditions),
			ResourceClaimStatuses: clonePodResourceClaimStatuses(pod.Status.ResourceClaimStatuses),
			ContainerStatuses:     compactContainerStatuses(pod.Status.ContainerStatuses, true),
			InitContainerStatuses: compactContainerStatuses(pod.Status.InitContainerStatuses, true),
		},
	}
	return cp
}

// CompactPVCForCache strips unused PersistentVolumeClaim fields before storing in the Informer cache.
func CompactPVCForCache(obj any) (any, error) {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok || pvc == nil {
		return obj, nil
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

// CompactPVCSnapshot returns an independent, stripped deep-copy of pvc for DeleteEvent buffering.
func CompactPVCSnapshot(pvc *corev1.PersistentVolumeClaim) *corev1.PersistentVolumeClaim {
	if pvc == nil {
		return nil
	}
	cp := &corev1.PersistentVolumeClaim{
		ObjectMeta: compactObjectMetaCopy(&pvc.ObjectMeta),
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: pvc.Spec.VolumeName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: cloneResourceList(pvc.Spec.Resources.Requests),
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    pvc.Status.Phase,
			Capacity: cloneResourceList(pvc.Status.Capacity),
		},
	}
	if pvc.Spec.StorageClassName != nil {
		sc := *pvc.Spec.StorageClassName
		cp.Spec.StorageClassName = &sc
	}
	if pvc.Spec.VolumeMode != nil {
		vm := *pvc.Spec.VolumeMode
		cp.Spec.VolumeMode = &vm
	}
	return cp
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
		Annotations:       compactAnnotations(node.Annotations),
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
		ResourceVersion:   ns.ResourceVersion,
		Labels:            ns.Labels,
		Annotations:       compactAnnotations(ns.Annotations),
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

// CompactServiceSnapshot returns an independent, stripped deep-copy of svc for DeleteEvent buffering.
func CompactServiceSnapshot(svc *corev1.Service) *corev1.Service {
	if svc == nil {
		return nil
	}
	var lbClass *string
	if svc.Spec.LoadBalancerClass != nil {
		v := *svc.Spec.LoadBalancerClass
		lbClass = &v
	}
	return &corev1.Service{
		ObjectMeta: compactObjectMetaCopy(&svc.ObjectMeta),
		Spec: corev1.ServiceSpec{
			Type:              svc.Spec.Type,
			LoadBalancerClass: lbClass,
		},
		Status: corev1.ServiceStatus{
			LoadBalancer: *svc.Status.LoadBalancer.DeepCopy(),
		},
	}
}

// CompactResourceQuotaForCache strips unused ResourceQuota fields before storing in the Informer cache.
func CompactResourceQuotaForCache(obj any) (any, error) {
	rq, ok := obj.(*corev1.ResourceQuota)
	if !ok || rq == nil {
		return obj, nil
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

// CompactResourceQuotaSnapshot returns an independent, stripped deep-copy of rq for DeleteEvent buffering.
func CompactResourceQuotaSnapshot(rq *corev1.ResourceQuota) *corev1.ResourceQuota {
	if rq == nil {
		return nil
	}
	return &corev1.ResourceQuota{
		ObjectMeta: compactObjectMetaCopy(&rq.ObjectMeta),
		Spec: corev1.ResourceQuotaSpec{
			Hard: cloneResourceList(rq.Spec.Hard),
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: cloneResourceList(rq.Status.Hard),
		},
	}
}

func stripObjectMeta(meta *metav1.ObjectMeta) {
	meta.ManagedFields = nil
	meta.Annotations = compactAnnotations(meta.Annotations)
	meta.Finalizers = nil
}

func compactObjectMetaCopy(src *metav1.ObjectMeta) metav1.ObjectMeta {
	out := metav1.ObjectMeta{
		Name:              src.Name,
		Namespace:         src.Namespace,
		UID:               src.UID,
		CreationTimestamp: src.CreationTimestamp,
		DeletionTimestamp: src.DeletionTimestamp.DeepCopy(),
		Annotations:       compactAnnotations(src.Annotations),
	}
	if len(src.Labels) > 0 {
		out.Labels = maps.Clone(src.Labels)
	}
	if len(src.OwnerReferences) > 0 {
		out.OwnerReferences = make([]metav1.OwnerReference, len(src.OwnerReferences))
		for i := range src.OwnerReferences {
			out.OwnerReferences[i] = *src.OwnerReferences[i].DeepCopy()
		}
	}
	return out
}

// compactAnnotations drops heavy/noisy controller and CNI annotations, drops values > 1024 bytes,
// and caps retained annotations to 32 deterministic sorted entries.
func compactAnnotations(ann map[string]string) map[string]string {
	if len(ann) == 0 {
		return nil
	}
	keys := make([]string, 0, min(len(ann), maxAnnotationKeys))
	for k, v := range ann {
		if k == "" || len(v) > maxAnnotationBytes || isStrippedAnnotationKey(k) {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	if len(keys) > maxAnnotationKeys {
		keys = keys[:maxAnnotationKeys]
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		out[k] = ann[k]
	}
	return out
}

func isStrippedAnnotationKey(k string) bool {
	return strings.HasPrefix(k, "kubectl.kubernetes.io/") ||
		strings.HasPrefix(k, "cni.") ||
		strings.HasPrefix(k, "k8s.v1.cni.cncf.io/")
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

func clonePodResourceClaims(in []corev1.PodResourceClaim) []corev1.PodResourceClaim {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.PodResourceClaim, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}

func clonePodResourceClaimStatuses(in []corev1.PodResourceClaimStatus) []corev1.PodResourceClaimStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.PodResourceClaimStatus, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
	}
	return out
}

func compactPodConditions(in []corev1.PodCondition) []corev1.PodCondition {
	if len(in) == 0 {
		return nil
	}
	var out []corev1.PodCondition
	for i := range in {
		c := &in[i]
		if c.Type == corev1.PodScheduled || c.Type == corev1.PodReady {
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
