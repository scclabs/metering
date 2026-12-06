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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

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

	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		pod.Spec.Containers[i] = corev1.Container{
			Name: c.Name,
			Resources: corev1.ResourceRequirements{
				Requests: c.Resources.Requests,
			},
		}
	}
	for i := range pod.Spec.InitContainers {
		ic := &pod.Spec.InitContainers[i]
		pod.Spec.InitContainers[i] = corev1.Container{
			Name:          ic.Name,
			RestartPolicy: ic.RestartPolicy,
			Resources: corev1.ResourceRequirements{
				Requests: ic.Resources.Requests,
			},
		}
	}
	pod.Spec = corev1.PodSpec{
		NodeName:       pod.Spec.NodeName,
		Containers:     pod.Spec.Containers,
		InitContainers: pod.Spec.InitContainers,
	}

	var scheduledCond []corev1.PodCondition
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Type == corev1.PodScheduled {
			scheduledCond = []corev1.PodCondition{{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
			}}
			break
		}
	}
	pod.Status = corev1.PodStatus{
		Phase:                 pod.Status.Phase,
		StartTime:             pod.Status.StartTime,
		Conditions:            scheduledCond,
		ContainerStatuses:     compactContainerStatuses(pod.Status.ContainerStatuses),
		InitContainerStatuses: compactContainerStatuses(pod.Status.InitContainerStatuses),
	}
	return pod, nil
}

// CompactPodSnapshot returns an independent, stripped deep-copy of pod for DeleteEvent buffering.
func CompactPodSnapshot(pod *corev1.Pod) *corev1.Pod {
	if pod == nil {
		return nil
	}
	cp := &corev1.Pod{
		ObjectMeta: compactObjectMetaCopy(&pod.ObjectMeta),
		Spec: corev1.PodSpec{
			NodeName: pod.Spec.NodeName,
		},
		Status: corev1.PodStatus{
			Phase:                 pod.Status.Phase,
			StartTime:             pod.Status.StartTime.DeepCopy(),
			ContainerStatuses:     compactContainerStatusesCopy(pod.Status.ContainerStatuses),
			InitContainerStatuses: compactContainerStatusesCopy(pod.Status.InitContainerStatuses),
		},
	}
	if len(pod.Spec.Containers) > 0 {
		cp.Spec.Containers = make([]corev1.Container, len(pod.Spec.Containers))
		for i := range pod.Spec.Containers {
			c := &pod.Spec.Containers[i]
			cp.Spec.Containers[i] = corev1.Container{
				Name: c.Name,
				Resources: corev1.ResourceRequirements{
					Requests: cloneResourceList(c.Resources.Requests),
				},
			}
		}
	}
	if len(pod.Spec.InitContainers) > 0 {
		cp.Spec.InitContainers = make([]corev1.Container, len(pod.Spec.InitContainers))
		for i := range pod.Spec.InitContainers {
			ic := &pod.Spec.InitContainers[i]
			var rp *corev1.ContainerRestartPolicy
			if ic.RestartPolicy != nil {
				v := *ic.RestartPolicy
				rp = &v
			}
			cp.Spec.InitContainers[i] = corev1.Container{
				Name:          ic.Name,
				RestartPolicy: rp,
				Resources: corev1.ResourceRequirements{
					Requests: cloneResourceList(ic.Resources.Requests),
				},
			}
		}
	}
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Type == corev1.PodScheduled {
			cp.Status.Conditions = []corev1.PodCondition{{
				Type:               c.Type,
				Status:             c.Status,
				LastTransitionTime: c.LastTransitionTime,
			}}
			break
		}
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

// CompactNodeForCache strips Node Spec and Status (including heavy Status.Images),
// retaining only Name, ResourceVersion (required by client-go informer OnUpdate), and Labels.
func CompactNodeForCache(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok || node == nil {
		return obj, nil
	}
	node.ObjectMeta = metav1.ObjectMeta{
		Name:            node.Name,
		ResourceVersion: node.ResourceVersion,
		Labels:          node.Labels,
	}
	node.Spec = corev1.NodeSpec{}
	node.Status = corev1.NodeStatus{}
	return node, nil
}

// CompactNamespaceForCache strips Namespace Spec, Annotations, ManagedFields, and unused Status fields,
// preserving ResourceVersion so client-go informer OnUpdate delivers label changes.
func CompactNamespaceForCache(obj any) (any, error) {
	ns, ok := obj.(*corev1.Namespace)
	if !ok || ns == nil {
		return obj, nil
	}
	ns.ObjectMeta = metav1.ObjectMeta{
		Name:              ns.Name,
		ResourceVersion:   ns.ResourceVersion,
		Labels:            ns.Labels,
		DeletionTimestamp: ns.DeletionTimestamp,
	}
	ns.Spec = corev1.NamespaceSpec{}
	ns.Status = corev1.NamespaceStatus{
		Phase: ns.Status.Phase,
	}
	return ns, nil
}

func stripObjectMeta(meta *metav1.ObjectMeta) {
	meta.ManagedFields = nil
	meta.Annotations = nil
	meta.Finalizers = nil
}

func compactObjectMetaCopy(src *metav1.ObjectMeta) metav1.ObjectMeta {
	out := metav1.ObjectMeta{
		Name:              src.Name,
		Namespace:         src.Namespace,
		UID:               src.UID,
		CreationTimestamp: src.CreationTimestamp,
		DeletionTimestamp: src.DeletionTimestamp.DeepCopy(),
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

func compactContainerStatuses(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(in) == 0 {
		return nil
	}
	var anyNeeded bool
	for i := range in {
		if len(in[i].AllocatedResources) > 0 || in[i].State.Terminated != nil {
			anyNeeded = true
			break
		}
	}
	if !anyNeeded {
		return nil
	}
	out := make([]corev1.ContainerStatus, 0, len(in))
	for i := range in {
		cs := &in[i]
		if len(cs.AllocatedResources) == 0 && cs.State.Terminated == nil {
			continue
		}
		var state corev1.ContainerState
		if cs.State.Terminated != nil {
			state.Terminated = &corev1.ContainerStateTerminated{
				FinishedAt: cs.State.Terminated.FinishedAt,
			}
		}
		out = append(out, corev1.ContainerStatus{
			Name:               cs.Name,
			AllocatedResources: cs.AllocatedResources,
			State:              state,
		})
	}
	return out
}

func compactContainerStatusesCopy(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(in) == 0 {
		return nil
	}
	var out []corev1.ContainerStatus
	for i := range in {
		cs := &in[i]
		if len(cs.AllocatedResources) == 0 && cs.State.Terminated == nil {
			continue
		}
		var state corev1.ContainerState
		if cs.State.Terminated != nil {
			state.Terminated = &corev1.ContainerStateTerminated{
				FinishedAt: cs.State.Terminated.FinishedAt,
			}
		}
		out = append(out, corev1.ContainerStatus{
			Name:               cs.Name,
			AllocatedResources: cloneResourceList(cs.AllocatedResources),
			State:              state,
		})
	}
	return out
}
