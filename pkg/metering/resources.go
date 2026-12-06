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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// EffectivePodRequests computes Kubernetes KEP-753 scheduling-semantic pod resource
// reservations across regular containers, sidecar init containers, and init peaks.
// When KEP-753 in-place pod resize AllocatedResources are reported in container status,
// AllocatedResources take precedence over spec.containers[].resources.requests.
func EffectivePodRequests(pod *corev1.Pod) corev1.ResourceList {
	if pod == nil {
		return nil
	}
	spec := &pod.Spec

	// Fast path: single regular container with no init containers.
	if len(spec.InitContainers) == 0 && len(spec.Containers) == 1 {
		return effectiveSingleContainerRequests(&spec.Containers[0], pod.Status.ContainerStatuses)
	}

	allocated := collectAllocatedResources(pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses)
	containerReqs := func(c *corev1.Container) corev1.ResourceList {
		if allocated != nil {
			if r, ok := allocated[c.Name]; ok {
				return r
			}
		}
		return c.Resources.Requests
	}

	formats := make(map[corev1.ResourceName]resource.Format, 4)
	regular := make(map[corev1.ResourceName]int64, 4)
	for i := range spec.Containers {
		for name, q := range containerReqs(&spec.Containers[i]) {
			if q.Sign() <= 0 {
				continue
			}
			if _, exists := formats[name]; !exists {
				formats[name] = q.Format
			}
			regular[name] += quantityToUnits(name, q)
		}
	}

	sidecars, maxInit := accumulateInitRequests(spec.InitContainers, containerReqs, formats)
	if len(formats) == 0 {
		return nil
	}

	out := make(corev1.ResourceList, len(formats))
	for resName, format := range formats {
		effective := max(regular[resName]+sidecars[resName], maxInit[resName])
		if effective <= 0 {
			continue
		}
		out[resName] = unitsToQuantity(resName, effective, format)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func effectiveSingleContainerRequests(
	c *corev1.Container,
	statuses []corev1.ContainerStatus,
) corev1.ResourceList {
	reqs := c.Resources.Requests
	for i := range statuses {
		if statuses[i].Name == c.Name && len(statuses[i].AllocatedResources) > 0 {
			reqs = statuses[i].AllocatedResources
			break
		}
	}
	if len(reqs) == 0 {
		return nil
	}
	out := make(corev1.ResourceList, len(reqs))
	for name, q := range reqs {
		if q.Sign() <= 0 {
			continue
		}
		if u := quantityToUnits(name, q); u > 0 {
			out[name] = unitsToQuantity(name, u, q.Format)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func collectAllocatedResources(
	containers, initContainers []corev1.ContainerStatus,
) map[string]corev1.ResourceList {
	var allocated map[string]corev1.ResourceList
	for _, list := range [][]corev1.ContainerStatus{containers, initContainers} {
		for i := range list {
			if len(list[i].AllocatedResources) == 0 {
				continue
			}
			if allocated == nil {
				allocated = make(map[string]corev1.ResourceList, len(list))
			}
			allocated[list[i].Name] = list[i].AllocatedResources
		}
	}
	return allocated
}

func accumulateInitRequests(
	initContainers []corev1.Container,
	containerReqs func(*corev1.Container) corev1.ResourceList,
	formats map[corev1.ResourceName]resource.Format,
) (sidecars, maxInit map[corev1.ResourceName]int64) {
	if len(initContainers) == 0 {
		return nil, nil
	}
	sidecars = make(map[corev1.ResourceName]int64, 4)
	maxInit = make(map[corev1.ResourceName]int64, 4)
	for i := range initContainers {
		ic := &initContainers[i]
		isSidecar := ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways
		for name, q := range containerReqs(ic) {
			if q.Sign() <= 0 {
				continue
			}
			if _, exists := formats[name]; !exists {
				formats[name] = q.Format
			}
			u := quantityToUnits(name, q)
			if isSidecar {
				s := sidecars[name] + u
				sidecars[name] = s
				if s > maxInit[name] {
					maxInit[name] = s
				}
			} else if peak := sidecars[name] + u; peak > maxInit[name] {
				maxInit[name] = peak
			}
		}
	}
	return sidecars, maxInit
}

// ResourceListsEqual reports whether two ResourceLists contain identical keys and quantities without reflection.
func ResourceListsEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, qa := range a {
		qb, ok := b[k]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

func quantityToUnits(name corev1.ResourceName, q resource.Quantity) int64 {
	if name == corev1.ResourceCPU {
		return q.MilliValue()
	}
	return q.Value()
}

func unitsToQuantity(name corev1.ResourceName, val int64, format resource.Format) resource.Quantity {
	if name == corev1.ResourceCPU {
		return *resource.NewMilliQuantity(val, resource.DecimalSI)
	}
	if name == corev1.ResourceMemory || name == corev1.ResourceEphemeralStorage || name == corev1.ResourceStorage {
		return *resource.NewQuantity(val, resource.BinarySI)
	}
	if format == "" {
		format = resource.DecimalSI
	}
	return *resource.NewQuantity(val, format)
}

// PodLifecycle extracts the active resource reservation interval [start, end) for a Pod.
// Unscheduled Pending Pods (not bound to a Node) return active=false so queue wait time is not metered.
func PodLifecycle(pod *corev1.Pod, deletedAt *time.Time) (start time.Time, end *time.Time, active bool) {
	if pod == nil {
		return time.Time{}, nil, false
	}

	scheduledAt := podScheduledTime(pod)
	isTerminal := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	isRunningOrBound := pod.Spec.NodeName != "" || !scheduledAt.IsZero() ||
		pod.Status.Phase == corev1.PodRunning || isTerminal
	if !isRunningOrBound {
		return time.Time{}, nil, false
	}

	start, ok := podStartTime(pod, scheduledAt)
	if !ok {
		return time.Time{}, nil, false
	}
	end = podEndTime(pod, start, deletedAt, isTerminal)
	return start, end, true
}

func podScheduledTime(pod *corev1.Pod) time.Time {
	for i := range pod.Status.Conditions {
		cond := &pod.Status.Conditions[i]
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.UTC()
		}
	}
	return time.Time{}
}

func podStartTime(pod *corev1.Pod, scheduledAt time.Time) (time.Time, bool) {
	switch {
	case !scheduledAt.IsZero():
		return scheduledAt, true
	case pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero():
		return pod.Status.StartTime.UTC(), true
	case !pod.CreationTimestamp.IsZero():
		return pod.CreationTimestamp.UTC(), true
	default:
		return time.Time{}, false
	}
}

func podEndTime(pod *corev1.Pod, start time.Time, deletedAt *time.Time, isTerminal bool) *time.Time {
	var end *time.Time
	if isTerminal {
		latest := latestContainerFinish(pod)
		switch {
		case !latest.IsZero():
			end = &latest
		case deletedAt != nil && !deletedAt.IsZero():
			t := deletedAt.UTC()
			end = &t
		case pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero():
			t := pod.DeletionTimestamp.UTC()
			end = &t
		default:
			t := start
			end = &t
		}
	} else if deletedAt != nil && !deletedAt.IsZero() {
		t := deletedAt.UTC()
		if pod.DeletionTimestamp != nil {
			delTime := pod.DeletionTimestamp.UTC()
			if delTime.Before(t) && !delTime.Before(start) {
				t = delTime
			}
		}
		end = &t
	}
	if end != nil && end.Before(start) {
		t := start
		end = &t
	}
	return end
}

func latestContainerFinish(pod *corev1.Pod) time.Time {
	var latest time.Time
	for i := range pod.Status.ContainerStatuses {
		if t := pod.Status.ContainerStatuses[i].State.Terminated; t != nil && t.FinishedAt.After(latest) {
			latest = t.FinishedAt.UTC()
		}
	}
	for i := range pod.Status.InitContainerStatuses {
		if t := pod.Status.InitContainerStatuses[i].State.Terminated; t != nil && t.FinishedAt.After(latest) {
			latest = t.FinishedAt.UTC()
		}
	}
	return latest
}

// EffectivePVCRequests returns the bound PVC capacity (or requested storage fallback) as a ResourceList.
func EffectivePVCRequests(pvc *corev1.PersistentVolumeClaim) corev1.ResourceList {
	if pvc == nil {
		return nil
	}
	if q, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok && q.Value() > 0 {
		return corev1.ResourceList{corev1.ResourceStorage: q.DeepCopy()}
	}
	if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok && q.Value() > 0 {
		return corev1.ResourceList{corev1.ResourceStorage: q.DeepCopy()}
	}
	return nil
}

// PVCLifecycle extracts the active interval [start, end) for a PersistentVolumeClaim.
// Unbound Pending PVCs (e.g. WaitForFirstConsumer) return active=false until ClaimBound.
func PVCLifecycle(
	pvc *corev1.PersistentVolumeClaim,
	deletedAt *time.Time,
) (start time.Time, end *time.Time, active bool) {
	if pvc == nil {
		return time.Time{}, nil, false
	}
	wasBound := pvc.Status.Phase == corev1.ClaimBound ||
		pvc.Spec.VolumeName != "" ||
		len(pvc.Status.Capacity) > 0
	if !wasBound {
		return time.Time{}, nil, false
	}
	if pvc.CreationTimestamp.IsZero() {
		return time.Time{}, nil, false
	}
	start = pvc.CreationTimestamp.UTC()

	if deletedAt != nil && !deletedAt.IsZero() {
		t := deletedAt.UTC()
		end = &t
	} else if pvc.Status.Phase == corev1.ClaimLost {
		if pvc.DeletionTimestamp != nil && !pvc.DeletionTimestamp.IsZero() {
			t := pvc.DeletionTimestamp.UTC()
			end = &t
		}
	}
	if end != nil && end.Before(start) {
		t := start
		end = &t
	}
	return start, end, true
}
