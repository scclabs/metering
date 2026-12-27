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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	// ResourceLoadBalancer is the metered resource name for provisioned LoadBalancer Services.
	ResourceLoadBalancer = corev1.ResourceName("service.k8s.io/loadbalancer")
	// ResourceGateway is the metered resource name for programmed Gateway API Gateways.
	ResourceGateway     = corev1.ResourceName("gateway.networking.k8s.io/gateway")
	draResourcePrefix   = "dra.resource.k8s.io/"
	quotaRequestsPrefix = "requests."
	quotaLimitsPrefix   = "limits."
	quotaCountPrefix    = "count/"
)

// DRAClaimAllocation represents a resolved Dynamic Resource Allocation device claim count.
type DRAClaimAllocation struct {
	DeviceClassName string
	Count           int64
}

// EffectivePodRequestsWithPolicy computes effective Pod resource reservations according to
// PodMeteringPolicy (requests/limits policy, KEP-2837 pod-level resources, PodOverhead, and DRA claims),
// using saturating arithmetic to prevent int64 wraparound evasion (VULN-01).
func EffectivePodRequestsWithPolicy(
	pod *corev1.Pod,
	policy meteringv1alpha1.PodMeteringPolicy,
	draClaims []DRAClaimAllocation,
) corev1.ResourceList {
	if pod == nil {
		return nil
	}
	spec := &pod.Spec
	calcPolicy := policy.EffectiveResourcePolicy()
	includeOverhead := policy.IncludeOverhead && len(spec.Overhead) > 0
	includeDRA := policy.EffectiveIncludeDRA() && len(draClaims) > 0

	// Fast path: single regular container with default policy and no pod-level/overhead/DRA/filter extras.
	if calcPolicy == meteringv1alpha1.ResourceCalculationPolicyRequests &&
		spec.Resources == nil &&
		!includeOverhead &&
		!includeDRA &&
		policy.ResourceFilter == nil &&
		len(spec.InitContainers) == 0 &&
		len(spec.Containers) == 1 {
		return effectiveSingleContainerRequests(&spec.Containers[0], pod.Status.ContainerStatuses)
	}

	allocated := collectAllocatedResources(pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses)
	containerReqs := func(c *corev1.Container) corev1.ResourceList {
		reqs := c.Resources.Requests
		if allocated != nil {
			if r, ok := allocated[c.Name]; ok {
				reqs = mergeAllocatedRequests(reqs, r)
			}
		}
		return applyResourcePolicy(reqs, c.Resources.Limits, calcPolicy)
	}

	formats := make(map[corev1.ResourceName]resource.Format, 4)
	regular := make(map[corev1.ResourceName]int64, 4)
	for i := range spec.Containers {
		addResourceUnits(containerReqs(&spec.Containers[i]), regular, formats)
	}

	sidecars, maxInit := accumulateInitRequests(spec.InitContainers, containerReqs, formats)

	var podLevel map[corev1.ResourceName]int64
	if spec.Resources != nil {
		podReqs := applyResourcePolicy(spec.Resources.Requests, spec.Resources.Limits, calcPolicy)
		if len(podReqs) > 0 {
			podLevel = make(map[corev1.ResourceName]int64, len(podReqs))
			addResourceUnits(podReqs, podLevel, formats)
		}
	}

	finalUnits := make(map[corev1.ResourceName]int64, len(formats))
	for resName := range formats {
		eff := max(podLevel[resName], max(satAdd(regular[resName], sidecars[resName]), maxInit[resName]))
		if eff > 0 {
			finalUnits[resName] = eff
		}
	}

	if includeOverhead {
		addResourceUnits(spec.Overhead, finalUnits, formats)
	}

	if includeDRA {
		addDRAClaims(draClaims, finalUnits, formats)
	}

	if len(finalUnits) == 0 {
		return nil
	}

	out := make(corev1.ResourceList, len(finalUnits))
	for resName, val := range finalUnits {
		if val <= 0 || !matchesResourceFilter(string(resName), policy.ResourceFilter) {
			continue
		}
		out[resName] = unitsToQuantity(resName, val, formats[resName])
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// matchesResourceFilter reports whether resource name passes an optional PodMeteringPolicy ResourceFilterSpec.
func matchesResourceFilter(name string, f *meteringv1alpha1.ResourceFilterSpec) bool {
	if f == nil {
		return true
	}
	for _, ex := range f.ExcludePrefixes {
		if ex = strings.TrimSpace(ex); ex != "" && (name == ex || strings.HasPrefix(name, ex)) {
			return false
		}
	}
	if len(f.IncludePrefixes) == 0 {
		return true
	}
	for _, inc := range f.IncludePrefixes {
		if inc = strings.TrimSpace(inc); inc != "" && (name == inc || strings.HasPrefix(name, inc)) {
			return true
		}
	}
	return false
}

func addDRAClaims(
	draClaims []DRAClaimAllocation,
	dst map[corev1.ResourceName]int64,
	formats map[corev1.ResourceName]resource.Format,
) {
	for _, claim := range draClaims {
		cls := strings.TrimSpace(claim.DeviceClassName)
		if cls == "" || claim.Count <= 0 {
			continue
		}
		resName := corev1.ResourceName(draResourcePrefix + cls)
		if _, exists := formats[resName]; !exists {
			formats[resName] = resource.DecimalSI
		}
		dst[resName] = satAdd(dst[resName], claim.Count)
	}
}

func addResourceUnits(
	reqs corev1.ResourceList,
	dst map[corev1.ResourceName]int64,
	formats map[corev1.ResourceName]resource.Format,
) {
	for name, q := range reqs {
		if q.Sign() <= 0 {
			continue
		}
		if _, exists := formats[name]; !exists {
			formats[name] = q.Format
		}
		if u := quantityToUnits(name, q); u > 0 {
			dst[name] = satAdd(dst[name], u)
		}
	}
}

func applyResourcePolicy(
	reqs, limits corev1.ResourceList,
	policy meteringv1alpha1.ResourceCalculationPolicy,
) corev1.ResourceList {
	if policy == meteringv1alpha1.ResourceCalculationPolicyRequests || len(limits) == 0 {
		return reqs
	}

	out := make(corev1.ResourceList, len(reqs)+len(limits))
	for name, q := range reqs {
		if q.Sign() > 0 {
			out[name] = q
		}
	}
	for name, lq := range limits {
		if lq.Sign() <= 0 {
			continue
		}
		rq, exists := out[name]
		switch policy {
		case meteringv1alpha1.ResourceCalculationPolicyRequestsOrLimits:
			if !exists || rq.Sign() <= 0 {
				out[name] = lq
			}
		case meteringv1alpha1.ResourceCalculationPolicyMaxRequestsLimits:
			if !exists || lq.Cmp(rq) > 0 {
				out[name] = lq
			}
		}
	}
	return out
}

// mergeAllocatedRequests overlays KEP-753/KEP-1287 AllocatedResources onto base Requests
// per resource key so partial in-place resizes (e.g. cpu/memory only) never drop GPU or
// ephemeral-storage requests from spec.containers[].resources.requests.
func mergeAllocatedRequests(base, alloc corev1.ResourceList) corev1.ResourceList {
	if len(alloc) == 0 {
		return base
	}
	if len(base) == 0 {
		return alloc
	}
	out := make(corev1.ResourceList, len(base)+len(alloc))
	maps.Copy(out, base)
	maps.Copy(out, alloc)
	return out
}

func effectiveSingleContainerRequests(
	c *corev1.Container,
	statuses []corev1.ContainerStatus,
) corev1.ResourceList {
	reqs := c.Resources.Requests
	for i := range statuses {
		if statuses[i].Name == c.Name && len(statuses[i].AllocatedResources) > 0 {
			reqs = mergeAllocatedRequests(reqs, statuses[i].AllocatedResources)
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
				s := satAdd(sidecars[name], u)
				sidecars[name] = s
				if s > maxInit[name] {
					maxInit[name] = s
				}
			} else if peak := satAdd(sidecars[name], u); peak > maxInit[name] {
				maxInit[name] = peak
			}
		}
	}
	return sidecars, maxInit
}

func quantityToUnits(name corev1.ResourceName, q resource.Quantity) int64 {
	if name == corev1.ResourceCPU {
		return SafeMilliValue(q)
	}
	return SafeValue(q)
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

// EffectivePodRatesWithPolicy computes compact per-second engine rates directly for a Pod,
// avoiding intermediate corev1.ResourceList allocations on the single-container fast path.
func EffectivePodRatesWithPolicy(
	pod *corev1.Pod,
	policy meteringv1alpha1.PodMeteringPolicy,
	draClaims []DRAClaimAllocation,
) (Vec, []ExtEntry) {
	if pod == nil {
		return Vec{}, nil
	}
	spec := &pod.Spec
	if policy.EffectiveResourcePolicy() == meteringv1alpha1.ResourceCalculationPolicyRequests &&
		spec.Resources == nil &&
		(!policy.IncludeOverhead || len(spec.Overhead) == 0) &&
		(!policy.EffectiveIncludeDRA() || len(draClaims) == 0) &&
		policy.ResourceFilter == nil &&
		len(spec.InitContainers) == 0 &&
		len(spec.Containers) == 1 {
		c := &spec.Containers[0]
		reqs := c.Resources.Requests
		for i := range pod.Status.ContainerStatuses {
			if pod.Status.ContainerStatuses[i].Name == c.Name && len(pod.Status.ContainerStatuses[i].AllocatedResources) > 0 {
				reqs = mergeAllocatedRequests(reqs, pod.Status.ContainerStatuses[i].AllocatedResources)
				break
			}
		}
		return RatesFor(meteringv1alpha1.MeteredKindPod, reqs)
	}
	return RatesFor(meteringv1alpha1.MeteredKindPod, EffectivePodRequestsWithPolicy(pod, policy, draClaims))
}

// PodLifecycleWithPolicy extracts the active interval [start, end) for a Pod according to PodStartPolicy.
// Unscheduled Pending Pods (under Scheduled) or non-Running/non-terminal Pods (under Running) return active=false.
func PodLifecycleWithPolicy(
	pod *corev1.Pod,
	deletedAt *time.Time,
	policy meteringv1alpha1.PodStartPolicy,
) (start time.Time, end *time.Time, active bool) {
	if pod == nil {
		return time.Time{}, nil, false
	}

	scheduledAt := podConditionTime(pod.Status.Conditions, corev1.PodScheduled)
	isTerminal := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	wasScheduled := pod.Spec.NodeName != "" || !scheduledAt.IsZero() ||
		len(pod.Status.ContainerStatuses) > 0 || len(pod.Status.InitContainerStatuses) > 0

	var ok bool
	if policy == meteringv1alpha1.PodStartPolicyRunning {
		if pod.Status.Phase != corev1.PodRunning && (!isTerminal || !wasScheduled) {
			return time.Time{}, nil, false
		}
		start, ok = podRunningStartTime(pod, scheduledAt)
	} else {
		isRunningOrBound := pod.Spec.NodeName != "" || !scheduledAt.IsZero() ||
			pod.Status.Phase == corev1.PodRunning || (isTerminal && wasScheduled)
		if !isRunningOrBound {
			return time.Time{}, nil, false
		}
		start, ok = podStartTime(pod, scheduledAt)
	}
	if !ok {
		return time.Time{}, nil, false
	}
	end = podEndTime(pod, start, deletedAt, isTerminal)
	return start, end, true
}

func podConditionTime(conds []corev1.PodCondition, condType corev1.PodConditionType) time.Time {
	for i := range conds {
		cond := &conds[i]
		if cond.Type == condType && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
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

func podRunningStartTime(pod *corev1.Pod, scheduledAt time.Time) (time.Time, bool) {
	if earliest := earliestContainerStart(pod); !earliest.IsZero() {
		return earliest, true
	}
	if readyAt := podConditionTime(pod.Status.Conditions, corev1.PodReady); !readyAt.IsZero() {
		return readyAt, true
	}
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		return pod.Status.StartTime.UTC(), true
	}
	return podStartTime(pod, scheduledAt)
}

func earliestContainerStart(pod *corev1.Pod) time.Time {
	var earliest time.Time
	record := func(t time.Time) {
		if t.IsZero() {
			return
		}
		u := t.UTC()
		if earliest.IsZero() || u.Before(earliest) {
			earliest = u
		}
	}

	for i := range pod.Status.ContainerStatuses {
		record(containerStateStart(&pod.Status.ContainerStatuses[i]))
	}

	if len(pod.Status.InitContainerStatuses) > 0 && len(pod.Spec.InitContainers) > 0 {
		sidecars := make(map[string]struct{}, len(pod.Spec.InitContainers))
		for i := range pod.Spec.InitContainers {
			ic := &pod.Spec.InitContainers[i]
			if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
				sidecars[ic.Name] = struct{}{}
			}
		}
		for i := range pod.Status.InitContainerStatuses {
			cs := &pod.Status.InitContainerStatuses[i]
			if _, ok := sidecars[cs.Name]; ok {
				record(containerStateStart(cs))
			}
		}
	}
	return earliest
}

func containerStateStart(cs *corev1.ContainerStatus) time.Time {
	if cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
		return cs.State.Running.StartedAt.Time
	}
	if cs.State.Terminated != nil && !cs.State.Terminated.StartedAt.IsZero() {
		return cs.State.Terminated.StartedAt.Time
	}
	return time.Time{}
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
			// Evicted/Failed Pods without terminated container states: use the observed failure
			// transition (Ready=False / DisruptionTarget) instead of collapsing usage to zero.
			t := start
			for i := range pod.Status.Conditions {
				c := &pod.Status.Conditions[i]
				if (c.Type == corev1.PodReady || c.Type == corev1.DisruptionTarget) && c.LastTransitionTime.UTC().After(t) {
					t = c.LastTransitionTime.UTC()
				}
			}
			end = &t
		}
		if end.Before(start) {
			t := start
			end = &t
		}
		return end
	}
	return resolveDeletedEnd(start, deletedAt, pod.DeletionTimestamp)
}

func latestContainerFinish(pod *corev1.Pod) time.Time {
	var latest time.Time
	anyRegularStarted := false
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.State.Running != nil || cs.State.Terminated != nil {
			anyRegularStarted = true
		}
		if t := cs.State.Terminated; t != nil && t.FinishedAt.After(latest) {
			latest = t.FinishedAt.UTC()
		}
	}
	// If regular containers started running but none reported a Terminated.FinishedAt (e.g. abrupt
	// node loss or eviction), do not collapse execution time back to an earlier InitContainer finish.
	if anyRegularStarted && latest.IsZero() {
		return time.Time{}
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
	if q, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok && SafeValue(q) > 0 {
		return corev1.ResourceList{corev1.ResourceStorage: q.DeepCopy()}
	}
	if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok && SafeValue(q) > 0 {
		return corev1.ResourceList{corev1.ResourceStorage: q.DeepCopy()}
	}
	return nil
}

// PVCLifecycleWithBoundTime extracts the active interval [start, end) for a PersistentVolumeClaim,
// using boundAt as start when non-zero and strictly after pvc.CreationTimestamp to prevent
// WaitForFirstConsumer Pending backfill.
func PVCLifecycleWithBoundTime(
	pvc *corev1.PersistentVolumeClaim,
	deletedAt *time.Time,
	boundAt *time.Time,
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

	var ok bool
	start, ok = startFromCreationOrReady(pvc.CreationTimestamp, boundAt)
	if !ok {
		return time.Time{}, nil, false
	}

	if deletedAt != nil && !deletedAt.IsZero() {
		end = resolveDeletedEnd(start, deletedAt, pvc.DeletionTimestamp)
	} else if pvc.Status.Phase == corev1.ClaimLost &&
		pvc.DeletionTimestamp != nil && !pvc.DeletionTimestamp.IsZero() {
		t := pvc.DeletionTimestamp.UTC()
		if t.Before(start) {
			t = start
		}
		end = &t
	}
	return start, end, true
}

// ResolvePVCBoundStart picks the best bound start timestamp after pvc.CreationTimestamp
// from the bound PV's CreationTimestamp and an observed ClaimBound timestamp.
func ResolvePVCBoundStart(
	pvc *corev1.PersistentVolumeClaim,
	pvCreationTime, observedBoundAt *time.Time,
) *time.Time {
	if pvc == nil {
		return nil
	}
	created := pvc.CreationTimestamp.UTC()
	pvValid := pvCreationTime != nil && !pvCreationTime.IsZero() && pvCreationTime.UTC().After(created)
	obsValid := observedBoundAt != nil && !observedBoundAt.IsZero() && observedBoundAt.UTC().After(created)

	switch {
	case pvValid && obsValid:
		t := pvCreationTime.UTC()
		if observedBoundAt.UTC().Before(t) {
			t = observedBoundAt.UTC()
		}
		return &t
	case pvValid:
		t := pvCreationTime.UTC()
		return &t
	case obsValid:
		t := observedBoundAt.UTC()
		return &t
	default:
		return nil
	}
}

// EffectiveVolumeSnapshotRequests returns the VolumeSnapshot restoreSize under corev1.ResourceStorage.
func EffectiveVolumeSnapshotRequests(restoreSize *resource.Quantity) corev1.ResourceList {
	if restoreSize == nil || SafeValue(*restoreSize) <= 0 {
		return nil
	}
	return corev1.ResourceList{corev1.ResourceStorage: restoreSize.DeepCopy()}
}

// VolumeSnapshotLifecycle extracts [start, end) for a VolumeSnapshot, active only when readyToUse is true.
// When readyAt is non-zero and strictly after creationTime, readyAt is used to prevent backfilling upload time.
func VolumeSnapshotLifecycle(
	creationTime time.Time,
	readyToUse bool,
	deletedAt, readyAt *time.Time,
) (start time.Time, end *time.Time, active bool) {
	if !readyToUse || creationTime.IsZero() {
		return time.Time{}, nil, false
	}
	start = creationTime.UTC()
	if readyAt != nil && !readyAt.IsZero() && readyAt.UTC().After(start) {
		start = readyAt.UTC()
	}
	end = resolveDeletedEnd(start, deletedAt, nil)
	return start, end, true
}

// GatewayLifecycle extracts [start, end) for a Gateway, active only when provisioned is true.
// When readyAt is non-zero and strictly after creationTime, readyAt prevents backfilling unprogrammed time.
func GatewayLifecycle(
	creationTime time.Time,
	provisioned bool,
	deletedAt, readyAt *time.Time,
) (start time.Time, end *time.Time, active bool) {
	if !provisioned || creationTime.IsZero() {
		return time.Time{}, nil, false
	}
	start = creationTime.UTC()
	if readyAt != nil && !readyAt.IsZero() && readyAt.UTC().After(start) {
		start = readyAt.UTC()
	}
	end = resolveDeletedEnd(start, deletedAt, nil)
	return start, end, true
}

// EffectiveLoadBalancerServiceRequests returns 1 unit of service.k8s.io/loadbalancer
// only when svc is a LoadBalancer Service with at least one provisioned Ingress entry.
func EffectiveLoadBalancerServiceRequests(svc *corev1.Service) corev1.ResourceList {
	if svc == nil ||
		svc.Spec.Type != corev1.ServiceTypeLoadBalancer ||
		len(svc.Status.LoadBalancer.Ingress) == 0 {
		return nil
	}
	return corev1.ResourceList{
		ResourceLoadBalancer: *resource.NewQuantity(1, resource.DecimalSI),
	}
}

// ServiceLifecycle extracts [start, end) for a LoadBalancer Service with provisioned Ingress.
func ServiceLifecycle(
	svc *corev1.Service,
	deletedAt *time.Time,
	readyAt *time.Time,
) (start time.Time, end *time.Time, active bool) {
	if svc == nil ||
		svc.Spec.Type != corev1.ServiceTypeLoadBalancer ||
		len(svc.Status.LoadBalancer.Ingress) == 0 {
		return time.Time{}, nil, false
	}
	var ok bool
	start, ok = startFromCreationOrReady(svc.CreationTimestamp, readyAt)
	if !ok {
		return time.Time{}, nil, false
	}
	end = resolveDeletedEnd(start, deletedAt, svc.DeletionTimestamp)
	return start, end, true
}

// EffectiveNodeRequests returns positive entries of node.Status.Allocatable.
func EffectiveNodeRequests(node *corev1.Node) corev1.ResourceList {
	if node == nil || len(node.Status.Allocatable) == 0 {
		return nil
	}
	out := make(corev1.ResourceList, len(node.Status.Allocatable))
	for name, q := range node.Status.Allocatable {
		if q.Sign() <= 0 {
			continue
		}
		out[name] = q.DeepCopy()
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NodeLifecycle extracts the active interval [start, end) for a Node.
func NodeLifecycle(node *corev1.Node, deletedAt *time.Time) (start time.Time, end *time.Time, active bool) {
	if node == nil || node.CreationTimestamp.IsZero() {
		return time.Time{}, nil, false
	}
	start = node.CreationTimestamp.UTC()
	end = resolveDeletedEnd(start, deletedAt, node.DeletionTimestamp)
	return start, end, true
}

// EffectiveResourceQuotaRequests reads rq.Status.Hard (or fallback rq.Spec.Hard), normalizes
// request keys, ignores object-count/count/*/limits.* keys, and takes max on duplicate normalized keys.
func EffectiveResourceQuotaRequests(rq *corev1.ResourceQuota) corev1.ResourceList {
	if rq == nil {
		return nil
	}
	hard := rq.Status.Hard
	if len(hard) == 0 {
		hard = rq.Spec.Hard
	}
	if len(hard) == 0 {
		return nil
	}
	out := make(corev1.ResourceList, len(hard))
	for rawName, q := range hard {
		if q.Sign() <= 0 {
			continue
		}
		norm, ok := normalizeQuotaResourceName(string(rawName))
		if !ok {
			continue
		}
		if existing, exists := out[norm]; !exists || q.Cmp(existing) > 0 {
			out[norm] = q.DeepCopy()
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeQuotaResourceName(raw string) (corev1.ResourceName, bool) {
	if raw == "" ||
		isObjectCountQuotaResource(raw) ||
		strings.HasPrefix(raw, quotaCountPrefix) ||
		strings.HasPrefix(raw, quotaLimitsPrefix) {
		return "", false
	}
	switch raw {
	case "requests.cpu", string(corev1.ResourceCPU):
		return corev1.ResourceCPU, true
	case "requests.memory", string(corev1.ResourceMemory):
		return corev1.ResourceMemory, true
	case "requests.ephemeral-storage", string(corev1.ResourceEphemeralStorage):
		return corev1.ResourceEphemeralStorage, true
	case "requests.storage", string(corev1.ResourceStorage):
		return corev1.ResourceStorage, true
	default:
		if ext, ok := strings.CutPrefix(raw, quotaRequestsPrefix); ok {
			if ext == "" || isObjectCountQuotaResource(ext) {
				return "", false
			}
			return corev1.ResourceName(ext), true
		}
		return corev1.ResourceName(raw), true
	}
}

func isObjectCountQuotaResource(name string) bool {
	switch name {
	case string(corev1.ResourcePods),
		"services",
		"services.loadbalancers",
		"services.nodeports",
		"persistentvolumeclaims",
		"configmaps",
		"secrets",
		"replicationcontrollers",
		"resourcequotas":
		return true
	default:
		return strings.HasSuffix(name, ".storageclass.storage.k8s.io/persistentvolumeclaims")
	}
}

// ResourceQuotaLifecycle extracts the active interval [start, end) for a ResourceQuota.
func ResourceQuotaLifecycle(
	rq *corev1.ResourceQuota,
	deletedAt *time.Time,
) (start time.Time, end *time.Time, active bool) {
	if rq == nil || rq.CreationTimestamp.IsZero() {
		return time.Time{}, nil, false
	}
	start = rq.CreationTimestamp.UTC()
	end = resolveDeletedEnd(start, deletedAt, rq.DeletionTimestamp)
	return start, end, true
}

func startFromCreationOrReady(created metav1.Time, readyAt *time.Time) (time.Time, bool) {
	hasCreated := !created.IsZero()
	hasReady := readyAt != nil && !readyAt.IsZero()
	if !hasCreated && !hasReady {
		return time.Time{}, false
	}
	if !hasCreated {
		return readyAt.UTC(), true
	}
	start := created.UTC()
	if hasReady && readyAt.UTC().After(start) {
		start = readyAt.UTC()
	}
	return start, true
}

// resolveDeletedEnd returns the actual DeleteEvent observation time clamped to >= start.
// It intentionally does NOT roll back to metadata.deletionTimestamp because resources holding
// finalizers (e.g. kubernetes.io/pvc-protection, load-balancer-cleanup) remain bound and consume
// capacity until the object is actually removed at deletedAt.
func resolveDeletedEnd(start time.Time, deletedAt *time.Time, _ *metav1.Time) *time.Time {
	if deletedAt == nil || deletedAt.IsZero() {
		return nil
	}
	t := deletedAt.UTC()
	if t.Before(start) {
		t = start
	}
	return &t
}
