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

package controller

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

type flushedWindowItem struct {
	usage     *meteringv1alpha1.ResourceUsage
	persisted bool
}

func (r *ResourceMeterReconciler) flushTerminatingNamespace(ctx context.Context, nsName string) error {
	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: nsName}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !isNamespaceTerminating(&ns) {
		return nil
	}

	meters, err := r.listActiveMeters(ctx, r.Client)
	if err != nil || len(meters) == 0 {
		return err
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		selectors, selErr := r.getCompiledSelectors(meter)
		if selErr != nil || !namespaceMatches(meter, selectors.nsSel, &ns) {
			continue
		}
		if err := r.flushMeterForTerminatingNamespace(ctx, meter, selectors.objSel, &ns, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushUnflushedTerminatingNamespaces(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	nsSel labels.Selector,
	now time.Time,
) error {
	var listOpts []client.ListOption
	if nsSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: nsSel})
	}
	var nsList corev1.NamespaceList
	if err := r.List(ctx, &nsList, listOpts...); err != nil {
		return err
	}
	selectors, err := r.getCompiledSelectors(meter)
	if err != nil {
		return err
	}

	for i := range nsList.Items {
		ns := &nsList.Items[i]
		if !isNamespaceTerminating(ns) || !namespaceMatches(meter, nsSel, ns) {
			continue
		}
		flushedKey := meter.Name + "/" + ns.Name + "/" + string(ns.UID)
		if done, ok := r.flushedTermNS.get(flushedKey); ok && done {
			continue
		}
		if err := r.flushMeterForTerminatingNamespace(ctx, meter, selectors.objSel, ns, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushMeterForTerminatingNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	objSel labels.Selector,
	ns *corev1.Namespace,
	now time.Time,
) error {
	logger := log.FromContext(ctx)
	sanitizedMeter := metering.SanitizeLabelValue(meter.Name)

	var allUsages meteringv1alpha1.ResourceUsageList
	if err := r.List(ctx, &allUsages,
		client.InNamespace(ns.Name),
		client.MatchingLabels{meteringv1alpha1.LabelMeterName: sanitizedMeter},
	); err != nil {
		return err
	}

	existingByName := make(map[string]*meteringv1alpha1.ResourceUsage, len(allUsages.Items))
	openRemaining := make(map[string]*meteringv1alpha1.ResourceUsage)
	flushed := make(map[string]flushedWindowItem, len(allUsages.Items))
	for i := range allUsages.Items {
		u := &allUsages.Items[i]
		if u.Spec.MeterRef != meter.Name {
			continue
		}
		existingByName[u.Name] = u
		if !u.Status.WindowClosed {
			openRemaining[u.Name] = u
		} else if !u.Status.Exported || strings.TrimSpace(meter.Spec.ArchiveNamespace) != "" {
			flushed[u.Name] = flushedWindowItem{usage: u.DeepCopy(), persisted: true}
		}
	}

	if err := r.flushLiveResourcesInNamespace(
		ctx, meter, sanitizedMeter, objSel, ns, existingByName, openRemaining, flushed, now,
	); err != nil {
		return err
	}

	r.sealRemainingOpenUsagesOnFlush(ctx, meter, ns.Name, openRemaining, flushed, now)

	records := collectSortedFlushedRecords(flushed)
	exportErr := r.exportFlushedRecords(ctx, meter, ns.Name, records, now)

	archiveNS := strings.TrimSpace(meter.Spec.ArchiveNamespace)
	if archiveNS != "" && archiveNS != ns.Name {
		if err := r.archiveFlushedRecords(ctx, meter, sanitizedMeter, ns.Name, archiveNS, records, now); err != nil {
			logger.Error(err, "Failed to archive flushed ResourceUsages",
				"meter", meter.Name, "sourceNamespace", ns.Name, "archiveNamespace", archiveNS)
			return err
		}
	}

	if exportErr != nil {
		logger.Error(exportErr, "Failed to push flushed records to export sinks",
			"meter", meter.Name, "namespace", ns.Name)
		return exportErr
	}

	r.flushedTermNS.set(meter.Name+"/"+ns.Name+"/"+string(ns.UID), true)
	recordEventf(
		r.Recorder,
		meter,
		ns,
		corev1.EventTypeNormal,
		eventReasonNamespaceFlushed,
		eventActionFlushNamespace,
		"Flushed %d sealed usage record(s) for terminating namespace %s",
		len(records),
		ns.Name,
	)
	return nil
}

func (r *ResourceMeterReconciler) flushLiveResourcesInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	existingByName map[string]*meteringv1alpha1.ResourceUsage,
	openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	var nodeCache *nodeLabelCache
	if len(meter.Spec.Dimensions.NodeLabels) > 0 {
		nodeCache = newNodeLabelCache()
	}

	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
		if err := r.flushPodsInNamespace(
			ctx, meter, sanitizedMeter, objSel, ns, nodeCache, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) {
		if err := r.flushPVCsInNamespace(
			ctx, meter, sanitizedMeter, objSel, ns, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	if r.EnableVolumeSnapshots && meter.Spec.MetersKind(meteringv1alpha1.MeteredKindVolumeSnapshot) {
		if err := r.flushVolumeSnapshotsInNamespace(
			ctx, meter, sanitizedMeter, objSel, ns, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindService) {
		if err := r.flushServicesInNamespace(
			ctx, meter, sanitizedMeter, objSel, ns, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindNode) {
		if err := r.flushNodesInNamespace(
			ctx, meter, sanitizedMeter, ns, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindResourceQuota) {
		if err := r.flushResourceQuotasInNamespace(
			ctx, meter, sanitizedMeter, objSel, ns, existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushPodsInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	nodeCache *nodeLabelCache,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	var podList corev1.PodList
	if err := r.List(ctx, &podList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return err
	}
	delAt := now
	for i := range podList.Items {
		pod := &podList.Items[i]
		start, end, active := metering.PodLifecycleWithPolicy(
			pod, &delAt, meter.Spec.PodPolicy.EffectiveStartPolicy(),
		)
		if !active {
			continue
		}
		var draClaims []metering.DRAClaimAllocation
		if meter.Spec.PodPolicy.EffectiveIncludeDRA() &&
			(len(pod.Spec.ResourceClaims) > 0 || len(pod.Status.ResourceClaimStatuses) > 0) {
			var err error
			draClaims, err = r.resolvePodDRAClaims(ctx, pod)
			if err != nil {
				return err
			}
		}
		reqs := metering.EffectivePodRequestsWithPolicy(pod, meter.Spec.PodPolicy, draClaims)
		if len(reqs) == 0 {
			continue
		}
		var nodeLabels map[string]string
		if len(meter.Spec.Dimensions.NodeLabels) > 0 && pod.Spec.NodeName != "" {
			nodeLabels = nodeCache.get(ctx, r.Client, pod.Spec.NodeName)
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: "v1",
			Kind:       string(meteringv1alpha1.MeteredKindPod),
			Name:       pod.Name,
			UID:        string(pod.UID),
		}
		resolved := r.resolveWorkloadWithEvents(ctx, meter, ns.Name, selfRef, pod.OwnerReferences, now)
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			WorkloadLabels:       resolved.Labels,
			WorkloadAnnotations:  resolved.Annotations,
			NodeLabels:           nodeLabels,
			ResourceLabels:       pod.Labels,
			ResourceAnnotations:  pod.Annotations,
			BuiltinFields:        metering.ExtractPodBuiltinFields(pod),
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPod,
			selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushPVCsInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	var pvcList corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return err
	}
	delAt := now
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		boundStart := r.resolvePVCBoundStart(ctx, pvc)
		start, end, active := metering.PVCLifecycleWithBoundTime(pvc, &delAt, boundStart)
		if !active {
			continue
		}
		reqs := metering.EffectivePVCRequests(pvc)
		if len(reqs) == 0 {
			continue
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: "v1",
			Kind:       string(meteringv1alpha1.MeteredKindPVC),
			Name:       pvc.Name,
			UID:        string(pvc.UID),
		}
		resolved := r.resolveWorkloadWithEvents(ctx, meter, ns.Name, selfRef, pvc.OwnerReferences, now)
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			WorkloadLabels:       resolved.Labels,
			WorkloadAnnotations:  resolved.Annotations,
			ResourceLabels:       pvc.Labels,
			ResourceAnnotations:  pvc.Annotations,
			Extra:                pvcExtraDimensions(pvc),
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPVC,
			selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushVolumeSnapshotsInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	vsList := &unstructured.UnstructuredList{}
	vsList.SetGroupVersionKind(volumeSnapshotListGVK)
	if err := r.List(ctx, vsList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	delAt := now
	for i := range vsList.Items {
		info := parseVolumeSnapshot(&vsList.Items[i])
		start, end, active := metering.VolumeSnapshotLifecycle(info.creationTimestamp, info.readyToUse, &delAt)
		if !active {
			continue
		}
		reqs := metering.EffectiveVolumeSnapshotRequests(info.restoreSize)
		if len(reqs) == 0 {
			continue
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: volumeSnapshotAPIGroup + "/" + volumeSnapshotAPIVersion,
			Kind:       string(meteringv1alpha1.MeteredKindVolumeSnapshot),
			Name:       info.name,
			UID:        string(info.uid),
		}
		resolved := r.resolveWorkloadWithEvents(ctx, meter, ns.Name, selfRef, info.ownerReferences, now)
		var extra map[string]string
		if info.className != "" {
			extra = map[string]string{metering.DimensionVolumeSnapshotClass: info.className}
		}
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			WorkloadLabels:       resolved.Labels,
			WorkloadAnnotations:  resolved.Annotations,
			ResourceLabels:       info.labels,
			ResourceAnnotations:  info.annotations,
			Extra:                extra,
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindVolumeSnapshot,
			selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushServicesInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	var svcList corev1.ServiceList
	if err := r.List(ctx, &svcList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return err
	}
	delAt := now
	for i := range svcList.Items {
		svc := &svcList.Items[i]
		var readyAtPtr *time.Time
		if t, ok := r.svcReadyTimes.get(svc.UID); ok && !t.IsZero() {
			readyAtPtr = &t
		}
		start, end, active := metering.ServiceLifecycle(svc, &delAt, readyAtPtr)
		if !active {
			continue
		}
		reqs := metering.EffectiveLoadBalancerServiceRequests(svc)
		if len(reqs) == 0 {
			continue
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: "v1",
			Kind:       string(meteringv1alpha1.MeteredKindService),
			Name:       svc.Name,
			UID:        string(svc.UID),
		}
		resolved := r.resolveWorkloadWithEvents(ctx, meter, ns.Name, selfRef, svc.OwnerReferences, now)
		var extra map[string]string
		if svc.Spec.LoadBalancerClass != nil {
			if lbClass := strings.TrimSpace(*svc.Spec.LoadBalancerClass); lbClass != "" {
				extra = map[string]string{metering.DimensionLoadBalancerClass: lbClass}
			}
		}
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			WorkloadLabels:       resolved.Labels,
			WorkloadAnnotations:  resolved.Annotations,
			ResourceLabels:       svc.Labels,
			ResourceAnnotations:  svc.Annotations,
			Extra:                extra,
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindService,
			selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushNodesInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	nodesByNS, err := r.collectNodesByTenantNS(ctx, meter)
	if err != nil {
		return err
	}
	delAt := now
	for _, node := range nodesByNS[ns.Name] {
		start, end, active := metering.NodeLifecycle(node, &delAt)
		if !active {
			continue
		}
		reqs := metering.EffectiveNodeRequests(node)
		if len(reqs) == 0 {
			continue
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: "v1",
			Kind:       string(meteringv1alpha1.MeteredKindNode),
			Name:       node.Name,
			UID:        string(node.UID),
		}
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			NodeLabels:           node.Labels,
			ResourceLabels:       node.Labels,
			ResourceAnnotations:  node.Annotations,
			BuiltinFields:        map[string]string{metering.DimensionNodeName: node.Name},
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindNode,
			selfRef, selfRef, nil, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushResourceQuotasInNamespace(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	var rqList corev1.ResourceQuotaList
	if err := r.List(ctx, &rqList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return err
	}
	delAt := now
	for i := range rqList.Items {
		rq := &rqList.Items[i]
		start, end, active := metering.ResourceQuotaLifecycle(rq, &delAt)
		if !active {
			continue
		}
		reqs := metering.EffectiveResourceQuotaRequests(rq)
		if len(reqs) == 0 {
			continue
		}
		selfRef := meteringv1alpha1.ObjectReference{
			APIVersion: "v1",
			Kind:       string(meteringv1alpha1.MeteredKindResourceQuota),
			Name:       rq.Name,
			UID:        string(rq.UID),
		}
		resolved := r.resolveWorkloadWithEvents(ctx, meter, ns.Name, selfRef, rq.OwnerReferences, now)
		dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
			NamespaceLabels:      ns.Labels,
			NamespaceAnnotations: ns.Annotations,
			WorkloadLabels:       resolved.Labels,
			WorkloadAnnotations:  resolved.Annotations,
			ResourceLabels:       rq.Labels,
			ResourceAnnotations:  rq.Annotations,
		})
		if err := r.flushResourceSlices(
			ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindResourceQuota,
			selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, reqs, dims,
			existingByName, openRemaining, flushed, now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) flushResourceSlices(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	activeStart time.Time,
	activeEnd *time.Time,
	reqs corev1.ResourceList,
	dims map[string]string,
	existingByName, openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) error {
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(meter, step, namespace, kind, resourceRef.UID, now)
	if activeEnd != nil && !activeEnd.After(floor) {
		return nil
	}
	windows := metering.SliceWindows(activeStart, activeEnd, floor, now, step)
	if len(windows) == 0 {
		return nil
	}

	sanitizedWorkloadKind := metering.SanitizeLabelValue(workloadRef.Kind)
	sanitizedWorkloadName := metering.SanitizeLabelValue(workloadRef.Name)

	for _, win := range windows {
		win.Closed = true
		usageName := metering.WindowRecordName(meter.Name, kind, resourceRef.Name, resourceRef.UID, win.BucketStart)
		delete(openRemaining, usageName)

		existing := existingByName[usageName]
		if existing != nil && existing.Status.WindowClosed {
			if !existing.Status.Exported || strings.TrimSpace(meter.Spec.ArchiveNamespace) != "" {
				flushed[usageName] = flushedWindowItem{usage: existing.DeepCopy(), persisted: true}
			}
			continue
		}

		item, err := r.upsertOrSynthesizeSealedWindow(
			ctx, meter, sanitizedMeter, namespace, usageName, kind,
			resourceRef, workloadRef, sanitizedWorkloadKind, sanitizedWorkloadName,
			ownerChain, win, reqs, dims, existing, now,
		)
		if err != nil {
			return err
		}
		if item.usage != nil {
			flushed[usageName] = item
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) upsertOrSynthesizeSealedWindow(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace, usageName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	sanitizedWorkloadKind, sanitizedWorkloadName string,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
	existing *meteringv1alpha1.ResourceUsage,
	now time.Time,
) (flushedWindowItem, error) {
	stamp := metering.WindowStamp(win.BucketStart)
	desiredLabels := r.buildDesiredUsageLabels(
		meter, sanitizedMeter, kind,
		sanitizedWorkloadKind, sanitizedWorkloadName, stamp, true, false,
	)

	_, err := r.upsertSingleWindow(
		ctx, meter, sanitizedMeter, namespace, usageName, kind,
		resourceRef, workloadRef, sanitizedWorkloadKind, sanitizedWorkloadName,
		ownerChain, win, reqs, dims, existing, now,
	)
	if err == nil {
		var latest meteringv1alpha1.ResourceUsage
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: usageName}, &latest); getErr == nil {
			return flushedWindowItem{usage: &latest, persisted: true}, nil
		}
	} else if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) {
		return flushedWindowItem{}, err
	}

	var synthesized *meteringv1alpha1.ResourceUsage
	if existing != nil {
		synthesized = existing.DeepCopy()
		applyDesiredLabels(&synthesized.Labels, desiredLabels)
		synthesized.Spec.SourceNamespace = namespace
		if synthesized.Spec.ClusterName == "" {
			synthesized.Spec.ClusterName = r.ClusterName
		}
	} else {
		synthesized = r.buildNewResourceUsage(
			meter, namespace, usageName, namespace, desiredLabels,
			resourceRef, workloadRef, ownerChain, win,
		)
	}
	delta := metering.IntegrateWindow(&synthesized.Status, kind, win, reqs)
	synthesized.Status.Dimensions = dims
	synthesized.Status.WindowClosed = true
	nowMeta := metav1.NewTime(now)
	synthesized.Status.LastUpdateTime = &nowMeta
	meta.SetStatusCondition(&synthesized.Status.Conditions, metav1.Condition{
		Type:               conditionTypeReady,
		Status:             metav1.ConditionTrue,
		Reason:             reasonWindowClosed,
		Message:            "Resource usage flushed on namespace termination",
		ObservedGeneration: synthesized.Generation,
	})
	if !isZeroDelta(delta) {
		metering.RecordUsageDeltaWithCluster(
			r.ClusterName, meter.Name, namespace, workloadRef.Kind, workloadRef.Name, delta,
		)
	}
	metering.RecordWindowSealed(r.ClusterName, meter.Name, string(kind))
	return flushedWindowItem{usage: synthesized, persisted: false}, nil
}

func (r *ResourceMeterReconciler) sealRemainingOpenUsagesOnFlush(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	openRemaining map[string]*meteringv1alpha1.ResourceUsage,
	flushed map[string]flushedWindowItem,
	now time.Time,
) {
	nowMeta := metav1.NewTime(now)
	for name, u := range openRemaining {
		err := r.sealUsageRecord(ctx, namespace, name, meter.Name, now)
		persisted := err == nil
		if err != nil && (apierrors.IsForbidden(err) || apierrors.IsNotFound(err)) {
			persisted = false
		}
		if persisted {
			var latest meteringv1alpha1.ResourceUsage
			if getErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &latest); getErr == nil {
				flushed[name] = flushedWindowItem{usage: &latest, persisted: true}
				continue
			}
		}
		uCopy := u.DeepCopy()
		if uCopy.Status.ActiveRange != nil && uCopy.Status.ActiveRange.EndTime == nil {
			endMeta := uCopy.Status.ActiveRange.LastSampleTime
			uCopy.Status.ActiveRange.EndTime = &endMeta
		}
		uCopy.Status.WindowClosed = true
		uCopy.Status.LastUpdateTime = &nowMeta
		if uCopy.Labels == nil {
			uCopy.Labels = make(map[string]string, 1)
		}
		uCopy.Labels[meteringv1alpha1.LabelWindowClosed] = labelBoolTrue
		flushed[name] = flushedWindowItem{usage: uCopy, persisted: false}
	}
}

func collectSortedFlushedRecords(flushed map[string]flushedWindowItem) []flushedWindowItem {
	if len(flushed) == 0 {
		return nil
	}
	names := make([]string, 0, len(flushed))
	for name := range flushed {
		names = append(names, name)
	}
	slices.Sort(names)

	items := make([]flushedWindowItem, 0, len(names))
	for _, name := range names {
		items = append(items, flushed[name])
	}
	return items
}

func (r *ResourceMeterReconciler) exportFlushedRecords(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sourceNS string,
	items []flushedWindowItem,
	now time.Time,
) error {
	if len(items) == 0 || meter.Spec.Export == nil || !meter.Spec.Export.HasSinks() {
		return nil
	}

	toExport := make([]exporter.ExportRecord, 0, len(items))
	exportIndices := make([]int, 0, len(items))
	for i := range items {
		u := items[i].usage
		if u.Status.Exported {
			continue
		}
		rec := exporter.FromResourceUsage(u, r.ClusterName)
		if rec.SourceNamespace == "" {
			rec.SourceNamespace = sourceNS
		}
		toExport = append(toExport, rec)
		exportIndices = append(exportIndices, i)
	}
	if len(toExport) == 0 {
		return nil
	}

	if err := exportRecordsToMeterSinks(
		ctx, r.metadataReader(), r.DefaultSecretNamespace, meter, r.ClusterName, r.now, toExport,
	); err != nil {
		return err
	}

	exportedAt := metav1.NewTime(now)
	for _, idx := range exportIndices {
		item := items[idx]
		u := item.usage
		u.Status.Exported = true
		u.Status.ExportedAt = &exportedAt
		u.Status.LastExportError = ""
		if u.Labels == nil {
			u.Labels = make(map[string]string, 1)
		}
		u.Labels[meteringv1alpha1.LabelExported] = labelBoolTrue
		meta.SetStatusCondition(&u.Status.Conditions, metav1.Condition{
			Type:               conditionTypeExported,
			Status:             metav1.ConditionTrue,
			Reason:             reasonExportSucceeded,
			Message:            "Flushed usage record exported on namespace termination",
			ObservedGeneration: u.Generation,
		})
		if item.persisted {
			r.markPersistedUsageExported(ctx, u.Namespace, u.Name, exportedAt)
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) markPersistedUsageExported(
	ctx context.Context,
	namespace, name string,
	exportedAt metav1.Time,
) {
	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest meteringv1alpha1.ResourceUsage
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Labels[meteringv1alpha1.LabelExported] != labelBoolTrue {
			if latest.Labels == nil {
				latest.Labels = make(map[string]string, 1)
			}
			latest.Labels[meteringv1alpha1.LabelExported] = labelBoolTrue
			if err := r.Update(ctx, &latest); err != nil {
				if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) {
					return nil
				}
				return err
			}
		}
		if latest.Status.Exported {
			return nil
		}
		latest.Status.Exported = true
		latest.Status.ExportedAt = &exportedAt
		latest.Status.LastExportError = ""
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeExported,
			Status:             metav1.ConditionTrue,
			Reason:             reasonExportSucceeded,
			Message:            "Flushed usage record exported on namespace termination",
			ObservedGeneration: latest.Generation,
		})
		err := r.Status().Update(ctx, &latest)
		if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
}

func (r *ResourceMeterReconciler) archiveFlushedRecords(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, sourceNS, archiveNS string,
	items []flushedWindowItem,
	now time.Time,
) error {
	sanitizedSourceNS := metering.SanitizeLabelValue(sourceNS)
	for i := range items {
		src := items[i].usage
		if err := r.upsertArchivedUsageCopy(ctx, meter, sanitizedMeter, sourceNS, sanitizedSourceNS, archiveNS, src, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) upsertArchivedUsageCopy(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, sourceNS, sanitizedSourceNS, archiveNS string,
	src *meteringv1alpha1.ResourceUsage,
	now time.Time,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		desiredLabels := maps.Clone(src.Labels)
		if desiredLabels == nil {
			desiredLabels = make(map[string]string, 8)
		}
		desiredLabels[meteringv1alpha1.LabelMeterName] = sanitizedMeter
		desiredLabels[meteringv1alpha1.LabelWindowClosed] = labelBoolTrue
		desiredLabels[meteringv1alpha1.LabelSourceNamespace] = sanitizedSourceNS
		if r.ClusterName != "" {
			desiredLabels[meteringv1alpha1.LabelClusterName] = metering.SanitizeLabelValue(r.ClusterName)
		}
		if meter.Spec.Export != nil && meter.Spec.Export.HasSinks() {
			if src.Status.Exported {
				desiredLabels[meteringv1alpha1.LabelExported] = labelBoolTrue
			} else {
				desiredLabels[meteringv1alpha1.LabelExported] = labelBoolFalse
			}
		}

		var existing meteringv1alpha1.ResourceUsage
		getErr := r.Get(ctx, types.NamespacedName{Namespace: archiveNS, Name: src.Name}, &existing)
		if getErr != nil && !apierrors.IsNotFound(getErr) {
			return getErr
		}

		if apierrors.IsNotFound(getErr) {
			specCopy := *src.Spec.DeepCopy()
			specCopy.SourceNamespace = sourceNS
			if specCopy.ClusterName == "" {
				specCopy.ClusterName = r.ClusterName
			}
			archived := &meteringv1alpha1.ResourceUsage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      src.Name,
					Namespace: archiveNS,
					Labels:    desiredLabels,
				},
				Spec: specCopy,
			}
			if err := r.Create(ctx, archived); err != nil {
				return err
			}
			statusCopy := *src.Status.DeepCopy()
			statusCopy.WindowClosed = true
			nowMeta := metav1.NewTime(now)
			statusCopy.LastUpdateTime = &nowMeta
			archived.Status = statusCopy
			return r.Status().Update(ctx, archived)
		}

		if existing.Spec.MeterRef != src.Spec.MeterRef ||
			existing.Spec.ResourceRef != src.Spec.ResourceRef ||
			!existing.Spec.WindowStart.Time.Equal(src.Spec.WindowStart.Time) ||
			!existing.Spec.WindowEnd.Time.Equal(src.Spec.WindowEnd.Time) {
			return nil
		}

		if applyDesiredLabels(&existing.Labels, desiredLabels) {
			if err := r.Update(ctx, &existing); err != nil {
				return err
			}
		}
		if existing.Status.WindowClosed && (!src.Status.Exported || existing.Status.Exported) {
			return nil
		}
		if !existing.Status.WindowClosed {
			statusCopy := *src.Status.DeepCopy()
			statusCopy.WindowClosed = true
			nowMeta := metav1.NewTime(now)
			statusCopy.LastUpdateTime = &nowMeta
			existing.Status = statusCopy
			return r.Status().Update(ctx, &existing)
		}
		if src.Status.Exported && !existing.Status.Exported {
			existing.Status.Exported = true
			existing.Status.ExportedAt = src.Status.ExportedAt.DeepCopy()
			existing.Status.LastExportError = ""
			return r.Status().Update(ctx, &existing)
		}
		return nil
	})
}
