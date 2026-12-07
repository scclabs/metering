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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

type volumeSnapshotInfo struct {
	name              string
	namespace         string
	uid               types.UID
	creationTimestamp time.Time
	deletionTimestamp *metav1.Time
	labels            map[string]string
	annotations       map[string]string
	ownerReferences   []metav1.OwnerReference
	className         string
	readyToUse        bool
	restoreSize       *resource.Quantity
}

func (r *ResourceMeterReconciler) reconcileSinglePodEvent(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedPods.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedPods.requeue(namespace, name, deleted)
		}
	}()

	ns, meters, ok, err := r.prepareSingleNamespacedEvent(ctx, reader, namespace)
	if err != nil || !ok {
		return err
	}

	var livePod corev1.Pod
	hasLive, err := fetchLiveObject(ctx, reader, types.NamespacedName{Namespace: namespace, Name: name}, &livePod)
	if err != nil {
		return err
	}
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	now := r.now()
	var nodeCache *nodeLabelCache
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		if len(meter.Spec.Dimensions.NodeLabels) > 0 && nodeCache == nil {
			nodeCache = newNodeLabelCache()
		}
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.Labels)) {
				delAt := entry.deletedAt
				if err := r.meterPod(
					ctx, reader, meter, sanitizedMeter, ns, entry.obj, &delAt, nil, nil, nodeCache, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(livePod.Labels))) {
			if err := r.meterPod(
				ctx, reader, meter, sanitizedMeter, ns, &livePod, nil, nil, nil, nodeCache, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSinglePVCEvent(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedPVCs.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedPVCs.requeue(namespace, name, deleted)
		}
	}()

	ns, meters, ok, err := r.prepareSingleNamespacedEvent(ctx, reader, namespace)
	if err != nil || !ok {
		return err
	}

	var livePVC corev1.PersistentVolumeClaim
	hasLive, err := fetchLiveObject(ctx, reader, types.NamespacedName{Namespace: namespace, Name: name}, &livePVC)
	if err != nil {
		return err
	}
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.Labels)) {
				delAt := entry.deletedAt
				if err := r.meterPVC(
					ctx, reader, meter, sanitizedMeter, ns, entry.obj, &delAt, nil, nil, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(livePVC.Labels))) {
			if err := r.meterPVC(
				ctx, reader, meter, sanitizedMeter, ns, &livePVC, nil, nil, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSingleServiceEvent(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedServices.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedServices.requeue(namespace, name, deleted)
		}
	}()

	ns, meters, ok, err := r.prepareSingleNamespacedEvent(ctx, reader, namespace)
	if err != nil || !ok {
		return err
	}

	var liveSvc corev1.Service
	hasLive, err := fetchLiveObject(ctx, reader, types.NamespacedName{Namespace: namespace, Name: name}, &liveSvc)
	if err != nil {
		return err
	}
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindService) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.Labels)) {
				delAt := entry.deletedAt
				if err := r.meterService(
					ctx, reader, meter, sanitizedMeter, ns, entry.obj, &delAt, nil, nil, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(liveSvc.Labels))) {
			if err := r.meterService(
				ctx, reader, meter, sanitizedMeter, ns, &liveSvc, nil, nil, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSingleVolumeSnapshotEvent(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedVolumeSnapshots.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedVolumeSnapshots.requeue(namespace, name, deleted)
		}
	}()

	if !r.EnableVolumeSnapshots {
		return nil
	}
	ns, meters, ok, err := r.prepareSingleNamespacedEvent(ctx, reader, namespace)
	if err != nil || !ok {
		return err
	}

	liveVS := &unstructured.Unstructured{}
	liveVS.SetGroupVersionKind(volumeSnapshotGVK)
	liveErr := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, liveVS)
	if liveErr != nil && !apierrors.IsNotFound(liveErr) && !meta.IsNoMatchError(liveErr) {
		return liveErr
	}
	hasLive := liveErr == nil
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindVolumeSnapshot) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.GetLabels())) {
				delAt := entry.deletedAt
				if err := r.meterVolumeSnapshot(
					ctx, reader, meter, sanitizedMeter, ns, entry.obj, &delAt, nil, nil, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(liveVS.GetLabels()))) {
			if err := r.meterVolumeSnapshot(
				ctx, reader, meter, sanitizedMeter, ns, liveVS, nil, nil, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSingleResourceQuotaEvent(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedResourceQuotas.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedResourceQuotas.requeue(namespace, name, deleted)
		}
	}()

	ns, meters, ok, err := r.prepareSingleNamespacedEvent(ctx, reader, namespace)
	if err != nil || !ok {
		return err
	}

	var liveRQ corev1.ResourceQuota
	hasLive, err := fetchLiveObject(ctx, reader, types.NamespacedName{Namespace: namespace, Name: name}, &liveRQ)
	if err != nil {
		return err
	}
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindResourceQuota) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.Labels)) {
				delAt := entry.deletedAt
				if err := r.meterResourceQuota(
					ctx, reader, meter, sanitizedMeter, ns, entry.obj, &delAt, nil, nil, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(liveRQ.Labels))) {
			if err := r.meterResourceQuota(
				ctx, reader, meter, sanitizedMeter, ns, &liveRQ, nil, nil, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSingleNodeEvent(
	ctx context.Context,
	reader client.Reader,
	name string,
) (retErr error) {
	if reader == nil {
		reader = r.Client
	}
	deleted := r.deletedNodes.pop("", name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedNodes.requeue("", name, deleted)
		}
	}()

	var liveNode corev1.Node
	hasLive, err := fetchLiveObject(ctx, reader, types.NamespacedName{Name: name}, &liveNode)
	if err != nil {
		return err
	}
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	meters, err := r.listActiveMeters(ctx, reader)
	if err != nil || len(meters) == 0 {
		return err
	}

	now := r.now()
	for i := range meters {
		meter := &meters[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindNode) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil {
			continue
		}
		nodeSel, err := compileNodeSelector(meter.Spec.NodeMetering)
		if err != nil {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			delAt := entry.deletedAt
			if err := r.processNodeForSingleMeter(
				ctx, reader, meter, sanitizedMeter, selectors.nsSel, nodeSel, entry.obj, &delAt, now,
			); err != nil {
				return err
			}
		}
		if hasLive {
			if err := r.processNodeForSingleMeter(
				ctx, reader, meter, sanitizedMeter, selectors.nsSel, nodeSel, &liveNode, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) processNodeForSingleMeter(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	nsSel, nodeSel labels.Selector,
	node *corev1.Node,
	deletedAt *time.Time,
	now time.Time,
) error {
	if node == nil {
		return nil
	}
	if nodeSel != nil && !nodeSel.Matches(labels.Set(node.Labels)) {
		return nil
	}
	tenantNSName := strings.TrimSpace(node.Labels[meter.Spec.NodeMetering.EffectiveTenantNamespaceLabel()])
	if tenantNSName == "" {
		return nil
	}
	var ns corev1.Namespace
	if err := reader.Get(ctx, types.NamespacedName{Name: tenantNSName}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) || !namespaceMatches(meter, nsSel, &ns) {
		return nil
	}
	return r.meterNode(ctx, reader, meter, sanitizedMeter, &ns, node, deletedAt, nil, nil, now)
}

func (r *ResourceMeterReconciler) prepareSingleNamespacedEvent(
	ctx context.Context,
	reader client.Reader,
	namespace string,
) (*corev1.Namespace, []meteringv1alpha1.ResourceMeter, bool, error) {
	var ns corev1.Namespace
	if err := reader.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return nil, nil, false, client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) {
		return nil, nil, false, nil
	}
	meters, err := r.listActiveMeters(ctx, reader)
	if err != nil || len(meters) == 0 {
		return nil, nil, false, err
	}
	return &ns, meters, true, nil
}

func (r *ResourceMeterReconciler) listActiveMeters(
	ctx context.Context,
	reader client.Reader,
) ([]meteringv1alpha1.ResourceMeter, error) {
	var list meteringv1alpha1.ResourceMeterList
	if err := reader.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]meteringv1alpha1.ResourceMeter, 0, len(list.Items))
	for i := range list.Items {
		m := &list.Items[i]
		if !m.Spec.Paused && m.DeletionTimestamp.IsZero() {
			out = append(out, *m)
		}
	}
	return out, nil
}

func fetchLiveObject(
	ctx context.Context,
	reader client.Reader,
	key types.NamespacedName,
	obj client.Object,
) (bool, error) {
	err := reader.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func compileNodeSelector(policy *meteringv1alpha1.NodeMeteringPolicy) (labels.Selector, error) {
	if policy == nil || policy.NodeSelector == nil {
		return nil, nil
	}
	return metav1.LabelSelectorAsSelector(policy.NodeSelector)
}

func (r *ResourceMeterReconciler) collectNodesByTenantNS(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
) (map[string][]*corev1.Node, error) {
	if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindNode) {
		return nil, nil
	}
	nodeSel, err := compileNodeSelector(meter.Spec.NodeMetering)
	if err != nil {
		return nil, err
	}
	var listOpts []client.ListOption
	if nodeSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: nodeSel})
	}
	var nodeList corev1.NodeList
	if err := r.List(ctx, &nodeList, listOpts...); err != nil {
		return nil, err
	}
	tenantLabel := meter.Spec.NodeMetering.EffectiveTenantNamespaceLabel()
	byNS := make(map[string][]*corev1.Node, len(nodeList.Items))
	for i := range nodeList.Items {
		node := &nodeList.Items[i]
		if nodeSel != nil && !nodeSel.Matches(labels.Set(node.Labels)) {
			continue
		}
		targetNS := strings.TrimSpace(node.Labels[tenantLabel])
		if targetNS == "" {
			continue
		}
		byNS[targetNS] = append(byNS[targetNS], node)
	}
	return byNS, nil
}

func (r *ResourceMeterReconciler) reconcileNamespacePods(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	nodeCache *nodeLabelCache,
	now time.Time,
) (map[string]struct{}, error) {
	var podList corev1.PodList
	if err := r.List(ctx, &podList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return nil, err
	}
	livePods := make(map[string]struct{}, len(podList.Items))
	for i := range podList.Items {
		pod := &podList.Items[i]
		livePods[pod.Name+"/"+string(pod.UID)] = struct{}{}
		if err := r.meterPod(
			ctx, r.Client, meter, sanitizedMeter, ns, pod, nil, openByName, tracker, nodeCache, now,
		); err != nil {
			return nil, err
		}
	}
	return livePods, nil
}

func (r *ResourceMeterReconciler) reconcileNamespacePVCs(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) (map[string]struct{}, error) {
	var pvcList corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return nil, err
	}
	livePVCs := make(map[string]struct{}, len(pvcList.Items))
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		livePVCs[pvc.Name+"/"+string(pvc.UID)] = struct{}{}
		if err := r.meterPVC(
			ctx, r.Client, meter, sanitizedMeter, ns, pvc, nil, openByName, tracker, now,
		); err != nil {
			return nil, err
		}
	}
	return livePVCs, nil
}

func (r *ResourceMeterReconciler) reconcileNamespaceServices(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) (map[string]struct{}, error) {
	var svcList corev1.ServiceList
	if err := r.List(ctx, &svcList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return nil, err
	}
	liveSvcs := make(map[string]struct{}, len(svcList.Items))
	for i := range svcList.Items {
		svc := &svcList.Items[i]
		if svc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(svc.Status.LoadBalancer.Ingress) > 0 {
			liveSvcs[svc.Name+"/"+string(svc.UID)] = struct{}{}
		}
		if err := r.meterService(
			ctx, r.Client, meter, sanitizedMeter, ns, svc, nil, openByName, tracker, now,
		); err != nil {
			return nil, err
		}
	}
	return liveSvcs, nil
}

func (r *ResourceMeterReconciler) reconcileNamespaceVolumeSnapshots(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) (map[string]struct{}, error) {
	vsList := &unstructured.UnstructuredList{}
	vsList.SetGroupVersionKind(volumeSnapshotListGVK)
	if err := r.List(ctx, vsList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	liveVS := make(map[string]struct{}, len(vsList.Items))
	for i := range vsList.Items {
		vs := &vsList.Items[i]
		liveVS[vs.GetName()+"/"+string(vs.GetUID())] = struct{}{}
		if err := r.meterVolumeSnapshot(
			ctx, r.Client, meter, sanitizedMeter, ns, vs, nil, openByName, tracker, now,
		); err != nil {
			return nil, err
		}
	}
	return liveVS, nil
}

func (r *ResourceMeterReconciler) reconcileNamespaceNodes(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	attributedNodes []*corev1.Node,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) (map[string]struct{}, error) {
	liveNodes := make(map[string]struct{}, len(attributedNodes))
	for _, node := range attributedNodes {
		liveNodes[node.Name+"/"+string(node.UID)] = struct{}{}
		if err := r.meterNode(
			ctx, r.Client, meter, sanitizedMeter, ns, node, nil, openByName, tracker, now,
		); err != nil {
			return nil, err
		}
	}
	return liveNodes, nil
}

func (r *ResourceMeterReconciler) reconcileNamespaceResourceQuotas(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) (map[string]struct{}, error) {
	var rqList corev1.ResourceQuotaList
	if err := r.List(ctx, &rqList, namespaceListOptions(ns.Name, objSel)...); err != nil {
		return nil, err
	}
	liveRQs := make(map[string]struct{}, len(rqList.Items))
	for i := range rqList.Items {
		rq := &rqList.Items[i]
		liveRQs[rq.Name+"/"+string(rq.UID)] = struct{}{}
		if err := r.meterResourceQuota(
			ctx, r.Client, meter, sanitizedMeter, ns, rq, nil, openByName, tracker, now,
		); err != nil {
			return nil, err
		}
	}
	return liveRQs, nil
}

func namespaceListOptions(namespace string, objSel labels.Selector) []client.ListOption {
	opts := []client.ListOption{client.InNamespace(namespace)}
	if objSel != nil {
		opts = append(opts, client.MatchingLabelsSelector{Selector: objSel})
	}
	return opts
}

func (r *ResourceMeterReconciler) meterPod(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	pod *corev1.Pod,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	nodeCache *nodeLabelCache,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	start, end, active := metering.PodLifecycleWithPolicy(
		pod, deletedAt, meter.Spec.PodPolicy.EffectiveStartPolicy(),
	)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(meter, step, ns.Name, meteringv1alpha1.MeteredKindPod, string(pod.UID), now)
	if end != nil && !end.After(floor) {
		return nil
	}

	var draClaims []metering.DRAClaimAllocation
	if meter.Spec.PodPolicy.EffectiveIncludeDRA() &&
		(len(pod.Spec.ResourceClaims) > 0 || len(pod.Status.ResourceClaimStatuses) > 0) {
		var err error
		draClaims, err = r.resolvePodDRAClaimsWithReader(ctx, r.metadataReaderFor(reader), pod)
		if err != nil {
			return err
		}
	}

	reqs := metering.EffectivePodRequestsWithPolicy(pod, meter.Spec.PodPolicy, draClaims)
	if len(reqs) == 0 {
		return nil
	}

	var nodeLabels map[string]string
	if len(meter.Spec.Dimensions.NodeLabels) > 0 && pod.Spec.NodeName != "" {
		if nodeCache != nil {
			nodeLabels = nodeCache.get(ctx, reader, pod.Spec.NodeName)
		} else {
			var node corev1.Node
			if err := reader.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); err == nil {
				nodeLabels = node.Labels
			}
		}
	}

	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindPod),
		Name:       pod.Name,
		UID:        string(pod.UID),
	}
	resolved := r.resolveWorkloadWithEventsWithReader(
		ctx, r.metadataReaderFor(reader), meter, ns.Name, selfRef, pod.OwnerReferences, now,
	)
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

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPod,
		selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) meterPVC(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	pvc *corev1.PersistentVolumeClaim,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	boundStart := r.resolvePVCBoundStartWithReader(ctx, r.metadataReaderFor(reader), pvc)
	start, end, active := metering.PVCLifecycleWithBoundTime(pvc, deletedAt, boundStart)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(meter, step, ns.Name, meteringv1alpha1.MeteredKindPVC, string(pvc.UID), now)
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectivePVCRequests(pvc)
	if len(reqs) == 0 {
		return nil
	}

	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindPVC),
		Name:       pvc.Name,
		UID:        string(pvc.UID),
	}
	resolved := r.resolveWorkloadWithEventsWithReader(
		ctx, r.metadataReaderFor(reader), meter, ns.Name, selfRef, pvc.OwnerReferences, now,
	)
	dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels:      ns.Labels,
		NamespaceAnnotations: ns.Annotations,
		WorkloadLabels:       resolved.Labels,
		WorkloadAnnotations:  resolved.Annotations,
		ResourceLabels:       pvc.Labels,
		ResourceAnnotations:  pvc.Annotations,
		Extra:                pvcExtraDimensions(pvc),
	})

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPVC,
		selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) meterVolumeSnapshot(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	vs *unstructured.Unstructured,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	info := parseVolumeSnapshot(vs)
	start, end, active := metering.VolumeSnapshotLifecycle(info.creationTimestamp, info.readyToUse, deletedAt)
	if !active {
		return nil
	}
	if end == nil && info.deletionTimestamp != nil && !info.deletionTimestamp.IsZero() && deletedAt != nil {
		t := info.deletionTimestamp.UTC()
		end = &t
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(
		meter, step, ns.Name, meteringv1alpha1.MeteredKindVolumeSnapshot, string(info.uid), now,
	)
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectiveVolumeSnapshotRequests(info.restoreSize)
	if len(reqs) == 0 {
		return nil
	}

	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: volumeSnapshotAPIGroup + "/" + volumeSnapshotAPIVersion,
		Kind:       string(meteringv1alpha1.MeteredKindVolumeSnapshot),
		Name:       info.name,
		UID:        string(info.uid),
	}
	resolved := r.resolveWorkloadWithEventsWithReader(
		ctx, r.metadataReaderFor(reader), meter, ns.Name, selfRef, info.ownerReferences, now,
	)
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

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindVolumeSnapshot,
		selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) meterService(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	svc *corev1.Service,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	var readyAtPtr *time.Time
	if t, ok := r.svcReadyTimes.get(svc.UID); ok && !t.IsZero() {
		readyAtPtr = &t
	}
	start, end, active := metering.ServiceLifecycle(svc, deletedAt, readyAtPtr)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(meter, step, ns.Name, meteringv1alpha1.MeteredKindService, string(svc.UID), now)
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectiveLoadBalancerServiceRequests(svc)
	if len(reqs) == 0 {
		return nil
	}

	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindService),
		Name:       svc.Name,
		UID:        string(svc.UID),
	}
	resolved := r.resolveWorkloadWithEventsWithReader(
		ctx, r.metadataReaderFor(reader), meter, ns.Name, selfRef, svc.OwnerReferences, now,
	)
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

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindService,
		selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) meterNode(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	node *corev1.Node,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	start, end, active := metering.NodeLifecycle(node, deletedAt)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(meter, step, ns.Name, meteringv1alpha1.MeteredKindNode, string(node.UID), now)
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectiveNodeRequests(node)
	if len(reqs) == 0 {
		return nil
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

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindNode,
		selfRef, selfRef, nil, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) meterResourceQuota(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	rq *corev1.ResourceQuota,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	tracker *openWindowTracker,
	now time.Time,
) error {
	r.ensureInit()
	if reader == nil {
		reader = r.Client
	}

	start, end, active := metering.ResourceQuotaLifecycle(rq, deletedAt)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := r.effectiveFloor(
		meter, step, ns.Name, meteringv1alpha1.MeteredKindResourceQuota, string(rq.UID), now,
	)
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectiveResourceQuotaRequests(rq)
	if len(reqs) == 0 {
		return nil
	}

	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindResourceQuota),
		Name:       rq.Name,
		UID:        string(rq.UID),
	}
	resolved := r.resolveWorkloadWithEventsWithReader(
		ctx, r.metadataReaderFor(reader), meter, ns.Name, selfRef, rq.OwnerReferences, now,
	)
	dims := metering.ExtractDimensions(meter.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels:      ns.Labels,
		NamespaceAnnotations: ns.Annotations,
		WorkloadLabels:       resolved.Labels,
		WorkloadAnnotations:  resolved.Annotations,
		ResourceLabels:       rq.Labels,
		ResourceAnnotations:  rq.Annotations,
	})

	return r.upsertWindows(
		ctx, reader, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindResourceQuota,
		selfRef, resolved.WorkloadRef, resolved.OwnerChain, start, end, step, floor,
		reqs, dims, openByName, tracker, now,
	)
}

func (r *ResourceMeterReconciler) effectiveFloor(
	meter *meteringv1alpha1.ResourceMeter,
	step time.Duration,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	uid string,
	now time.Time,
) time.Time {
	floor := computeBackfillFloor(meter, now, step)
	if sealedFloor := r.getSealedUntil(meter, step, namespace, kind, uid); sealedFloor.After(floor) {
		floor = sealedFloor
	}
	return floor
}

func (r *ResourceMeterReconciler) resolveWorkloadWithEvents(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	selfRef meteringv1alpha1.ObjectReference,
	owners []metav1.OwnerReference,
	now time.Time,
) metering.ResolvedWorkload {
	return r.resolveWorkloadWithEventsWithReader(ctx, r.metadataReader(), meter, namespace, selfRef, owners, now)
}

func (r *ResourceMeterReconciler) resolveWorkloadWithEventsWithReader(
	ctx context.Context,
	reader client.Reader,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	selfRef meteringv1alpha1.ObjectReference,
	owners []metav1.OwnerReference,
	now time.Time,
) metering.ResolvedWorkload {
	res := r.resolver.ResolveWithMetadata(ctx, r.metadataReaderFor(reader), namespace, selfRef, owners)
	if res.ForbiddenOwner != nil {
		rateKey := namespace + "/" + res.ForbiddenOwner.Kind + "/" + res.ForbiddenOwner.Name
		lastAt, seen := r.forbiddenEventAt.get(rateKey)
		if !seen || now.Sub(lastAt) >= ownerForbiddenEventTTL {
			r.forbiddenEventAt.set(rateKey, now)
			recordEventf(
				r.Recorder,
				meter,
				nil,
				corev1.EventTypeWarning,
				eventReasonOwnerForbidden,
				eventActionResolveOwner,
				"RBAC forbidden reading owner %s/%s in namespace %s; stopped workload traversal",
				res.ForbiddenOwner.Kind,
				res.ForbiddenOwner.Name,
				namespace,
			)
		}
	}
	return res
}

func (r *ResourceMeterReconciler) resolvePVCBoundStart(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
) *time.Time {
	return r.resolvePVCBoundStartWithReader(ctx, r.metadataReader(), pvc)
}

func (r *ResourceMeterReconciler) resolvePVCBoundStartWithReader(
	ctx context.Context,
	reader client.Reader,
	pvc *corev1.PersistentVolumeClaim,
) *time.Time {
	var observedBound *time.Time
	if t, ok := r.pvcBoundTimes.get(pvc.UID); ok && !t.IsZero() {
		observedBound = &t
	}
	pvCreated := r.lookupPVCreationTime(ctx, reader, pvc.UID, pvc.Spec.VolumeName)
	return metering.ResolvePVCBoundStart(pvc, pvCreated, observedBound)
}

func (r *ResourceMeterReconciler) lookupPVCreationTime(
	ctx context.Context,
	reader client.Reader,
	pvcUID types.UID,
	pvName string,
) *time.Time {
	pvName = strings.TrimSpace(pvName)
	if pvName == "" {
		return nil
	}
	cacheKey := string(pvcUID) + "/" + pvName
	if cached, ok := r.pvCreationTimes.get(cacheKey); ok {
		if cached.IsZero() {
			return nil
		}
		t := cached
		return &t
	}

	var pv corev1.PersistentVolume
	err := r.metadataReaderFor(reader).Get(ctx, types.NamespacedName{Name: pvName}, &pv)
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			return nil
		}
		return nil
	}
	if pv.CreationTimestamp.IsZero() {
		return nil
	}
	t := pv.CreationTimestamp.UTC()
	if pvcUID != "" {
		r.pvCreationTimes.set(cacheKey, t)
	}
	return &t
}

func (r *ResourceMeterReconciler) resolvePodDRAClaims(
	ctx context.Context,
	pod *corev1.Pod,
) ([]metering.DRAClaimAllocation, error) {
	return r.resolvePodDRAClaimsWithReader(ctx, r.metadataReader(), pod)
}

func (r *ResourceMeterReconciler) resolvePodDRAClaimsWithReader(
	ctx context.Context,
	reader client.Reader,
	pod *corev1.Pod,
) ([]metering.DRAClaimAllocation, error) {
	claimNames := collectPodResourceClaimNames(pod)
	if len(claimNames) == 0 {
		return nil, nil
	}

	claimReader := r.metadataReaderFor(reader)
	allocs := make([]metering.DRAClaimAllocation, 0, len(claimNames))
	for _, claimName := range claimNames {
		claimObj, err := fetchResourceClaim(ctx, claimReader, pod.Namespace, claimName)
		if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || meta.IsNoMatchError(err) {
				continue
			}
			return nil, err
		}
		if claimObj == nil {
			continue
		}
		allocs = append(allocs, parseResourceClaimAllocations(claimObj)...)
	}
	if len(allocs) == 0 {
		return nil, nil
	}
	return allocs, nil
}

func collectPodResourceClaimNames(pod *corev1.Pod) []string {
	statusByClaim := make(map[string]string, len(pod.Status.ResourceClaimStatuses))
	for i := range pod.Status.ResourceClaimStatuses {
		st := &pod.Status.ResourceClaimStatuses[i]
		if st.ResourceClaimName != nil && strings.TrimSpace(*st.ResourceClaimName) != "" {
			statusByClaim[st.Name] = strings.TrimSpace(*st.ResourceClaimName)
		}
	}

	seen := make(map[string]struct{}, len(pod.Spec.ResourceClaims)+len(pod.Status.ResourceClaimStatuses))
	names := make([]string, 0, len(pod.Spec.ResourceClaims))
	addName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, exists := seen[name]; exists {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}

	for i := range pod.Spec.ResourceClaims {
		prc := &pod.Spec.ResourceClaims[i]
		if prc.ResourceClaimName != nil && strings.TrimSpace(*prc.ResourceClaimName) != "" {
			addName(*prc.ResourceClaimName)
			continue
		}
		if resolvedName, ok := statusByClaim[prc.Name]; ok {
			addName(resolvedName)
		}
	}
	for _, stName := range statusByClaim {
		addName(stName)
	}
	return names
}

func fetchResourceClaim(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
) (*unstructured.Unstructured, error) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	for _, version := range []string{resourceClaimV1, resourceClaimV1Beta1} {
		claim := &unstructured.Unstructured{}
		claim.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   resourceClaimAPIGroup,
			Version: version,
			Kind:    resourceClaimKind,
		})
		err := reader.Get(ctx, key, claim)
		if err == nil {
			return claim, nil
		}
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			continue
		}
		return nil, err
	}
	return nil, nil
}

func parseResourceClaimAllocations(claim *unstructured.Unstructured) []metering.DRAClaimAllocation {
	if claim == nil {
		return nil
	}
	reqClassByName, reqFallback := extractDRASpecRequests(claim.Object)

	allocMap, hasAlloc, _ := unstructured.NestedMap(claim.Object, fieldStatus, fieldAllocation)
	results, hasResults, _ := unstructured.NestedSlice(
		claim.Object, fieldStatus, fieldAllocation, fieldDevices, fieldResults,
	)
	if hasResults && len(results) > 0 {
		out := make([]metering.DRAClaimAllocation, 0, len(results))
		for _, item := range results {
			rMap, ok := item.(map[string]any)
			if !ok {
				continue
			}
			cls, _ := rMap[fieldDeviceClassName].(string)
			if cls == "" {
				reqName, _ := rMap[fieldRequest].(string)
				cls = reqClassByName[reqName]
			}
			if cls == "" {
				cls, _ = rMap[fieldDriver].(string)
			}
			cnt := nestedInt64DefaultOne(rMap, fieldCount)
			if cls != "" && cnt > 0 {
				out = append(out, metering.DRAClaimAllocation{
					DeviceClassName: cls,
					Count:           cnt,
				})
			}
		}
		return out
	}

	if hasAlloc && len(allocMap) > 0 && len(reqFallback) > 0 {
		return reqFallback
	}
	return nil
}

func extractDRASpecRequests(obj map[string]any) (map[string]string, []metering.DRAClaimAllocation) {
	reqs, ok, _ := unstructured.NestedSlice(obj, fieldSpec, fieldDevices, fieldRequests)
	if !ok || len(reqs) == 0 {
		return nil, nil
	}

	classByName := make(map[string]string, len(reqs))
	fallback := make([]metering.DRAClaimAllocation, 0, len(reqs))
	for _, item := range reqs {
		reqMap, isMap := item.(map[string]any)
		if !isMap {
			continue
		}
		reqName, _ := reqMap[fieldName].(string)
		if cls, _ := reqMap[fieldDeviceClassName].(string); cls != "" {
			if reqName != "" {
				classByName[reqName] = cls
			}
			fallback = append(fallback, metering.DRAClaimAllocation{
				DeviceClassName: cls,
				Count:           nestedInt64DefaultOne(reqMap, fieldCount),
			})
			continue
		}
		if exact, isExact := reqMap["exactly"].(map[string]any); isExact {
			if cls, _ := exact[fieldDeviceClassName].(string); cls != "" {
				if reqName != "" {
					classByName[reqName] = cls
				}
				fallback = append(fallback, metering.DRAClaimAllocation{
					DeviceClassName: cls,
					Count:           nestedInt64DefaultOne(exact, fieldCount),
				})
			}
		}
		if subs, hasSub := reqMap["firstAvailable"].([]any); hasSub {
			for _, subItem := range subs {
				subMap, isSub := subItem.(map[string]any)
				if !isSub {
					continue
				}
				subName, _ := subMap[fieldName].(string)
				if cls, _ := subMap[fieldDeviceClassName].(string); cls != "" {
					if reqName != "" && subName != "" {
						classByName[reqName+"/"+subName] = cls
					}
					if reqName != "" && classByName[reqName] == "" {
						classByName[reqName] = cls
					}
				}
			}
		}
	}
	return classByName, fallback
}

func nestedInt64DefaultOne(m map[string]any, key string) int64 {
	raw, exists := m[key]
	if !exists || raw == nil {
		return 1
	}
	switch v := raw.(type) {
	case int64:
		if v > 0 {
			return v
		}
	case int32:
		if v > 0 {
			return int64(v)
		}
	case int:
		if v > 0 {
			return int64(v)
		}
	case float64:
		if v > 0 {
			return int64(v)
		}
	}
	return 1
}

func pvcExtraDimensions(pvc *corev1.PersistentVolumeClaim) map[string]string {
	if pvc == nil {
		return nil
	}
	extra := make(map[string]string, 2)
	if pvc.Spec.StorageClassName != nil {
		if scName := strings.TrimSpace(*pvc.Spec.StorageClassName); scName != "" {
			extra[metering.DimensionStorageClass] = scName
		}
	}
	if pvc.Spec.VolumeMode != nil {
		if volMode := strings.TrimSpace(string(*pvc.Spec.VolumeMode)); volMode != "" {
			extra[metering.DimensionVolumeMode] = volMode
		}
	}
	if len(extra) == 0 {
		return nil
	}
	return extra
}

func parseVolumeSnapshot(vs *unstructured.Unstructured) volumeSnapshotInfo {
	if vs == nil {
		return volumeSnapshotInfo{}
	}
	cls, _, _ := unstructured.NestedString(vs.Object, fieldSpec, fieldVolumeSnapshotClassName)
	ready, _, _ := unstructured.NestedBool(vs.Object, fieldStatus, fieldReadyToUse)
	restoreSize := extractRestoreSize(vs.Object)
	return volumeSnapshotInfo{
		name:              vs.GetName(),
		namespace:         vs.GetNamespace(),
		uid:               vs.GetUID(),
		creationTimestamp: vs.GetCreationTimestamp().Time,
		deletionTimestamp: vs.GetDeletionTimestamp(),
		labels:            vs.GetLabels(),
		annotations:       vs.GetAnnotations(),
		ownerReferences:   vs.GetOwnerReferences(),
		className:         strings.TrimSpace(cls),
		readyToUse:        ready,
		restoreSize:       restoreSize,
	}
}

func extractRestoreSize(obj map[string]any) *resource.Quantity {
	raw, found, err := unstructured.NestedFieldNoCopy(obj, fieldStatus, fieldRestoreSize)
	if err != nil || !found || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case string:
		q, parseErr := resource.ParseQuantity(v)
		if parseErr != nil {
			return nil
		}
		return &q
	case resource.Quantity:
		q := v.DeepCopy()
		return &q
	case *resource.Quantity:
		if v == nil {
			return nil
		}
		q := v.DeepCopy()
		return &q
	case int64:
		q := *resource.NewQuantity(v, resource.BinarySI)
		return &q
	case float64:
		q := *resource.NewQuantity(int64(v), resource.BinarySI)
		return &q
	default:
		return nil
	}
}

func quantityPtrEqual(a, b *resource.Quantity) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Cmp(*b) == 0
}

func compactVolumeSnapshotSnapshot(vs *unstructured.Unstructured) *unstructured.Unstructured {
	if vs == nil {
		return nil
	}
	info := parseVolumeSnapshot(vs)
	out := &unstructured.Unstructured{
		Object: map[string]any{},
	}
	out.SetGroupVersionKind(volumeSnapshotGVK)
	out.SetName(info.name)
	out.SetNamespace(info.namespace)
	out.SetUID(info.uid)
	out.SetCreationTimestamp(vs.GetCreationTimestamp())
	if info.deletionTimestamp != nil {
		out.SetDeletionTimestamp(info.deletionTimestamp.DeepCopy())
	}
	if len(info.labels) > 0 {
		out.SetLabels(maps.Clone(info.labels))
	}
	if len(info.annotations) > 0 {
		out.SetAnnotations(maps.Clone(info.annotations))
	}
	if len(info.ownerReferences) > 0 {
		owners := make([]metav1.OwnerReference, len(info.ownerReferences))
		for i := range info.ownerReferences {
			owners[i] = *info.ownerReferences[i].DeepCopy()
		}
		out.SetOwnerReferences(owners)
	}
	if info.className != "" {
		_ = unstructured.SetNestedField(out.Object, info.className, fieldSpec, fieldVolumeSnapshotClassName)
	}
	_ = unstructured.SetNestedField(out.Object, info.readyToUse, fieldStatus, fieldReadyToUse)
	if info.restoreSize != nil {
		_ = unstructured.SetNestedField(out.Object, info.restoreSize.String(), fieldStatus, fieldRestoreSize)
	}
	return out
}

func compactNodeSnapshot(node *corev1.Node) *corev1.Node {
	if node == nil {
		return nil
	}
	alloc := make(corev1.ResourceList, len(node.Status.Allocatable))
	for k, v := range node.Status.Allocatable {
		alloc[k] = v.DeepCopy()
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              node.Name,
			UID:               node.UID,
			CreationTimestamp: node.CreationTimestamp,
			DeletionTimestamp: node.DeletionTimestamp.DeepCopy(),
			Labels:            maps.Clone(node.Labels),
			Annotations:       maps.Clone(node.Annotations),
		},
		Status: corev1.NodeStatus{
			Allocatable: alloc,
		},
	}
}
