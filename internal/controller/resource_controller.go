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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

const kindNamespace meteringv1alpha1.MeteredResourceKind = "Namespace"

// resKey identifies one watched object in the resource work queue.
type resKey struct {
	Kind      meteringv1alpha1.MeteredResourceKind
	Namespace string
	Name      string
}

type resQueue = workqueue.TypedRateLimitingInterface[resKey]

// adapter converts one Kubernetes kind into engine observations.
type adapter struct {
	kind     meteringv1alpha1.MeteredResourceKind
	newObj   func() client.Object
	newList  func() client.ObjectList
	items    func(client.ObjectList) []client.Object
	tenantNS func(m *meterConfig, obj client.Object) string
	build    func(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace,
		obj client.Object, deletedAt *time.Time) (*metering.Observation, error)
}

// meterConfig is an immutable view of one meter generation used while observing an object.
type meterConfig struct {
	meter                  *meteringv1alpha1.ResourceMeter
	nsSel, objSel, nodeSel labels.Selector
}

func (s *meterState) config() *meterConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &meterConfig{meter: s.meter, nsSel: s.nsSel, objSel: s.objSel, nodeSel: s.nodeSel}
}

func (m *Metering) setupResourceController(mgr ctrl.Manager) error {
	b := builder.TypedControllerManagedBy[resKey](mgr).
		Named("resources").
		WithOptions(controller.TypedOptions[resKey]{MaxConcurrentReconciles: m.opts.Workers})
	c := mgr.GetCache()
	b = b.WatchesRawSource(source.TypedKind[client.Object, resKey](c, client.Object(&corev1.Namespace{}),
		m.namespaceHandler()))
	for _, a := range m.adapters() {
		switch a.kind {
		case meteringv1alpha1.MeteredKindNode:
			ok := m.kindServed(context.Background(), a)
			m.nodesEnabled.Store(ok)
			if !ok {
				continue
			}
		case meteringv1alpha1.MeteredKindService:
			ok := m.kindServed(context.Background(), a)
			m.servicesEnabled.Store(ok)
			if !ok {
				continue
			}
		case meteringv1alpha1.MeteredKindResourceQuota:
			ok := m.kindServed(context.Background(), a)
			m.quotasEnabled.Store(ok)
			if !ok {
				continue
			}
		case meteringv1alpha1.MeteredKindVolumeSnapshot:
			enabled := false
			if m.opts.VSEnabled != nil {
				enabled = *m.opts.VSEnabled && m.volumeSnapshotsServed(context.Background())
			} else {
				enabled = m.volumeSnapshotsServed(context.Background())
			}
			m.vsEnabled.Store(enabled)
			if !enabled {
				continue
			}
		case meteringv1alpha1.MeteredKindGateway:
			enabled := false
			if m.opts.GWEnabled != nil {
				enabled = *m.opts.GWEnabled && m.gatewaysServed(context.Background())
			} else {
				enabled = m.gatewaysServed(context.Background())
			}
			m.gwEnabled.Store(enabled)
			if !enabled {
				continue
			}
		}
		b = b.WatchesRawSource(source.TypedKind[client.Object, resKey](c, a.newObj(), m.objectHandler(a.kind)))
	}
	return b.Complete(reconcileFunc(m.reconcileResource))
}

func (m *Metering) kindServed(ctx context.Context, a *adapter) bool {
	l := a.newList()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return m.reader.List(ctx, l, client.Limit(1)) == nil
}

type reconcileFunc func(context.Context, resKey) (ctrl.Result, error)

func (f reconcileFunc) Reconcile(ctx context.Context, k resKey) (ctrl.Result, error) {
	return f(ctx, k)
}

func (m *Metering) volumeSnapshotsServed(ctx context.Context) bool {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(metering.VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return m.reader.List(ctx, l, client.Limit(1)) == nil
}

func (m *Metering) gatewaysServed(ctx context.Context) bool {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(metering.GatewayGVK.GroupVersion().WithKind("GatewayList"))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return m.reader.List(ctx, l, client.Limit(1)) == nil
}

func (m *Metering) namespaceHandler() handler.TypedEventHandler[client.Object, resKey] {
	key := func(o client.Object) resKey { return resKey{Kind: kindNamespace, Name: o.GetName()} }
	relevant := func(o client.Object) bool { return m.participatesInNamespace(o.GetName()) }
	return handler.TypedFuncs[client.Object, resKey]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q resQueue) {
			if relevant(e.Object) && (terminating(e.Object) || m.anyMeterMonitorsKind(meteringv1alpha1.MeteredKindNode)) {
				q.Add(key(e.Object))
			}
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q resQueue) {
			if !relevant(e.ObjectNew) {
				return
			}
			if !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				metering.HasWhitelistedAnnotationChange(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
				m.hasStaleNamespaceAnnotation(e.ObjectNew.GetName(), e.ObjectNew.GetAnnotations()) ||
				terminating(e.ObjectOld) != terminating(e.ObjectNew) {
				q.Add(key(e.ObjectNew))
			}
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q resQueue) {
			if relevant(e.Object) {
				q.Add(key(e.Object))
			}
		},
	}
}

func terminating(o client.Object) bool {
	if ns, ok := o.(*corev1.Namespace); ok && ns.Status.Phase == corev1.NamespaceTerminating {
		return true
	}
	return o.GetDeletionTimestamp() != nil
}

func (m *Metering) objectHandler(
	kind meteringv1alpha1.MeteredResourceKind,
) handler.TypedEventHandler[client.Object, resKey] {
	key := func(o client.Object) resKey {
		return resKey{Kind: kind, Namespace: o.GetNamespace(), Name: o.GetName()}
	}
	owned := func(o client.Object) bool {
		if kind == meteringv1alpha1.MeteredKindNode {
			return m.anyMeterMonitorsKind(meteringv1alpha1.MeteredKindNode)
		}
		return m.ownsObject(kind, o.GetNamespace(), o.GetName())
	}
	return handler.TypedFuncs[client.Object, resKey]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q resQueue) {
			if owned(e.Object) {
				q.Add(key(e.Object))
			}
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q resQueue) {
			if !owned(e.ObjectNew) || e.ObjectOld.GetResourceVersion() == e.ObjectNew.GetResourceVersion() {
				return
			}
			if hasSemanticChange(kind, e.ObjectOld, e.ObjectNew) {
				q.Add(key(e.ObjectNew))
			}
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q resQueue) {
			if !owned(e.Object) {
				return
			}
			// The informer delivers the final object state; it is the only record of the deletion.
			m.deleted.Record(key(e.Object), e.Object, m.now())
			q.Add(key(e.Object))
		},
	}
}

// hasSemanticChange filters out high-frequency kubelet/controller status churn (Node heartbeats,
// ResourceQuota status.used updates, Pod probe messages) before enqueueing workqueue items.
func hasSemanticChange(kind meteringv1alpha1.MeteredResourceKind, oldObj, newObj client.Object) bool {
	if (oldObj.GetDeletionTimestamp() == nil) != (newObj.GetDeletionTimestamp() == nil) {
		return true
	}
	if !maps.Equal(oldObj.GetLabels(), newObj.GetLabels()) {
		return true
	}
	if metering.HasWhitelistedAnnotationChange(oldObj.GetAnnotations(), newObj.GetAnnotations()) {
		return true
	}
	switch kind {
	case meteringv1alpha1.MeteredKindNode:
		o, n := oldObj.(*corev1.Node), newObj.(*corev1.Node)
		return o.Spec.Unschedulable != n.Spec.Unschedulable ||
			!resourceListsEqual(o.Status.Allocatable, n.Status.Allocatable)
	case meteringv1alpha1.MeteredKindResourceQuota:
		o, n := oldObj.(*corev1.ResourceQuota), newObj.(*corev1.ResourceQuota)
		return !resourceListsEqual(o.Status.Hard, n.Status.Hard) ||
			!resourceListsEqual(o.Spec.Hard, n.Spec.Hard)
	case meteringv1alpha1.MeteredKindPVC:
		o, n := oldObj.(*corev1.PersistentVolumeClaim), newObj.(*corev1.PersistentVolumeClaim)
		return o.Status.Phase != n.Status.Phase ||
			o.Spec.VolumeName != n.Spec.VolumeName ||
			!resourceListsEqual(o.Status.Capacity, n.Status.Capacity) ||
			!resourceListsEqual(o.Spec.Resources.Requests, n.Spec.Resources.Requests)
	case meteringv1alpha1.MeteredKindService:
		o, n := oldObj.(*corev1.Service), newObj.(*corev1.Service)
		if o.Spec.Type != n.Spec.Type || (len(o.Status.LoadBalancer.Ingress) > 0) != (len(n.Status.LoadBalancer.Ingress) > 0) {
			return true
		}
		var oldCls, newCls string
		if o.Spec.LoadBalancerClass != nil {
			oldCls = *o.Spec.LoadBalancerClass
		}
		if n.Spec.LoadBalancerClass != nil {
			newCls = *n.Spec.LoadBalancerClass
		}
		return oldCls != newCls
	case meteringv1alpha1.MeteredKindPod:
		o, n := oldObj.(*corev1.Pod), newObj.(*corev1.Pod)
		return podSemanticChanged(o, n)
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		return !metering.ParseVolumeSnapshot(oldObj.(*unstructured.Unstructured)).Equal(
			metering.ParseVolumeSnapshot(newObj.(*unstructured.Unstructured)))
	case meteringv1alpha1.MeteredKindGateway:
		return metering.ParseGateway(oldObj.(*unstructured.Unstructured)) !=
			metering.ParseGateway(newObj.(*unstructured.Unstructured))
	default:
		return true
	}
}

func podSpecResourcesEqual(a, b *corev1.ResourceRequirements) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return resourceListsEqual(a.Requests, b.Requests) && resourceListsEqual(a.Limits, b.Limits)
}

func podSemanticChanged(o, n *corev1.Pod) bool {
	if o.Spec.NodeName != n.Spec.NodeName || o.Status.Phase != n.Status.Phase ||
		!resourceListsEqual(o.Spec.Overhead, n.Spec.Overhead) ||
		!podSpecResourcesEqual(o.Spec.Resources, n.Spec.Resources) ||
		len(o.Spec.Containers) != len(n.Spec.Containers) ||
		len(o.Spec.InitContainers) != len(n.Spec.InitContainers) ||
		len(o.Status.ContainerStatuses) != len(n.Status.ContainerStatuses) ||
		len(o.Status.InitContainerStatuses) != len(n.Status.InitContainerStatuses) ||
		len(o.Spec.ResourceClaims) != len(n.Spec.ResourceClaims) ||
		len(o.Status.ResourceClaimStatuses) != len(n.Status.ResourceClaimStatuses) {
		return true
	}
	if podConditionChanged(o.Status.Conditions, n.Status.Conditions, corev1.PodScheduled) ||
		podConditionChanged(o.Status.Conditions, n.Status.Conditions, corev1.PodReady) ||
		podConditionChanged(o.Status.Conditions, n.Status.Conditions, corev1.DisruptionTarget) {
		return true
	}
	for i := range o.Spec.Containers {
		if !resourceListsEqual(o.Spec.Containers[i].Resources.Requests, n.Spec.Containers[i].Resources.Requests) ||
			!resourceListsEqual(o.Spec.Containers[i].Resources.Limits, n.Spec.Containers[i].Resources.Limits) {
			return true
		}
	}
	for i := range o.Spec.InitContainers {
		oic, nic := &o.Spec.InitContainers[i], &n.Spec.InitContainers[i]
		if (oic.RestartPolicy == nil) != (nic.RestartPolicy == nil) ||
			(oic.RestartPolicy != nil && *oic.RestartPolicy != *nic.RestartPolicy) ||
			!resourceListsEqual(oic.Resources.Requests, nic.Resources.Requests) ||
			!resourceListsEqual(oic.Resources.Limits, nic.Resources.Limits) {
			return true
		}
	}
	if containerStatusesChanged(o.Status.ContainerStatuses, n.Status.ContainerStatuses) ||
		containerStatusesChanged(o.Status.InitContainerStatuses, n.Status.InitContainerStatuses) {
		return true
	}
	for i := range o.Status.ResourceClaimStatuses {
		if o.Status.ResourceClaimStatuses[i] != n.Status.ResourceClaimStatuses[i] {
			return true
		}
	}
	return false
}

func containerStatusesChanged(oldCS, newCS []corev1.ContainerStatus) bool {
	for i := range oldCS {
		ocs, ncs := &oldCS[i], &newCS[i]
		if !resourceListsEqual(ocs.AllocatedResources, ncs.AllocatedResources) ||
			(ocs.State.Terminated == nil) != (ncs.State.Terminated == nil) ||
			(ocs.State.Running == nil) != (ncs.State.Running == nil) {
			return true
		}
	}
	return false
}

func podConditionChanged(oldConds, newConds []corev1.PodCondition, typ corev1.PodConditionType) bool {
	find := func(conds []corev1.PodCondition) (corev1.ConditionStatus, metav1.Time) {
		for i := range conds {
			if conds[i].Type == typ {
				return conds[i].Status, conds[i].LastTransitionTime
			}
		}
		return "", metav1.Time{}
	}
	os, ot := find(oldConds)
	ns, nt := find(newConds)
	return os != ns || !ot.Equal(&nt)
}

func resourceListsEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || va.Cmp(vb) != 0 {
			return false
		}
	}
	return true
}

func (m *Metering) reconcileResource(ctx context.Context, k resKey) (ctrl.Result, error) {
	start := time.Now()
	err := m.doReconcileResource(ctx, k)
	prommetrics.ObserveReconcileDuration("resource", prommetrics.Result(err), time.Since(start))
	return ctrl.Result{}, err
}

func (m *Metering) doReconcileResource(ctx context.Context, k resKey) error {
	states := m.readyStates()
	if k.Kind == kindNamespace {
		return m.reconcileNamespace(ctx, k.Name, states)
	}
	a := m.adapterFor(k.Kind)
	if a == nil {
		return nil
	}
	if k.Namespace != "" && !m.ownsObject(k.Kind, k.Namespace, k.Name) {
		m.deleted.Pop(k)
		return nil
	}
	obj := a.newObj()
	err := m.client.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: k.Name}, obj)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	live := err == nil
	gone := m.deleted.Pop(k)
	for idx, d := range gone {
		if live && d.Obj.GetUID() == obj.GetUID() {
			// A Kubernetes UID can never become live again after a DeleteEvent; obj was read
			// from the informer cache immediately before the delete evicted it.
			live = false
		}
		at := d.At
		for _, s := range states {
			if err := m.observe(ctx, s, a, d.Obj, &at); err != nil {
				// RACE-03: Requeue only unprocessed tail and do not forget firstSeen until all meters succeed.
				m.deleted.Requeue(k, gone[idx:])
				return err
			}
		}
		if usesFirstSeen(a.kind) {
			m.firstSeen.Forget(d.Obj.GetUID())
		}
	}
	if !live {
		return nil
	}
	for _, s := range states {
		if err := m.observe(ctx, s, a, obj, nil); err != nil {
			return err
		}
	}
	return nil
}

func usesFirstSeen(kind meteringv1alpha1.MeteredResourceKind) bool {
	return kind == meteringv1alpha1.MeteredKindService ||
		kind == meteringv1alpha1.MeteredKindPVC ||
		kind == meteringv1alpha1.MeteredKindVolumeSnapshot ||
		kind == meteringv1alpha1.MeteredKindGateway
}

// reconcileNamespace seals a terminating tenant Namespace or re-evaluates matched objects in it
// after a relevant label or whitelisted annotation change.
func (m *Metering) reconcileNamespace(ctx context.Context, name string, states []*meterState) error {
	if !m.participatesInNamespace(name) {
		return nil
	}
	var ns corev1.Namespace
	err := m.client.Get(ctx, types.NamespacedName{Name: name}, &ns)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	nowSec := metering.FloorSec(m.now())
	if apierrors.IsNotFound(err) || terminating(&ns) {
		m.deleteNamespaceAnnotations(name)
		for _, s := range states {
			seals := s.engine.SealNamespace(name, nowSec, nil)
			if err := m.enqueueAndFlushSeals(ctx, s, seals); err != nil {
				return err
			}
			if len(seals) > 0 && m.recorder != nil {
				m.recorder.Eventf(s.spec(), nil, corev1.EventTypeNormal, "NamespaceFlushed", "FlushNamespace",
					"Sealed %d usage window(s) for terminating namespace %s", len(seals), name)
			}
		}
		return nil
	}
	m.setNamespaceAnnotations(name, ns.Annotations)
	for _, a := range m.adapters() {
		if a.kind == meteringv1alpha1.MeteredKindNode || !m.kindEnabled(a.kind) {
			continue
		}
		// Skip kinds not enabled by any ready ResourceMeter.
		if !slices.ContainsFunc(states, func(s *meterState) bool { return s.spec().Spec.MetersKind(a.kind) }) {
			continue
		}
		l := a.newList()
		if err := m.client.List(ctx, l, client.InNamespace(name)); err != nil {
			return err
		}
		for _, obj := range a.items(l) {
			if !m.ownsObject(a.kind, name, obj.GetName()) {
				continue
			}
			for _, s := range states {
				if err := m.observe(ctx, s, a, obj, nil); err != nil {
					return err
				}
			}
		}
	}
	if m.ownsNamespace(name) && m.kindEnabled(meteringv1alpha1.MeteredKindNode) &&
		slices.ContainsFunc(states, func(s *meterState) bool {
			return s.spec().Spec.MetersKind(meteringv1alpha1.MeteredKindNode)
		}) {
		a := m.adapterFor(meteringv1alpha1.MeteredKindNode)
		var nodes corev1.NodeList
		if err := m.client.List(ctx, &nodes); err != nil {
			return err
		}
		for i := range nodes.Items {
			node := &nodes.Items[i]
			for _, s := range states {
				if a.tenantNS(s.config(), node) != name {
					continue
				}
				if err := m.observe(ctx, s, a, node, nil); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// observe evaluates one (live or deleted) object against one meter and feeds the engine.
func (m *Metering) observe(
	ctx context.Context, s *meterState, a *adapter, obj client.Object, deletedAt *time.Time,
) error {
	c := s.config()
	if !c.meter.Spec.MetersKind(a.kind) {
		return nil
	}
	now := m.now()
	nowSec := metering.FloorSec(now)
	uid := string(obj.GetUID())
	forget := func() error {
		var seals []metering.Sealed
		if deletedAt != nil {
			seals = s.engine.Forget(uid, metering.CeilSec(*deletedAt), nil)
		} else {
			seals = s.engine.Forget(uid, nowSec, nil)
		}
		return m.flushNewSeals(ctx, s, seals)
	}
	nsName := a.tenantNS(c, obj)
	if a.kind == meteringv1alpha1.MeteredKindNode {
		if !m.ownsNamespace(nsName) {
			return forget()
		}
	} else if !m.ownsObject(a.kind, nsName, obj.GetName()) {
		return forget()
	}
	var ns corev1.Namespace
	if err := m.client.Get(ctx, types.NamespacedName{Name: nsName}, &ns); err != nil {
		if apierrors.IsNotFound(err) {
			return forget()
		}
		return err
	}
	nsOK, _ := metering.MatchNamespace(c.meter.Spec.Selector, c.nsSel, &ns, m.protected)
	objOK, _ := metering.MatchObject(&c.meter.Spec, c.objSel, c.nodeSel, a.kind, obj, m.protected)
	if (terminating(&ns) && deletedAt == nil) || !nsOK || !objOK {
		return forget()
	}
	o, err := a.build(ctx, m, s, c, &ns, obj, deletedAt)
	if err != nil || o == nil {
		return err
	}
	if deletedAt != nil && o.End == nil {
		o.End = deletedAt
	}
	if o.Attr != nil {
		o.Attr = s.intern(o.Attr)
	}
	return m.flushNewSeals(ctx, s, s.engine.Observe(o, nowSec, nil))
}

// attribution resolves the root workload and extracts dimensions for one object.
func (m *Metering) attribution(
	ctx context.Context, c *meterConfig, ns *corev1.Namespace, id metering.ResourceID, obj client.Object,
	nodeLabels, builtin, extra map[string]string,
) *metering.Attribution {
	self := id.Ref()
	res := metering.ResolvedWorkload{WorkloadRef: self}
	if id.Kind != meteringv1alpha1.MeteredKindNode {
		res = m.resolver.ResolveWithMetadata(ctx, m.objectGetter(), ns.Name, self, obj.GetOwnerReferences())
		if res.ForbiddenOwner != nil {
			ctrl.LoggerFrom(ctx).V(1).Info("owner lookup forbidden; stopped workload traversal",
				"namespace", ns.Name, "owner", res.ForbiddenOwner.Kind+"/"+res.ForbiddenOwner.Name)
			m.emitForbiddenOwnerEvent(c.meter, res.ForbiddenOwner.APIVersion, res.ForbiddenOwner.Kind)
		}
	}
	dims := metering.ExtractDimensions(c.meter.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels: ns.Labels, NamespaceAnnotations: m.effectiveNamespaceAnnotations(ns),
		WorkloadLabels: res.Labels, WorkloadAnnotations: res.Annotations,
		NodeLabels: nodeLabels, ResourceLabels: obj.GetLabels(), ResourceAnnotations: obj.GetAnnotations(),
		BuiltinFields: builtin, Extra: extra,
	})
	return metering.NewAttribution(res.WorkloadRef, res.OwnerChain, dims)
}

// emitForbiddenOwnerEvent emits a rate-limited, strictly memory-bounded OwnerResolutionForbidden Event (VULN-03).
func (m *Metering) emitForbiddenOwnerEvent(meter *meteringv1alpha1.ResourceMeter, apiVersion, kind string) {
	if m.recorder == nil || meter == nil || kind == "" {
		return
	}
	now := m.now()
	key := meter.Name + "|" + apiVersion + "|" + kind
	m.forbiddenMu.Lock()
	if last, ok := m.forbiddenSent[key]; ok && now.Sub(last) < forbiddenEventCooldown {
		m.forbiddenMu.Unlock()
		return
	}
	if len(m.forbiddenSent) >= maxForbiddenCacheEntries {
		for k, t := range m.forbiddenSent {
			if now.Sub(t) >= forbiddenEventCooldown {
				delete(m.forbiddenSent, k)
			}
		}
		if len(m.forbiddenSent) >= maxForbiddenCacheEntries {
			m.forbiddenMu.Unlock()
			return
		}
	}
	m.forbiddenSent[key] = now
	m.forbiddenMu.Unlock()
	m.recorder.Eventf(meter, nil, corev1.EventTypeWarning, "OwnerResolutionForbidden", "ResolveWorkload",
		"Missing read RBAC for owner %s (%s); stopped workload traversal at accessible child", kind, apiVersion)
}

func newObservation(kind meteringv1alpha1.MeteredResourceKind, apiVersion string, obj client.Object, tenantNS string,
	start time.Time, end *time.Time, reqs corev1.ResourceList,
) *metering.Observation {
	o := &metering.Observation{
		ID: metering.ResourceID{Kind: kind, APIVersion: apiVersion, Namespace: tenantNS, Name: obj.GetName(),
			UID: string(obj.GetUID())},
		Start: start, End: end, Active: len(reqs) > 0,
	}
	if o.Active {
		o.SetRequests(reqs)
	}
	return o
}

func newInactiveObservation(kind meteringv1alpha1.MeteredResourceKind, apiVersion string, obj client.Object,
	tenantNS string, start time.Time, end *time.Time,
) *metering.Observation {
	return &metering.Observation{
		ID: metering.ResourceID{Kind: kind, APIVersion: apiVersion, Namespace: tenantNS, Name: obj.GetName(),
			UID: string(obj.GetUID())},
		Start: start, End: end, Active: false,
	}
}

func (m *Metering) createdAfterStart(obj client.Object) bool {
	started := m.startedAtUnix.Load()
	if started == 0 {
		return false
	}
	return obj.GetCreationTimestamp().UnixNano() > started
}

func (m *Metering) adapters() []*adapter { return adapterTable }

func (m *Metering) adapterFor(kind meteringv1alpha1.MeteredResourceKind) *adapter {
	for _, a := range adapterTable {
		if a.kind == kind {
			return a
		}
	}
	return nil
}

func ownNamespace(_ *meterConfig, obj client.Object) string { return obj.GetNamespace() }

func listItems[T any, PT interface {
	*T
	client.Object
}](items []T) []client.Object {
	out := make([]client.Object, len(items))
	for i := range items {
		out[i] = PT(&items[i])
	}
	return out
}

var adapterTable = []*adapter{
	{
		kind: meteringv1alpha1.MeteredKindPod, tenantNS: ownNamespace,
		newObj:  func() client.Object { return &corev1.Pod{} },
		newList: func() client.ObjectList { return &corev1.PodList{} },
		items:   func(l client.ObjectList) []client.Object { return listItems(l.(*corev1.PodList).Items) },
		build:   buildPod,
	},
	{
		kind: meteringv1alpha1.MeteredKindPVC, tenantNS: ownNamespace,
		newObj:  func() client.Object { return &corev1.PersistentVolumeClaim{} },
		newList: func() client.ObjectList { return &corev1.PersistentVolumeClaimList{} },
		items: func(l client.ObjectList) []client.Object {
			return listItems(l.(*corev1.PersistentVolumeClaimList).Items)
		},
		build: buildPVC,
	},
	{
		kind: meteringv1alpha1.MeteredKindService, tenantNS: ownNamespace,
		newObj:  func() client.Object { return &corev1.Service{} },
		newList: func() client.ObjectList { return &corev1.ServiceList{} },
		items:   func(l client.ObjectList) []client.Object { return listItems(l.(*corev1.ServiceList).Items) },
		build:   buildService,
	},
	{
		kind: meteringv1alpha1.MeteredKindResourceQuota, tenantNS: ownNamespace,
		newObj:  func() client.Object { return &corev1.ResourceQuota{} },
		newList: func() client.ObjectList { return &corev1.ResourceQuotaList{} },
		items:   func(l client.ObjectList) []client.Object { return listItems(l.(*corev1.ResourceQuotaList).Items) },
		build:   buildResourceQuota,
	},
	{
		kind: meteringv1alpha1.MeteredKindNode,
		tenantNS: func(c *meterConfig, obj client.Object) string {
			return strings.TrimSpace(obj.GetLabels()[c.meter.Spec.NodeMetering.EffectiveTenantNamespaceLabel()])
		},
		newObj:  func() client.Object { return &corev1.Node{} },
		newList: func() client.ObjectList { return &corev1.NodeList{} },
		items:   func(l client.ObjectList) []client.Object { return listItems(l.(*corev1.NodeList).Items) },
		build:   buildNode,
	},
	{
		kind: meteringv1alpha1.MeteredKindVolumeSnapshot, tenantNS: ownNamespace,
		newObj: func() client.Object {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(metering.VolumeSnapshotGVK)
			return u
		},
		newList: func() client.ObjectList {
			l := &unstructured.UnstructuredList{}
			l.SetGroupVersionKind(metering.VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
			return l
		},
		items: func(l client.ObjectList) []client.Object {
			return listItems(l.(*unstructured.UnstructuredList).Items)
		},
		build: buildVolumeSnapshot,
	},
	{
		kind: meteringv1alpha1.MeteredKindGateway, tenantNS: ownNamespace,
		newObj: func() client.Object {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(metering.GatewayGVK)
			return u
		},
		newList: func() client.ObjectList {
			l := &unstructured.UnstructuredList{}
			l.SetGroupVersionKind(metering.GatewayGVK.GroupVersion().WithKind("GatewayList"))
			return l
		},
		items: func(l client.ObjectList) []client.Object {
			return listItems(l.(*unstructured.UnstructuredList).Items)
		},
		build: buildGateway,
	},
}

// listWith returns every object of the adapter's kind from the Informer cache, or via paginated
// API reads when direct is true after a hot annotation-whitelist widening.
func (a *adapter) listWith(ctx context.Context, m *Metering, direct bool) ([]client.Object, error) {
	if direct && m.reader != nil {
		var out []client.Object
		err := pageList(ctx, m.reader, a.newList, func(l client.ObjectList) error {
			out = append(out, a.items(l)...)
			return nil
		})
		return out, err
	}
	l := a.newList()
	if err := m.client.List(ctx, l); err != nil {
		return nil, err
	}
	return a.items(l), nil
}

func (m *Metering) refreshNamespaceAnnotations(ctx context.Context) {
	if m.reader == nil {
		return
	}
	var list metav1.PartialObjectMetadataList
	list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("NamespaceList"))
	if err := m.reader.List(ctx, &list); err != nil {
		return
	}
	m.nsAnnMu.Lock()
	defer m.nsAnnMu.Unlock()
	for i := range list.Items {
		ns := &list.Items[i]
		if !m.participatesInNamespace(ns.Name) {
			continue
		}
		if proj := metering.ProjectAnnotations(ns.Annotations); len(proj) > 0 {
			m.nsLiveAnn[ns.Name] = proj
		} else {
			delete(m.nsLiveAnn, ns.Name)
		}
	}
}

func (m *Metering) setNamespaceAnnotations(name string, ann map[string]string) {
	proj := metering.ProjectAnnotations(ann)
	m.nsAnnMu.Lock()
	if len(proj) > 0 {
		m.nsLiveAnn[name] = proj
	} else {
		delete(m.nsLiveAnn, name)
	}
	m.nsAnnMu.Unlock()
}

func (m *Metering) deleteNamespaceAnnotations(name string) {
	m.nsAnnMu.Lock()
	delete(m.nsLiveAnn, name)
	m.nsAnnMu.Unlock()
}

func (m *Metering) hasStaleNamespaceAnnotation(name string, curAnn map[string]string) bool {
	m.nsAnnMu.RLock()
	cached := m.nsLiveAnn[name]
	if len(cached) == 0 {
		m.nsAnnMu.RUnlock()
		return false
	}
	stale := false
	for k, v := range cached {
		if curAnn[k] != v {
			stale = true
			break
		}
	}
	m.nsAnnMu.RUnlock()
	return stale
}

func (m *Metering) effectiveNamespaceAnnotations(ns *corev1.Namespace) map[string]string {
	m.nsAnnMu.RLock()
	extra := m.nsLiveAnn[ns.Name]
	m.nsAnnMu.RUnlock()
	if len(extra) == 0 {
		return ns.Annotations
	}
	if len(ns.Annotations) == 0 {
		return extra
	}
	out := make(map[string]string, len(extra)+len(ns.Annotations))
	maps.Copy(out, extra)
	maps.Copy(out, ns.Annotations)
	return out
}

func buildPod(ctx context.Context, m *Metering, _ *meterState, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	pod := obj.(*corev1.Pod)
	policy := c.meter.Spec.PodPolicy
	start, end, active := metering.PodLifecycleWithPolicy(pod, deletedAt, policy.EffectiveStartPolicy())
	if !active {
		return newInactiveObservation(meteringv1alpha1.MeteredKindPod, "v1", pod, ns.Name, start, end), nil
	}
	var claims []metering.DRAClaimAllocation
	if policy.EffectiveIncludeDRA() &&
		(len(pod.Spec.ResourceClaims) > 0 || len(pod.Status.ResourceClaimStatuses) > 0) {
		var err error
		if claims, err = metering.ResolvePodDRAClaims(ctx, m.objectGetter(), m.draCache, pod, m.now()); err != nil {
			return nil, err
		}
	}
	rate, ext := metering.EffectivePodRatesWithPolicy(pod, policy, claims)
	if rate.IsZero() && len(ext) == 0 {
		return newInactiveObservation(meteringv1alpha1.MeteredKindPod, "v1", pod, ns.Name, start, end), nil
	}
	o := &metering.Observation{
		ID: metering.ResourceID{
			Kind: meteringv1alpha1.MeteredKindPod, APIVersion: "v1",
			Namespace: ns.Name, Name: pod.Name, UID: string(pod.UID),
		},
		Start: start, End: end, Active: true, Rate: rate, Ext: ext,
	}
	var nodeLabels map[string]string
	if m.kindEnabled(meteringv1alpha1.MeteredKindNode) && metering.NeedsNodeLabels(c.meter.Spec.Dimensions) && pod.Spec.NodeName != "" {
		var node corev1.Node
		if err := m.client.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); err == nil {
			nodeLabels = node.Labels
		}
	}
	builtin := metering.ExtractPodBuiltinFields(pod)
	builtin = metering.AppendNodeTopologyBuiltinFields(builtin, nodeLabels)
	builtin = metering.AppendDRABuiltinFields(builtin, claims)
	o.Attr = m.attribution(ctx, c, ns, o.ID, pod, nodeLabels, builtin, nil)
	return o, nil
}

func buildPVC(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	pvc := obj.(*corev1.PersistentVolumeClaim)
	if pvc.Status.Phase != corev1.ClaimBound {
		return newInactiveObservation(meteringv1alpha1.MeteredKindPVC, "v1", pvc, ns.Name,
			pvc.CreationTimestamp.UTC(), deletedAt), nil
	}
	now := m.now()
	var observed *time.Time
	if s.engine.Synced() && m.createdAfterStart(pvc) {
		t := m.firstSeen.Observe(pvc.UID, now)
		observed = &t
	}
	var pvCreated *time.Time
	// Fast path: skip PV API lookup once the PVC already has an active slot in the engine.
	if pvc.Spec.VolumeName != "" && !s.engine.Has(string(pvc.UID)) {
		pvCreated = metering.LookupPVCreationTime(ctx, m.objectGetter(), m.pvCache, pvc.Spec.VolumeName, now)
	}
	boundAt := metering.ResolvePVCBoundStart(pvc, pvCreated, observed)
	start, end, active := metering.PVCLifecycleWithBoundTime(pvc, deletedAt, boundAt)
	reqs := metering.EffectivePVCRequests(pvc)
	if !active || len(reqs) == 0 {
		return newInactiveObservation(meteringv1alpha1.MeteredKindPVC, "v1", pvc, ns.Name, start, end), nil
	}
	o := newObservation(meteringv1alpha1.MeteredKindPVC, "v1", pvc, ns.Name, start, end, reqs)
	o.Attr = m.attribution(ctx, c, ns, o.ID, pvc, nil, nil, metering.PVCExtraDimensions(pvc))
	return o, nil
}

func buildService(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	svc := obj.(*corev1.Service)
	provisioned := svc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(svc.Status.LoadBalancer.Ingress) > 0
	var readyAt *time.Time
	switch {
	case provisioned && s.engine.Synced() && m.createdAfterStart(svc):
		t := m.firstSeen.Observe(svc.UID, m.now())
		readyAt = &t
	case !provisioned && deletedAt == nil:
		m.firstSeen.Forget(svc.UID)
	}
	start, end, active := metering.ServiceLifecycle(svc, deletedAt, readyAt)
	if !active {
		return newInactiveObservation(meteringv1alpha1.MeteredKindService, "v1", svc, ns.Name,
			svc.CreationTimestamp.UTC(), end), nil
	}
	o := newObservation(meteringv1alpha1.MeteredKindService, "v1", svc, ns.Name, start, end,
		metering.EffectiveLoadBalancerServiceRequests(svc))
	var extra map[string]string
	if svc.Spec.LoadBalancerClass != nil && strings.TrimSpace(*svc.Spec.LoadBalancerClass) != "" {
		extra = map[string]string{metering.DimensionLoadBalancerClass: strings.TrimSpace(*svc.Spec.LoadBalancerClass)}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, svc, nil, nil, extra)
	return o, nil
}

func buildResourceQuota(ctx context.Context, m *Metering, _ *meterState, c *meterConfig, ns *corev1.Namespace,
	obj client.Object, deletedAt *time.Time,
) (*metering.Observation, error) {
	rq := obj.(*corev1.ResourceQuota)
	start, end, active := metering.ResourceQuotaLifecycle(rq, deletedAt)
	reqs := metering.EffectiveResourceQuotaRequests(rq)
	if !active || len(reqs) == 0 {
		return newInactiveObservation(meteringv1alpha1.MeteredKindResourceQuota, "v1", rq, ns.Name, start, end), nil
	}
	o := newObservation(meteringv1alpha1.MeteredKindResourceQuota, "v1", rq, ns.Name, start, end, reqs)
	o.Attr = m.attribution(ctx, c, ns, o.ID, rq, nil, nil, nil)
	return o, nil
}

func buildNode(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	node := obj.(*corev1.Node)
	start, end, active := metering.NodeLifecycle(node, deletedAt)
	// Prevent cross-tenant backfill when a dedicated Node is newly labeled or reassigned to ns after sync.
	if active && s.engine.Synced() && !s.engine.Has(string(node.UID)) {
		assignedAt := m.firstSeen.Observe(types.UID("node:"+string(node.UID)+"/"+ns.Name), m.now())
		if assignedAt.After(start) {
			start = assignedAt
		}
	}
	reqs := metering.EffectiveNodeRequests(node)
	if !active || len(reqs) == 0 {
		return newInactiveObservation(meteringv1alpha1.MeteredKindNode, "v1", node, ns.Name, start, end), nil
	}
	o := newObservation(meteringv1alpha1.MeteredKindNode, "v1", node, ns.Name, start, end, reqs)
	builtin := metering.AppendNodeTopologyBuiltinFields(map[string]string{metering.DimensionNodeName: node.Name}, node.Labels)
	o.Attr = m.attribution(ctx, c, ns, o.ID, node, node.Labels, builtin, nil)
	return o, nil
}

func buildVolumeSnapshot(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace,
	obj client.Object, deletedAt *time.Time,
) (*metering.Observation, error) {
	vs := obj.(*unstructured.Unstructured)
	info := metering.ParseVolumeSnapshot(vs)
	// ADD-06: Track exact readiness timestamp via FirstSeen instead of backfilling upload time.
	var readyAt *time.Time
	switch {
	case info.ReadyToUse && s.engine.Synced() && m.createdAfterStart(vs):
		t := m.firstSeen.Observe(vs.GetUID(), m.now())
		readyAt = &t
	case !info.ReadyToUse && deletedAt == nil:
		m.firstSeen.Forget(vs.GetUID())
	}
	start, end, active := metering.VolumeSnapshotLifecycle(vs.GetCreationTimestamp().UTC(), info.ReadyToUse, deletedAt, readyAt)
	reqs := metering.EffectiveVolumeSnapshotRequests(info.RestoreSize)
	if !active || len(reqs) == 0 {
		return newInactiveObservation(meteringv1alpha1.MeteredKindVolumeSnapshot, metering.VolumeSnapshotAPIVersion,
			vs, ns.Name, start, end), nil
	}
	o := newObservation(meteringv1alpha1.MeteredKindVolumeSnapshot, metering.VolumeSnapshotAPIVersion, vs, ns.Name,
		start, end, reqs)
	var extra map[string]string
	if info.ClassName != "" {
		extra = map[string]string{metering.DimensionVolumeSnapshotClass: info.ClassName}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, vs, nil, nil, extra)
	return o, nil
}

func buildGateway(ctx context.Context, m *Metering, s *meterState, c *meterConfig, ns *corev1.Namespace,
	obj client.Object, deletedAt *time.Time,
) (*metering.Observation, error) {
	gw := obj.(*unstructured.Unstructured)
	info := metering.ParseGateway(gw)
	// ADD-06: Track exact Provisioned timestamp via FirstSeen and avoid double ParseGateway.
	var readyAt *time.Time
	switch {
	case info.Provisioned && s.engine.Synced() && m.createdAfterStart(gw):
		t := m.firstSeen.Observe(gw.GetUID(), m.now())
		readyAt = &t
	case !info.Provisioned && deletedAt == nil:
		m.firstSeen.Forget(gw.GetUID())
	}
	start, end, active := metering.GatewayLifecycle(gw.GetCreationTimestamp().UTC(), info.Provisioned, deletedAt, readyAt)
	if !active {
		return newInactiveObservation(meteringv1alpha1.MeteredKindGateway, metering.GatewayAPIVersion,
			gw, ns.Name, start, end), nil
	}
	o := &metering.Observation{
		ID: metering.ResourceID{
			Kind: meteringv1alpha1.MeteredKindGateway, APIVersion: metering.GatewayAPIVersion,
			Namespace: ns.Name, Name: gw.GetName(), UID: string(gw.GetUID()),
		},
		Start: start, End: end, Active: true,
		Ext: []metering.ExtEntry{{Name: string(metering.ResourceGateway), Rate: 1}},
	}
	var extra map[string]string
	if info.ClassName != "" {
		extra = map[string]string{metering.DimensionGatewayClass: info.ClassName}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, gw, nil, nil, extra)
	return o, nil
}
