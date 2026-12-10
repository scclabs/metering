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
)

const kindNamespace meteringv1alpha1.MeteredResourceKind = "Namespace"

const standaloneWorkload = "_standalone"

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
	build    func(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
		deletedAt *time.Time) (*metering.Observation, error)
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
		namespaceHandler()))
	for _, a := range m.adapters() {
		if a.kind == meteringv1alpha1.MeteredKindVolumeSnapshot {
			if !m.volumeSnapshotsServed(context.Background()) {
				continue
			}
			m.vsEnabled.Store(true)
		}
		if a.kind == meteringv1alpha1.MeteredKindGateway {
			if !m.gatewaysServed(context.Background()) {
				continue
			}
			m.gwEnabled.Store(true)
		}
		b = b.WatchesRawSource(source.TypedKind[client.Object, resKey](c, a.newObj(), m.objectHandler(a.kind)))
	}
	return b.Complete(reconcileFunc(m.reconcileResource))
}

type reconcileFunc func(context.Context, resKey) (ctrl.Result, error)

func (f reconcileFunc) Reconcile(ctx context.Context, k resKey) (ctrl.Result, error) {
	return f(ctx, k)
}

// volumeSnapshotsServed probes whether VolumeSnapshots are served and readable; otherwise the watch
// is disabled and meters selecting VolumeSnapshot report a condition.
func (m *Metering) volumeSnapshotsServed(ctx context.Context) bool {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(metering.VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return m.reader.List(ctx, l, client.Limit(1)) == nil
}

// gatewaysServed probes whether Gateway API Gateways are served and readable; otherwise the watch
// is disabled and meters selecting Gateway report a condition.
func (m *Metering) gatewaysServed(ctx context.Context) bool {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(metering.GatewayGVK.GroupVersion().WithKind("GatewayList"))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return m.reader.List(ctx, l, client.Limit(1)) == nil
}

func namespaceHandler() handler.TypedEventHandler[client.Object, resKey] {
	key := func(o client.Object) resKey { return resKey{Kind: kindNamespace, Name: o.GetName()} }
	return handler.TypedFuncs[client.Object, resKey]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q resQueue) {
			if terminating(e.Object) {
				q.Add(key(e.Object))
			}
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q resQueue) {
			if !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				!maps.Equal(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) ||
				terminating(e.ObjectOld) != terminating(e.ObjectNew) {
				q.Add(key(e.ObjectNew))
			}
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q resQueue) { q.Add(key(e.Object)) },
	}
}

func terminating(o client.Object) bool {
	if ns, ok := o.(*corev1.Namespace); ok && ns.Status.Phase == corev1.NamespaceTerminating {
		return true
	}
	return o.GetDeletionTimestamp() != nil
}

func (m *Metering) objectHandler(kind meteringv1alpha1.MeteredResourceKind) handler.TypedEventHandler[client.Object, resKey] {
	key := func(o client.Object) resKey {
		return resKey{Kind: kind, Namespace: o.GetNamespace(), Name: o.GetName()}
	}
	return handler.TypedFuncs[client.Object, resKey]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q resQueue) { q.Add(key(e.Object)) },
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q resQueue) {
			if e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion() {
				q.Add(key(e.ObjectNew))
			}
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q resQueue) {
			// The informer delivers the final object state; it is the only record of the deletion.
			m.deleted.Record(key(e.Object), e.Object, m.now())
			q.Add(key(e.Object))
		},
	}
}

func (m *Metering) reconcileResource(ctx context.Context, k resKey) (ctrl.Result, error) {
	start := time.Now()
	err := m.doReconcileResource(ctx, k)
	metering.ObserveReconcileDuration("resource", metering.Result(err), time.Since(start))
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
	if k.Namespace != "" && slices.Contains(m.protected, k.Namespace) {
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
	for _, d := range gone {
		if live && d.Obj.GetUID() == obj.GetUID() {
			continue
		}
		if a.kind == meteringv1alpha1.MeteredKindService || a.kind == meteringv1alpha1.MeteredKindPVC {
			defer m.firstSeen.Forget(d.Obj.GetUID())
		}
		at := d.At
		for _, s := range states {
			if err := m.observe(ctx, s, a, d.Obj, &at); err != nil {
				m.deleted.Requeue(k, gone)
				return err
			}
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

// reconcileNamespace seals a terminating tenant Namespace (BUG-02) or re-evaluates every object in
// it after a label/annotation change.
func (m *Metering) reconcileNamespace(ctx context.Context, name string, states []*meterState) error {
	var ns corev1.Namespace
	err := m.client.Get(ctx, types.NamespacedName{Name: name}, &ns)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	nowSec := metering.FloorSec(m.now())
	if apierrors.IsNotFound(err) || terminating(&ns) {
		for _, s := range states {
			seals := s.engine.SealNamespace(name, nowSec, nil)
			if err := m.handleSeals(ctx, s, seals); err != nil {
				return err
			}
			if len(seals) > 0 && m.recorder != nil {
				m.recorder.Eventf(s.spec(), nil, corev1.EventTypeNormal, "NamespaceFlushed", "FlushNamespace",
					"Sealed %d usage window(s) for terminating namespace %s", len(seals), name)
			}
		}
		return nil
	}
	for _, a := range m.adapters() {
		if a.kind == meteringv1alpha1.MeteredKindNode || (a.kind == meteringv1alpha1.MeteredKindVolumeSnapshot && !m.vsEnabled.Load()) {
			continue
		}
		l := a.newList()
		if err := m.client.List(ctx, l, client.InNamespace(name)); err != nil {
			return err
		}
		for _, obj := range a.items(l) {
			for _, s := range states {
				if err := m.observe(ctx, s, a, obj, nil); err != nil {
					return err
				}
			}
		}
	}
	if slices.ContainsFunc(states, func(s *meterState) bool { return s.spec().Spec.MetersKind(meteringv1alpha1.MeteredKindNode) }) {
		a := m.adapterFor(meteringv1alpha1.MeteredKindNode)
		var nodes corev1.NodeList
		if err := m.client.List(ctx, &nodes); err != nil {
			return err
		}
		for i := range nodes.Items {
			for _, s := range states {
				if err := m.observe(ctx, s, a, &nodes.Items[i], nil); err != nil {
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
		if deletedAt != nil {
			return m.handleSeals(ctx, s, s.engine.Forget(uid, metering.CeilSec(*deletedAt), nil))
		}
		return m.handleSeals(ctx, s, s.engine.Forget(uid, nowSec, nil))
	}
	nsName := a.tenantNS(c, obj)
	if !m.ownsNamespace(nsName) {
		return forget()
	}
	var ns corev1.Namespace
	if err := m.client.Get(ctx, types.NamespacedName{Name: nsName}, &ns); err != nil {
		if apierrors.IsNotFound(err) {
			return forget()
		}
		return err
	}
	if (terminating(&ns) && deletedAt == nil) || !namespaceMatches(c, &ns) || !objectMatches(c, a.kind, obj) {
		return forget()
	}
	o, err := a.build(ctx, m, c, &ns, obj, deletedAt)
	if err != nil || o == nil {
		return err
	}
	if deletedAt != nil && o.End == nil {
		o.End = deletedAt
	}
	o.Attr = s.intern(o.Attr)
	return m.handleSeals(ctx, s, s.engine.Observe(o, nowSec, nil))
}

func namespaceMatches(c *meterConfig, ns *corev1.Namespace) bool {
	sel := c.meter.Spec.Selector
	if len(sel.Namespaces) > 0 && !slices.Contains(sel.Namespaces, ns.Name) {
		return false
	}
	if slices.Contains(sel.ExcludeNamespaces, ns.Name) {
		return false
	}
	return c.nsSel.Matches(labels.Set(ns.Labels))
}

func objectMatches(c *meterConfig, kind meteringv1alpha1.MeteredResourceKind, obj client.Object) bool {
	if kind == meteringv1alpha1.MeteredKindNode {
		return c.nodeSel.Matches(labels.Set(obj.GetLabels()))
	}
	return c.objSel.Matches(labels.Set(obj.GetLabels()))
}

// attribution resolves the root workload and extracts dimensions for one object.
func (m *Metering) attribution(
	ctx context.Context, c *meterConfig, ns *corev1.Namespace, id metering.ResourceID, obj client.Object,
	nodeLabels, builtin, extra map[string]string,
) *metering.Attribution {
	self := id.Ref()
	res := metering.ResolvedWorkload{WorkloadRef: self}
	if id.Kind != meteringv1alpha1.MeteredKindNode {
		res = m.resolver.ResolveWithMetadata(ctx, m.reader, ns.Name, self, obj.GetOwnerReferences())
		if res.ForbiddenOwner != nil {
			ctrl.LoggerFrom(ctx).V(1).Info("owner lookup forbidden; stopped workload traversal",
				"namespace", ns.Name, "owner", res.ForbiddenOwner.Kind+"/"+res.ForbiddenOwner.Name)
		}
	}
	dims := metering.ExtractDimensions(c.meter.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels: ns.Labels, NamespaceAnnotations: ns.Annotations,
		WorkloadLabels: res.Labels, WorkloadAnnotations: res.Annotations,
		NodeLabels: nodeLabels, ResourceLabels: obj.GetLabels(), ResourceAnnotations: obj.GetAnnotations(),
		BuiltinFields: builtin, Extra: extra,
	})
	return metering.NewAttribution(res.WorkloadRef, res.OwnerChain, dims)
}

func newObservation(kind meteringv1alpha1.MeteredResourceKind, apiVersion string, obj client.Object, tenantNS string,
	start time.Time, end *time.Time, active bool, reqs corev1.ResourceList,
) *metering.Observation {
	o := &metering.Observation{
		ID: metering.ResourceID{Kind: kind, APIVersion: apiVersion, Namespace: tenantNS, Name: obj.GetName(),
			UID: string(obj.GetUID())},
		Start: start, End: end, Active: active && len(reqs) > 0,
	}
	o.SetRequests(reqs)
	return o
}

// createdAfterStart reports whether firstSeen timestamps of obj are trustworthy (the controller
// watched it since creation).
func (m *Metering) createdAfterStart(obj client.Object) bool {
	return obj.GetCreationTimestamp().After(m.startedAt)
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

// list returns every cached object of the adapter's kind.
func (a *adapter) list(ctx context.Context, m *Metering) ([]client.Object, error) {
	l := a.newList()
	if err := m.client.List(ctx, l); err != nil {
		return nil, err
	}
	return a.items(l), nil
}

func buildPod(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	pod := obj.(*corev1.Pod)
	policy := c.meter.Spec.PodPolicy
	start, end, active := metering.PodLifecycleWithPolicy(pod, deletedAt, policy.EffectiveStartPolicy())
	var reqs corev1.ResourceList
	var claims []metering.DRAClaimAllocation
	if active {
		if policy.EffectiveIncludeDRA() && (len(pod.Spec.ResourceClaims) > 0 || len(pod.Status.ResourceClaimStatuses) > 0) {
			var err error
			if claims, err = metering.ResolvePodDRAClaims(ctx, m.reader, m.draCache, pod, m.now()); err != nil {
				return nil, err
			}
		}
		reqs = metering.EffectivePodRequestsWithPolicy(pod, policy, claims)
	}
	o := newObservation(meteringv1alpha1.MeteredKindPod, "v1", pod, ns.Name, start, end, active, reqs)
	var nodeLabels map[string]string
	needNode := len(c.meter.Spec.Dimensions.NodeLabels) > 0 || needsNodeTopologyBuiltins(c.meter.Spec.Dimensions.BuiltinFields)
	if needNode && pod.Spec.NodeName != "" {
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

func needsNodeTopologyBuiltins(fields []string) bool {
	for _, f := range fields {
		switch strings.TrimSpace(f) {
		case metering.DimensionTopologyZone, metering.DimensionTopologyRegion,
			metering.DimensionInstanceType, metering.DimensionArch:
			return true
		}
	}
	return false
}

func buildPVC(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	pvc := obj.(*corev1.PersistentVolumeClaim)
	now := m.now()
	var observed *time.Time
	if pvc.Status.Phase == corev1.ClaimBound && m.createdAfterStart(pvc) {
		t := m.firstSeen.Observe(pvc.UID, now)
		observed = &t
	}
	var pvCreated *time.Time
	if pvc.Spec.VolumeName != "" {
		pvCreated = metering.LookupPVCreationTime(ctx, m.reader, m.pvCache, pvc.Spec.VolumeName, now)
	}
	boundAt := metering.ResolvePVCBoundStart(pvc, pvCreated, observed)
	start, end, active := metering.PVCLifecycleWithBoundTime(pvc, deletedAt, boundAt)
	if pvc.Status.Phase == corev1.ClaimLost {
		active = false
	}
	o := newObservation(meteringv1alpha1.MeteredKindPVC, "v1", pvc, ns.Name, start, end, active,
		metering.EffectivePVCRequests(pvc))
	o.Attr = m.attribution(ctx, c, ns, o.ID, pvc, nil, nil, metering.PVCExtraDimensions(pvc))
	return o, nil
}

func buildService(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	svc := obj.(*corev1.Service)
	provisioned := svc.Spec.Type == corev1.ServiceTypeLoadBalancer && len(svc.Status.LoadBalancer.Ingress) > 0
	var readyAt *time.Time
	switch {
	case provisioned && m.createdAfterStart(svc):
		t := m.firstSeen.Observe(svc.UID, m.now())
		readyAt = &t
	case !provisioned && deletedAt == nil:
		m.firstSeen.Forget(svc.UID)
	}
	start, end, active := metering.ServiceLifecycle(svc, deletedAt, readyAt)
	if !active {
		// LoadBalancer downgraded or ingress withdrawn (BUG-07): stop accrual, keep the slot.
		start = svc.CreationTimestamp.UTC()
	}
	o := newObservation(meteringv1alpha1.MeteredKindService, "v1", svc, ns.Name, start, end, active,
		metering.EffectiveLoadBalancerServiceRequests(svc))
	var extra map[string]string
	if svc.Spec.LoadBalancerClass != nil && strings.TrimSpace(*svc.Spec.LoadBalancerClass) != "" {
		extra = map[string]string{metering.DimensionLoadBalancerClass: strings.TrimSpace(*svc.Spec.LoadBalancerClass)}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, svc, nil, nil, extra)
	return o, nil
}

func buildResourceQuota(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	rq := obj.(*corev1.ResourceQuota)
	start, end, active := metering.ResourceQuotaLifecycle(rq, deletedAt)
	o := newObservation(meteringv1alpha1.MeteredKindResourceQuota, "v1", rq, ns.Name, start, end, active,
		metering.EffectiveResourceQuotaRequests(rq))
	o.Attr = m.attribution(ctx, c, ns, o.ID, rq, nil, nil, nil)
	return o, nil
}

func buildNode(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	node := obj.(*corev1.Node)
	start, end, active := metering.NodeLifecycle(node, deletedAt)
	o := newObservation(meteringv1alpha1.MeteredKindNode, "v1", node, ns.Name, start, end, active,
		metering.EffectiveNodeRequests(node))
	builtin := metering.AppendNodeTopologyBuiltinFields(map[string]string{metering.DimensionNodeName: node.Name}, node.Labels)
	o.Attr = m.attribution(ctx, c, ns, o.ID, node, node.Labels, builtin, nil)
	return o, nil
}

func buildVolumeSnapshot(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	vs := obj.(*unstructured.Unstructured)
	info := metering.ParseVolumeSnapshot(vs)
	start, end, active := metering.VolumeSnapshotLifecycle(vs.GetCreationTimestamp().UTC(), info.ReadyToUse, deletedAt)
	o := newObservation(meteringv1alpha1.MeteredKindVolumeSnapshot, metering.VolumeSnapshotAPIVersion, vs, ns.Name,
		start, end, active, metering.EffectiveVolumeSnapshotRequests(info.RestoreSize))
	var extra map[string]string
	if info.ClassName != "" {
		extra = map[string]string{metering.DimensionVolumeSnapshotClass: info.ClassName}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, vs, nil, nil, extra)
	return o, nil
}

func buildGateway(ctx context.Context, m *Metering, c *meterConfig, ns *corev1.Namespace, obj client.Object,
	deletedAt *time.Time,
) (*metering.Observation, error) {
	gw := obj.(*unstructured.Unstructured)
	info := metering.ParseGateway(gw)
	start := gw.GetCreationTimestamp().UTC()
	var end *time.Time
	if deletedAt != nil {
		t := deletedAt.UTC()
		end = &t
	}
	o := newObservation(meteringv1alpha1.MeteredKindGateway, metering.GatewayAPIVersion, gw, ns.Name,
		start, end, info.Provisioned, metering.EffectiveGatewayRequests(gw))
	var extra map[string]string
	if info.ClassName != "" {
		extra = map[string]string{metering.DimensionGatewayClass: info.ClassName}
	}
	o.Attr = m.attribution(ctx, c, ns, o.ID, gw, nil, nil, extra)
	return o, nil
}
