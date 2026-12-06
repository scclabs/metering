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
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	podEventNamespacePrefix = "Pod/"
	pvcEventNamespacePrefix = "PVC/"
	conditionTypeReady      = "Ready"
	maxDeletedSnapshots     = 4096
	deletedSnapshotTTL      = 10 * time.Minute
)

type deletedPodEntry struct {
	pod       *corev1.Pod
	deletedAt time.Time
}

type deletedPVCEntry struct {
	pvc       *corev1.PersistentVolumeClaim
	deletedAt time.Time
}

// ResourceMeterReconciler reconciles cluster-scoped ResourceMeter policies
// and event-driven Pod / PersistentVolumeClaim lifecycle transitions.
type ResourceMeterReconciler struct {
	client.Client
	// APIReader performs direct uncached metadata GETs in WorkloadResolver so arbitrary
	// custom CRD owners never spin up failing cluster-wide Informer watches on 403 Forbidden.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic testing.
	Now func() time.Time

	resolverOnce sync.Once
	resolver     *metering.WorkloadResolver

	deletedMu   sync.Mutex
	deletedPods map[string][]deletedPodEntry
	deletedPVCs map[string][]deletedPVCEntry
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/finalizers,verbs=update
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;nodes;pods;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=replicasets;deployments;statefulsets;daemonsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs;cronjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile handles both targeted single-resource events (when req.Namespace carries
// a "Pod/<ns>" or "PVC/<ns>" prefix) and periodic cluster-scoped ResourceMeter sweeps.
func (r *ResourceMeterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if ns, ok := strings.CutPrefix(req.Namespace, podEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSinglePodEvent(ctx, ns, req.Name)
	}
	if ns, ok := strings.CutPrefix(req.Namespace, pvcEventNamespacePrefix); ok {
		return ctrl.Result{}, r.reconcileSinglePVCEvent(ctx, ns, req.Name)
	}

	logger := log.FromContext(ctx)
	meter := &meteringv1alpha1.ResourceMeter{}
	if err := r.Get(ctx, types.NamespacedName{Name: req.Name}, meter); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	now := r.now()
	r.gcStaleDeletedSnapshots(now)

	matchedNS, err := r.listMatchedNamespaces(ctx, meter)
	if err != nil {
		logger.Error(err, "Failed to list matched tenant Namespaces")
		return ctrl.Result{}, err
	}

	nodeCache := make(map[string]map[string]string)
	for i := range matchedNS {
		ns := &matchedNS[i]
		if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
			if err := r.reconcileNamespacePods(ctx, meter, ns, nodeCache, now); err != nil {
				logger.Error(err, "Failed to reconcile Pods in Namespace", "namespace", ns.Name)
				return ctrl.Result{}, err
			}
		}
		if meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) {
			if err := r.reconcileNamespacePVCs(ctx, meter, ns, now); err != nil {
				logger.Error(err, "Failed to reconcile PVCs in Namespace", "namespace", ns.Name)
				return ctrl.Result{}, err
			}
		}
		if err := r.sealOrphanOpenWindows(ctx, meter, ns.Name, now); err != nil {
			logger.Error(err, "Failed to seal orphan open windows in Namespace", "namespace", ns.Name)
			return ctrl.Result{}, err
		}
	}

	syncTime := metav1.NewTime(now)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceMeter{}
		if err := r.Get(ctx, types.NamespacedName{Name: meter.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		latest.Status.ObservedNamespaces = int32(len(matchedNS))
		latest.Status.LastSyncTime = &syncTime
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             "Reconciled",
			Message:            "Metering tenant namespaces",
			ObservedGeneration: latest.Generation,
		})
		return r.Status().Update(ctx, latest)
	}); err != nil {
		logger.Error(err, "Failed to update ResourceMeter status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: meter.Spec.EffectiveCollectionInterval()}, nil
}

// SetupWithManager wires cluster-scoped ResourceMeter reconciliation together with
// event-driven Pod, PVC, and Namespace watchers.
func (r *ResourceMeterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.ensureInit()

	podPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			return ok && pod.Spec.NodeName != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok1 := e.ObjectOld.(*corev1.Pod)
			newPod, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return false
			}
			return oldPod.Spec.NodeName != newPod.Spec.NodeName ||
				oldPod.Status.Phase != newPod.Status.Phase ||
				(oldPod.DeletionTimestamp == nil) != (newPod.DeletionTimestamp == nil) ||
				!equality.Semantic.DeepEqual(metering.EffectivePodRequests(oldPod), metering.EffectivePodRequests(newPod))
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return true
		},
	}

	pvcPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pvc, ok := e.Object.(*corev1.PersistentVolumeClaim)
			return ok && pvc.Status.Phase == corev1.ClaimBound
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return false
			}
			return oldPVC.Status.Phase != newPVC.Status.Phase ||
				(oldPVC.DeletionTimestamp == nil) != (newPVC.DeletionTimestamp == nil) ||
				!equality.Semantic.DeepEqual(oldPVC.Status.Capacity, newPVC.Status.Capacity) ||
				!equality.Semantic.DeepEqual(oldPVC.Spec.Resources.Requests, newPVC.Spec.Resources.Requests)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return true
		},
	}

	nsPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
		DeleteFunc: func(e event.DeleteEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceMeter{}).
		Watches(&corev1.Pod{}, r.podEventHandler(), builder.WithPredicates(podPred)).
		Watches(&corev1.PersistentVolumeClaim{}, r.pvcEventHandler(), builder.WithPredicates(pvcPred)).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.enqueueAllMeters), builder.WithPredicates(nsPred)).
		Named("resourcemeter").
		Complete(r)
}

func (r *ResourceMeterReconciler) ensureInit() {
	r.resolverOnce.Do(func() {
		r.resolver = metering.NewWorkloadResolver()
	})
}

func (r *ResourceMeterReconciler) podEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: podEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: podEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if pod, ok := e.Object.(*corev1.Pod); ok {
				r.recordDeletedPod(pod, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: podEventNamespacePrefix + pod.Namespace,
					Name:      pod.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) pvcEventHandler() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: pvcEventNamespacePrefix + e.Object.GetNamespace(),
				Name:      e.Object.GetName(),
			}})
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: pvcEventNamespacePrefix + e.ObjectNew.GetNamespace(),
				Name:      e.ObjectNew.GetName(),
			}})
		},
		DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if pvc, ok := e.Object.(*corev1.PersistentVolumeClaim); ok {
				r.recordDeletedPVC(pvc, r.now())
				q.Add(reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: pvcEventNamespacePrefix + pvc.Namespace,
					Name:      pvc.Name,
				}})
			}
		},
	}
}

func (r *ResourceMeterReconciler) enqueueAllMeters(ctx context.Context, _ client.Object) []reconcile.Request {
	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(meters.Items))
	for i := range meters.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: meters.Items[i].Name}})
	}
	return reqs
}

func (r *ResourceMeterReconciler) recordDeletedPod(pod *corev1.Pod, deletedAt time.Time) {
	if pod == nil {
		return
	}
	r.deletedMu.Lock()
	defer r.deletedMu.Unlock()
	if r.deletedPods == nil {
		r.deletedPods = make(map[string][]deletedPodEntry)
	}
	if len(r.deletedPods) >= maxDeletedSnapshots {
		clear(r.deletedPods)
	}
	key := pod.Namespace + "/" + pod.Name
	r.deletedPods[key] = append(r.deletedPods[key], deletedPodEntry{
		pod:       pod.DeepCopy(),
		deletedAt: deletedAt,
	})
}

func (r *ResourceMeterReconciler) popDeletedPods(namespace, name string) []deletedPodEntry {
	r.deletedMu.Lock()
	defer r.deletedMu.Unlock()
	if len(r.deletedPods) == 0 {
		return nil
	}
	key := namespace + "/" + name
	entries := r.deletedPods[key]
	delete(r.deletedPods, key)
	return entries
}

func (r *ResourceMeterReconciler) recordDeletedPVC(pvc *corev1.PersistentVolumeClaim, deletedAt time.Time) {
	if pvc == nil {
		return
	}
	r.deletedMu.Lock()
	defer r.deletedMu.Unlock()
	if r.deletedPVCs == nil {
		r.deletedPVCs = make(map[string][]deletedPVCEntry)
	}
	if len(r.deletedPVCs) >= maxDeletedSnapshots {
		clear(r.deletedPVCs)
	}
	key := pvc.Namespace + "/" + pvc.Name
	r.deletedPVCs[key] = append(r.deletedPVCs[key], deletedPVCEntry{
		pvc:       pvc.DeepCopy(),
		deletedAt: deletedAt,
	})
}

func (r *ResourceMeterReconciler) popDeletedPVCs(namespace, name string) []deletedPVCEntry {
	r.deletedMu.Lock()
	defer r.deletedMu.Unlock()
	if len(r.deletedPVCs) == 0 {
		return nil
	}
	key := namespace + "/" + name
	entries := r.deletedPVCs[key]
	delete(r.deletedPVCs, key)
	return entries
}

func (r *ResourceMeterReconciler) gcStaleDeletedSnapshots(now time.Time) {
	r.deletedMu.Lock()
	defer r.deletedMu.Unlock()
	for k, list := range r.deletedPods {
		filtered := list[:0]
		for _, item := range list {
			if now.Sub(item.deletedAt) < deletedSnapshotTTL {
				filtered = append(filtered, item)
			}
		}
		if len(filtered) == 0 {
			delete(r.deletedPods, k)
		} else {
			r.deletedPods[k] = filtered
		}
	}
	for k, list := range r.deletedPVCs {
		filtered := list[:0]
		for _, item := range list {
			if now.Sub(item.deletedAt) < deletedSnapshotTTL {
				filtered = append(filtered, item)
			}
		}
		if len(filtered) == 0 {
			delete(r.deletedPVCs, k)
		} else {
			r.deletedPVCs[k] = filtered
		}
	}
}

func (r *ResourceMeterReconciler) reconcileSinglePodEvent(ctx context.Context, namespace, name string) error {
	deleted := r.popDeletedPods(namespace, name)

	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) {
		return nil
	}

	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return err
	}
	if len(meters.Items) == 0 {
		return nil
	}

	var livePod corev1.Pod
	liveErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &livePod)
	if liveErr != nil && !apierrors.IsNotFound(liveErr) {
		return liveErr
	}
	hasLive := liveErr == nil

	now := r.now()
	nodeCache := make(map[string]map[string]string)

	for i := range meters.Items {
		meter := &meters.Items[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) || !namespaceMatches(meter, &ns) {
			continue
		}
		for _, entry := range deleted {
			if matchesObjectLabels(meter.Spec.Selector.LabelSelector, entry.pod.Labels) {
				delAt := entry.deletedAt
				if err := r.meterPod(ctx, meter, &ns, entry.pod, &delAt, nodeCache, now); err != nil {
					return err
				}
			}
		}
		if hasLive && matchesObjectLabels(meter.Spec.Selector.LabelSelector, livePod.Labels) {
			if err := r.meterPod(ctx, meter, &ns, &livePod, nil, nodeCache, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSinglePVCEvent(ctx context.Context, namespace, name string) error {
	deleted := r.popDeletedPVCs(namespace, name)

	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) {
		return nil
	}

	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return err
	}
	if len(meters.Items) == 0 {
		return nil
	}

	var livePVC corev1.PersistentVolumeClaim
	liveErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &livePVC)
	if liveErr != nil && !apierrors.IsNotFound(liveErr) {
		return liveErr
	}
	hasLive := liveErr == nil

	now := r.now()
	for i := range meters.Items {
		meter := &meters.Items[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) || !namespaceMatches(meter, &ns) {
			continue
		}
		for _, entry := range deleted {
			if matchesObjectLabels(meter.Spec.Selector.LabelSelector, entry.pvc.Labels) {
				delAt := entry.deletedAt
				if err := r.meterPVC(ctx, meter, &ns, entry.pvc, &delAt, now); err != nil {
					return err
				}
			}
		}
		if hasLive && matchesObjectLabels(meter.Spec.Selector.LabelSelector, livePVC.Labels) {
			if err := r.meterPVC(ctx, meter, &ns, &livePVC, nil, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) listMatchedNamespaces(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
) ([]corev1.Namespace, error) {
	var listOpts []client.ListOption
	if meter.Spec.Selector.NamespaceSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.NamespaceSelector)
		if err != nil {
			return nil, err
		}
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: sel})
	}

	var nsList corev1.NamespaceList
	if err := r.List(ctx, &nsList, listOpts...); err != nil {
		return nil, err
	}

	matched := make([]corev1.Namespace, 0, len(nsList.Items))
	for i := range nsList.Items {
		ns := &nsList.Items[i]
		if isNamespaceTerminating(ns) {
			continue
		}
		if namespaceMatches(meter, ns) {
			matched = append(matched, *ns)
		}
	}
	return matched, nil
}

func namespaceMatches(meter *meteringv1alpha1.ResourceMeter, ns *corev1.Namespace) bool {
	sel := meter.Spec.Selector
	if len(sel.Namespaces) > 0 {
		if !slices.Contains(sel.Namespaces, ns.Name) {
			return false
		}
		if sel.ExcludeNamespaces != nil && slices.Contains(sel.ExcludeNamespaces, ns.Name) {
			return false
		}
	} else {
		excludes := sel.ExcludeNamespaces
		if excludes == nil {
			excludes = meteringv1alpha1.DefaultExcludedNamespaces
		}
		if slices.Contains(excludes, ns.Name) {
			return false
		}
	}

	if sel.NamespaceSelector != nil {
		lblSel, err := metav1.LabelSelectorAsSelector(sel.NamespaceSelector)
		if err != nil || !lblSel.Matches(labels.Set(ns.Labels)) {
			return false
		}
	}
	return true
}

func matchesObjectLabels(labelSel *metav1.LabelSelector, objLabels map[string]string) bool {
	if labelSel == nil {
		return true
	}
	sel, err := metav1.LabelSelectorAsSelector(labelSel)
	if err != nil {
		return false
	}
	return sel.Matches(labels.Set(objLabels))
}

func isNamespaceTerminating(ns *corev1.Namespace) bool {
	return ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating
}

func (r *ResourceMeterReconciler) reconcileNamespacePods(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	ns *corev1.Namespace,
	nodeCache map[string]map[string]string,
	now time.Time,
) error {
	listOpts := []client.ListOption{client.InNamespace(ns.Name)}
	if meter.Spec.Selector.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.LabelSelector)
		if err != nil {
			return err
		}
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: sel})
	}

	var podList corev1.PodList
	if err := r.List(ctx, &podList, listOpts...); err != nil {
		return err
	}
	for i := range podList.Items {
		if err := r.meterPod(ctx, meter, ns, &podList.Items[i], nil, nodeCache, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileNamespacePVCs(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	ns *corev1.Namespace,
	now time.Time,
) error {
	listOpts := []client.ListOption{client.InNamespace(ns.Name)}
	if meter.Spec.Selector.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.LabelSelector)
		if err != nil {
			return err
		}
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: sel})
	}

	var pvcList corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcList, listOpts...); err != nil {
		return err
	}
	for i := range pvcList.Items {
		if err := r.meterPVC(ctx, meter, ns, &pvcList.Items[i], nil, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) meterPod(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	ns *corev1.Namespace,
	pod *corev1.Pod,
	deletedAt *time.Time,
	nodeCache map[string]map[string]string,
	now time.Time,
) error {
	r.ensureInit()

	start, end, active := metering.PodLifecycle(pod, deletedAt)
	if !active {
		return nil
	}
	reqs := metering.EffectivePodRequests(pod)
	if len(reqs) == 0 {
		return nil
	}

	var nodeLabels map[string]string
	if len(meter.Spec.Dimensions.NodeLabels) > 0 && pod.Spec.NodeName != "" {
		if cached, ok := nodeCache[pod.Spec.NodeName]; ok {
			nodeLabels = cached
		} else {
			var node corev1.Node
			if err := r.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); err == nil {
				nodeLabels = node.Labels
				nodeCache[pod.Spec.NodeName] = nodeLabels
			}
		}
	}

	dims := metering.ExtractPodDimensions(meter.Spec.Dimensions, ns.Labels, pod.Labels, nodeLabels)
	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindPod),
		Name:       pod.Name,
		UID:        string(pod.UID),
	}
	workloadRef, ownerChain := r.resolver.Resolve(ctx, r.metadataReader(), ns.Name, selfRef, pod.OwnerReferences)

	return r.upsertWindows(
		ctx, meter, ns.Name, meteringv1alpha1.MeteredKindPod,
		selfRef, workloadRef, ownerChain, start, end, reqs, dims, now,
	)
}

func (r *ResourceMeterReconciler) meterPVC(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	ns *corev1.Namespace,
	pvc *corev1.PersistentVolumeClaim,
	deletedAt *time.Time,
	now time.Time,
) error {
	r.ensureInit()

	start, end, active := metering.PVCLifecycle(pvc, deletedAt)
	if !active {
		return nil
	}
	reqs := metering.EffectivePVCRequests(pvc)
	if len(reqs) == 0 {
		return nil
	}

	dims := metering.ExtractPVCDimensions(meter.Spec.Dimensions, ns.Labels, pvc)
	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: "v1",
		Kind:       string(meteringv1alpha1.MeteredKindPVC),
		Name:       pvc.Name,
		UID:        string(pvc.UID),
	}
	workloadRef, ownerChain := r.resolver.Resolve(ctx, r.metadataReader(), ns.Name, selfRef, pvc.OwnerReferences)

	return r.upsertWindows(
		ctx, meter, ns.Name, meteringv1alpha1.MeteredKindPVC,
		selfRef, workloadRef, ownerChain, start, end, reqs, dims, now,
	)
}

func (r *ResourceMeterReconciler) upsertWindows(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	activeStart time.Time,
	activeEnd *time.Time,
	reqs corev1.ResourceList,
	dims map[string]string,
	now time.Time,
) error {
	step := meter.Spec.EffectiveWindowDuration()
	floor := computeBackfillFloor(meter, now, step)
	windows := metering.SliceWindows(activeStart, activeEnd, floor, now, step)
	for _, win := range windows {
		usageName := metering.WindowRecordName(meter.Name, kind, resourceRef.Name, resourceRef.UID, win.BucketStart)
		if err := r.upsertSingleWindow(
			ctx, meter, namespace, usageName, kind,
			resourceRef, workloadRef, ownerChain, win, reqs, dims, now,
		); err != nil {
			// Ignore Forbidden caused by a Namespace entering Terminating mid-reconcile.
			if apierrors.IsForbidden(err) {
				return nil
			}
			return err
		}
	}
	return nil
}

func computeBackfillFloor(meter *meteringv1alpha1.ResourceMeter, now time.Time, step time.Duration) time.Time {
	var floor time.Time
	if ret := meter.Spec.EffectiveRetentionPeriod(); ret > 0 {
		floor = now.UTC().Add(-ret).Truncate(step)
	}
	if !meter.CreationTimestamp.IsZero() && !meter.CreationTimestamp.After(now) {
		meterBucket := meter.CreationTimestamp.UTC().Truncate(step)
		if meterBucket.After(floor) {
			floor = meterBucket
		}
	}
	return floor
}

func (r *ResourceMeterReconciler) upsertSingleWindow(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace, usageName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
	now time.Time,
) error {
	var recordedDelta meteringv1alpha1.UsageQuantities

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		recordedDelta = meteringv1alpha1.UsageQuantities{}
		usage := &meteringv1alpha1.ResourceUsage{}
		getErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: usageName}, usage)
		if getErr != nil && !apierrors.IsNotFound(getErr) {
			return getErr
		}

		desiredLabels := buildUsageLabels(meter.Name, kind, workloadRef, win.BucketStart, win.Closed)

		if apierrors.IsNotFound(getErr) {
			var retentionPtr *metav1.Duration
			if ret := meter.Spec.EffectiveRetentionPeriod(); ret > 0 {
				retentionPtr = &metav1.Duration{Duration: ret}
			}

			usage = &meteringv1alpha1.ResourceUsage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      usageName,
					Namespace: namespace,
					Labels:    desiredLabels,
				},
				Spec: meteringv1alpha1.ResourceUsageSpec{
					MeterRef:        meter.Name,
					ResourceRef:     resourceRef,
					WorkloadRef:     workloadRef,
					OwnerChain:      ownerChain,
					WindowStart:     metav1.NewTime(win.BucketStart),
					WindowEnd:       metav1.NewTime(win.BucketEnd),
					RetentionPeriod: retentionPtr,
				},
			}
			if err := r.Create(ctx, usage); err != nil {
				return err
			}

			var status meteringv1alpha1.ResourceUsageStatus
			recordedDelta = metering.IntegrateWindow(&status, kind, win, reqs)
			status.Dimensions = dims
			nowMeta := metav1.NewTime(now)
			status.LastUpdateTime = &nowMeta
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type:               conditionTypeReady,
				Status:             metav1.ConditionTrue,
				Reason:             windowReason(win.Closed),
				Message:            "Resource usage integrated",
				ObservedGeneration: usage.Generation,
			})
			usage.Status = status
			return r.Status().Update(ctx, usage)
		}

		// Sealed windows are strictly immutable.
		if usage.Status.WindowClosed {
			return nil
		}

		if labelsNeedUpdate(usage.Labels, desiredLabels) {
			if usage.Labels == nil {
				usage.Labels = make(map[string]string, len(desiredLabels))
			}
			maps.Copy(usage.Labels, desiredLabels)
			if err := r.Update(ctx, usage); err != nil {
				return err
			}
		}

		desiredStatus := *usage.Status.DeepCopy()
		delta := metering.IntegrateWindow(&desiredStatus, kind, win, reqs)
		desiredStatus.Dimensions = dims

		if isZeroDelta(delta) &&
			usage.Status.WindowClosed == desiredStatus.WindowClosed &&
			equality.Semantic.DeepEqual(usage.Status.Requests, desiredStatus.Requests) &&
			equality.Semantic.DeepEqual(usage.Status.Dimensions, desiredStatus.Dimensions) {
			return nil
		}

		nowMeta := metav1.NewTime(now)
		desiredStatus.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&desiredStatus.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(desiredStatus.WindowClosed),
			Message:            "Resource usage integrated",
			ObservedGeneration: usage.Generation,
		})
		usage.Status = desiredStatus
		recordedDelta = delta
		return r.Status().Update(ctx, usage)
	})
	if err != nil {
		return err
	}

	if !isZeroDelta(recordedDelta) {
		metering.RecordUsageDelta(meter.Name, namespace, workloadRef.Kind, workloadRef.Name, recordedDelta)
	}
	return nil
}

func buildUsageLabels(
	meterName string,
	kind meteringv1alpha1.MeteredResourceKind,
	workloadRef meteringv1alpha1.ObjectReference,
	bucketStart time.Time,
	closed bool,
) map[string]string {
	return map[string]string{
		meteringv1alpha1.LabelMeterName:    metering.SanitizeLabelValue(meterName),
		meteringv1alpha1.LabelResourceKind: string(kind),
		meteringv1alpha1.LabelWorkloadKind: metering.SanitizeLabelValue(workloadRef.Kind),
		meteringv1alpha1.LabelWorkloadName: metering.SanitizeLabelValue(workloadRef.Name),
		meteringv1alpha1.LabelWindowStart:  metering.WindowStamp(bucketStart),
		meteringv1alpha1.LabelWindowClosed: strconv.FormatBool(closed),
	}
}

func labelsNeedUpdate(existing, desired map[string]string) bool {
	for k, v := range desired {
		if existing[k] != v {
			return true
		}
	}
	return false
}

func isZeroDelta(d meteringv1alpha1.UsageQuantities) bool {
	return d.CPUMilliCoreSeconds == 0 &&
		d.MemoryByteSeconds == 0 &&
		d.EphemeralStorageByteSeconds == 0 &&
		d.StorageByteSeconds == 0 &&
		len(d.ExtendedSeconds) == 0
}

func windowReason(closed bool) string {
	if closed {
		return "WindowClosed"
	}
	return "Metering"
}

// sealOrphanOpenWindows closes open ResourceUsage records left unsealed if a Pod/PVC
// disappeared during controller downtime or after its UTC bucket already elapsed.
func (r *ResourceMeterReconciler) sealOrphanOpenWindows(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	namespace string,
	now time.Time,
) error {
	var openList meteringv1alpha1.ResourceUsageList
	if err := r.List(ctx, &openList,
		client.InNamespace(namespace),
		client.MatchingLabels{
			meteringv1alpha1.LabelMeterName:    metering.SanitizeLabelValue(meter.Name),
			meteringv1alpha1.LabelWindowClosed: "false",
		},
	); err != nil {
		return err
	}

	for i := range openList.Items {
		u := &openList.Items[i]
		if u.Status.WindowClosed {
			continue
		}
		windowElapsed := !now.UTC().Before(u.Spec.WindowEnd.UTC())
		resourceGone := false
		if !windowElapsed {
			gone, err := r.isReferencedResourceGone(ctx, namespace, u.Spec.ResourceRef)
			if err != nil {
				return err
			}
			resourceGone = gone
		}
		if !windowElapsed && !resourceGone {
			continue
		}
		if err := r.sealUsageRecord(ctx, namespace, u.Name, now); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) isReferencedResourceGone(
	ctx context.Context,
	namespace string,
	ref meteringv1alpha1.ObjectReference,
) (bool, error) {
	key := types.NamespacedName{Namespace: namespace, Name: ref.Name}
	switch meteringv1alpha1.MeteredResourceKind(ref.Kind) {
	case meteringv1alpha1.MeteredKindPod:
		var pod corev1.Pod
		err := r.Get(ctx, key, &pod)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return ref.UID != "" && string(pod.UID) != ref.UID, nil
	case meteringv1alpha1.MeteredKindPVC:
		var pvc corev1.PersistentVolumeClaim
		err := r.Get(ctx, key, &pvc)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return ref.UID != "" && string(pvc.UID) != ref.UID, nil
	default:
		return false, nil
	}
}

func (r *ResourceMeterReconciler) sealUsageRecord(
	ctx context.Context,
	namespace, name string,
	now time.Time,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var u meteringv1alpha1.ResourceUsage
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &u); err != nil {
			return client.IgnoreNotFound(err)
		}
		if u.Labels[meteringv1alpha1.LabelWindowClosed] != "true" {
			if u.Labels == nil {
				u.Labels = make(map[string]string, 1)
			}
			u.Labels[meteringv1alpha1.LabelWindowClosed] = "true"
			if err := r.Update(ctx, &u); err != nil {
				return client.IgnoreNotFound(err)
			}
		}
		if u.Status.WindowClosed {
			return nil
		}
		if u.Status.ActiveRange != nil && u.Status.ActiveRange.EndTime == nil {
			endMeta := u.Status.ActiveRange.LastSampleTime
			u.Status.ActiveRange.EndTime = &endMeta
		}
		u.Status.WindowClosed = true
		nowMeta := metav1.NewTime(now)
		u.Status.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&u.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(true),
			Message:            "Window sealed after resource termination or bucket completion",
			ObservedGeneration: u.Generation,
		})
		return client.IgnoreNotFound(r.Status().Update(ctx, &u))
	})
}

func (r *ResourceMeterReconciler) metadataReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *ResourceMeterReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
