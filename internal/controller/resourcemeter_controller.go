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
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

const (
	// OpenUsageMeterIndexName indexes non-closed ResourceUsage objects by spec.meterRef
	// so periodic sweeps scan only active windows instead of full retention history.
	OpenUsageMeterIndexName = "metering.openUsageByMeter"

	podEventNamespacePrefix = "Pod/"
	pvcEventNamespacePrefix = "PVC/"
	conditionTypeReady      = "Ready"
	maxDeletedSnapshots     = 4096
	maxDeletedPerKey        = 8
	deletedSnapshotTTL      = 10 * time.Minute
	maxSealedCachePerGen    = 100000
	maxSelectorCacheSize    = 1024
)

type deletedEntry[T any] struct {
	obj       T
	deletedAt time.Time
}

type deletedBuffer[T any] struct {
	mu      sync.Mutex
	entries map[string][]deletedEntry[T]
}

func (b *deletedBuffer[T]) record(namespace, name string, obj T, deletedAt time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries == nil {
		b.entries = make(map[string][]deletedEntry[T])
	}
	if len(b.entries) >= maxDeletedSnapshots {
		b.evictLocked(deletedAt, true)
	}
	key := namespace + "/" + name
	list := b.entries[key]
	if len(list) >= maxDeletedPerKey {
		copy(list, list[1:])
		list = list[:maxDeletedPerKey-1]
	}
	b.entries[key] = append(list, deletedEntry[T]{
		obj:       obj,
		deletedAt: deletedAt,
	})
}

func (b *deletedBuffer[T]) pop(namespace, name string) []deletedEntry[T] {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.entries) == 0 {
		return nil
	}
	key := namespace + "/" + name
	list := b.entries[key]
	delete(b.entries, key)
	return list
}

func (b *deletedBuffer[T]) requeue(namespace, name string, items []deletedEntry[T]) {
	if len(items) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.entries == nil {
		b.entries = make(map[string][]deletedEntry[T])
	}
	key := namespace + "/" + name
	merged := make([]deletedEntry[T], 0, len(items)+len(b.entries[key]))
	merged = append(merged, items...)
	merged = append(merged, b.entries[key]...)
	if len(merged) > maxDeletedPerKey {
		merged = merged[len(merged)-maxDeletedPerKey:]
	}
	b.entries[key] = merged
}

func (b *deletedBuffer[T]) gc(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.evictLocked(now, false)
}

func (b *deletedBuffer[T]) evictLocked(now time.Time, forceHalf bool) {
	for k, list := range b.entries {
		filtered := list[:0]
		for _, item := range list {
			if now.Sub(item.deletedAt) < deletedSnapshotTTL {
				filtered = append(filtered, item)
			}
		}
		if len(filtered) == 0 {
			delete(b.entries, k)
		} else {
			b.entries[k] = filtered
		}
	}
	if forceHalf && len(b.entries) >= maxDeletedSnapshots {
		target := len(b.entries) / 2
		for k := range b.entries {
			delete(b.entries, k)
			target--
			if target <= 0 {
				break
			}
		}
	}
}

type sealedCacheKey struct {
	meterName  string
	meterUID   types.UID
	meterGen   int64
	step       time.Duration
	namespace  string
	kind       meteringv1alpha1.MeteredResourceKind
	resourceID string
}

type selectorCacheKey struct {
	uid types.UID
	gen int64
}

type compiledMeterSelectors struct {
	nsSel  labels.Selector
	objSel labels.Selector
	err    error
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
	// MaxConcurrentReconciles controls worker parallelism (defaults to 1 when <= 0).
	MaxConcurrentReconciles int

	useFieldIndex bool
	resolverOnce  sync.Once
	resolver      *metering.WorkloadResolver

	deletedPods deletedBuffer[*corev1.Pod]
	deletedPVCs deletedBuffer[*corev1.PersistentVolumeClaim]

	sealedMu   sync.RWMutex
	sealedCurr map[sealedCacheKey]time.Time
	sealedPrev map[sealedCacheKey]time.Time

	selectorMu    sync.RWMutex
	selectorCache map[selectorCacheKey]compiledMeterSelectors
}

// OpenUsageMeterIndexValue extracts the index key for open ResourceUsage objects by MeterRef.
func OpenUsageMeterIndexValue(obj client.Object) []string {
	u, ok := obj.(*meteringv1alpha1.ResourceUsage)
	if !ok || u.Status.WindowClosed || u.Spec.MeterRef == "" {
		return nil
	}
	return []string{u.Spec.MeterRef}
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces;nodes;pods;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=replicasets;deployments;statefulsets;daemonsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs;cronjobs,verbs=get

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

	selectors, err := r.getCompiledSelectors(meter)
	if err != nil {
		logger.Error(err, "Invalid ResourceMeter selector")
		return ctrl.Result{}, err
	}

	matchedNS, err := r.listMatchedNamespaces(ctx, meter, selectors.nsSel)
	if err != nil {
		logger.Error(err, "Failed to list matched tenant Namespaces")
		return ctrl.Result{}, err
	}

	var nodeCache *nodeLabelCache
	if len(meter.Spec.Dimensions.NodeLabels) > 0 {
		nodeCache = newNodeLabelCache()
	}
	sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
	metersPods := meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod)
	metersPVCs := meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC)

	reconcileOneNS := func(ns *corev1.Namespace) error {
		openList, listErr := r.listOpenUsagesForMeter(ctx, meter.Name, sanitizedMeter, ns.Name)
		if listErr != nil {
			logger.Error(listErr, "Failed to list open ResourceUsages in Namespace", "namespace", ns.Name)
			return listErr
		}
		openByName := indexOpenUsagesByName(openList, meter.Name)

		var livePods map[string]struct{}
		if metersPods {
			livePods, listErr = r.reconcileNamespacePods(
				ctx, meter, sanitizedMeter, selectors.objSel, ns, openByName, nodeCache, now,
			)
			if listErr != nil {
				logger.Error(listErr, "Failed to reconcile Pods in Namespace", "namespace", ns.Name)
				return listErr
			}
		}

		var livePVCs map[string]struct{}
		if metersPVCs {
			livePVCs, listErr = r.reconcileNamespacePVCs(
				ctx, meter, sanitizedMeter, selectors.objSel, ns, openByName, now,
			)
			if listErr != nil {
				logger.Error(listErr, "Failed to reconcile PVCs in Namespace", "namespace", ns.Name)
				return listErr
			}
		}

		if sealErr := r.sealOrphanOpenWindows(ctx, meter, ns.Name, openList, livePods, livePVCs, now); sealErr != nil {
			logger.Error(sealErr, "Failed to seal orphan open windows in Namespace", "namespace", ns.Name)
			return sealErr
		}
		return nil
	}

	workers := min(len(matchedNS), max(r.MaxConcurrentReconciles, 1))
	if workers <= 1 {
		for i := range matchedNS {
			if err := reconcileOneNS(&matchedNS[i]); err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		if err := runNamespaceWorkers(ctx, matchedNS, workers, reconcileOneNS); err != nil {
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
// FieldIndexers and event-driven Pod, PVC, and Namespace watchers.
func (r *ResourceMeterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.ensureInit()

	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&meteringv1alpha1.ResourceUsage{},
		OpenUsageMeterIndexName,
		OpenUsageMeterIndexValue,
	); err != nil {
		return err
	}
	r.useFieldIndex = true

	nsPred := predicate.Funcs{
		CreateFunc: func(_ event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
		DeleteFunc: func(_ event.DeleteEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceMeter{}).
		Watches(&corev1.Pod{}, r.podEventHandler(), builder.WithPredicates(PodPredicate())).
		Watches(&corev1.PersistentVolumeClaim{}, r.pvcEventHandler(), builder.WithPredicates(PVCPredicate())).
		Watches(&corev1.Namespace{}, handler.EnqueueRequestsFromMapFunc(r.enqueueAllMeters), builder.WithPredicates(nsPred)).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1),
		}).
		Named("resourcemeter").
		Complete(r)
}

// PodPredicate filters Pod events down to scheduling, phase, deletion, label, or request changes.
func PodPredicate() predicate.Predicate {
	return predicate.Funcs{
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
				!maps.Equal(oldPod.Labels, newPod.Labels) ||
				podScheduledChanged(oldPod, newPod) ||
				podRequestsChanged(oldPod, newPod)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return true
		},
	}
}

// PVCPredicate filters PersistentVolumeClaim events down to bound/lost transitions, deletion, labels, or capacity/requests.
func PVCPredicate() predicate.Predicate {
	return predicate.Funcs{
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
				!maps.Equal(oldPVC.Labels, newPVC.Labels) ||
				!metering.ResourceListsEqual(oldPVC.Status.Capacity, newPVC.Status.Capacity) ||
				!metering.ResourceListsEqual(oldPVC.Spec.Resources.Requests, newPVC.Spec.Resources.Requests)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return true
		},
	}
}

func podScheduledChanged(oldPod, newPod *corev1.Pod) bool {
	return findPodScheduled(oldPod.Status.Conditions) != findPodScheduled(newPod.Status.Conditions)
}

func findPodScheduled(conds []corev1.PodCondition) corev1.ConditionStatus {
	for i := range conds {
		if conds[i].Type == corev1.PodScheduled {
			return conds[i].Status
		}
	}
	return ""
}

func podRequestsChanged(oldPod, newPod *corev1.Pod) bool {
	if !containersRequestsEqual(oldPod.Spec.Containers, newPod.Spec.Containers, false) ||
		!containersRequestsEqual(oldPod.Spec.InitContainers, newPod.Spec.InitContainers, true) ||
		!containerStatusesAllocatedEqual(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) ||
		!containerStatusesAllocatedEqual(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses) {
		return !metering.ResourceListsEqual(
			metering.EffectivePodRequests(oldPod),
			metering.EffectivePodRequests(newPod),
		)
	}
	return false
}

func containersRequestsEqual(a, b []corev1.Container, checkRestart bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !metering.ResourceListsEqual(a[i].Resources.Requests, b[i].Resources.Requests) {
			return false
		}
		if checkRestart && !restartPolicyEqual(a[i].RestartPolicy, b[i].RestartPolicy) {
			return false
		}
	}
	return true
}

func restartPolicyEqual(a, b *corev1.ContainerRestartPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func containerStatusesAllocatedEqual(a, b []corev1.ContainerStatus) bool {
	// Fast path: when neither has non-empty AllocatedResources (99.9% of Pods), skip name matching.
	anyA, anyB := false, false
	for i := range a {
		if len(a[i].AllocatedResources) > 0 {
			anyA = true
			break
		}
	}
	for i := range b {
		if len(b[i].AllocatedResources) > 0 {
			anyB = true
			break
		}
	}
	if !anyA && !anyB {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !metering.ResourceListsEqual(a[i].AllocatedResources, b[i].AllocatedResources) {
			return false
		}
	}
	return true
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
	r.deletedPods.record(pod.Namespace, pod.Name, metering.CompactPodSnapshot(pod), deletedAt)
}

func (r *ResourceMeterReconciler) recordDeletedPVC(pvc *corev1.PersistentVolumeClaim, deletedAt time.Time) {
	if pvc == nil {
		return
	}
	r.deletedPVCs.record(pvc.Namespace, pvc.Name, metering.CompactPVCSnapshot(pvc), deletedAt)
}

func (r *ResourceMeterReconciler) gcStaleDeletedSnapshots(now time.Time) {
	r.deletedPods.gc(now)
	r.deletedPVCs.gc(now)
}

func (r *ResourceMeterReconciler) reconcileSinglePodEvent(ctx context.Context, namespace, name string) (retErr error) {
	deleted := r.deletedPods.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedPods.requeue(namespace, name, deleted)
		}
	}()

	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) {
		return nil
	}

	var livePod corev1.Pod
	liveErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &livePod)
	if liveErr != nil && !apierrors.IsNotFound(liveErr) {
		return liveErr
	}
	hasLive := liveErr == nil
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return err
	}
	if len(meters.Items) == 0 {
		return nil
	}

	now := r.now()
	var nodeCache *nodeLabelCache

	for i := range meters.Items {
		meter := &meters.Items[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPod) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, &ns) {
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
					ctx, meter, sanitizedMeter, &ns, entry.obj, &delAt, nil, nodeCache, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(livePod.Labels))) {
			if err := r.meterPod(
				ctx, meter, sanitizedMeter, &ns, &livePod, nil, nil, nodeCache, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) reconcileSinglePVCEvent(ctx context.Context, namespace, name string) (retErr error) {
	deleted := r.deletedPVCs.pop(namespace, name)
	defer func() {
		if retErr != nil && len(deleted) > 0 {
			r.deletedPVCs.requeue(namespace, name, deleted)
		}
	}()

	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return client.IgnoreNotFound(err)
	}
	if isNamespaceTerminating(&ns) {
		return nil
	}

	var livePVC corev1.PersistentVolumeClaim
	liveErr := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &livePVC)
	if liveErr != nil && !apierrors.IsNotFound(liveErr) {
		return liveErr
	}
	hasLive := liveErr == nil
	if !hasLive && len(deleted) == 0 {
		return nil
	}

	var meters meteringv1alpha1.ResourceMeterList
	if err := r.List(ctx, &meters); err != nil {
		return err
	}
	if len(meters.Items) == 0 {
		return nil
	}

	now := r.now()
	for i := range meters.Items {
		meter := &meters.Items[i]
		if !meter.Spec.MetersKind(meteringv1alpha1.MeteredKindPVC) {
			continue
		}
		selectors, err := r.getCompiledSelectors(meter)
		if err != nil || !namespaceMatches(meter, selectors.nsSel, &ns) {
			continue
		}
		sanitizedMeter := metering.SanitizeLabelValue(meter.Name)
		for _, entry := range deleted {
			if selectors.objSel == nil || selectors.objSel.Matches(labels.Set(entry.obj.Labels)) {
				delAt := entry.deletedAt
				if err := r.meterPVC(
					ctx, meter, sanitizedMeter, &ns, entry.obj, &delAt, nil, now,
				); err != nil {
					return err
				}
			}
		}
		if hasLive && (selectors.objSel == nil || selectors.objSel.Matches(labels.Set(livePVC.Labels))) {
			if err := r.meterPVC(
				ctx, meter, sanitizedMeter, &ns, &livePVC, nil, nil, now,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ResourceMeterReconciler) getCompiledSelectors(meter *meteringv1alpha1.ResourceMeter) (compiledMeterSelectors, error) {
	key := selectorCacheKey{uid: meter.UID, gen: meter.Generation}
	if key.uid != "" {
		r.selectorMu.RLock()
		cached, ok := r.selectorCache[key]
		r.selectorMu.RUnlock()
		if ok {
			return cached, cached.err
		}
	}

	var res compiledMeterSelectors
	if meter.Spec.Selector.NamespaceSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.NamespaceSelector)
		if err != nil {
			res.err = err
			return res, err
		}
		res.nsSel = sel
	}
	if meter.Spec.Selector.LabelSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(meter.Spec.Selector.LabelSelector)
		if err != nil {
			res.err = err
			return res, err
		}
		res.objSel = sel
	}

	if key.uid != "" {
		r.selectorMu.Lock()
		if r.selectorCache == nil {
			r.selectorCache = make(map[selectorCacheKey]compiledMeterSelectors, 8)
		}
		if len(r.selectorCache) >= maxSelectorCacheSize {
			clear(r.selectorCache)
		}
		r.selectorCache[key] = res
		r.selectorMu.Unlock()
	}
	return res, nil
}

func (r *ResourceMeterReconciler) listMatchedNamespaces(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	nsSel labels.Selector,
) ([]corev1.Namespace, error) {
	var listOpts []client.ListOption
	if nsSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: nsSel})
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
		if namespaceMatches(meter, nsSel, ns) {
			matched = append(matched, *ns)
		}
	}
	return matched, nil
}

func namespaceMatches(meter *meteringv1alpha1.ResourceMeter, nsSel labels.Selector, ns *corev1.Namespace) bool {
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

	if nsSel != nil && !nsSel.Matches(labels.Set(ns.Labels)) {
		return false
	}
	return true
}

func isNamespaceTerminating(ns *corev1.Namespace) bool {
	return ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating
}

func (r *ResourceMeterReconciler) listOpenUsagesForMeter(
	ctx context.Context,
	meterName, sanitizedMeter, namespace string,
) ([]meteringv1alpha1.ResourceUsage, error) {
	var openList meteringv1alpha1.ResourceUsageList
	if r.useFieldIndex {
		if err := r.List(ctx, &openList,
			client.InNamespace(namespace),
			client.MatchingFields{OpenUsageMeterIndexName: meterName},
		); err != nil {
			return nil, err
		}
		return openList.Items, nil
	}

	if err := r.List(ctx, &openList,
		client.InNamespace(namespace),
		client.MatchingLabels{
			meteringv1alpha1.LabelMeterName:    sanitizedMeter,
			meteringv1alpha1.LabelWindowClosed: "false",
		},
	); err != nil {
		return nil, err
	}
	return openList.Items, nil
}

func indexOpenUsagesByName(items []meteringv1alpha1.ResourceUsage, meterName string) map[string]*meteringv1alpha1.ResourceUsage {
	if len(items) == 0 {
		return nil
	}
	byName := make(map[string]*meteringv1alpha1.ResourceUsage, len(items))
	for i := range items {
		u := &items[i]
		if !u.Status.WindowClosed && u.Spec.MeterRef == meterName {
			byName[u.Name] = u
		}
	}
	return byName
}

func (r *ResourceMeterReconciler) reconcileNamespacePods(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	objSel labels.Selector,
	ns *corev1.Namespace,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	nodeCache *nodeLabelCache,
	now time.Time,
) (map[string]struct{}, error) {
	listOpts := []client.ListOption{client.InNamespace(ns.Name)}
	if objSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: objSel})
	}

	var podList corev1.PodList
	if err := r.List(ctx, &podList, listOpts...); err != nil {
		return nil, err
	}
	livePods := make(map[string]struct{}, len(podList.Items))
	for i := range podList.Items {
		pod := &podList.Items[i]
		livePods[pod.Name+"/"+string(pod.UID)] = struct{}{}
		if err := r.meterPod(
			ctx, meter, sanitizedMeter, ns, pod, nil, openByName, nodeCache, now,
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
	now time.Time,
) (map[string]struct{}, error) {
	listOpts := []client.ListOption{client.InNamespace(ns.Name)}
	if objSel != nil {
		listOpts = append(listOpts, client.MatchingLabelsSelector{Selector: objSel})
	}

	var pvcList corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcList, listOpts...); err != nil {
		return nil, err
	}
	livePVCs := make(map[string]struct{}, len(pvcList.Items))
	for i := range pvcList.Items {
		pvc := &pvcList.Items[i]
		livePVCs[pvc.Name+"/"+string(pvc.UID)] = struct{}{}
		if err := r.meterPVC(
			ctx, meter, sanitizedMeter, ns, pvc, nil, openByName, now,
		); err != nil {
			return nil, err
		}
	}
	return livePVCs, nil
}

func (r *ResourceMeterReconciler) meterPod(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	pod *corev1.Pod,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	nodeCache *nodeLabelCache,
	now time.Time,
) error {
	r.ensureInit()

	start, end, active := metering.PodLifecycle(pod, deletedAt)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := computeBackfillFloor(meter, now, step)
	if sealedFloor := r.getSealedUntil(meter, step, ns.Name, meteringv1alpha1.MeteredKindPod, string(pod.UID)); sealedFloor.After(floor) {
		floor = sealedFloor
	}
	if end != nil && !end.After(floor) {
		return nil
	}
	reqs := metering.EffectivePodRequests(pod)
	if len(reqs) == 0 {
		return nil
	}

	var nodeLabels map[string]string
	if len(meter.Spec.Dimensions.NodeLabels) > 0 && pod.Spec.NodeName != "" {
		if nodeCache != nil {
			nodeLabels = nodeCache.get(ctx, r.Client, pod.Spec.NodeName)
		} else {
			var node corev1.Node
			if err := r.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); err == nil {
				nodeLabels = node.Labels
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
		ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPod,
		selfRef, workloadRef, ownerChain, start, end, step, floor, reqs, dims, openByName, now,
	)
}

func (r *ResourceMeterReconciler) meterPVC(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter string,
	ns *corev1.Namespace,
	pvc *corev1.PersistentVolumeClaim,
	deletedAt *time.Time,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	now time.Time,
) error {
	r.ensureInit()

	start, end, active := metering.PVCLifecycle(pvc, deletedAt)
	if !active {
		return nil
	}
	step := meter.Spec.EffectiveWindowDuration()
	floor := computeBackfillFloor(meter, now, step)
	if sealedFloor := r.getSealedUntil(meter, step, ns.Name, meteringv1alpha1.MeteredKindPVC, string(pvc.UID)); sealedFloor.After(floor) {
		floor = sealedFloor
	}
	if end != nil && !end.After(floor) {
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
		ctx, meter, sanitizedMeter, ns.Name, meteringv1alpha1.MeteredKindPVC,
		selfRef, workloadRef, ownerChain, start, end, step, floor, reqs, dims, openByName, now,
	)
}

func (r *ResourceMeterReconciler) upsertWindows(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	sanitizedMeter, namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	ownerChain []meteringv1alpha1.ObjectReference,
	activeStart time.Time,
	activeEnd *time.Time,
	step time.Duration,
	floor time.Time,
	reqs corev1.ResourceList,
	dims map[string]string,
	openByName map[string]*meteringv1alpha1.ResourceUsage,
	now time.Time,
) error {
	windows := metering.SliceWindows(activeStart, activeEnd, floor, now, step)
	if len(windows) == 0 {
		return nil
	}

	sanitizedWorkloadKind := metering.SanitizeLabelValue(workloadRef.Kind)
	sanitizedWorkloadName := metering.SanitizeLabelValue(workloadRef.Name)

	allPrevClosed := true
	var contiguousClosedEnd time.Time

	for _, win := range windows {
		usageName := metering.WindowRecordName(meter.Name, kind, resourceRef.Name, resourceRef.UID, win.BucketStart)
		var existing *meteringv1alpha1.ResourceUsage
		if openByName != nil {
			existing = openByName[usageName]
		}
		closedNow, err := r.upsertSingleWindow(
			ctx, meter, sanitizedMeter, namespace, usageName, kind,
			resourceRef, workloadRef, sanitizedWorkloadKind, sanitizedWorkloadName,
			ownerChain, win, reqs, dims, existing, now,
		)
		if err != nil {
			// Ignore Forbidden caused by a Namespace entering Terminating mid-reconcile.
			if apierrors.IsForbidden(err) {
				return nil
			}
			return err
		}
		if allPrevClosed && closedNow {
			contiguousClosedEnd = win.BucketEnd
		} else {
			allPrevClosed = false
		}
	}

	if !contiguousClosedEnd.IsZero() {
		r.markSealedUntil(meter, step, namespace, kind, resourceRef.UID, contiguousClosedEnd)
	}
	return nil
}

func (r *ResourceMeterReconciler) getSealedUntil(
	meter *meteringv1alpha1.ResourceMeter,
	step time.Duration,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceUID string,
) time.Time {
	if resourceUID == "" {
		return time.Time{}
	}
	key := sealedCacheKey{
		meterName:  meter.Name,
		meterUID:   meter.UID,
		meterGen:   meter.Generation,
		step:       step,
		namespace:  namespace,
		kind:       kind,
		resourceID: resourceUID,
	}
	r.sealedMu.RLock()
	defer r.sealedMu.RUnlock()
	if t, ok := r.sealedCurr[key]; ok {
		return t
	}
	if r.sealedPrev != nil {
		return r.sealedPrev[key]
	}
	return time.Time{}
}

func (r *ResourceMeterReconciler) markSealedUntil(
	meter *meteringv1alpha1.ResourceMeter,
	step time.Duration,
	namespace string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceUID string,
	closedEnd time.Time,
) {
	if resourceUID == "" || closedEnd.IsZero() {
		return
	}
	key := sealedCacheKey{
		meterName:  meter.Name,
		meterUID:   meter.UID,
		meterGen:   meter.Generation,
		step:       step,
		namespace:  namespace,
		kind:       kind,
		resourceID: resourceUID,
	}
	r.sealedMu.Lock()
	defer r.sealedMu.Unlock()
	if r.sealedCurr == nil {
		r.sealedCurr = make(map[sealedCacheKey]time.Time)
	}
	if len(r.sealedCurr) >= maxSealedCachePerGen {
		r.sealedPrev = r.sealedCurr
		r.sealedCurr = make(map[sealedCacheKey]time.Time, maxSealedCachePerGen)
	}
	if prev, ok := r.sealedCurr[key]; !ok || closedEnd.After(prev) {
		r.sealedCurr[key] = closedEnd
	}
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
	sanitizedMeter, namespace, usageName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceRef, workloadRef meteringv1alpha1.ObjectReference,
	sanitizedWorkloadKind, sanitizedWorkloadName string,
	ownerChain []meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
	preloaded *meteringv1alpha1.ResourceUsage,
	now time.Time,
) (bool, error) {
	var recordedDelta meteringv1alpha1.UsageQuantities
	var windowClosed bool

	stamp := metering.WindowStamp(win.BucketStart)
	closedStr := strconv.FormatBool(win.Closed)
	attempt := 0

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		recordedDelta = meteringv1alpha1.UsageQuantities{}
		var usage *meteringv1alpha1.ResourceUsage
		var getErr error

		if attempt == 0 && preloaded != nil {
			usage = preloaded
		} else {
			usage = &meteringv1alpha1.ResourceUsage{}
			getErr = r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: usageName}, usage)
			if getErr != nil && !apierrors.IsNotFound(getErr) {
				return getErr
			}
		}
		attempt++

		if apierrors.IsNotFound(getErr) {
			var retentionPtr *metav1.Duration
			if ret := meter.Spec.EffectiveRetentionPeriod(); ret > 0 {
				retentionPtr = &metav1.Duration{Duration: ret}
			}

			desiredLabels := map[string]string{
				meteringv1alpha1.LabelMeterName:    sanitizedMeter,
				meteringv1alpha1.LabelResourceKind: string(kind),
				meteringv1alpha1.LabelWorkloadKind: sanitizedWorkloadKind,
				meteringv1alpha1.LabelWorkloadName: sanitizedWorkloadName,
				meteringv1alpha1.LabelWindowStart:  stamp,
				meteringv1alpha1.LabelWindowClosed: closedStr,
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
			windowClosed = status.WindowClosed
			return r.Status().Update(ctx, usage)
		}

		// Security guard: verify the existing ResourceUsage belongs to this exact meter, resource UID, and window.
		if !usageMatchesIdentity(usage, meter.Name, resourceRef, win) {
			log.FromContext(ctx).Info("Skipping ResourceUsage with mismatched immutable identity",
				"namespace", namespace, "name", usageName, "meter", meter.Name, "existingMeter", usage.Spec.MeterRef)
			windowClosed = usage.Status.WindowClosed
			return nil
		}

		// Sealed windows are strictly immutable.
		if usage.Status.WindowClosed {
			windowClosed = true
			return nil
		}

		if !labelsMatchValues(
			usage.Labels, sanitizedMeter, string(kind),
			sanitizedWorkloadKind, sanitizedWorkloadName, stamp, closedStr,
		) {
			if usage.Labels == nil {
				usage.Labels = make(map[string]string, 6)
			}
			usage.Labels[meteringv1alpha1.LabelMeterName] = sanitizedMeter
			usage.Labels[meteringv1alpha1.LabelResourceKind] = string(kind)
			usage.Labels[meteringv1alpha1.LabelWorkloadKind] = sanitizedWorkloadKind
			usage.Labels[meteringv1alpha1.LabelWorkloadName] = sanitizedWorkloadName
			usage.Labels[meteringv1alpha1.LabelWindowStart] = stamp
			usage.Labels[meteringv1alpha1.LabelWindowClosed] = closedStr
			if err := r.Update(ctx, usage); err != nil {
				return err
			}
		}

		if !statusNeedsUpdate(&usage.Status, win, reqs, dims) {
			windowClosed = usage.Status.WindowClosed
			return nil
		}

		delta := metering.IntegrateWindow(&usage.Status, kind, win, reqs)
		usage.Status.Dimensions = dims

		nowMeta := metav1.NewTime(now)
		usage.Status.LastUpdateTime = &nowMeta
		meta.SetStatusCondition(&usage.Status.Conditions, metav1.Condition{
			Type:               conditionTypeReady,
			Status:             metav1.ConditionTrue,
			Reason:             windowReason(usage.Status.WindowClosed),
			Message:            "Resource usage integrated",
			ObservedGeneration: usage.Generation,
		})
		recordedDelta = delta
		windowClosed = usage.Status.WindowClosed
		return r.Status().Update(ctx, usage)
	})
	if err != nil {
		return false, err
	}

	if !isZeroDelta(recordedDelta) {
		metering.RecordUsageDelta(meter.Name, namespace, workloadRef.Kind, workloadRef.Name, recordedDelta)
	}
	return windowClosed, nil
}

func usageMatchesIdentity(
	u *meteringv1alpha1.ResourceUsage,
	meterName string,
	resourceRef meteringv1alpha1.ObjectReference,
	win metering.WindowSlice,
) bool {
	return u.Spec.MeterRef == meterName &&
		u.Spec.ResourceRef.Kind == resourceRef.Kind &&
		u.Spec.ResourceRef.Name == resourceRef.Name &&
		u.Spec.ResourceRef.UID == resourceRef.UID &&
		u.Spec.WindowStart.Time.Equal(win.BucketStart) &&
		u.Spec.WindowEnd.Time.Equal(win.BucketEnd)
}

func labelsMatchValues(
	existing map[string]string,
	meterVal, kindVal, wlKindVal, wlNameVal, stampVal, closedVal string,
) bool {
	return len(existing) >= 6 &&
		existing[meteringv1alpha1.LabelMeterName] == meterVal &&
		existing[meteringv1alpha1.LabelResourceKind] == kindVal &&
		existing[meteringv1alpha1.LabelWorkloadKind] == wlKindVal &&
		existing[meteringv1alpha1.LabelWorkloadName] == wlNameVal &&
		existing[meteringv1alpha1.LabelWindowStart] == stampVal &&
		existing[meteringv1alpha1.LabelWindowClosed] == closedVal
}

func statusNeedsUpdate(
	status *meteringv1alpha1.ResourceUsageStatus,
	win metering.WindowSlice,
	reqs corev1.ResourceList,
	dims map[string]string,
) bool {
	if status.ActiveRange == nil {
		return true
	}
	if win.Closed && !status.WindowClosed {
		return true
	}
	prevSample := status.ActiveRange.LastSampleTime.UTC()
	if win.ActiveEnd.After(prevSample) && int64(win.ActiveEnd.Sub(prevSample).Seconds()) > 0 {
		return true
	}
	if len(reqs) > 0 && !metering.ResourceListsEqual(status.Requests, reqs) {
		return true
	}
	return !maps.Equal(status.Dimensions, dims)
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
	openUsages []meteringv1alpha1.ResourceUsage,
	livePods map[string]struct{},
	livePVCs map[string]struct{},
	now time.Time,
) error {
	nowUTC := now.UTC()
	for i := range openUsages {
		u := &openUsages[i]
		// Security guard: ignore objects whose immutable Spec.MeterRef does not match this meter.
		if u.Status.WindowClosed || u.Spec.MeterRef != meter.Name {
			continue
		}
		windowElapsed := !nowUTC.Before(u.Spec.WindowEnd.UTC())
		resourceGone := false
		if !windowElapsed {
			switch meteringv1alpha1.MeteredResourceKind(u.Spec.ResourceRef.Kind) {
			case meteringv1alpha1.MeteredKindPod:
				if livePods != nil {
					if _, alive := livePods[u.Spec.ResourceRef.Name+"/"+u.Spec.ResourceRef.UID]; alive {
						continue
					}
				}
			case meteringv1alpha1.MeteredKindPVC:
				if livePVCs != nil {
					if _, alive := livePVCs[u.Spec.ResourceRef.Name+"/"+u.Spec.ResourceRef.UID]; alive {
						continue
					}
				}
			}
			gone, err := r.isReferencedResourceGone(ctx, namespace, u.Spec.ResourceRef)
			if err != nil {
				return err
			}
			resourceGone = gone
		}
		if !windowElapsed && !resourceGone {
			continue
		}
		if err := r.sealUsageRecord(ctx, namespace, u.Name, meter.Name, now); err != nil {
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
	namespace, name, meterName string,
	now time.Time,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var u meteringv1alpha1.ResourceUsage
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &u); err != nil {
			return client.IgnoreNotFound(err)
		}
		if u.Spec.MeterRef != meterName {
			return nil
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

type nodeLabelCache struct {
	mu     sync.RWMutex
	labels map[string]map[string]string
}

func newNodeLabelCache() *nodeLabelCache {
	return &nodeLabelCache{
		labels: make(map[string]map[string]string),
	}
}

func (c *nodeLabelCache) get(ctx context.Context, reader client.Reader, nodeName string) map[string]string {
	c.mu.RLock()
	cached, ok := c.labels[nodeName]
	c.mu.RUnlock()
	if ok {
		return cached
	}
	var node corev1.Node
	var lbls map[string]string
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err == nil {
		lbls = node.Labels
	}
	c.mu.Lock()
	c.labels[nodeName] = lbls
	c.mu.Unlock()
	return lbls
}

func runNamespaceWorkers(
	ctx context.Context,
	namespaces []corev1.Namespace,
	workers int,
	fn func(*corev1.Namespace) error,
) error {
	ch := make(chan int, len(namespaces))
	for i := range namespaces {
		ch <- i
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for range workers {
		wg.Go(func() {
			for idx := range ch {
				if ctx.Err() != nil {
					return
				}
				errMu.Lock()
				hasErr := firstErr != nil
				errMu.Unlock()
				if hasErr {
					return
				}
				if err := fn(&namespaces[idx]); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
			}
		})
	}
	wg.Wait()
	return firstErr
}
