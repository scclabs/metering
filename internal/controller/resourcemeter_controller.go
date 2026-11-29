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
	"fmt"
	"math"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

// ResourceMeterReconciler reconciles a ResourceMeter object
type ResourceMeterReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic unit testing.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourcemeters/finalizers,verbs=update
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *ResourceMeterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the ResourceMeter instance
	meter := &meteringv1alpha1.ResourceMeter{}
	if err := r.Get(ctx, req.NamespacedName, meter); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get ResourceMeter")
		return ctrl.Result{}, err
	}

	// Get collection interval
	interval := time.Minute
	if meter.Spec.CollectionInterval != nil {
		interval = meter.Spec.CollectionInterval.Duration
	}

	// List Pods matching the selector
	if err := r.reconcilePods(ctx, meter); err != nil {
		logger.Error(err, "Failed to reconcile Pods")
		return ctrl.Result{}, err
	}

	// List PVCs matching the selector
	if err := r.reconcilePVCs(ctx, meter); err != nil {
		logger.Error(err, "Failed to reconcile PVCs")
		return ctrl.Result{}, err
	}

	// Update status
	meta.SetStatusCondition(&meter.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "Reconciling",
		Message:            "Metering resources",
		ObservedGeneration: meter.Generation,
	})

	if err := r.Status().Update(ctx, meter); err != nil {
		logger.Error(err, "Failed to update ResourceMeter status")
		return ctrl.Result{}, err
	}

	// Requeue after collection interval
	return ctrl.Result{RequeueAfter: interval}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ResourceMeterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceMeter{}).
		Owns(&meteringv1alpha1.ResourceUsage{}).
		Named("resourcemeter").
		Complete(r)
}

// reconcilePods meters all Pods matching the selector
func (r *ResourceMeterReconciler) reconcilePods(ctx context.Context, meter *meteringv1alpha1.ResourceMeter) error {
	logger := log.FromContext(ctx)

	var items []corev1.Pod
	for _, listOpts := range r.buildListOptionSets(meter.Spec.Selector) {
		podList := &corev1.PodList{}
		if err := r.List(ctx, podList, listOpts...); err != nil {
			return err
		}
		items = append(items, podList.Items...)
	}

	logger.Info("Found Pods to meter", "count", len(items))
	windowed := meter.Spec.WindowDuration != nil && meter.Spec.WindowDuration.Duration > 0

	for i := range items {
		pod := &items[i]
		active := pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending
		if !active && !windowed {
			continue
		}
		if err := r.createOrUpdateUsage(ctx, meter, pod, nil); err != nil {
			logger.Error(err, "Failed to create or update usage for Pod", "pod", pod.Name)
			return err
		}
	}

	return nil
}

// reconcilePVCs meters all PVCs matching the selector
func (r *ResourceMeterReconciler) reconcilePVCs(ctx context.Context, meter *meteringv1alpha1.ResourceMeter) error {
	logger := log.FromContext(ctx)

	var items []corev1.PersistentVolumeClaim
	for _, listOpts := range r.buildListOptionSets(meter.Spec.Selector) {
		pvcList := &corev1.PersistentVolumeClaimList{}
		if err := r.List(ctx, pvcList, listOpts...); err != nil {
			return err
		}
		items = append(items, pvcList.Items...)
	}

	logger.Info("Found PVCs to meter", "count", len(items))

	for i := range items {
		pvc := &items[i]
		if err := r.createOrUpdateUsage(ctx, meter, nil, pvc); err != nil {
			logger.Error(err, "Failed to create or update usage for PVC", "pvc", pvc.Name)
			return err
		}
	}

	return nil
}

// buildListOptionSets builds one client.ListOption slice per target namespace
// (or a single unfiltered slice when selector.Namespaces is empty).
func (r *ResourceMeterReconciler) buildListOptionSets(selector meteringv1alpha1.ResourceSelector) [][]client.ListOption {
	var base []client.ListOption
	if selector.LabelSelector != nil {
		if labelSelector, err := metav1.LabelSelectorAsSelector(selector.LabelSelector); err == nil {
			base = append(base, client.MatchingLabelsSelector{Selector: labelSelector})
		}
	}
	if len(selector.Namespaces) == 0 {
		return [][]client.ListOption{base}
	}
	sets := make([][]client.ListOption, 0, len(selector.Namespaces))
	for _, ns := range selector.Namespaces {
		opts := make([]client.ListOption, 0, len(base)+1)
		opts = append(opts, client.InNamespace(ns))
		opts = append(opts, base...)
		sets = append(sets, opts)
	}
	return sets
}

// createOrUpdateUsage creates or updates ResourceUsage records for a Pod or PVC.
func (r *ResourceMeterReconciler) createOrUpdateUsage(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	pod *corev1.Pod,
	pvc *corev1.PersistentVolumeClaim,
) error {
	var (
		name      string
		namespace string
		uid       string
		kind      string
		labels    map[string]string
		startTime metav1.Time
		endTime   *time.Time
		res       metering.EffectiveResources
		storage   int64
	)

	if pod != nil {
		name = pod.Name
		namespace = pod.Namespace
		uid = string(pod.UID)
		kind = "Pod"
		labels = pod.Labels
		if pod.Status.StartTime != nil {
			startTime = *pod.Status.StartTime
		} else {
			startTime = pod.CreationTimestamp
		}
		endTime = podEndTime(pod)
		res = metering.EffectivePodResources(&pod.Spec)
	} else if pvc != nil {
		name = pvc.Name
		namespace = pvc.Namespace
		uid = string(pvc.UID)
		kind = "PersistentVolumeClaim"
		labels = pvc.Labels
		startTime = pvc.CreationTimestamp
		if pvc.DeletionTimestamp != nil {
			t := pvc.DeletionTimestamp.Time
			endTime = &t
		}
		storage = metering.EffectivePVCStorage(pvc)
	} else {
		return fmt.Errorf("both pod and pvc are nil")
	}

	var nsLabels map[string]string
	var nsObj corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &nsObj); err == nil {
		nsLabels = nsObj.Labels
	}
	dims := metering.ExtractDimensions(labels, nsLabels, namespace, meter.Spec.ExternalLabelKeys)

	allocations := meteringv1alpha1.ResourceAllocations{}
	if pod != nil {
		allocations.CPU = metering.CPUString(res.CPUMilli)
		if res.Memory > 0 {
			allocations.Memory = fmt.Sprintf("%d", res.Memory)
		}
		if res.GPUs > 0 {
			allocations.GPUs = res.GPUs
			if res.GPUs <= math.MaxInt32 {
				allocations.GPU = int32(res.GPUs)
			}
		}
		allocations.GPUModel = dims.GPUModel
		allocations.RDMA = res.RDMA
	} else if storage > 0 {
		allocations.Storage = fmt.Sprintf("%d", storage)
	}

	now := r.now()
	if meter.Spec.WindowDuration != nil && meter.Spec.WindowDuration.Duration > 0 {
		windows := metering.SliceWindows(startTime.Time, endTime, now, meter.Spec.WindowDuration.Duration)
		for _, w := range windows {
			usageName := metering.WindowRecordName(meter.Name, kind, namespace, name, w.Start)
			if err := r.upsertUsageRecord(
				ctx, meter, usageName, namespace, name, kind, uid, labels,
				w.Start, &w.End, true, w.Closed, allocations, res, storage, dims, now,
			); err != nil {
				return err
			}
		}
		return nil
	}

	usageName := fmt.Sprintf("%s-%s", meter.Name, name)
	return r.upsertUsageRecord(
		ctx, meter, usageName, namespace, name, kind, uid, labels,
		startTime.Time, endTime, false, false, allocations, res, storage, dims, now,
	)
}

func (r *ResourceMeterReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func podEndTime(pod *corev1.Pod) *time.Time {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		var latest time.Time
		for i := range pod.Status.ContainerStatuses {
			if t := pod.Status.ContainerStatuses[i].State.Terminated; t != nil && t.FinishedAt.After(latest) {
				latest = t.FinishedAt.Time
			}
		}
		if !latest.IsZero() {
			return &latest
		}
	}
	if pod.DeletionTimestamp != nil {
		t := pod.DeletionTimestamp.Time
		return &t
	}
	return nil
}

//nolint:gocyclo
func (r *ResourceMeterReconciler) upsertUsageRecord(
	ctx context.Context,
	meter *meteringv1alpha1.ResourceMeter,
	usageName, resourceNS, resourceName, kind, uid string,
	labels map[string]string,
	rangeStart time.Time,
	rangeEnd *time.Time,
	windowed, closed bool,
	allocations meteringv1alpha1.ResourceAllocations,
	res metering.EffectiveResources,
	storage int64,
	dims metering.Dimensions,
	now time.Time,
) error {
	logger := log.FromContext(ctx)

	usage := &meteringv1alpha1.ResourceUsage{}
	err := r.Get(ctx, types.NamespacedName{Name: usageName, Namespace: meter.Namespace}, usage)
	if err != nil && !errors.IsNotFound(err) {
		return err
	}

	isNew := errors.IsNotFound(err)
	if !isNew && windowed && usage.Status.WindowClosed {
		return nil
	}

	var endMeta *metav1.Time
	effectiveEnd := now
	if rangeEnd != nil {
		t := metav1.NewTime(*rangeEnd)
		endMeta = &t
		effectiveEnd = *rangeEnd
	}
	dur := max(effectiveEnd.Sub(rangeStart), 0)
	secs := int64(dur.Seconds())

	if isNew {
		usage = &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      usageName,
				Namespace: meter.Namespace,
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef: meter.Name,
				ResourceRef: meteringv1alpha1.ResourceReference{
					Namespace: resourceNS,
					Name:      resourceName,
					Kind:      kind,
					UID:       uid,
					Labels:    labels,
				},
				ParentRefs: r.extractParentRefs(labels),
				TimeRange: meteringv1alpha1.TimeRange{
					StartTime: metav1.NewTime(rangeStart),
					EndTime:   endMeta,
				},
			},
		}
		if windowed {
			ws := metav1.NewTime(rangeStart)
			usage.Spec.WindowStart = &ws
			usage.Spec.WindowEnd = endMeta
		}
		if err := controllerutil.SetControllerReference(meter, usage, r.Scheme); err != nil {
			return err
		}
	} else if windowed && endMeta != nil {
		usage.Spec.TimeRange.EndTime = endMeta
		usage.Spec.WindowEnd = endMeta
		if err := r.Update(ctx, usage); err != nil {
			return err
		}
	}

	desiredStatus := meteringv1alpha1.ResourceUsageStatus{
		Allocations:        allocations,
		RunningHours:       fmt.Sprintf("%.2f", dur.Hours()),
		CPUCoreSeconds:     (res.CPUMilli * secs) / 1000,
		GPUSeconds:         res.GPUs * secs,
		MemoryByteSeconds:  res.Memory * secs,
		StorageByteSeconds: storage * secs,
		Workspace:          dims.Workspace,
		InstanceType:       dims.InstanceType,
		ProvisioningTier:   dims.ProvisioningTier,
		Dimensions:         dims.Labels,
		WindowClosed:       closed,
		LastUpdateTime:     &metav1.Time{Time: now},
		Conditions:         usage.Status.Conditions,
	}
	meta.SetStatusCondition(&desiredStatus.Conditions, metav1.Condition{
		Type:    "Ready",
		Status:  metav1.ConditionTrue,
		Reason:  "Metering",
		Message: "Resource usage calculated",
	})

	if isNew {
		logger.Info("Creating ResourceUsage", "name", usageName)
		if err := r.Create(ctx, usage); err != nil {
			return err
		}
		usage.Status = desiredStatus
		if err := r.Status().Update(ctx, usage); err != nil {
			return err
		}
		return nil
	}

	usage.Status = desiredStatus
	logger.Info("Updating ResourceUsage", "name", usageName)
	return r.Status().Update(ctx, usage)
}

// extractParentRefs extracts parent resource information from labels
func (r *ResourceMeterReconciler) extractParentRefs(labels map[string]string) []meteringv1alpha1.ResourceReference {
	refs := []meteringv1alpha1.ResourceReference{}

	// Common parent label patterns
	parentLabels := []struct {
		nameKey string
		kindKey string
	}{
		{"app.kubernetes.io/name", "app.kubernetes.io/component"},
		{"app", "component"},
		{"owner", "owner-kind"},
	}

	for _, pattern := range parentLabels {
		if name, ok := labels[pattern.nameKey]; ok {
			ref := meteringv1alpha1.ResourceReference{
				Name:   name,
				Labels: labels,
			}
			if kind, ok := labels[pattern.kindKey]; ok {
				ref.Kind = kind
			}
			refs = append(refs, ref)
			break
		}
	}

	return refs
}
