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
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

// ResourceUsageReconciler exports sealed ResourceUsage records to configured sinks
// and enforces TTL retention cleanup once WindowEnd + RetentionPeriod (plus any
// export hold period) has elapsed.
type ResourceUsageReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic testing.
	Now func() time.Time
	// MaxConcurrentReconciles controls worker parallelism (defaults to 1 when <= 0).
	MaxConcurrentReconciles int
	// ClusterName identifies the source cluster for exported records and Prometheus metrics.
	ClusterName string
	// Recorder emits Kubernetes Events on export failures (nil-safe in tests).
	Recorder events.EventRecorder
	// DefaultSecretNamespace specifies the fallback Namespace for Sink SecretRef lookups.
	DefaultSecretNamespace string
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile exports sealed ResourceUsage records when ExportRequired is set and
// deletes expired records after RetentionPeriod (respecting ExportMaxHoldPeriod).
func (r *ResourceUsageReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, retErr error) {
	start := r.now()
	defer func() {
		metering.ObserveReconcileDuration(controllerNameUsage, reconcileOutcome(retErr), r.now().Sub(start))
	}()

	usage := &meteringv1alpha1.ResourceUsage{}
	if err := r.Get(ctx, req.NamespacedName, usage); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !usage.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var exportBackoff time.Duration
	if usage.Status.WindowClosed && usage.Spec.ExportRequired && !usage.Status.Exported {
		var err error
		exportBackoff, err = r.exportUsageRecord(ctx, usage)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	return r.reconcileUsageTTL(ctx, usage, exportBackoff)
}

func (r *ResourceUsageReconciler) exportUsageRecord(
	ctx context.Context,
	usage *meteringv1alpha1.ResourceUsage,
) (time.Duration, error) {
	logger := log.FromContext(ctx)

	meter := &meteringv1alpha1.ResourceMeter{}
	meterErr := r.Get(ctx, types.NamespacedName{Name: usage.Spec.MeterRef}, meter)

	var exportErr error
	switch {
	case meterErr != nil:
		exportErr = meterErr
		metering.RecordExport(r.ClusterName, usage.Spec.MeterRef, exportConfigSinkLabel, metricResultError)
	case meter.Spec.Export == nil || !meter.Spec.Export.HasSinks():
		exportErr = errors.New("export sink configuration unavailable on ResourceMeter")
		metering.RecordExport(r.ClusterName, usage.Spec.MeterRef, exportConfigSinkLabel, metricResultError)
	default:
		rec := exporter.FromResourceUsage(usage, r.ClusterName)
		exportErr = exportRecordsToMeterSinks(
			ctx,
			r.metadataReader(),
			r.DefaultSecretNamespace,
			meter,
			r.ClusterName,
			r.now,
			[]exporter.ExportRecord{rec},
		)
	}

	if exportErr == nil {
		if err := r.markUsageExported(ctx, usage); err != nil {
			return 0, err
		}
		usage.Status.Exported = true
		return 0, nil
	}

	attempts, err := r.markUsageExportFailed(ctx, usage, exportErr)
	if err != nil {
		return 0, err
	}
	logger.Error(exportErr, "Failed to export ResourceUsage record",
		"namespace", usage.Namespace, "name", usage.Name, "attempts", attempts)
	recordEventf(
		r.Recorder,
		usage,
		nil,
		corev1.EventTypeWarning,
		eventReasonExportFailed,
		eventActionExport,
		"Export attempt %d failed: %s",
		attempts,
		truncateError(exportErr.Error()),
	)
	return exportRetryBackoff(attempts), nil
}

func (r *ResourceUsageReconciler) markUsageExported(
	ctx context.Context,
	usage *meteringv1alpha1.ResourceUsage,
) error {
	exportedAt := metav1.NewTime(r.now())
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceUsage{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: usage.Namespace, Name: usage.Name}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		if latest.Labels[meteringv1alpha1.LabelExported] != labelBoolTrue {
			if latest.Labels == nil {
				latest.Labels = make(map[string]string, 1)
			}
			latest.Labels[meteringv1alpha1.LabelExported] = labelBoolTrue
			if err := r.Update(ctx, latest); err != nil {
				return client.IgnoreNotFound(err)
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
			Message:            "ResourceUsage exported to configured sinks",
			ObservedGeneration: latest.Generation,
		})
		return client.IgnoreNotFound(r.Status().Update(ctx, latest))
	})
}

func (r *ResourceUsageReconciler) markUsageExportFailed(
	ctx context.Context,
	usage *meteringv1alpha1.ResourceUsage,
	exportErr error,
) (int32, error) {
	var attempts int32
	errMsg := truncateError(exportErr.Error())
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &meteringv1alpha1.ResourceUsage{}
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: usage.Namespace, Name: usage.Name}, latest); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil
			}
			return getErr
		}
		latest.Status.ExportAttempts++
		attempts = latest.Status.ExportAttempts
		latest.Status.LastExportError = errMsg
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionTypeExported,
			Status:             metav1.ConditionFalse,
			Reason:             reasonExportFailed,
			Message:            errMsg,
			ObservedGeneration: latest.Generation,
		})
		return client.IgnoreNotFound(r.Status().Update(ctx, latest))
	})
	return attempts, err
}

func (r *ResourceUsageReconciler) reconcileUsageTTL(
	ctx context.Context,
	usage *meteringv1alpha1.ResourceUsage,
	exportBackoff time.Duration,
) (ctrl.Result, error) {
	if usage.Spec.RetentionPeriod == nil || usage.Spec.RetentionPeriod.Duration <= 0 {
		if exportBackoff > 0 {
			return ctrl.Result{RequeueAfter: exportBackoff}, nil
		}
		return ctrl.Result{}, nil
	}

	expireAt := usage.Spec.WindowEnd.Add(usage.Spec.RetentionPeriod.Duration)
	if usage.Spec.ExportRequired && !usage.Status.Exported {
		expireAt = expireAt.Add(effectiveExportMaxHold(usage.Spec.ExportMaxHoldPeriod))
	}

	now := r.now()
	if !now.Before(expireAt) {
		err := r.Delete(ctx, usage)
		if err == nil {
			metering.RecordExpired(r.ClusterName, usage.Spec.ResourceRef.Kind)
			return ctrl.Result{}, nil
		}
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	requeueAfter := expireAt.Sub(now)
	if exportBackoff > 0 && exportBackoff < requeueAfter {
		requeueAfter = exportBackoff
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// SetupWithManager wires ResourceUsageReconciler for records needing TTL cleanup or sink export.
func (r *ResourceUsageReconciler) SetupWithManager(mgr ctrl.Manager) error {
	hasTTL := func(u *meteringv1alpha1.ResourceUsage) bool {
		return u.Spec.RetentionPeriod != nil && u.Spec.RetentionPeriod.Duration > 0
	}
	needsExport := func(u *meteringv1alpha1.ResourceUsage) bool {
		return u.Status.WindowClosed && u.Spec.ExportRequired && !u.Status.Exported
	}

	pred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			u, ok := e.Object.(*meteringv1alpha1.ResourceUsage)
			return ok && (hasTTL(u) || needsExport(u))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldU, ok1 := e.ObjectOld.(*meteringv1alpha1.ResourceUsage)
			newU, ok2 := e.ObjectNew.(*meteringv1alpha1.ResourceUsage)
			if !ok1 || !ok2 {
				return false
			}
			return (!hasTTL(oldU) && hasTTL(newU)) || (!needsExport(oldU) && needsExport(newU))
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceUsage{}, builder.WithPredicates(pred)).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1),
		}).
		Named(controllerNameUsage).
		Complete(r)
}

func (r *ResourceUsageReconciler) metadataReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *ResourceUsageReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
