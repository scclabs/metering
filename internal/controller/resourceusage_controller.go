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
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// ResourceUsageReconciler enforces TTL retention cleanup on ResourceUsage records
// once WindowEnd + RetentionPeriod has elapsed.
type ResourceUsageReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Now optionally overrides wall-clock time for deterministic testing.
	Now func() time.Time
	// MaxConcurrentReconciles controls worker parallelism (defaults to 1 when <= 0).
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=metering.scclabs.dev,resources=resourceusages/status,verbs=get

// Reconcile deletes ResourceUsage objects once WindowEnd + RetentionPeriod has elapsed,
// ensuring even orphaned windows from controller downtime never leak in etcd.
func (r *ResourceUsageReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	usage := &meteringv1alpha1.ResourceUsage{}
	if err := r.Get(ctx, req.NamespacedName, usage); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if usage.Spec.RetentionPeriod == nil || usage.Spec.RetentionPeriod.Duration <= 0 {
		return ctrl.Result{}, nil
	}

	expireAt := usage.Spec.WindowEnd.Add(usage.Spec.RetentionPeriod.Duration)
	now := r.now()
	if !now.Before(expireAt) {
		return ctrl.Result{}, client.IgnoreNotFound(r.Delete(ctx, usage))
	}

	return ctrl.Result{RequeueAfter: expireAt.Sub(now)}, nil
}

// SetupWithManager wires ResourceUsageReconciler for records carrying a positive RetentionPeriod.
func (r *ResourceUsageReconciler) SetupWithManager(mgr ctrl.Manager) error {
	hasTTL := func(obj client.Object) bool {
		u, ok := obj.(*meteringv1alpha1.ResourceUsage)
		return ok && u.Spec.RetentionPeriod != nil && u.Spec.RetentionPeriod.Duration > 0
	}

	pred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return hasTTL(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !hasTTL(e.ObjectOld) && hasTTL(e.ObjectNew)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return false
		},
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&meteringv1alpha1.ResourceUsage{}, builder.WithPredicates(pred)).
		WithOptions(ctrlcontroller.Options{
			MaxConcurrentReconciles: max(r.MaxConcurrentReconciles, 1),
		}).
		Named("resourceusage").
		Complete(r)
}

func (r *ResourceUsageReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
