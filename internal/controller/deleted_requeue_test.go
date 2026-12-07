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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

func TestDeletedSnapshotRequeuedOnTransientError(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := meteringv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	const (
		nsName    = "tenant-retry"
		meterName = "default-meter"
	)
	podStart := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	delAt := time.Date(2026, 11, 29, 12, 30, 0, 0, time.UTC)
	winDur := metav1.Duration{Duration: time.Hour}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
	meter := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: meterName},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			Selector:       meteringv1alpha1.ResourceSelector{Namespaces: []string{nsName}},
			WindowDuration: &winDur,
		},
	}
	startMeta := metav1.NewTime(podStart)
	deletedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "ephemeral-pod", Namespace: nsName, UID: types.UID("pod-uid-1")},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Containers: []corev1.Container{{
				Name: "c", Image: testFeatImage,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &startMeta},
	}

	failList := true
	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&meteringv1alpha1.ResourceUsage{}, &meteringv1alpha1.ResourceMeter{}).
		WithObjects(ns, meter).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*meteringv1alpha1.ResourceMeterList); ok && failList {
					return errors.New("transient apiserver error")
				}
				return c.List(ctx, list, opts...)
			},
		}).
		Build()

	rec := &ResourceMeterReconciler{
		Client: cl,
		Scheme: scheme,
		Now:    func() time.Time { return delAt },
	}
	rec.recordDeletedPod(deletedPod, delAt)

	if err := rec.reconcileSinglePodEvent(context.Background(), cl, nsName, deletedPod.Name); err == nil {
		t.Fatal("expected transient list error")
	}

	// Retry after transient error clears must still have the deleted snapshot and seal the window.
	failList = false
	if err := rec.reconcileSinglePodEvent(context.Background(), cl, nsName, deletedPod.Name); err != nil {
		t.Fatalf("retry reconcileSinglePodEvent failed: %v", err)
	}

	usageName := metering.WindowRecordName(meterName, meteringv1alpha1.MeteredKindPod, deletedPod.Name, string(deletedPod.UID), podStart)
	var got meteringv1alpha1.ResourceUsage
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: nsName, Name: usageName}, &got); err != nil {
		t.Fatalf("expected sealed ResourceUsage after retry, got err: %v", err)
	}
	if !got.Status.WindowClosed || got.Status.ActiveSeconds != 1800 {
		t.Fatalf("expected closed 1800s window, got closed=%v active=%d", got.Status.WindowClosed, got.Status.ActiveSeconds)
	}
}
