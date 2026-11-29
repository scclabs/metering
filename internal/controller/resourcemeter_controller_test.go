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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

var _ = Describe("ResourceMeter Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		resourcemeter := &meteringv1alpha1.ResourceMeter{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind ResourceMeter")
			err := k8sClient.Get(ctx, typeNamespacedName, resourcemeter)
			if err != nil && errors.IsNotFound(err) {
				resource := &meteringv1alpha1.ResourceMeter{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: meteringv1alpha1.ResourceMeterSpec{
						Selector: meteringv1alpha1.ResourceSelector{},
						Resources: []meteringv1alpha1.ResourceMetric{
							{Type: meteringv1alpha1.ResourceTypeCPU, Unit: "core-hour"},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &meteringv1alpha1.ResourceMeter{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance ResourceMeter")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &ResourceMeterReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})
	})

	Context("When metering with UTC hourly windows and workspace dimensions", func() {
		ctx := context.Background()

		It("slices deterministic UTC windows, marks closed windows immutable, and captures GPU/Spot dimensions", func() {
			const (
				nsName      = "meter-ws-ns"
				meterName   = "hourly-gpu"
				costCenterK = "cost-center"
			)
			Expect(k8sClient.Create(ctx, &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name: nsName,
					Labels: map[string]string{
						metering.LabelWorkspaceName: "ws-compute",
						costCenterK:                 "ai-research",
					},
				},
			})).To(Succeed())

			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "gpu-trainer",
					Namespace: nsName,
					Labels: map[string]string{
						metering.LabelInstanceType: "gpu.h100.8x",
						metering.LabelProvisioning: "Spot",
						metering.LabelGPUProduct:   "H100-80GB",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "worker",
						Image: "pytorch:latest",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("8"),
								corev1.ResourceMemory: resource.MustParse("64Gi"),
								"nvidia.com/gpu":      resource.MustParse("4"),
								"rdma/hca":            resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("4"),
								"rdma/hca":       resource.MustParse("1"),
							},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
			podStart := metav1.NewTime(time.Date(2026, 11, 29, 10, 15, 0, 0, time.UTC))
			pod.Status.Phase = corev1.PodRunning
			pod.Status.StartTime = &podStart
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

			meter := &meteringv1alpha1.ResourceMeter{
				ObjectMeta: metav1.ObjectMeta{
					Name:      meterName,
					Namespace: nsName,
				},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Selector: meteringv1alpha1.ResourceSelector{
						Namespaces: []string{nsName},
					},
					Resources: []meteringv1alpha1.ResourceMetric{
						{Type: meteringv1alpha1.ResourceTypeGPU, Unit: "gpu-hour"},
					},
					WindowDuration:    &metav1.Duration{Duration: time.Hour},
					ExternalLabelKeys: []string{costCenterK},
				},
			}
			Expect(k8sClient.Create(ctx, meter)).To(Succeed())

			now := time.Date(2026, 11, 29, 12, 30, 0, 0, time.UTC)
			reconciler := &ResourceMeterReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Now:    func() time.Time { return now },
			}
			_, err := reconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: meterName, Namespace: nsName},
			})
			Expect(err).NotTo(HaveOccurred())

			var usages meteringv1alpha1.ResourceUsageList
			Expect(k8sClient.List(ctx, &usages, client.InNamespace(nsName))).To(Succeed())
			Expect(usages.Items).To(HaveLen(3))

			closedName := metering.WindowRecordName(meterName, "Pod", nsName, "gpu-trainer", podStart.Time)
			var firstWindow meteringv1alpha1.ResourceUsage
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: closedName, Namespace: nsName}, &firstWindow)).To(Succeed())
			Expect(firstWindow.Status.WindowClosed).To(BeTrue())
			Expect(firstWindow.Status.Workspace).To(Equal("ws-compute"))
			Expect(firstWindow.Status.InstanceType).To(Equal("gpu.h100.8x"))
			Expect(firstWindow.Status.ProvisioningTier).To(Equal("Spot"))
			Expect(firstWindow.Status.Dimensions).To(Equal(map[string]string{costCenterK: "ai-research"}))
			Expect(firstWindow.Status.Allocations.GPUs).To(Equal(int64(4)))
			Expect(firstWindow.Status.Allocations.RDMA).To(Equal(int64(1)))
			Expect(firstWindow.Status.Allocations.GPUModel).To(Equal("H100-80GB"))
			// First window is 45 minutes = 2700 seconds -> 4 GPUs * 2700s = 10800 GPUSeconds.
			Expect(firstWindow.Status.GPUSeconds).To(Equal(int64(10800)))
			rvBefore := firstWindow.ResourceVersion

			// Advance clock within next reconcile and verify closed window is never rewritten.
			now = time.Date(2026, 11, 29, 12, 45, 0, 0, time.UTC)
			_, err = reconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: meterName, Namespace: nsName},
			})
			Expect(err).NotTo(HaveOccurred())

			var firstAfter meteringv1alpha1.ResourceUsage
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: closedName, Namespace: nsName}, &firstAfter)).To(Succeed())
			Expect(firstAfter.ResourceVersion).To(Equal(rvBefore))
		})
	})
})
