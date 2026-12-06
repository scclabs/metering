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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

var _ = Describe("ResourceUsage TTL Controller", func() {
	ctx := context.Background()

	It("schedules exact RequeueAfter before expiration and deletes closed windows after retentionPeriod", func() {
		winStart := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
		winEnd := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
		ttl := metav1.Duration{Duration: 2 * time.Hour}
		key := types.NamespacedName{Namespace: "default", Name: "ttl-closed-window"}

		usage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      key.Name,
				Namespace: key.Namespace,
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef:        testMeterName,
				ResourceRef:     meteringv1alpha1.ObjectReference{Kind: testKindPod, Name: "train-0"},
				WorkloadRef:     meteringv1alpha1.ObjectReference{Kind: "Job", Name: "train"},
				WindowStart:     metav1.NewTime(winStart),
				WindowEnd:       metav1.NewTime(winEnd),
				RetentionPeriod: &ttl,
			},
		}
		Expect(k8sClient.Create(ctx, usage)).To(Succeed())
		usage.Status.WindowClosed = true
		Expect(k8sClient.Status().Update(ctx, usage)).To(Succeed())

		now := time.Date(2026, 12, 6, 12, 30, 0, 0, time.UTC) // 30m before 13:00 expiration
		reconciler := &ResourceUsageReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Now:    func() time.Time { return now },
		}

		res, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(30 * time.Minute))

		// Advance past 13:00 expiration -> must be deleted.
		now = time.Date(2026, 12, 6, 13, 0, 1, 0, time.UTC)
		res, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())

		err = k8sClient.Get(ctx, key, &meteringv1alpha1.ResourceUsage{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})
})
