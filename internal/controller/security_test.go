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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

var _ = Describe("Security Hardening & Isolation", func() {
	ctx := context.Background()

	It("blocks forged ResourceUsage identity hijacking and cross-meter label spoofing", func() {
		const (
			meterPrimary = "sec-meter-primary"
			meterOther   = "sec-meter-other"
			nsTenant     = "sec-tenant-a"
			nsExcluded   = "metering-system"
		)

		for _, ns := range []string{nsTenant, nsExcluded} {
			err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
			Expect(client.IgnoreAlreadyExists(err)).NotTo(HaveOccurred())
		}

		now := time.Date(2026, 12, 6, 10, 30, 0, 0, time.UTC)
		bucketStart := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
		bucketEnd := bucketStart.Add(time.Hour)
		podStart := metav1.NewTime(bucketStart)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "legit-pod", Namespace: nsTenant},
			Spec: corev1.PodSpec{
				NodeName: "node-sec",
				Containers: []corev1.Container{{
					Name: testAppLabelKey, Image: "nginx",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodRunning
		pod.Status.StartTime = &podStart
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		// Excluded namespace pod must NEVER be metered.
		excludedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "sys-pod", Namespace: nsExcluded},
			Spec: corev1.PodSpec{
				NodeName: "node-sec",
				Containers: []corev1.Container{{
					Name: "sys", Image: "nginx",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, excludedPod)).To(Succeed())
		excludedPod.Status.Phase = corev1.PodRunning
		excludedPod.Status.StartTime = &podStart
		Expect(k8sClient.Status().Update(ctx, excludedPod)).To(Succeed())

		// Attack 1: Tenant pre-creates a forged ResourceUsage with the deterministic name of legit-pod,
		// pointing Spec.MeterRef to another meter (or a forged ResourceRef.UID) to hijack usage updates.
		forgedName := metering.WindowRecordName(meterPrimary, meteringv1alpha1.MeteredKindPod, pod.Name, string(pod.UID), bucketStart)
		forgedUsage := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      forgedName,
				Namespace: nsTenant,
				Labels: map[string]string{
					meteringv1alpha1.LabelMeterName:    meterPrimary,
					meteringv1alpha1.LabelWindowClosed: testFalseStr,
				},
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef: meterOther,
				ResourceRef: meteringv1alpha1.ObjectReference{
					APIVersion: "v1", Kind: testKindPod, Name: pod.Name, UID: "forged-uid",
				},
				WorkloadRef: meteringv1alpha1.ObjectReference{
					APIVersion: "v1", Kind: testKindPod, Name: "spoofed-workload", UID: "forged-uid",
				},
				WindowStart: metav1.NewTime(bucketStart),
				WindowEnd:   metav1.NewTime(bucketEnd),
			},
		}
		Expect(k8sClient.Create(ctx, forgedUsage)).To(Succeed())

		// Attack 2: Tenant spoofs meter label on another meter's open ResourceUsage for a nonexistent Pod
		// to trick meterPrimary's orphan-sealing loop into prematurely closing meterOther's record.
		spoofedOrphan := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "spoofed-cross-meter-open",
				Namespace: nsTenant,
				Labels: map[string]string{
					meteringv1alpha1.LabelMeterName:    meterPrimary,
					meteringv1alpha1.LabelWindowClosed: testFalseStr,
				},
			},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef: meterOther,
				ResourceRef: meteringv1alpha1.ObjectReference{
					APIVersion: "v1", Kind: testKindPod, Name: "nonexistent-pod", UID: "missing-uid",
				},
				WorkloadRef: meteringv1alpha1.ObjectReference{
					APIVersion: "v1", Kind: testKindPod, Name: "nonexistent-pod", UID: "missing-uid",
				},
				WindowStart: metav1.NewTime(bucketStart),
				WindowEnd:   metav1.NewTime(bucketEnd),
			},
		}
		Expect(k8sClient.Create(ctx, spoofedOrphan)).To(Succeed())

		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterPrimary},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, meter)
		})

		reconciler := &ResourceMeterReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Now:    func() time.Time { return now },
		}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterPrimary}})
		Expect(err).NotTo(HaveOccurred())

		// Forged record must NOT receive status updates or integrated usage.
		var forgedAfter meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsTenant, Name: forgedName}, &forgedAfter)).To(Succeed())
		Expect(forgedAfter.Status.ActiveSeconds).To(BeZero())
		Expect(forgedAfter.Status.Usage.CPUMilliCoreSeconds).To(BeZero())

		// Other meter's open record must NOT be sealed by meterPrimary even with spoofed label.
		var orphanAfter meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsTenant, Name: spoofedOrphan.Name}, &orphanAfter)).To(Succeed())
		Expect(orphanAfter.Status.WindowClosed).To(BeFalse())
		Expect(orphanAfter.Labels[meteringv1alpha1.LabelWindowClosed]).To(Equal(testFalseStr))

		// Default-excluded namespace must have zero ResourceUsages.
		var sysUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &sysUsages, client.InNamespace(nsExcluded))).To(Succeed())
		Expect(sysUsages.Items).To(BeEmpty())
	})

	It("enforces least-privilege RBAC and restricted Pod SecurityContext in manifests", func() {
		roleBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
		Expect(err).NotTo(HaveOccurred())

		var role rbacv1.ClusterRole
		Expect(yaml.Unmarshal(roleBytes, &role)).To(Succeed())

		const verbGet = "get"
		for _, rule := range role.Rules {
			Expect(rule.Resources).NotTo(ContainElement("resourcemeters/finalizers"))
			Expect(rule.Resources).NotTo(ContainElement("*"))
			Expect(rule.APIGroups).NotTo(ContainElement("*"))
			Expect(rule.Verbs).NotTo(ContainElement("*"))

			if slices.Contains(rule.Resources, "secrets") ||
				slices.Contains(rule.Resources, "persistentvolumes") ||
				slices.Contains(rule.Resources, "resourceclaims") {
				Expect(rule.Verbs).To(ConsistOf(verbGet))
			}
			if slices.Contains(rule.APIGroups, "events.k8s.io") {
				Expect(rule.Resources).To(ConsistOf("events"))
				Expect(rule.Verbs).To(ConsistOf("create", "patch"))
			}
			if slices.Contains(rule.Resources, "pods") ||
				slices.Contains(rule.Resources, "persistentvolumeclaims") ||
				slices.Contains(rule.Resources, "namespaces") ||
				slices.Contains(rule.Resources, "nodes") ||
				slices.Contains(rule.Resources, "services") ||
				slices.Contains(rule.Resources, "resourcequotas") {
				Expect(rule.Verbs).To(ConsistOf(verbGet, "list", "watch"))
			}
			if slices.Contains(rule.Resources, "resourcemeters") {
				Expect(rule.Verbs).To(ConsistOf(verbGet, "list", "watch"))
			}
			if slices.Contains(rule.APIGroups, "apps") || slices.Contains(rule.APIGroups, "batch") {
				Expect(rule.Verbs).To(ConsistOf(verbGet))
			}
		}

		// Verify Helm chart manager-role template never grants finalizer or wildcard permissions.
		helmRoleBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "metering", "templates", "rbac", "manager-role.yaml"))
		Expect(err).NotTo(HaveOccurred())
		helmRoleText := string(helmRoleBytes)
		Expect(helmRoleText).NotTo(ContainSubstring("resourcemeters/finalizers"))
		Expect(helmRoleText).NotTo(ContainSubstring("pods/finalizers"))

		// Verify manager deployment & Helm values enforce restricted Pod SecurityContext.
		mgrBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "manager", "manager.yaml"))
		Expect(err).NotTo(HaveOccurred())
		mgrText := string(mgrBytes)
		Expect(mgrText).To(ContainSubstring("runAsNonRoot: true"))
		Expect(mgrText).To(ContainSubstring("allowPrivilegeEscalation: false"))
		Expect(mgrText).To(ContainSubstring("readOnlyRootFilesystem: true"))
		Expect(mgrText).To(ContainSubstring("RuntimeDefault"))
		Expect(mgrText).To(ContainSubstring("ALL"))

		valsBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "metering", "values.yaml"))
		Expect(err).NotTo(HaveOccurred())
		valsText := string(valsBytes)
		Expect(strings.Count(valsText, "runAsNonRoot: true")).To(BeNumerically(">=", 2))
		Expect(valsText).To(ContainSubstring("allowPrivilegeEscalation: false"))
		Expect(valsText).To(ContainSubstring("readOnlyRootFilesystem: true"))
		Expect(valsText).To(ContainSubstring("RuntimeDefault"))
	})
})
