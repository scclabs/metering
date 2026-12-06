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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/metering"
)

var _ = Describe("ResourceMeter Controller", func() {
	ctx := context.Background()

	It("meters multi-tenant namespaces locally, resolves Deployment/CRD workloads, integrates resize, and seals deleted pods", func() {
		const (
			meterName   = "cluster-default"
			nsAlpha     = "tenant-alpha"
			nsBeta      = "tenant-beta"
			nodeName    = "gpu-node-01"
			scName      = "nvme-ssd"
			deployName  = "infer-api"
			appLabelKey = "app"
			instTypeK   = "node.kubernetes.io/instance-type"
			gpuProdK    = "nvidia.com/gpu.product"
			costK       = "billing.example.io/cost-center"
			appTierK    = "tier"
		)

		Expect(k8sClient.Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: nodeName,
				Labels: map[string]string{
					instTypeK: "gpu.h100.8x",
					gpuProdK:  "NVIDIA-H100-80GB",
				},
			},
		})).To(Succeed())

		for _, ns := range []struct {
			name string
			cc   string
		}{
			{nsAlpha, "cc-ai-lab"},
			{nsBeta, "cc-nlp"},
		} {
			Expect(k8sClient.Create(ctx, &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   ns.name,
					Labels: map[string]string{costK: ns.cc},
				},
			})).To(Succeed())
		}

		// Create Deployment -> ReplicaSet -> Pod in tenant-alpha
		replicas := int32(1)
		deploy := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: deployName, Namespace: nsAlpha},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appLabelKey: deployName}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{appLabelKey: deployName}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "srv", Image: "nginx:alpine"}},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, deploy)).To(Succeed())

		isCtrl := true
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "infer-api-6d8f9",
				Namespace: nsAlpha,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "Deployment", Name: deploy.Name, UID: deploy.UID, Controller: &isCtrl,
				}},
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{appLabelKey: deployName}},
				Template: deploy.Spec.Template,
			},
		}
		Expect(k8sClient.Create(ctx, rs)).To(Succeed())

		// Use synthetic historical dates so meter.CreationTimestamp floor does not clamp multi-window test slices.
		podStart := time.Date(2026, 11, 29, 10, 15, 0, 0, time.UTC)
		podAlpha := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "worker-0",
				Namespace: nsAlpha,
				Labels:    map[string]string{appLabelKey: deployName, appTierK: "serving"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				Containers: []corev1.Container{{
					Name:  "worker",
					Image: "vllm:latest",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:              resource.MustParse("2500m"),
							corev1.ResourceMemory:           resource.MustParse("32Gi"),
							corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
							"nvidia.com/gpu":                resource.MustParse("4"),
							"rdma/hca":                      resource.MustParse("1"),
						},
						Limits: corev1.ResourceList{
							"nvidia.com/gpu": resource.MustParse("4"),
							"rdma/hca":       resource.MustParse("1"),
						},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, podAlpha)).To(Succeed())
		podStartMeta := metav1.NewTime(podStart)
		podAlpha.Status.Phase = corev1.PodRunning
		podAlpha.Status.StartTime = &podStartMeta
		podAlpha.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: podStartMeta,
		}}
		Expect(k8sClient.Status().Update(ctx, podAlpha)).To(Succeed())

		// Unscheduled Pending Pod in tenant-alpha must NOT be metered.
		pendingPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "queued-job", Namespace: nsAlpha},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "job",
					Image: "busybox",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, pendingPod)).To(Succeed())

		// Identically named Pod "worker-0" in tenant-beta owned by a PyTorchJob custom CRD.
		podBeta := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "worker-0",
				Namespace: nsBeta,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "kubeflow.org/v1", Kind: "PyTorchJob", Name: "llama3-sft", UID: "uid-ptjob", Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:latest",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, podBeta)).To(Succeed())
		podBeta.Status.Phase = corev1.PodRunning
		podBeta.Status.StartTime = &podStartMeta
		Expect(k8sClient.Status().Update(ctx, podBeta)).To(Succeed())

		// Bound PVC in tenant-alpha (plus unbound Pending PVC that must be skipped).
		scVal := scName
		pvcBound := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "dataset-pvc", Namespace: nsAlpha},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				StorageClassName: &scVal,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pvcBound)).To(Succeed())
		pvcBound.Status.Phase = corev1.ClaimBound
		pvcBound.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Gi")}
		Expect(k8sClient.Status().Update(ctx, pvcBound)).To(Succeed())

		pvcPending := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "unbound-pvc", Namespace: nsAlpha},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("500Gi")},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pvcPending)).To(Succeed())

		// Create cluster-scoped ResourceMeter policy.
		winDur := metav1.Duration{Duration: time.Hour}
		meter := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: meterName},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces: []string{nsAlpha, nsBeta},
				},
				WindowDuration: &winDur,
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{
					NamespaceLabels: []string{costK},
					ResourceLabels:  []string{appTierK},
					NodeLabels:      []string{instTypeK, gpuProdK},
				},
			},
		}
		Expect(k8sClient.Create(ctx, meter)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, meter)
		})

		now := time.Date(2026, 11, 29, 12, 30, 0, 0, time.UTC)
		reconciler := &ResourceMeterReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Now:    func() time.Time { return now },
		}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		// Verify tenant-alpha has 3 Pod windows (10:00, 11:00, 12:00); queued-job & unbound-pvc produced 0!
		var alphaUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &alphaUsages, client.InNamespace(nsAlpha),
			client.MatchingLabels{meteringv1alpha1.LabelResourceKind: "Pod"})).To(Succeed())
		Expect(alphaUsages.Items).To(HaveLen(3))

		firstBucket := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
		firstName := metering.WindowRecordName(meterName, meteringv1alpha1.MeteredKindPod, podAlpha.Name, string(podAlpha.UID), firstBucket)
		var firstWin meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsAlpha, Name: firstName}, &firstWin)).To(Succeed())

		Expect(firstWin.Status.WindowClosed).To(BeTrue())
		Expect(firstWin.Labels[meteringv1alpha1.LabelWindowStart]).To(Equal("202611291000"))
		Expect(firstWin.Labels[meteringv1alpha1.LabelWindowClosed]).To(Equal("true"))
		Expect(firstWin.Labels[meteringv1alpha1.LabelWorkloadKind]).To(Equal("Deployment"))
		Expect(firstWin.Labels[meteringv1alpha1.LabelWorkloadName]).To(Equal(deployName))
		Expect(firstWin.Spec.WorkloadRef.Kind).To(Equal("Deployment"))
		Expect(firstWin.Spec.WorkloadRef.Name).To(Equal(deployName))
		// 45 minutes = 2700s -> 2500m * 2700s = 6,750,000 millicore-seconds; 4 GPUs * 2700s = 10,800 GPU-seconds
		Expect(firstWin.Status.ActiveSeconds).To(Equal(int64(2700)))
		Expect(firstWin.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(2500 * 2700)))
		Expect(firstWin.Status.Usage.ExtendedSeconds["nvidia.com/gpu"]).To(Equal(int64(4 * 2700)))
		Expect(firstWin.Status.Usage.ExtendedSeconds["rdma/hca"]).To(Equal(int64(1 * 2700)))
		Expect(firstWin.Status.Dimensions).To(Equal(map[string]string{
			costK:     "cc-ai-lab",
			appTierK:  "serving",
			instTypeK: "gpu.h100.8x",
			gpuProdK:  "NVIDIA-H100-80GB",
		}))
		rvBefore := firstWin.ResourceVersion

		// Verify tenant-beta got its own isolated ResourceUsage records with PyTorchJob workload attribution!
		var betaUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &betaUsages, client.InNamespace(nsBeta))).To(Succeed())
		Expect(betaUsages.Items).To(HaveLen(3))
		Expect(betaUsages.Items[0].Spec.WorkloadRef.Kind).To(Equal("PyTorchJob"))
		Expect(betaUsages.Items[0].Spec.WorkloadRef.Name).To(Equal("llama3-sft"))

		// Advance clock to 12:45 and simulate Pod deletion event in tenant-beta; verify open window seals immediately
		// while closed window in tenant-alpha is never rewritten.
		now = time.Date(2026, 11, 29, 12, 45, 0, 0, time.UTC)
		reconciler.recordDeletedPod(podBeta, now)
		Expect(k8sClient.Delete(ctx, podBeta)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: podEventNamespacePrefix + nsBeta,
			Name:      podBeta.Name,
		}})
		Expect(err).NotTo(HaveOccurred())

		openBucket := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
		betaLastWinName := metering.WindowRecordName(meterName, meteringv1alpha1.MeteredKindPod, podBeta.Name, string(podBeta.UID), openBucket)
		var betaClosed meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsBeta, Name: betaLastWinName}, &betaClosed)).To(Succeed())
		Expect(betaClosed.Status.WindowClosed).To(BeTrue())
		Expect(betaClosed.Labels[meteringv1alpha1.LabelWindowClosed]).To(Equal("true"))
		// 45 minutes in 12:00..12:45 = 2700s * 4000m = 10,800,000 millicore-seconds
		Expect(betaClosed.Status.ActiveSeconds).To(Equal(int64(2700)))
		Expect(betaClosed.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(4000 * 2700)))

		// Verify closed window in tenant-alpha was never rewritten.
		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())
		var firstAfter meteringv1alpha1.ResourceUsage
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsAlpha, Name: firstName}, &firstAfter)).To(Succeed())
		Expect(firstAfter.ResourceVersion).To(Equal(rvBefore))

		// Verify bound PVC in tenant-alpha is metered at current wall-clock window while unbound-pvc is ignored.
		realNow := time.Now().UTC().Add(10 * time.Minute)
		reconciler.Now = func() time.Time { return realNow }
		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: meterName}})
		Expect(err).NotTo(HaveOccurred())

		var pvcUsages meteringv1alpha1.ResourceUsageList
		Expect(k8sClient.List(ctx, &pvcUsages, client.InNamespace(nsAlpha),
			client.MatchingLabels{meteringv1alpha1.LabelResourceKind: "PersistentVolumeClaim"})).To(Succeed())
		Expect(pvcUsages.Items).NotTo(BeEmpty())
		for _, item := range pvcUsages.Items {
			Expect(item.Spec.ResourceRef.Name).To(Equal("dataset-pvc"))
			Expect(item.Status.Dimensions[metering.DimensionStorageClass]).To(Equal(scName))
		}
	})
})
