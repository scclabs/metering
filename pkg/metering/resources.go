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

package metering

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// LabelWorkspaceName is the canonical Workspace v2 label.
	LabelWorkspaceName = "workspace.scclabs.dev/name"
	// LabelWorkspaceProject is the legacy tenant project label.
	LabelWorkspaceProject = "workspace.scclabs.dev/project"
	// LabelInstanceType identifies the InstanceType on a metered workload.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
	// LabelPool identifies the compute pool on a metered workload.
	LabelPool = "workspace.scclabs.dev/pool"
	// LabelProvisioning records the provisioning tier (e.g. OnDemand, Tidal, Spot).
	LabelProvisioning = "workspace.scclabs.dev/provisioning"
	// LabelQueueClass distinguishes logical queue tiers (e.g. OnDemand, Spot).
	LabelQueueClass = "workspace.scclabs.dev/queue-class"
	// LabelGPUModel identifies the canonical GPU model on a workload.
	LabelGPUModel = "workspace.scclabs.dev/gpu-model"
	// LabelGPUProduct is the NVIDIA GPU feature discovery node/pod label.
	LabelGPUProduct = "nvidia.com/gpu.product"
	// LabelQueueName is the standard Kueue LocalQueue label.
	LabelQueueName = "kueue.x-k8s.io/queue-name"
)

// EffectiveResources holds Pod-level effective requested compute resources.
type EffectiveResources struct {
	CPUMilli int64
	Memory   int64
	GPUs     int64
	RDMA     int64
}

// EffectivePodResources computes Kubernetes scheduling-semantic pod resource
// reservations across regular containers, sidecar init containers, and init peaks.
func EffectivePodResources(spec *corev1.PodSpec) EffectiveResources {
	if spec == nil {
		return EffectiveResources{}
	}
	return EffectiveResources{
		CPUMilli: podEffectiveMetric(spec, metricCPU),
		Memory:   podEffectiveMetric(spec, metricMemory),
		GPUs:     podEffectiveMetric(spec, metricGPU),
		RDMA:     podEffectiveMetric(spec, metricRDMA),
	}
}

type metricKind int

const (
	metricCPU metricKind = iota
	metricMemory
	metricGPU
	metricRDMA
)

func podEffectiveMetric(spec *corev1.PodSpec, kind metricKind) int64 {
	var regular int64
	for i := range spec.Containers {
		regular += containerMetric(spec.Containers[i].Resources.Requests, kind)
	}
	var sidecars, maxInit int64
	for i := range spec.InitContainers {
		ic := &spec.InitContainers[i]
		u := containerMetric(ic.Resources.Requests, kind)
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars += u
			if sidecars > maxInit {
				maxInit = sidecars
			}
			continue
		}
		if peak := sidecars + u; peak > maxInit {
			maxInit = peak
		}
	}
	return max(regular+sidecars, maxInit)
}

func containerMetric(res corev1.ResourceList, kind metricKind) int64 {
	switch kind {
	case metricCPU:
		if q, ok := res[corev1.ResourceCPU]; ok && q.MilliValue() > 0 {
			return q.MilliValue()
		}
	case metricMemory:
		if q, ok := res[corev1.ResourceMemory]; ok && q.Value() > 0 {
			return q.Value()
		}
	case metricGPU:
		return sumMatchingResources(res, isGPUResource)
	case metricRDMA:
		return sumMatchingResources(res, isRDMAResource)
	}
	return 0
}

func sumMatchingResources(res corev1.ResourceList, match func(corev1.ResourceName) bool) int64 {
	var total int64
	for k, q := range res {
		if match(k) && q.Value() > 0 {
			total += q.Value()
		}
	}
	return total
}

func isGPUResource(name corev1.ResourceName) bool {
	s := string(name)
	if s == "gpu" {
		return true
	}
	vendor, base, ok := strings.Cut(s, "/")
	return ok && vendor != "" && (base == "gpu" || strings.HasSuffix(base, "-gpu"))
}

func isRDMAResource(name corev1.ResourceName) bool {
	s := string(name)
	return s == "rdma/hca" || strings.HasPrefix(s, "rdma/") || strings.HasSuffix(s, "/rdma")
}

// EffectivePVCStorage returns the requested PVC storage in bytes.
func EffectivePVCStorage(pvc *corev1.PersistentVolumeClaim) int64 {
	if pvc == nil {
		return 0
	}
	if q, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; ok && q.Value() > 0 {
		return q.Value()
	}
	return 0
}

// Dimensions holds extracted billing and tenant attribution metadata.
type Dimensions struct {
	Workspace        string
	InstanceType     string
	Pool             string
	ProvisioningTier string
	GPUModel         string
	QueueName        string
	Labels           map[string]string
}

// ExtractDimensions extracts canonical workspace/billing dimensions from object
// labels, falling back to namespace labels and fallbackNamespace.
func ExtractDimensions(
	objLabels, nsLabels map[string]string,
	fallbackNamespace string,
	externalKeys []string,
) Dimensions {
	dims := Dimensions{
		Workspace: firstNonEmptyLabel(objLabels, nsLabels,
			LabelWorkspaceName, LabelWorkspaceProject),
		InstanceType: firstNonEmptyLabel(objLabels, nsLabels, LabelInstanceType),
		Pool:         firstNonEmptyLabel(objLabels, nsLabels, LabelPool),
		ProvisioningTier: firstNonEmptyLabel(objLabels, nsLabels,
			LabelProvisioning, LabelQueueClass),
		GPUModel:  firstNonEmptyLabel(objLabels, nsLabels, LabelGPUModel, LabelGPUProduct),
		QueueName: firstNonEmptyLabel(objLabels, nsLabels, LabelQueueName),
	}
	if dims.Workspace == "" {
		dims.Workspace = fallbackNamespace
	}

	if len(externalKeys) > 0 {
		keys := slices.Clone(externalKeys)
		slices.Sort(keys)
		collected := make(map[string]string, len(keys))
		for _, k := range keys {
			if val := firstNonEmptyLabel(objLabels, nsLabels, k); val != "" {
				collected[k] = val
			}
		}
		if len(collected) > 0 {
			dims.Labels = collected
		}
	}
	return dims
}

func firstNonEmptyLabel(primary, secondary map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(primary[k]); v != "" {
			return v
		}
	}
	for _, k := range keys {
		if v := strings.TrimSpace(secondary[k]); v != "" {
			return v
		}
	}
	return ""
}

// QuantityString formats milli-units into a canonical Kubernetes CPU string.
func CPUString(milli int64) string {
	if milli <= 0 {
		return ""
	}
	return resource.NewMilliQuantity(milli, resource.DecimalSI).String()
}
