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

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	// DimensionStorageClass records the PVC StorageClassName automatically for storage metering.
	DimensionStorageClass = "storageClassName"
	// DimensionVolumeMode records the PVC VolumeMode (Filesystem/Block) automatically.
	DimensionVolumeMode = "volumeMode"
	// DimensionLoadBalancerClass records the Service LoadBalancerClass automatically.
	DimensionLoadBalancerClass = "loadBalancerClass"
	// DimensionVolumeSnapshotClass records the VolumeSnapshotClassName automatically.
	DimensionVolumeSnapshotClass = "volumeSnapshotClassName"
	// DimensionPriorityClassName is the built-in Pod priorityClassName dimension key.
	DimensionPriorityClassName = "priorityClassName"
	// DimensionRuntimeClassName is the built-in Pod runtimeClassName dimension key.
	DimensionRuntimeClassName = "runtimeClassName"
	// DimensionQOSClass is the built-in Pod qosClass dimension key.
	DimensionQOSClass = "qosClass"
	// DimensionNodeName is the built-in Pod/Node nodeName dimension key.
	DimensionNodeName = "nodeName"

	maxDimensionKeys = 64
)

// DimensionSources holds candidate metadata maps across Kubernetes layers for dimension extraction.
type DimensionSources struct {
	NamespaceLabels      map[string]string
	NamespaceAnnotations map[string]string
	WorkloadLabels       map[string]string
	WorkloadAnnotations  map[string]string
	NodeLabels           map[string]string
	ResourceLabels       map[string]string
	ResourceAnnotations  map[string]string
	BuiltinFields        map[string]string
	Extra                map[string]string
}

// ExtractDimensions collects configured metadata dimensions across all layers in precedence order:
// NamespaceLabels -> NamespaceAnnotations -> WorkloadLabels -> WorkloadAnnotations ->
// NodeLabels -> ResourceLabels -> ResourceAnnotations -> BuiltinFields -> Extra,
// applying spec.KeyAliases renaming and bounding output to maxDimensionKeys.
func ExtractDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	src DimensionSources,
) map[string]string {
	totalConfigured := len(spec.NamespaceLabels) +
		len(spec.NamespaceAnnotations) +
		len(spec.WorkloadLabels) +
		len(spec.WorkloadAnnotations) +
		len(spec.NodeLabels) +
		len(spec.ResourceLabels) +
		len(spec.ResourceAnnotations) +
		len(spec.BuiltinFields) +
		len(src.Extra)
	if totalConfigured == 0 {
		return nil
	}

	out := make(map[string]string, min(totalConfigured, maxDimensionKeys))
	copySelectedKeys(out, src.NamespaceLabels, spec.NamespaceLabels, spec.KeyAliases)
	copySelectedKeys(out, src.NamespaceAnnotations, spec.NamespaceAnnotations, spec.KeyAliases)
	copySelectedKeys(out, src.WorkloadLabels, spec.WorkloadLabels, spec.KeyAliases)
	copySelectedKeys(out, src.WorkloadAnnotations, spec.WorkloadAnnotations, spec.KeyAliases)
	copySelectedKeys(out, src.NodeLabels, spec.NodeLabels, spec.KeyAliases)
	copySelectedKeys(out, src.ResourceLabels, spec.ResourceLabels, spec.KeyAliases)
	copySelectedKeys(out, src.ResourceAnnotations, spec.ResourceAnnotations, spec.KeyAliases)
	copySelectedKeys(out, src.BuiltinFields, spec.BuiltinFields, spec.KeyAliases)
	copyExtraKeys(out, src.Extra, spec.KeyAliases)

	if len(out) == 0 {
		return nil
	}
	return out
}

// ExtractPodBuiltinFields extracts supported built-in Pod fields
// (priorityClassName, runtimeClassName, qosClass, nodeName).
func ExtractPodBuiltinFields(pod *corev1.Pod) map[string]string {
	if pod == nil {
		return nil
	}
	out := make(map[string]string, 4)
	if v := strings.TrimSpace(pod.Spec.PriorityClassName); v != "" {
		out[DimensionPriorityClassName] = v
	}
	if pod.Spec.RuntimeClassName != nil {
		if v := strings.TrimSpace(*pod.Spec.RuntimeClassName); v != "" {
			out[DimensionRuntimeClassName] = v
		}
	}
	if v := strings.TrimSpace(string(pod.Status.QOSClass)); v != "" {
		out[DimensionQOSClass] = v
	}
	if v := strings.TrimSpace(pod.Spec.NodeName); v != "" {
		out[DimensionNodeName] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ExtractPodDimensions collects configured label keys from Namespace, Pod, and Node
// with precedence: ResourceLabels / NodeLabels over NamespaceLabels.
func ExtractPodDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels, podLabels, nodeLabels map[string]string,
) map[string]string {
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels: nsLabels,
		NodeLabels:      nodeLabels,
		ResourceLabels:  podLabels,
	})
}

// ExtractPVCDimensions collects configured metadata from Namespace and PVC, plus
// intrinsic storage attributes (storageClassName and volumeMode) when present on the PVC.
func ExtractPVCDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels map[string]string,
	pvc *corev1.PersistentVolumeClaim,
) map[string]string {
	var resLabels, resAnn, extra map[string]string
	if pvc != nil {
		resLabels = pvc.Labels
		resAnn = pvc.Annotations
		extra = make(map[string]string, 2)
		if pvc.Spec.StorageClassName != nil {
			if scName := strings.TrimSpace(*pvc.Spec.StorageClassName); scName != "" {
				extra[DimensionStorageClass] = scName
			}
		}
		if pvc.Spec.VolumeMode != nil {
			if volMode := strings.TrimSpace(string(*pvc.Spec.VolumeMode)); volMode != "" {
				extra[DimensionVolumeMode] = volMode
			}
		}
	}
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:     nsLabels,
		ResourceLabels:      resLabels,
		ResourceAnnotations: resAnn,
		Extra:               extra,
	})
}

// ExtractServiceDimensions collects configured metadata from Namespace and Service,
// plus intrinsic loadBalancerClass when set on svc.
func ExtractServiceDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels map[string]string,
	svc *corev1.Service,
) map[string]string {
	var resLabels, resAnn, extra map[string]string
	if svc != nil {
		resLabels = svc.Labels
		resAnn = svc.Annotations
		if svc.Spec.LoadBalancerClass != nil {
			if lbClass := strings.TrimSpace(*svc.Spec.LoadBalancerClass); lbClass != "" {
				extra = map[string]string{DimensionLoadBalancerClass: lbClass}
			}
		}
	}
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:     nsLabels,
		ResourceLabels:      resLabels,
		ResourceAnnotations: resAnn,
		Extra:               extra,
	})
}

// ExtractVolumeSnapshotDimensions collects configured metadata from Namespace and VolumeSnapshot,
// plus intrinsic volumeSnapshotClassName when non-empty.
func ExtractVolumeSnapshotDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels, vsLabels, vsAnnotations map[string]string,
	volumeSnapshotClassName string,
) map[string]string {
	var extra map[string]string
	if cls := strings.TrimSpace(volumeSnapshotClassName); cls != "" {
		extra = map[string]string{DimensionVolumeSnapshotClass: cls}
	}
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:     nsLabels,
		ResourceLabels:      vsLabels,
		ResourceAnnotations: vsAnnotations,
		Extra:               extra,
	})
}

// ExtractNodeDimensions collects configured metadata from tenant Namespace (if any) and metered Node.
func ExtractNodeDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels map[string]string,
	node *corev1.Node,
) map[string]string {
	var nodeLabels, nodeAnn, builtins map[string]string
	if node != nil {
		nodeLabels = node.Labels
		nodeAnn = node.Annotations
		if node.Name != "" {
			builtins = map[string]string{DimensionNodeName: node.Name}
		}
	}
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:     nsLabels,
		NodeLabels:          nodeLabels,
		ResourceLabels:      nodeLabels,
		ResourceAnnotations: nodeAnn,
		BuiltinFields:       builtins,
	})
}

// ExtractResourceQuotaDimensions collects configured metadata from Namespace and ResourceQuota.
func ExtractResourceQuotaDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels map[string]string,
	rq *corev1.ResourceQuota,
) map[string]string {
	var resLabels, resAnn map[string]string
	if rq != nil {
		resLabels = rq.Labels
		resAnn = rq.Annotations
	}
	return ExtractDimensions(spec, DimensionSources{
		NamespaceLabels:     nsLabels,
		ResourceLabels:      resLabels,
		ResourceAnnotations: resAnn,
	})
}

func copySelectedKeys(dst, src map[string]string, keys []string, aliases map[string]string) {
	if len(src) == 0 || len(keys) == 0 {
		return
	}
	for _, k := range keys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		v := strings.TrimSpace(src[k])
		if v == "" {
			continue
		}
		setDimension(dst, resolveDimensionKey(k, aliases), v)
	}
}

func copyExtraKeys(dst, extra, aliases map[string]string) {
	if len(extra) == 0 {
		return
	}
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		v := strings.TrimSpace(extra[k])
		if v == "" {
			continue
		}
		setDimension(dst, resolveDimensionKey(trimmedKey, aliases), v)
	}
}

func resolveDimensionKey(key string, aliases map[string]string) string {
	if len(aliases) > 0 {
		if alias := strings.TrimSpace(aliases[key]); alias != "" {
			return alias
		}
	}
	return key
}

func setDimension(dst map[string]string, key, val string) {
	if key == "" || val == "" {
		return
	}
	if _, exists := dst[key]; !exists && len(dst) >= maxDimensionKeys {
		return
	}
	dst[key] = val
}
