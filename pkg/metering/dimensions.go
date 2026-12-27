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
	// DimensionGatewayClass records the Gateway gatewayClassName automatically.
	DimensionGatewayClass = "gatewayClassName"
	// DimensionPriorityClassName is the built-in Pod priorityClassName dimension key.
	DimensionPriorityClassName = "priorityClassName"
	// DimensionRuntimeClassName is the built-in Pod runtimeClassName dimension key.
	DimensionRuntimeClassName = "runtimeClassName"
	// DimensionQOSClass is the built-in Pod qosClass dimension key.
	DimensionQOSClass = "qosClass"
	// DimensionNodeName is the built-in Pod/Node nodeName dimension key.
	DimensionNodeName = "nodeName"
	// DimensionSchedulerName is the built-in Pod schedulerName dimension key.
	DimensionSchedulerName = "schedulerName"
	// DimensionServiceAccountName is the built-in Pod serviceAccountName dimension key.
	DimensionServiceAccountName = "serviceAccountName"
	// DimensionTopologyZone is the built-in standard Kubernetes topology zone dimension key.
	DimensionTopologyZone = "topologyZone"
	// DimensionTopologyRegion is the built-in standard Kubernetes topology region dimension key.
	DimensionTopologyRegion = "topologyRegion"
	// DimensionInstanceType is the built-in standard Kubernetes node instance-type dimension key.
	DimensionInstanceType = "instanceType"
	// DimensionArch is the built-in standard Kubernetes node architecture dimension key.
	DimensionArch = "arch"
	// DimensionDRADeviceClasses is the built-in Pod DRA DeviceClassName list dimension key.
	DimensionDRADeviceClasses = "draDeviceClasses"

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
// (priorityClassName, runtimeClassName, qosClass, nodeName, schedulerName, serviceAccountName).
func ExtractPodBuiltinFields(pod *corev1.Pod) map[string]string {
	if pod == nil {
		return nil
	}
	out := make(map[string]string, 6)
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
	if v := strings.TrimSpace(pod.Spec.SchedulerName); v != "" {
		out[DimensionSchedulerName] = v
	}
	if v := strings.TrimSpace(pod.Spec.ServiceAccountName); v != "" {
		out[DimensionServiceAccountName] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// AppendNodeTopologyBuiltinFields populates standard Kubernetes node topology built-in fields
// (topologyZone, topologyRegion, instanceType, arch) from node labels.
func AppendNodeTopologyBuiltinFields(dst map[string]string, nodeLabels map[string]string) map[string]string {
	if len(nodeLabels) == 0 {
		return dst
	}
	mappings := [][2]string{
		{"topology.kubernetes.io/zone", DimensionTopologyZone},
		{"topology.kubernetes.io/region", DimensionTopologyRegion},
		{"node.kubernetes.io/instance-type", DimensionInstanceType},
		{"kubernetes.io/arch", DimensionArch},
	}
	for _, pair := range mappings {
		if v := strings.TrimSpace(nodeLabels[pair[0]]); v != "" {
			if dst == nil {
				dst = make(map[string]string, 4)
			}
			dst[pair[1]] = v
		}
	}
	return dst
}

// NeedsNodeLabels reports whether the dimension extractor references any node label or
// node-derived built-in topology field (topologyZone, topologyRegion, instanceType, arch).
func NeedsNodeLabels(spec meteringv1alpha1.DimensionExtractorSpec) bool {
	if len(spec.NodeLabels) > 0 {
		return true
	}
	for _, f := range spec.BuiltinFields {
		switch strings.TrimSpace(f) {
		case DimensionTopologyZone, DimensionTopologyRegion, DimensionInstanceType, DimensionArch:
			return true
		}
	}
	return false
}

// AppendDRABuiltinFields populates the draDeviceClasses built-in field from resolved DRA claims.
func AppendDRABuiltinFields(dst map[string]string, claims []DRAClaimAllocation) map[string]string {
	if len(claims) == 0 {
		return dst
	}
	classes := make([]string, 0, len(claims))
	for _, c := range claims {
		if name := strings.TrimSpace(c.DeviceClassName); name != "" {
			classes = append(classes, name)
		}
	}
	if len(classes) == 0 {
		return dst
	}
	slices.Sort(classes)
	classes = slices.Compact(classes)
	if dst == nil {
		dst = make(map[string]string, 1)
	}
	dst[DimensionDRADeviceClasses] = strings.Join(classes, ",")
	return dst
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
	if key == "" || val == "" || len(val) > maxAnnotationBytes {
		return
	}
	if _, exists := dst[key]; !exists && len(dst) >= maxDimensionKeys {
		return
	}
	dst[key] = val
}
