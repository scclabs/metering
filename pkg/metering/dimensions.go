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
	"strings"

	corev1 "k8s.io/api/core/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	// DimensionStorageClass records the PVC StorageClassName automatically for storage metering.
	DimensionStorageClass = "storageClassName"
	// DimensionVolumeMode records the PVC VolumeMode (Filesystem/Block) automatically.
	DimensionVolumeMode = "volumeMode"

	maxDimensionKeys = 64
)

// ExtractPodDimensions collects configured label keys from Namespace, Pod, and Node
// with precedence: ResourceLabels / NodeLabels over NamespaceLabels.
func ExtractPodDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels, podLabels, nodeLabels map[string]string,
) map[string]string {
	if len(spec.NamespaceLabels) == 0 && len(spec.NodeLabels) == 0 && len(spec.ResourceLabels) == 0 {
		return nil
	}
	capHint := min(len(spec.NamespaceLabels)+len(spec.NodeLabels)+len(spec.ResourceLabels), maxDimensionKeys)
	out := make(map[string]string, capHint)
	copySelectedKeys(out, nsLabels, spec.NamespaceLabels)
	copySelectedKeys(out, nodeLabels, spec.NodeLabels)
	copySelectedKeys(out, podLabels, spec.ResourceLabels)
	if len(out) == 0 {
		return nil
	}
	return out
}

// ExtractPVCDimensions collects configured label keys from Namespace and PVC, plus
// intrinsic storage attributes (storageClassName and volumeMode) when present on the PVC.
func ExtractPVCDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels map[string]string,
	pvc *corev1.PersistentVolumeClaim,
) map[string]string {
	var scName, volMode string
	if pvc != nil {
		if pvc.Spec.StorageClassName != nil {
			scName = strings.TrimSpace(*pvc.Spec.StorageClassName)
		}
		if pvc.Spec.VolumeMode != nil {
			volMode = string(*pvc.Spec.VolumeMode)
		}
	}
	if len(spec.NamespaceLabels) == 0 && len(spec.ResourceLabels) == 0 && scName == "" && volMode == "" {
		return nil
	}
	capHint := min(len(spec.NamespaceLabels)+len(spec.ResourceLabels)+2, maxDimensionKeys)
	out := make(map[string]string, capHint)
	copySelectedKeys(out, nsLabels, spec.NamespaceLabels)
	if pvc != nil {
		copySelectedKeys(out, pvc.Labels, spec.ResourceLabels)
		if scName != "" && len(out) < maxDimensionKeys {
			out[DimensionStorageClass] = scName
		}
		if volMode != "" && len(out) < maxDimensionKeys {
			out[DimensionVolumeMode] = volMode
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func copySelectedKeys(dst, src map[string]string, keys []string) {
	if len(src) == 0 || len(keys) == 0 {
		return
	}
	for _, k := range keys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if _, exists := dst[k]; !exists && len(dst) >= maxDimensionKeys {
			break
		}
		if v := strings.TrimSpace(src[k]); v != "" {
			dst[k] = v
		}
	}
}
