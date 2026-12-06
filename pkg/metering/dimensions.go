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
)

// ExtractPodDimensions collects configured label keys from Namespace, Pod, and Node
// with precedence: ResourceLabels / NodeLabels over NamespaceLabels.
func ExtractPodDimensions(
	spec meteringv1alpha1.DimensionExtractorSpec,
	nsLabels, podLabels, nodeLabels map[string]string,
) map[string]string {
	out := make(map[string]string)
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
	out := make(map[string]string)
	copySelectedKeys(out, nsLabels, spec.NamespaceLabels)
	if pvc != nil {
		copySelectedKeys(out, pvc.Labels, spec.ResourceLabels)
		if pvc.Spec.StorageClassName != nil && strings.TrimSpace(*pvc.Spec.StorageClassName) != "" {
			out[DimensionStorageClass] = strings.TrimSpace(*pvc.Spec.StorageClassName)
		}
		if pvc.Spec.VolumeMode != nil && string(*pvc.Spec.VolumeMode) != "" {
			out[DimensionVolumeMode] = string(*pvc.Spec.VolumeMode)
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
		if v := strings.TrimSpace(src[k]); v != "" {
			dst[k] = v
		}
	}
}
