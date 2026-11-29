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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestSliceWindowsUTC(t *testing.T) {
	start := time.Date(2026, 11, 29, 10, 15, 0, 0, time.UTC)
	now := time.Date(2026, 11, 29, 12, 30, 0, 0, time.UTC)

	windows := SliceWindows(start, nil, now, time.Hour)
	if len(windows) != 3 {
		t.Fatalf("len(windows) = %d, want 3: %+v", len(windows), windows)
	}
	if !windows[0].Closed || !windows[1].Closed || windows[2].Closed {
		t.Fatalf("unexpected closed flags: %+v", windows)
	}
	wantRanges := [][2]time.Time{
		{start, time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC)},
		{time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC), time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)},
		{time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), now},
	}
	for i, w := range windows {
		if !w.Start.Equal(wantRanges[i][0]) || !w.End.Equal(wantRanges[i][1]) {
			t.Errorf("window[%d] = [%v, %v), want [%v, %v)", i, w.Start, w.End, wantRanges[i][0], wantRanges[i][1])
		}
	}

	end := time.Date(2026, 11, 29, 11, 40, 0, 0, time.UTC)
	closedWindows := SliceWindows(start, &end, now, time.Hour)
	if len(closedWindows) != 2 || !closedWindows[0].Closed || !closedWindows[1].Closed {
		t.Fatalf("terminated resource windows = %+v, want 2 closed windows", closedWindows)
	}
}

func TestWindowRecordNameLengthAndDeterminism(t *testing.T) {
	ws := time.Date(2026, 11, 29, 10, 15, 0, 0, time.UTC)
	short := WindowRecordName("meter-a", "Pod", "team-alpha", "worker-0", ws)
	if short != "meter-a-pod-team-alpha-worker-0-202611291015" {
		t.Errorf("short name = %q", short)
	}

	longA := WindowRecordName(
		"very-long-meter-name", "PersistentVolumeClaim",
		"very-long-workspace-namespace", "extremely-long-claim-name-alpha", ws,
	)
	longB := WindowRecordName(
		"very-long-meter-name", "PersistentVolumeClaim",
		"very-long-workspace-namespace", "extremely-long-claim-name-beta", ws,
	)
	if len(longA) > maxRecordNameLength || len(longB) > maxRecordNameLength {
		t.Errorf("record names exceed 63 chars: %d, %d", len(longA), len(longB))
	}
	if !strings.HasSuffix(longA, "-202611291015") || longA == longB {
		t.Errorf("unexpected truncated names: %q vs %q", longA, longB)
	}
}

func TestEffectivePodResourcesKEP753(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	spec := &corev1.PodSpec{
		InitContainers: []corev1.Container{
			{
				Name:          "sidecar-proxy",
				RestartPolicy: &always,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
				},
			},
			{
				Name: "heavy-init",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("4"),
					},
				},
			},
		},
		Containers: []corev1.Container{
			{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
						"nvidia.com/gpu":      resource.MustParse("4"),
						"rdma/hca":            resource.MustParse("1"),
					},
				},
			},
		},
	}
	got := EffectivePodResources(spec)
	if got.CPUMilli != 4500 {
		t.Errorf("CPUMilli = %d, want 4500 (500m sidecar + 4000m init peak)", got.CPUMilli)
	}
	if got.GPUs != 4 {
		t.Errorf("GPUs = %d, want 4", got.GPUs)
	}
	if got.RDMA != 1 {
		t.Errorf("RDMA = %d, want 1", got.RDMA)
	}
}

func TestExtractDimensions(t *testing.T) {
	dims := ExtractDimensions(
		map[string]string{
			LabelWorkspaceName: "ws-ml",
			LabelInstanceType:  "gpu.h100.8x",
			LabelProvisioning:  "Spot",
			LabelGPUProduct:    "NVIDIA-H100-80GB",
			"cost-center":      "rd-42",
		},
		map[string]string{
			LabelWorkspaceName: "ns-ws-fallback",
			LabelQueueClass:    "OnDemand",
			"org":              "ai-infra",
		},
		"team-ns",
		[]string{"org", "cost-center", "missing"},
	)
	if dims.Workspace != "ws-ml" || dims.InstanceType != "gpu.h100.8x" ||
		dims.ProvisioningTier != "Spot" || dims.GPUModel != "NVIDIA-H100-80GB" {
		t.Fatalf("unexpected dims: %+v", dims)
	}
	if dims.Labels["org"] != "ai-infra" || dims.Labels["cost-center"] != "rd-42" || len(dims.Labels) != 2 {
		t.Fatalf("unexpected external labels: %+v", dims.Labels)
	}
}
