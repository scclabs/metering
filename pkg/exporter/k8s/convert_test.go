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

package k8s

import (
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	testClusterName     = "prod-cluster"
	testNamespace       = "team-a"
	testMeterRef        = "cluster-meter"
	testKindPod         = "Pod"
	testKindDeploy      = "Deployment"
	testAppsV1          = "apps/v1"
	testCoreV1          = "v1"
	testPodName         = "trainer-0"
	testDeployName      = "llm-trainer"
	testGPUKey          = "nvidia.com/gpu"
	testRDMAKey         = "rdma/hca"
	convFallbackCluster = "fallback-cluster"
	convUsageUID        = "uid-rusage-conv-001"
	convSummaryUID      = "uid-rusummary-conv-001"
	convUsageName       = "cluster-meter-pod-trainer-0-conv-202612071000"
	convSummaryName     = "cluster-meter-summary-conv-20261207"
	convReqCPUKey       = "cpu"
	convReqMemKey       = "memory"
	convDimOrgKey       = "org"
	convDimOrgVal       = "ai-lab"
	convDimTierKey      = "tier"
	convDimTierVal      = "gpu"
	convDeployUID       = "uid-deploy-conv-001"
	convPodUID          = "uid-pod-conv-001"
	convRSKind          = "ReplicaSet"
	convRSName          = "llm-trainer-conv-rs"
	convRSUID           = "uid-rs-conv-001"
	convCPUReqVal       = "500m"
)

func sampleCRDResourceUsage() *meteringv1alpha1.ResourceUsage {
	tzPlus8 := time.FixedZone("UTC+8", 8*3600)
	wStart := time.Date(2026, 12, 7, 18, 0, 0, 0, tzPlus8)
	wEnd := time.Date(2026, 12, 7, 19, 0, 0, 0, tzPlus8)
	aStart := metav1.NewTime(wStart.Add(5 * time.Minute))
	aEnd := metav1.NewTime(wEnd)
	exportedAt := metav1.NewTime(wEnd.Add(15 * time.Second))

	return &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			UID: types.UID(convUsageUID), Name: convUsageName, Namespace: testNamespace,
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef: testMeterRef, ClusterName: testClusterName,
			ResourceRef: meteringv1alpha1.ObjectReference{
				APIVersion: testCoreV1, Kind: testKindPod, Name: testPodName, UID: convPodUID,
			},
			WorkloadRef: meteringv1alpha1.ObjectReference{
				APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: convDeployUID,
			},
			OwnerChain: []meteringv1alpha1.ObjectReference{
				{APIVersion: testAppsV1, Kind: convRSKind, Name: convRSName, UID: convRSUID},
				{APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: convDeployUID},
			},
			WindowStart: metav1.NewTime(wStart),
			WindowEnd:   metav1.NewTime(wEnd),
		},
		Status: meteringv1alpha1.ResourceUsageStatus{
			ActiveRange: &meteringv1alpha1.ActiveTimeRange{
				StartTime: aStart, EndTime: &aEnd, LastSampleTime: aEnd,
			},
			ActiveSeconds: 3300,
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse(convCPUReqVal),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceStorage:          resource.MustParse("10Gi"),
				corev1.ResourceName(testGPUKey): resource.MustParse("2"),
			},
			Usage: meteringv1alpha1.UsageQuantities{
				CPUMilliCoreSeconds:         3600000,
				MemoryByteSeconds:           2 * 1073741824 * 3600,
				EphemeralStorageByteSeconds: 1073741824 * 1800,
				StorageByteSeconds:          10 * 1073741824 * 3600,
				SnapshotStorageByteSeconds:  5 * 1073741824 * 3600,
				ExtendedSeconds:             map[string]int64{testGPUKey: 7200, testRDMAKey: 3600},
			},
			Dimensions:         map[string]string{convDimOrgKey: convDimOrgVal, convDimTierKey: convDimTierVal},
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{WindowClosed: true, ExportedAt: &exportedAt},
		},
	}
}

func sampleCRDUsageSummary() *meteringv1alpha1.ResourceUsageSummary {
	wStart := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	wEnd := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	exportedAt := metav1.NewTime(wEnd.Add(30 * time.Second))

	return &meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{
			UID: types.UID(convSummaryUID), Name: convSummaryName, Namespace: testNamespace,
		},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef: testMeterRef, ClusterName: testClusterName,
			WindowStart: metav1.NewTime(wStart), WindowEnd: metav1.NewTime(wEnd),
			GroupBy: []meteringv1alpha1.RollupGroupBy{
				meteringv1alpha1.RollupGroupByWorkload, meteringv1alpha1.RollupGroupByResourceKind,
			},
			WorkloadRef: &meteringv1alpha1.ObjectReference{
				APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: "uid-deploy-sum-001",
			},
			ResourceKind: meteringv1alpha1.MeteredKindVolumeSnapshot,
			Dimensions:   map[string]string{convDimOrgKey: convDimOrgVal, convDimTierKey: convDimTierVal},
		},
		Status: meteringv1alpha1.ResourceUsageSummaryStatus{
			RecordCount: 24, ActiveSeconds: 86400,
			Usage: meteringv1alpha1.UsageQuantities{
				CPUMilliCoreSeconds:         36000000,
				MemoryByteSeconds:           4 * 1073741824 * 3600,
				EphemeralStorageByteSeconds: 2 * 1073741824 * 3600,
				StorageByteSeconds:          20 * 1073741824 * 3600,
				SnapshotStorageByteSeconds:  15 * 1073741824 * 3600,
				ExtendedSeconds:             map[string]int64{testGPUKey: 14400},
			},
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{WindowClosed: true, ExportedAt: &exportedAt},
		},
	}
}

func TestFromResourceUsageFullMapping(t *testing.T) {
	u := sampleCRDResourceUsage()
	rec := FromResourceUsage(u, convFallbackCluster)
	if rec.RecordType != exporter.RecordTypeUsage || rec.UID != convUsageUID || rec.Name != convUsageName {
		t.Fatalf("unexpected identity: %+v", rec)
	}
	wantChain := []exporter.ObjectReference{
		{APIVersion: testAppsV1, Kind: convRSKind, Name: convRSName, UID: convRSUID},
		{APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: convDeployUID},
	}
	if !slices.Equal(rec.OwnerChain, wantChain) {
		t.Fatalf("OwnerChain = %+v, want %+v", rec.OwnerChain, wantChain)
	}
	wantWinStart := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	if !rec.WindowStart.Equal(wantWinStart) || rec.WindowStart.Location() != time.UTC {
		t.Fatalf("WindowStart = %v, want %v UTC", rec.WindowStart, wantWinStart)
	}
	wantReqs := map[string]string{
		convReqCPUKey: convCPUReqVal, convReqMemKey: "2Gi",
		string(corev1.ResourceStorage): "10Gi", testGPUKey: "2",
	}
	if !maps.Equal(rec.Requests, wantReqs) {
		t.Fatalf("Requests = %v, want %v", rec.Requests, wantReqs)
	}
	if !maps.Equal(rec.Dimensions, u.Status.Dimensions) {
		t.Fatalf("Dimensions = %v, want %v", rec.Dimensions, u.Status.Dimensions)
	}
}

func TestFromResourceUsageFallbackCloningAndNil(t *testing.T) {
	u := sampleCRDResourceUsage()
	u.Spec.ClusterName = "   "
	u.Spec.OwnerChain = nil
	u.Status.ActiveRange = nil
	u.Status.Requests = nil
	u.Status.ExportedAt = nil

	rec := FromResourceUsage(u, "  "+convFallbackCluster+" ")
	if rec.ClusterName != convFallbackCluster {
		t.Fatalf("ClusterName = %q, want %q", rec.ClusterName, convFallbackCluster)
	}
	rec.Dimensions[convDimOrgKey] = "mutated"
	rec.Usage.ExtendedSeconds[testGPUKey] = 999999
	if u.Status.Dimensions[convDimOrgKey] != convDimOrgVal || u.Status.Usage.ExtendedSeconds[testGPUKey] != 7200 {
		t.Fatalf("source maps mutated")
	}
	nilRec := FromResourceUsage(nil, convFallbackCluster)
	if nilRec.RecordType != exporter.RecordTypeUsage ||
		nilRec.ClusterName != convFallbackCluster || nilRec.ExportedAt.IsZero() {
		t.Fatalf("unexpected nil record: %+v", nilRec)
	}
}

func TestFromResourceUsageSummaryMappingAndNil(t *testing.T) {
	s := sampleCRDUsageSummary()
	rec := FromResourceUsageSummary(s, convFallbackCluster)
	if rec.RecordType != exporter.RecordTypeSummary || rec.UID != convSummaryUID || rec.RecordCount != 24 {
		t.Fatalf("unexpected summary record: %+v", rec)
	}
	if rec.ResourceRef.Kind != string(meteringv1alpha1.MeteredKindVolumeSnapshot) {
		t.Fatalf("ResourceRef.Kind = %q, want VolumeSnapshot", rec.ResourceRef.Kind)
	}
	rec.Dimensions[convDimTierKey] = "mutated"
	if s.Spec.Dimensions[convDimTierKey] != convDimTierVal {
		t.Fatalf("source summary Dimensions mutated")
	}
	nilRec := FromResourceUsageSummary(nil, convFallbackCluster)
	if nilRec.RecordType != exporter.RecordTypeSummary || nilRec.ClusterName != convFallbackCluster {
		t.Fatalf("unexpected nil summary: %+v", nilRec)
	}
}

func TestFromResourceUsageSummaryPreservesEmptyDimensionValue(t *testing.T) {
	s := sampleCRDUsageSummary()
	s.Spec.Dimensions = nil
	s.Spec.GroupByDimensions = map[string]string{convDimOrgKey: "", convDimTierKey: convDimTierVal}

	rec := FromResourceUsageSummary(s, convFallbackCluster)
	val, exists := rec.Dimensions[convDimOrgKey]
	if !exists || val != "" {
		t.Fatalf("expected empty dimension key %q to be preserved, got map=%v", convDimOrgKey, rec.Dimensions)
	}
	if rec.Dimensions[convDimTierKey] != convDimTierVal {
		t.Fatalf("expected %q=%q, got %v", convDimTierKey, convDimTierVal, rec.Dimensions)
	}
}
