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

package exporter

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
)

const (
	convArchiveNS       = "metering-archive"
	convFallbackCluster = "fallback-cluster"
	convBearerToken     = "bearer-secret-token"
	convHMACSecret      = "hmac-secret-key"
	convWebhookURL      = "https://ingest.example.com/v1/usage"
	convSecretNS        = "metering-system"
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
	convHeaderEnv       = "X-Env"
)

func sampleCRDResourceUsage() *meteringv1alpha1.ResourceUsage {
	tzPlus8 := time.FixedZone("UTC+8", 8*3600)
	wStart := time.Date(2026, 12, 7, 18, 0, 0, 0, tzPlus8) // 10:00:00Z
	wEnd := time.Date(2026, 12, 7, 19, 0, 0, 0, tzPlus8)   // 11:00:00Z
	aStart := metav1.NewTime(wStart.Add(5 * time.Minute))
	aEnd := metav1.NewTime(wEnd)
	exportedAt := metav1.NewTime(wEnd.Add(15 * time.Second))

	return &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			UID:       types.UID(convUsageUID),
			Name:      convUsageName,
			Namespace: testNamespace,
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef:    testMeterRef,
			ClusterName: testClusterName,
			ResourceRef: meteringv1alpha1.ObjectReference{
				APIVersion: testCoreV1,
				Kind:       testKindPod,
				Name:       testPodName,
				UID:        convPodUID,
			},
			WorkloadRef: meteringv1alpha1.ObjectReference{
				APIVersion: testAppsV1,
				Kind:       testKindDeploy,
				Name:       testDeployName,
				UID:        convDeployUID,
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
				StartTime:      aStart,
				EndTime:        &aEnd,
				LastSampleTime: aEnd,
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
				ExtendedSeconds: map[string]int64{
					testGPUKey:  7200,
					testRDMAKey: 3600,
				},
			},
			Dimensions: map[string]string{
				convDimOrgKey:  convDimOrgVal,
				convDimTierKey: convDimTierVal,
			},
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{
				WindowClosed: true,
				ExportedAt:   &exportedAt,
			},
		},
	}
}

func sampleCRDUsageSummary() *meteringv1alpha1.ResourceUsageSummary {
	wStart := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	wEnd := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	exportedAt := metav1.NewTime(wEnd.Add(30 * time.Second))

	return &meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{
			UID:       types.UID(convSummaryUID),
			Name:      convSummaryName,
			Namespace: testNamespace,
		},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef:    testMeterRef,
			ClusterName: testClusterName,
			WindowStart: metav1.NewTime(wStart),
			WindowEnd:   metav1.NewTime(wEnd),
			GroupBy: []meteringv1alpha1.RollupGroupBy{
				meteringv1alpha1.RollupGroupByWorkload,
				meteringv1alpha1.RollupGroupByResourceKind,
			},
			WorkloadRef: &meteringv1alpha1.ObjectReference{
				APIVersion: testAppsV1,
				Kind:       testKindDeploy,
				Name:       testDeployName,
				UID:        "uid-deploy-sum-001",
			},
			ResourceKind: meteringv1alpha1.MeteredKindVolumeSnapshot,
			Dimensions: map[string]string{
				convDimOrgKey:  convDimOrgVal,
				convDimTierKey: convDimTierVal,
			},
		},
		Status: meteringv1alpha1.ResourceUsageSummaryStatus{
			RecordCount:   24,
			ActiveSeconds: 86400,
			Usage: meteringv1alpha1.UsageQuantities{
				CPUMilliCoreSeconds:         36000000,
				MemoryByteSeconds:           4 * 1073741824 * 3600,
				EphemeralStorageByteSeconds: 2 * 1073741824 * 3600,
				StorageByteSeconds:          20 * 1073741824 * 3600,
				SnapshotStorageByteSeconds:  15 * 1073741824 * 3600,
				ExtendedSeconds: map[string]int64{
					testGPUKey: 14400,
				},
			},
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{
				WindowClosed: true,
				ExportedAt:   &exportedAt,
			},
		},
	}
}

func assertObjectRefEqual(t *testing.T, label string, got, want ObjectReference) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %+v, want %+v", label, got, want)
	}
}

func assertUsageIdentityAndRefs(t *testing.T, rec ExportRecord) {
	t.Helper()
	if rec.RecordType != RecordTypeUsage {
		t.Errorf("RecordType = %q, want %q", rec.RecordType, RecordTypeUsage)
	}
	if rec.UID != convUsageUID || rec.Name != convUsageName {
		t.Errorf("identity mismatch: UID=%q Name=%q", rec.UID, rec.Name)
	}
	if rec.Namespace != testNamespace {
		t.Errorf("Namespace = %q, want %q", rec.Namespace, testNamespace)
	}
	if rec.ClusterName != testClusterName || rec.MeterRef != testMeterRef {
		t.Errorf("cluster/meter = (%q, %q), want (%q, %q)",
			rec.ClusterName, rec.MeterRef, testClusterName, testMeterRef)
	}
	assertObjectRefEqual(t, "ResourceRef", rec.ResourceRef, ObjectReference{
		APIVersion: testCoreV1,
		Kind:       testKindPod,
		Name:       testPodName,
		UID:        convPodUID,
	})
	assertObjectRefEqual(t, "WorkloadRef", rec.WorkloadRef, ObjectReference{
		APIVersion: testAppsV1,
		Kind:       testKindDeploy,
		Name:       testDeployName,
		UID:        convDeployUID,
	})

	wantChain := []ObjectReference{
		{APIVersion: testAppsV1, Kind: convRSKind, Name: convRSName, UID: convRSUID},
		{APIVersion: testAppsV1, Kind: testKindDeploy, Name: testDeployName, UID: convDeployUID},
	}
	if !slices.Equal(rec.OwnerChain, wantChain) {
		t.Errorf("OwnerChain = %+v, want %+v", rec.OwnerChain, wantChain)
	}
}

func assertUsageTimes(t *testing.T, rec ExportRecord) {
	t.Helper()
	wantWinStart := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	wantWinEnd := time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC)
	if !rec.WindowStart.Equal(wantWinStart) || rec.WindowStart.Location() != time.UTC {
		t.Errorf("WindowStart = %v (%v), want %v UTC", rec.WindowStart, rec.WindowStart.Location(), wantWinStart)
	}
	if !rec.WindowEnd.Equal(wantWinEnd) || rec.WindowEnd.Location() != time.UTC {
		t.Errorf("WindowEnd = %v (%v), want %v UTC", rec.WindowEnd, rec.WindowEnd.Location(), wantWinEnd)
	}

	wantActiveStart := wantWinStart.Add(5 * time.Minute)
	if rec.ActiveStart == nil || !rec.ActiveStart.Equal(wantActiveStart) ||
		rec.ActiveStart.Location() != time.UTC {
		t.Errorf("ActiveStart = %v, want %v UTC", rec.ActiveStart, wantActiveStart)
	}
	if rec.ActiveEnd == nil || !rec.ActiveEnd.Equal(wantWinEnd) || rec.ActiveEnd.Location() != time.UTC {
		t.Errorf("ActiveEnd = %v, want %v UTC", rec.ActiveEnd, wantWinEnd)
	}
	wantExportedAt := wantWinEnd.Add(15 * time.Second)
	if !rec.ExportedAt.Equal(wantExportedAt) || rec.ExportedAt.Location() != time.UTC {
		t.Errorf("ExportedAt = %v, want %v UTC", rec.ExportedAt, wantExportedAt)
	}
}

func assertUsageQuantitiesAndMaps(t *testing.T, rec ExportRecord, u *meteringv1alpha1.ResourceUsage) {
	t.Helper()
	if rec.ActiveSeconds != 3300 {
		t.Errorf("ActiveSeconds = %d, want 3300", rec.ActiveSeconds)
	}

	wantReqs := map[string]string{
		convReqCPUKey:                  convCPUReqVal,
		convReqMemKey:                  "2Gi",
		string(corev1.ResourceStorage): "10Gi",
		testGPUKey:                     "2",
	}
	if !maps.Equal(rec.Requests, wantReqs) {
		t.Errorf("Requests = %v, want %v", rec.Requests, wantReqs)
	}
	if rec.Usage.SnapshotStorageByteSeconds != 5*1073741824*3600 {
		t.Errorf("SnapshotStorageByteSeconds = %d, want %d",
			rec.Usage.SnapshotStorageByteSeconds, int64(5*1073741824*3600))
	}
	if rec.Usage.CPUMilliCoreSeconds != 3600000 ||
		rec.Usage.MemoryByteSeconds != 2*1073741824*3600 ||
		rec.Usage.EphemeralStorageByteSeconds != 1073741824*1800 ||
		rec.Usage.StorageByteSeconds != 10*1073741824*3600 {
		t.Errorf("unexpected Usage standard fields: %+v", rec.Usage)
	}
	if !maps.Equal(rec.Usage.ExtendedSeconds, u.Status.Usage.ExtendedSeconds) {
		t.Errorf("ExtendedSeconds = %v, want %v", rec.Usage.ExtendedSeconds, u.Status.Usage.ExtendedSeconds)
	}
	if !maps.Equal(rec.Dimensions, u.Status.Dimensions) {
		t.Errorf("Dimensions = %v, want %v", rec.Dimensions, u.Status.Dimensions)
	}
}

func TestFromResourceUsageFullMapping(t *testing.T) {
	u := sampleCRDResourceUsage()
	rec := FromResourceUsage(u, convFallbackCluster)
	assertUsageIdentityAndRefs(t, rec)
	assertUsageTimes(t, rec)
	assertUsageQuantitiesAndMaps(t, rec, u)
}

func TestFromResourceUsageFallbackAndCloning(t *testing.T) {
	u := sampleCRDResourceUsage()
	u.Spec.ClusterName = "   "
	u.Spec.OwnerChain = nil
	u.Status.ActiveRange = nil
	u.Status.Requests = nil
	u.Status.ExportedAt = nil

	before := time.Now().UTC().Add(-time.Second)
	rec := FromResourceUsage(u, "  "+convFallbackCluster+" ")
	after := time.Now().UTC().Add(time.Second)

	if rec.ClusterName != convFallbackCluster {
		t.Errorf("ClusterName = %q, want %q", rec.ClusterName, convFallbackCluster)
	}
	if rec.OwnerChain != nil || rec.ActiveStart != nil || rec.ActiveEnd != nil || rec.Requests != nil {
		t.Errorf("expected nil optional fields, got chain=%v start=%v end=%v reqs=%v",
			rec.OwnerChain, rec.ActiveStart, rec.ActiveEnd, rec.Requests)
	}
	if rec.ExportedAt.Before(before) || rec.ExportedAt.After(after) || rec.ExportedAt.Location() != time.UTC {
		t.Errorf("ExportedAt = %v not within [%v, %v] UTC", rec.ExportedAt, before, after)
	}

	rec.Dimensions[convDimOrgKey] = "mutated"
	rec.Usage.ExtendedSeconds[testGPUKey] = 999999
	if u.Status.Dimensions[convDimOrgKey] != convDimOrgVal {
		t.Errorf("source Dimensions mutated: got %q", u.Status.Dimensions[convDimOrgKey])
	}
	if u.Status.Usage.ExtendedSeconds[testGPUKey] != 7200 {
		t.Errorf("source ExtendedSeconds mutated: got %d", u.Status.Usage.ExtendedSeconds[testGPUKey])
	}
}

func TestFromResourceUsageNil(t *testing.T) {
	rec := FromResourceUsage(nil, convFallbackCluster)
	if rec.RecordType != RecordTypeUsage || rec.ClusterName != convFallbackCluster || rec.ExportedAt.IsZero() {
		t.Fatalf("unexpected ExportRecord for nil input: %+v", rec)
	}
}

func assertSummaryUsageAndIsolation(
	t *testing.T,
	rec ExportRecord,
	s *meteringv1alpha1.ResourceUsageSummary,
) {
	t.Helper()
	if rec.Usage.CPUMilliCoreSeconds != 36000000 ||
		rec.Usage.MemoryByteSeconds != 4*1073741824*3600 ||
		rec.Usage.EphemeralStorageByteSeconds != 2*1073741824*3600 ||
		rec.Usage.StorageByteSeconds != 20*1073741824*3600 ||
		rec.Usage.SnapshotStorageByteSeconds != 15*1073741824*3600 {
		t.Errorf("unexpected summary Usage: %+v", rec.Usage)
	}
	if !maps.Equal(rec.Usage.ExtendedSeconds, s.Status.Usage.ExtendedSeconds) {
		t.Errorf("ExtendedSeconds = %v, want %v", rec.Usage.ExtendedSeconds, s.Status.Usage.ExtendedSeconds)
	}
	if !maps.Equal(rec.Dimensions, s.Spec.Dimensions) {
		t.Errorf("Dimensions = %v, want %v", rec.Dimensions, s.Spec.Dimensions)
	}

	rec.Dimensions[convDimTierKey] = "changed"
	rec.Usage.ExtendedSeconds[testGPUKey] = 0
	if s.Spec.Dimensions[convDimTierKey] != convDimTierVal || s.Status.Usage.ExtendedSeconds[testGPUKey] != 14400 {
		t.Errorf("source summary maps mutated")
	}
}

func TestFromResourceUsageSummaryFullMapping(t *testing.T) {
	s := sampleCRDUsageSummary()
	rec := FromResourceUsageSummary(s, convFallbackCluster)

	if rec.RecordType != RecordTypeSummary {
		t.Errorf("RecordType = %q, want %q", rec.RecordType, RecordTypeSummary)
	}
	if rec.UID != convSummaryUID || rec.Name != convSummaryName || rec.Namespace != testNamespace {
		t.Errorf("identity mismatch: UID=%q Name=%q NS=%q", rec.UID, rec.Name, rec.Namespace)
	}
	if rec.ClusterName != testClusterName || rec.MeterRef != testMeterRef {
		t.Errorf("cluster/meter = (%q, %q), want (%q, %q)",
			rec.ClusterName, rec.MeterRef, testClusterName, testMeterRef)
	}
	assertObjectRefEqual(t, "SummaryWorkloadRef", rec.WorkloadRef, ObjectReference{
		APIVersion: testAppsV1,
		Kind:       testKindDeploy,
		Name:       testDeployName,
		UID:        "uid-deploy-sum-001",
	})
	if rec.ResourceRef.Kind != string(meteringv1alpha1.MeteredKindVolumeSnapshot) {
		t.Errorf("ResourceRef.Kind = %q, want VolumeSnapshot", rec.ResourceRef.Kind)
	}
	if rec.RecordCount != 24 || rec.ActiveSeconds != 86400 {
		t.Errorf("RecordCount=%d ActiveSeconds=%d, want 24/86400", rec.RecordCount, rec.ActiveSeconds)
	}
	assertSummaryUsageAndIsolation(t, rec, s)
}

func TestFromResourceUsageSummaryFallbackAndNil(t *testing.T) {
	s := sampleCRDUsageSummary()
	s.Spec.ClusterName = ""
	s.Spec.WorkloadRef = nil
	s.Spec.ResourceKind = ""
	s.Status.ExportedAt = nil

	before := time.Now().UTC().Add(-time.Second)
	rec := FromResourceUsageSummary(s, convFallbackCluster)
	after := time.Now().UTC().Add(time.Second)

	if rec.ClusterName != convFallbackCluster {
		t.Errorf("ClusterName = %q, want %q", rec.ClusterName, convFallbackCluster)
	}
	if rec.WorkloadRef != (ObjectReference{}) || rec.ResourceRef != (ObjectReference{}) {
		t.Errorf("expected zero WorkloadRef/ResourceRef, got %+v / %+v", rec.WorkloadRef, rec.ResourceRef)
	}
	if rec.ExportedAt.Before(before) || rec.ExportedAt.After(after) || rec.ExportedAt.Location() != time.UTC {
		t.Errorf("ExportedAt = %v not within [%v, %v] UTC", rec.ExportedAt, before, after)
	}

	nilRec := FromResourceUsageSummary(nil, convFallbackCluster)
	if nilRec.RecordType != RecordTypeSummary || nilRec.ClusterName != convFallbackCluster || nilRec.ExportedAt.IsZero() {
		t.Fatalf("unexpected ExportRecord for nil summary: %+v", nilRec)
	}
}
