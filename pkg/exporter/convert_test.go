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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
			Namespace: convArchiveNS,
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef:        testMeterRef,
			ClusterName:     testClusterName,
			SourceNamespace: testNamespace,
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
			WindowClosed: true,
			ExportedAt:   &exportedAt,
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
			WindowClosed: true,
			ExportedAt:   &exportedAt,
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
	if rec.Namespace != convArchiveNS || rec.SourceNamespace != testNamespace {
		t.Errorf("namespaces = (%q, %q), want (%q, %q)",
			rec.Namespace, rec.SourceNamespace, convArchiveNS, testNamespace)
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

func TestBuildSinksFromExportSpecNilAndEmpty(t *testing.T) {
	ctx := context.Background()
	sinks, err := BuildSinksFromExportSpec(ctx, nil, nil)
	if err != nil || sinks != nil {
		t.Fatalf("nil spec = (%v, %v), want (nil, nil)", sinks, err)
	}
	sinks, err = BuildSinksFromExportSpec(ctx, &meteringv1alpha1.ExportSpec{}, nil)
	if err != nil || sinks != nil {
		t.Fatalf("empty spec = (%v, %v), want (nil, nil)", sinks, err)
	}
}

func assertBuiltWebhookSink(t *testing.T, sink Sink, spec *meteringv1alpha1.ExportSpec) {
	t.Helper()
	wh, ok := sink.(*WebhookSink)
	if !ok {
		t.Fatalf("sink type = %T, want *WebhookSink", sink)
	}
	if wh.URL != convWebhookURL || wh.Format != FormatCloudEvents ||
		wh.Timeout != 15*time.Second || !wh.InsecureSkipVerify {
		t.Errorf("unexpected WebhookSink config: %+v", wh)
	}
	if wh.Credentials.BearerToken != convBearerToken || wh.Credentials.HMACSecret != convHMACSecret {
		t.Errorf("unexpected WebhookSink credentials: %v", wh.Credentials)
	}
	wh.Headers[convHeaderEnv] = "mutated"
	if spec.Webhook.Headers[convHeaderEnv] != "prod" {
		t.Errorf("Webhook headers were not cloned")
	}
}

func assertBuiltS3Sink(t *testing.T, sink Sink) {
	t.Helper()
	s3Sink, ok := sink.(*S3Sink)
	if !ok {
		t.Fatalf("sink type = %T, want *S3Sink", sink)
	}
	if s3Sink.Endpoint != "https://minio.local:9000" || s3Sink.Region != "eu-central-1" ||
		s3Sink.Bucket != testBucket || s3Sink.Prefix != "metering/v1" ||
		!s3Sink.UsePathStyle || s3Sink.Format != FormatFOCUS || s3Sink.Timeout != 45*time.Second {
		t.Errorf("unexpected S3Sink config: %+v", s3Sink)
	}
	if s3Sink.Credentials.AccessKeyID != testAccessKey ||
		s3Sink.Credentials.SecretAccessKey != testSecretKey ||
		s3Sink.Credentials.SessionToken != "sts-tok-1" {
		t.Errorf("unexpected S3Sink credentials: %v", s3Sink.Credentials)
	}
}

func assertBuiltFileSink(t *testing.T, sink Sink, outDir string) {
	t.Helper()
	fileSink, ok := sink.(*FileSink)
	if !ok {
		t.Fatalf("sink type = %T, want *FileSink", sink)
	}
	if fileSink.Directory != outDir || fileSink.Format != FormatJSON {
		t.Errorf("unexpected FileSink config: %+v", fileSink)
	}
}

func TestBuildSinksFromExportSpecAllSinks(t *testing.T) {
	webhookTimeout := metav1.Duration{Duration: 15 * time.Second}
	s3Timeout := metav1.Duration{Duration: 45 * time.Second}
	outDir := t.TempDir()

	spec := &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:     convWebhookURL,
			Format:  meteringv1alpha1.ExportFormatCloudEvents,
			Headers: map[string]string{convHeaderEnv: "prod"},
			SecretRef: &meteringv1alpha1.SecretRef{
				Name:      "webhook-auth",
				Namespace: convSecretNS,
			},
			Timeout:            &webhookTimeout,
			InsecureSkipVerify: true,
		},
		S3: &meteringv1alpha1.S3SinkSpec{
			Endpoint:     "https://minio.local:9000",
			Region:       "eu-central-1",
			Bucket:       testBucket,
			Prefix:       "metering/v1",
			UsePathStyle: true,
			Format:       meteringv1alpha1.ExportFormatFOCUS,
			SecretRef: meteringv1alpha1.SecretRef{
				Name:      "s3-auth",
				Namespace: convSecretNS,
			},
			Timeout: &s3Timeout,
		},
		File: &meteringv1alpha1.FileSinkSpec{
			Directory: outDir,
			Format:    meteringv1alpha1.ExportFormatJSON,
		},
	}

	resolvedRefs := make([]meteringv1alpha1.SecretRef, 0, 2)
	resolver := func(_ context.Context, ref meteringv1alpha1.SecretRef) (Credentials, error) {
		resolvedRefs = append(resolvedRefs, ref)
		switch ref.Name {
		case "webhook-auth":
			return Credentials{BearerToken: convBearerToken, HMACSecret: convHMACSecret}, nil
		case "s3-auth":
			return Credentials{
				AccessKeyID:     testAccessKey,
				SecretAccessKey: testSecretKey,
				SessionToken:    "sts-tok-1",
			}, nil
		default:
			return Credentials{}, errors.New("unexpected secret")
		}
	}

	sinks, err := BuildSinksFromExportSpec(context.Background(), spec, resolver)
	if err != nil {
		t.Fatalf("BuildSinksFromExportSpec: %v", err)
	}
	if len(sinks) != 3 {
		t.Fatalf("len(sinks) = %d, want 3", len(sinks))
	}
	if len(resolvedRefs) != 2 {
		t.Fatalf("resolved %d secrets, want 2", len(resolvedRefs))
	}

	assertBuiltWebhookSink(t, sinks[0], spec)
	assertBuiltS3Sink(t, sinks[1])
	assertBuiltFileSink(t, sinks[2], outDir)

	multi := NewMultiSink(sinks...)
	if len(multi.Sinks) != 3 {
		t.Errorf("NewMultiSink len = %d, want 3", len(multi.Sinks))
	}
}

func TestBuildSinksFromExportSpecNoSecretRefs(t *testing.T) {
	spec := &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: convWebhookURL},
		S3:      &meteringv1alpha1.S3SinkSpec{Bucket: testBucket},
		File:    &meteringv1alpha1.FileSinkSpec{Directory: t.TempDir()},
	}
	sinks, err := BuildSinksFromExportSpec(context.Background(), spec, nil)
	if err != nil {
		t.Fatalf("BuildSinksFromExportSpec without secret refs failed: %v", err)
	}
	if len(sinks) != 3 {
		t.Fatalf("len(sinks) = %d, want 3", len(sinks))
	}
	if sinks[0].(*WebhookSink).Format != FormatJSON ||
		sinks[1].(*S3Sink).Format != FormatJSON ||
		sinks[2].(*FileSink).Format != FormatJSON {
		t.Errorf("expected empty formats to normalize to %q", FormatJSON)
	}
}

func TestBuildSinksFromExportSpecErrors(t *testing.T) {
	sentinel := errors.New("secret not found")
	failResolver := func(_ context.Context, _ meteringv1alpha1.SecretRef) (Credentials, error) {
		return Credentials{}, sentinel
	}

	cases := []struct {
		name     string
		spec     *meteringv1alpha1.ExportSpec
		resolver SecretResolverFunc
		wantErr  error
		wantSub  string
	}{
		{
			name: "webhook-secret-error",
			spec: &meteringv1alpha1.ExportSpec{
				Webhook: &meteringv1alpha1.WebhookSinkSpec{
					URL:       convWebhookURL,
					SecretRef: &meteringv1alpha1.SecretRef{Name: "missing-wh"},
				},
			},
			resolver: failResolver,
			wantErr:  sentinel,
			wantSub:  "missing-wh",
		},
		{
			name: "s3-secret-error",
			spec: &meteringv1alpha1.ExportSpec{
				S3: &meteringv1alpha1.S3SinkSpec{
					Bucket:    testBucket,
					SecretRef: meteringv1alpha1.SecretRef{Name: "missing-s3"},
				},
			},
			resolver: failResolver,
			wantErr:  sentinel,
			wantSub:  "missing-s3",
		},
		{
			name: "nil-resolver-with-webhook-secret",
			spec: &meteringv1alpha1.ExportSpec{
				Webhook: &meteringv1alpha1.WebhookSinkSpec{
					URL:       convWebhookURL,
					SecretRef: &meteringv1alpha1.SecretRef{Name: "wh-sec"},
				},
			},
			wantSub: "secret resolver",
		},
		{
			name: "nil-resolver-with-s3-secret",
			spec: &meteringv1alpha1.ExportSpec{
				S3: &meteringv1alpha1.S3SinkSpec{
					Bucket:    testBucket,
					SecretRef: meteringv1alpha1.SecretRef{Name: "s3-sec"},
				},
			},
			wantSub: "secret resolver",
		},
		{
			name: "invalid-file-format",
			spec: &meteringv1alpha1.ExportSpec{
				File: &meteringv1alpha1.FileSinkSpec{
					Directory: t.TempDir(),
					Format:    meteringv1alpha1.ExportFormat("parquet"),
				},
			},
			wantSub: "unsupported export format",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sinks, err := BuildSinksFromExportSpec(context.Background(), tc.spec, tc.resolver)
			if err == nil {
				t.Fatalf("expected error, got sinks %v", sinks)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("error %v does not wrap %v", err, tc.wantErr)
			}
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestCredentialsFromSecretData(t *testing.T) {
	cases := []struct {
		name string
		data map[string][]byte
		want Credentials
	}{
		{
			name: "nil-map",
			data: nil,
			want: Credentials{},
		},
		{
			name: "empty-map",
			data: map[string][]byte{},
			want: Credentials{},
		},
		{
			name: "primary-keys-trimmed",
			data: map[string][]byte{
				secretKeyBearerToken:     []byte("  " + convBearerToken + "\n"),
				secretKeyHMACSecret:      []byte("\t" + convHMACSecret + " "),
				secretKeyAccessKeyID:     []byte(" " + testAccessKey + "\n"),
				secretKeySecretAccessKey: []byte(" " + testSecretKey + " "),
				secretKeySessionToken:    []byte("  sess-token-123\t"),
			},
			want: Credentials{
				BearerToken:     convBearerToken,
				HMACSecret:      convHMACSecret,
				AccessKeyID:     testAccessKey,
				SecretAccessKey: testSecretKey,
				SessionToken:    "sess-token-123",
			},
		},
		{
			name: "alternate-keys-token-and-accessKeyID",
			data: map[string][]byte{
				secretKeyToken:           []byte(" alt-token "),
				secretKeyAccessKeyIDAlt:  []byte(" AKIAALTKEY "),
				secretKeySecretAccessKey: []byte("sk-alt"),
			},
			want: Credentials{
				BearerToken:     "alt-token",
				AccessKeyID:     "AKIAALTKEY",
				SecretAccessKey: "sk-alt",
			},
		},
		{
			name: "primary-precedence-and-blank-fallback",
			data: map[string][]byte{
				secretKeyBearerToken:    []byte("   \n"),
				secretKeyToken:          []byte("fallback-token"),
				secretKeyAccessKeyID:    []byte("primary-ak"),
				secretKeyAccessKeyIDAlt: []byte("secondary-ak"),
			},
			want: Credentials{
				BearerToken: "fallback-token",
				AccessKeyID: "primary-ak",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := CredentialsFromSecretData(tc.data)
			if got != tc.want {
				t.Errorf("CredentialsFromSecretData = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestRoundTripUsageToFOCUS(t *testing.T) {
	u := sampleCRDResourceUsage()
	rec := FromResourceUsage(u, convFallbackCluster)

	raw, ct, err := FormatRecord(FormatFOCUS, rec)
	if err != nil {
		t.Fatalf("FormatRecord(focus): %v", err)
	}
	if ct != ContentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeJSON)
	}
	assertNoPricingKeys(t, raw)

	var rows []FOCUSRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("unmarshal FOCUS rows: %v", err)
	}
	if len(rows) != 7 {
		t.Fatalf("len(rows) = %d, want 7", len(rows))
	}

	byType := make(map[string]FOCUSRow, len(rows))
	for _, r := range rows {
		byType[r.ResourceType] = r
		if r.SubAccountId != testNamespace || r.SubAccountName != testNamespace {
			t.Errorf("expected SourceNamespace %q as SubAccount, got %q/%q",
				testNamespace, r.SubAccountId, r.SubAccountName)
		}
		if r.XClusterName != testClusterName || r.XMeterRef != testMeterRef ||
			r.XWorkloadKind != testKindDeploy || r.XWorkloadName != testDeployName {
			t.Errorf("unexpected x_ metadata on FOCUS row: %+v", r)
		}
		if !maps.Equal(r.Tags, u.Status.Dimensions) {
			t.Errorf("Tags = %v, want %v", r.Tags, u.Status.Dimensions)
		}
	}

	snapRow, ok := byType["Pod/snapshot-storage"]
	if !ok {
		t.Fatalf("missing Pod/snapshot-storage row in %v", byType)
	}
	if math.Abs(snapRow.ConsumedQuantity-5.0) > 1e-9 || snapRow.ConsumedUnit != focusUnitGiBHours {
		t.Errorf("snapshot row = (%v, %q), want (5.0, %q)",
			snapRow.ConsumedQuantity, snapRow.ConsumedUnit, focusUnitGiBHours)
	}
}

func TestRoundTripUsageToCloudEvents(t *testing.T) {
	rec := FromResourceUsage(sampleCRDResourceUsage(), convFallbackCluster)

	raw, ct, err := FormatRecord(FormatCloudEvents, rec)
	if err != nil {
		t.Fatalf("FormatRecord(cloudevents): %v", err)
	}
	if ct != ContentTypeCloudEvents {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeCloudEvents)
	}
	assertNoPricingKeys(t, raw)

	var evt CloudEvent
	if err := json.Unmarshal(raw, &evt); err != nil {
		t.Fatalf("unmarshal CloudEvent: %v", err)
	}
	wantSource := "urn:k8s:cluster:" + testClusterName + "/" + testNamespace
	if evt.SpecVersion != cloudEventSpecVersion || evt.Type != cloudEventTypeUsage ||
		evt.Source != wantSource || evt.ID != convUsageUID || evt.Subject != convUsageName {
		t.Errorf("unexpected CloudEvent envelope: %+v", evt)
	}
	if evt.Data.Usage.SnapshotStorageByteSeconds != 5*1073741824*3600 {
		t.Errorf("SnapshotStorageByteSeconds = %d", evt.Data.Usage.SnapshotStorageByteSeconds)
	}
	if evt.Data.Requests[convReqCPUKey] != convCPUReqVal || len(evt.Data.OwnerChain) != 2 {
		t.Errorf("unexpected CloudEvent data fields: reqs=%v chain=%v",
			evt.Data.Requests, evt.Data.OwnerChain)
	}
}

func TestRoundTripSummaryToCloudEventsAndFOCUS(t *testing.T) {
	summaryRec := FromResourceUsageSummary(sampleCRDUsageSummary(), convFallbackCluster)

	rawCE, _, err := FormatRecord(FormatCloudEvents, summaryRec)
	if err != nil {
		t.Fatalf("summary FormatRecord(cloudevents): %v", err)
	}
	var evt CloudEvent
	if err := json.Unmarshal(rawCE, &evt); err != nil {
		t.Fatalf("unmarshal summary CloudEvent: %v", err)
	}
	if evt.Type != cloudEventTypeSummary || evt.Data.RecordCount != 24 {
		t.Errorf("unexpected summary CloudEvent: type=%q count=%d", evt.Type, evt.Data.RecordCount)
	}

	rawFOCUS, _, err := FormatRecord(FormatFOCUS, summaryRec)
	if err != nil {
		t.Fatalf("summary FormatRecord(focus): %v", err)
	}
	assertNoPricingKeys(t, rawFOCUS)
	var rows []FOCUSRow
	if err := json.Unmarshal(rawFOCUS, &rows); err != nil {
		t.Fatalf("unmarshal summary FOCUS rows: %v", err)
	}
	if len(rows) != 6 {
		t.Fatalf("len(summary rows) = %d, want 6", len(rows))
	}
	if rows[0].ResourceType != "VolumeSnapshot/cpu" {
		t.Errorf("rows[0].ResourceType = %q, want VolumeSnapshot/cpu", rows[0].ResourceType)
	}
}

func TestRoundTripBuiltSinksExport(t *testing.T) {
	rec := FromResourceUsage(sampleCRDResourceUsage(), convFallbackCluster)
	var (
		gotAuth string
		gotSig  string
		gotBody []byte
		readErr error
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get(headerAuthorization)
		gotSig = r.Header.Get(headerMeteringSig)
		gotBody, readErr = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	outDir := t.TempDir()
	spec := &meteringv1alpha1.ExportSpec{
		Webhook: &meteringv1alpha1.WebhookSinkSpec{
			URL:       srv.URL,
			Format:    meteringv1alpha1.ExportFormatCloudEvents,
			SecretRef: &meteringv1alpha1.SecretRef{Name: "hook-secret"},
		},
		File: &meteringv1alpha1.FileSinkSpec{
			Directory: outDir,
			Format:    meteringv1alpha1.ExportFormatJSON,
		},
	}
	secretData := map[string][]byte{
		secretKeyToken:      []byte(" " + convBearerToken + "\n"),
		secretKeyHMACSecret: []byte(convHMACSecret),
	}
	sinks, err := BuildSinksFromExportSpec(
		context.Background(),
		spec,
		func(_ context.Context, _ meteringv1alpha1.SecretRef) (Credentials, error) {
			return CredentialsFromSecretData(secretData), nil
		},
	)
	if err != nil {
		t.Fatalf("BuildSinksFromExportSpec: %v", err)
	}

	if err := NewMultiSink(sinks...).Export(context.Background(), []ExportRecord{rec}); err != nil {
		t.Fatalf("MultiSink.Export: %v", err)
	}
	if readErr != nil || gotAuth != "Bearer "+convBearerToken || gotSig == "" {
		t.Fatalf("unexpected webhook capture: err=%v auth=%q sig=%q", readErr, gotAuth, gotSig)
	}
	assertNoPricingKeys(t, gotBody)

	entries, err := os.ReadDir(filepath.Join(outDir, testHourPartition))
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 file in partition dir, got len=%d err=%v", len(entries), err)
	}
	rawFile, err := os.ReadFile(filepath.Join(outDir, testHourPartition, entries[0].Name()))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var decoded ExportRecord
	if err := json.Unmarshal(bytes.TrimSpace(rawFile), &decoded); err != nil {
		t.Fatalf("unmarshal written ExportRecord: %v", err)
	}
	if decoded.UID != convUsageUID || decoded.SourceNamespace != testNamespace {
		t.Errorf("decoded file record mismatch: %+v", decoded)
	}
}
