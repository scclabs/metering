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

package cli

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"math"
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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	testNSAlpha       = "team-alpha"
	testNSBeta        = "team-beta"
	testClusterProd   = "prod-west"
	testMeterCluster  = "cluster-meter"
	testMeterStorage  = "storage-meter"
	testKindPod       = "Pod"
	testKindPVC       = "PersistentVolumeClaim"
	testKindVS        = "VolumeSnapshot"
	testKindDeploy    = "Deployment"
	testPodTrainer    = "trainer-0"
	testDeployTrainer = "llm-trainer"
	testDeployWeb     = "web-api"
	testPVCData       = "dataset-pvc"
	testVSSnap        = "checkpoint-snap"
	testGPUKey        = "nvidia.com/gpu"
	testAMDKey        = "amd.com/gpu"
	testDimTeam       = "team"
	testTeamML        = "ml-core"
	testTeamPlatform  = "platform"
	testGroupDimTeam  = "dimension:team"

	testCmdQuery    = "query"
	testCmdExport   = "export"
	flagGroupBy     = "--group-by"
	flagOutputShort = "-o"
	flagFrom        = "--from"
	flagFormat      = "--format"
	testDur24h      = "24h"

	gibByteSeconds = int64(1073741824) * 3600
)

func fixedTestNow() time.Time {
	return time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
}

func newFakeCLIOptions(
	t *testing.T,
	defaultNS string,
	objs ...client.Object,
) (Options, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	sc, err := NewScheme()
	if err != nil {
		t.Fatalf("NewScheme: %v", err)
	}
	fakeClient := fake.NewClientBuilder().WithScheme(sc).WithObjects(objs...).Build()
	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}
	opts := Options{
		ClientFactory: func(_, _ string) (client.Client, string, error) {
			return fakeClient, defaultNS, nil
		},
		Out:    outBuf,
		ErrOut: errBuf,
		Now:    fixedTestNow,
	}
	return opts, outBuf, errBuf
}

func runCLI(t *testing.T, opts Options, args ...string) (string, string, error) {
	t.Helper()
	outBuf, okOut := opts.Out.(*bytes.Buffer)
	if !okOut {
		outBuf = &bytes.Buffer{}
		opts.Out = outBuf
	}
	errBuf, okErr := opts.ErrOut.(*bytes.Buffer)
	if !okErr {
		errBuf = &bytes.Buffer{}
		opts.ErrOut = errBuf
	}
	cmd := NewRootCommandWithOptions(opts)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return outBuf.String(), errBuf.String(), err
}

func makeUsageObject(
	ns, name, meter, kind, resName, wlKind, wlName string,
	winStart, winEnd time.Time,
	activeSec int64,
	closed bool,
	usage meteringv1alpha1.UsageQuantities,
	dims map[string]string,
) *meteringv1alpha1.ResourceUsage {
	return &meteringv1alpha1.ResourceUsage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID("uid-" + name),
		},
		Spec: meteringv1alpha1.ResourceUsageSpec{
			MeterRef:    meter,
			ClusterName: testClusterProd,
			ResourceRef: meteringv1alpha1.ObjectReference{
				APIVersion: "v1",
				Kind:       kind,
				Name:       resName,
				UID:        "res-uid-" + name,
			},
			WorkloadRef: meteringv1alpha1.ObjectReference{
				Kind: wlKind,
				Name: wlName,
				UID:  "wl-uid-" + wlName,
			},
			WindowStart: metav1.NewTime(winStart),
			WindowEnd:   metav1.NewTime(winEnd),
		},
		Status: meteringv1alpha1.ResourceUsageStatus{
			ActiveRange: &meteringv1alpha1.ActiveTimeRange{
				StartTime:      metav1.NewTime(winStart),
				LastSampleTime: metav1.NewTime(winEnd),
			},
			ActiveSeconds: activeSec,
			Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"),
			},
			Usage:        usage,
			Dimensions:   dims,
			WindowClosed: closed,
		},
	}
}

func makeSummaryObject(
	ns, name, meter string,
	resKind meteringv1alpha1.MeteredResourceKind,
	wlKind, wlName string,
	winStart, winEnd time.Time,
	recordCount int32,
	activeSec int64,
	closed bool,
	usage meteringv1alpha1.UsageQuantities,
	dims map[string]string,
) *meteringv1alpha1.ResourceUsageSummary {
	var wlRef *meteringv1alpha1.ObjectReference
	if wlKind != "" || wlName != "" {
		wlRef = &meteringv1alpha1.ObjectReference{
			Kind: wlKind,
			Name: wlName,
			UID:  "wl-uid-" + wlName,
		}
	}
	return &meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID("uid-" + name),
		},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef:     meter,
			ClusterName:  testClusterProd,
			WindowStart:  metav1.NewTime(winStart),
			WindowEnd:    metav1.NewTime(winEnd),
			ResourceKind: resKind,
			WorkloadRef:  wlRef,
			Dimensions:   dims,
		},
		Status: meteringv1alpha1.ResourceUsageSummaryStatus{
			RecordCount:   recordCount,
			ActiveSeconds: activeSec,
			Usage:         usage,
			WindowClosed:  closed,
		},
	}
}

func assertNoPricingKeys(t *testing.T, rawJSON []byte) {
	t.Helper()
	var decoded any
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal JSON for pure-metering check: %v\npayload=%s", err, string(rawJSON))
	}
	forbidden := []string{"cost", "currency", "price", "pricing", "unitprice", "billing"}
	var walk func(v any)
	walk = func(v any) {
		switch typed := v.(type) {
		case map[string]any:
			for k, sub := range typed {
				lower := strings.ToLower(k)
				for _, bad := range forbidden {
					if strings.Contains(lower, bad) {
						t.Fatalf("forbidden billing/pricing key %q found in output", k)
					}
				}
				walk(sub)
			}
		case []any:
			for _, item := range typed {
				walk(item)
			}
		}
	}
	walk(decoded)
}

func assertFloatClose(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}

func sampleQueryFixtureObjects() []client.Object {
	now := fixedTestNow()
	h1Start := now.Add(-2 * time.Hour)
	h1End := now.Add(-1 * time.Hour)
	h2Start := now.Add(-1 * time.Hour)
	h2End := now

	// 1.5 Core·h, 2.0 GiB·h memory, 0.5 GiB·h ephemeral, 3.0 GPU·h, 1.0 AMD·h.
	pod1 := makeUsageObject(
		testNSAlpha, "pod-trainer-h1", testMeterCluster,
		testKindPod, testPodTrainer, testKindDeploy, testDeployTrainer,
		h1Start, h1End, 3600, true,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds:         5400000,
			MemoryByteSeconds:           2 * gibByteSeconds,
			EphemeralStorageByteSeconds: gibByteSeconds / 2,
			ExtendedSeconds: map[string]int64{
				testGPUKey: 10800,
				testAMDKey: 3600,
			},
		},
		map[string]string{testDimTeam: testTeamML},
	)
	// 1.0 Core·h, 1.0 GiB·h memory, 1.5 GPU·h.
	pod2 := makeUsageObject(
		testNSAlpha, "pod-trainer-h2", testMeterCluster,
		testKindPod, testPodTrainer, testKindDeploy, testDeployTrainer,
		h2Start, h2End, 1800, false,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds: 3600000,
			MemoryByteSeconds:   gibByteSeconds,
			ExtendedSeconds:     map[string]int64{testGPUKey: 5400},
		},
		map[string]string{testDimTeam: testTeamML},
	)
	// 4.0 GiB·h PVC storage.
	pvc1 := makeUsageObject(
		testNSAlpha, "pvc-trainer-h1", testMeterStorage,
		testKindPVC, testPVCData, testKindPVC, testPVCData,
		h1Start, h1End, 3600, true,
		meteringv1alpha1.UsageQuantities{
			StorageByteSeconds: 4 * gibByteSeconds,
		},
		map[string]string{testDimTeam: testTeamML},
	)
	// 2.0 GiB·h snapshot storage.
	vs1 := makeUsageObject(
		testNSAlpha, "vs-trainer-h1", testMeterStorage,
		testKindVS, testVSSnap, testKindPVC, testPVCData,
		h1Start, h1End, 3600, true,
		meteringv1alpha1.UsageQuantities{
			SnapshotStorageByteSeconds: 2 * gibByteSeconds,
		},
		map[string]string{testDimTeam: testTeamML},
	)
	// 0.5 Core·h, 1.0 GiB·h memory in team-beta.
	betaPod := makeUsageObject(
		testNSBeta, "pod-web-h1", testMeterCluster,
		testKindPod, "web-0", testKindDeploy, testDeployWeb,
		h1Start, h1End, 3600, true,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds: 1800000,
			MemoryByteSeconds:   gibByteSeconds,
		},
		map[string]string{testDimTeam: testTeamPlatform},
	)
	return []client.Object{pod1, pod2, pvc1, vs1, betaPod}
}

func TestQueryOutputsTableJSONCSVAndGrouping(t *testing.T) {
	objs := sampleQueryFixtureObjects()
	groupSpec := "namespace,workload," + testGroupDimTeam

	t.Run("json-with-group-by-namespace-workload-dimension", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, objs...)
		out, _, err := runCLI(
			t, opts,
			testCmdQuery, "-A",
			flagGroupBy, groupSpec,
			flagOutputShort, outputJSON,
		)
		if err != nil {
			t.Fatalf("query json failed: %v", err)
		}
		assertNoPricingKeys(t, []byte(out))

		var rows []AggregateRow
		if err := json.Unmarshal([]byte(out), &rows); err != nil {
			t.Fatalf("unmarshal query json: %v\n%s", err, out)
		}
		if len(rows) != 3 {
			t.Fatalf("len(rows) = %d, want 3: %+v", len(rows), rows)
		}

		// Deterministic sorted order:
		// 0: team-alpha | Deployment/llm-trainer | ml-core
		// 1: team-alpha | PersistentVolumeClaim/dataset-pvc | ml-core
		// 2: team-beta  | Deployment/web-api | platform
		trainerRow := rows[0]
		if trainerRow.Namespace != testNSAlpha ||
			trainerRow.Workload != testKindDeploy+"/"+testDeployTrainer ||
			trainerRow.Dimensions[testDimTeam] != testTeamML {
			t.Fatalf("unexpected first group row: %+v", trainerRow)
		}
		if trainerRow.Records != 2 {
			t.Errorf("trainer Records = %d, want 2", trainerRow.Records)
		}
		assertFloatClose(t, "trainer ActiveHours", trainerRow.ActiveHours, 1.5)
		assertFloatClose(t, "trainer CPUCoreHours", trainerRow.CPUCoreHours, 2.5)
		assertFloatClose(t, "trainer MemoryGiBHours", trainerRow.MemoryGiBHours, 3.0)
		assertFloatClose(t, "trainer EphemeralGiBHours", trainerRow.EphemeralGiBHours, 0.5)
		assertFloatClose(t, "trainer StorageGiBHours", trainerRow.StorageGiBHours, 0.5)
		assertFloatClose(t, "trainer GPU", trainerRow.ExtendedUnitsHours[testGPUKey], 4.5)
		assertFloatClose(t, "trainer AMD", trainerRow.ExtendedUnitsHours[testAMDKey], 1.0)

		pvcRow := rows[1]
		if pvcRow.Records != 2 {
			t.Errorf("pvc group Records = %d, want 2", pvcRow.Records)
		}
		assertFloatClose(t, "pvc PVCStorageGiBHours", pvcRow.PVCStorageGiBHours, 4.0)
		assertFloatClose(t, "pvc SnapshotGiBHours", pvcRow.SnapshotGiBHours, 2.0)
		assertFloatClose(t, "pvc StorageGiBHours", pvcRow.StorageGiBHours, 6.0)
	})

	t.Run("table-and-summary-alias", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, objs...)
		out, _, err := runCLI(
			t, opts,
			SourceSummary,
			flagGroupBy, GroupNamespace,
			flagGroupBy, GroupWorkload,
			flagGroupBy, testGroupDimTeam,
		)
		if err != nil {
			t.Fatalf("summary table failed: %v", err)
		}
		for _, want := range []string{
			"NAMESPACE",
			"WORKLOAD",
			"DIM:team",
			"RECORDS",
			"ACTIVE (h)",
			"CPU (Core·h)",
			"MEMORY (GiB·h)",
			"STORAGE (GiB·h)",
			"EXTENDED (Unit·h)",
			testNSAlpha,
			testKindDeploy + "/" + testDeployTrainer,
			testTeamML,
			"amd.com/gpu=1.00, nvidia.com/gpu=4.50",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("table output missing %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, testNSBeta) {
			t.Errorf("expected default namespace %s to exclude %s:\n%s", testNSAlpha, testNSBeta, out)
		}
	})

	t.Run("csv-output-with-storage-breakdown", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, objs...)
		out, _, err := runCLI(
			t, opts,
			testCmdQuery, "-A",
			flagGroupBy, groupSpec,
			flagOutputShort, outputCSV,
		)
		if err != nil {
			t.Fatalf("query csv failed: %v", err)
		}
		cr := csv.NewReader(strings.NewReader(out))
		csvRows, err := cr.ReadAll()
		if err != nil {
			t.Fatalf("parse query csv: %v", err)
		}
		if len(csvRows) != 4 {
			t.Fatalf("csv rows = %d, want 4 (header + 3 groups)", len(csvRows))
		}
		wantHeader := []string{
			GroupNamespace,
			GroupWorkload,
			testGroupDimTeam,
			"records",
			"activeHours",
			"cpuCoreHours",
			"memoryGiBHours",
			"storageGiBHours",
			"pvcStorageGiBHours",
			"ephemeralGiBHours",
			"snapshotGiBHours",
			"extendedUnitsHours",
		}
		if !slices.Equal(csvRows[0], wantHeader) {
			t.Fatalf("csv header = %v, want %v", csvRows[0], wantHeader)
		}
		// Row 2 is PVC + Snapshot group under team-alpha.
		if csvRows[2][3] != "2" || csvRows[2][7] != "6" ||
			csvRows[2][8] != "4" || csvRows[2][9] != "0" || csvRows[2][10] != "2" {
			t.Fatalf("unexpected PVC/Snapshot csv breakdown row: %v", csvRows[2])
		}
	})
}

func TestQuerySourceSummaryAggregation(t *testing.T) {
	now := fixedTestNow()
	day1Start := now.Add(-48 * time.Hour)
	day1End := now.Add(-24 * time.Hour)
	day2Start := now.Add(-24 * time.Hour)
	day2End := now

	s1 := makeSummaryObject(
		testNSAlpha, "sum-day1", testMeterCluster,
		meteringv1alpha1.MeteredKindPod, testKindDeploy, testDeployTrainer,
		day1Start, day1End, 10, 36000, true,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds: 7200000,
			MemoryByteSeconds:   4 * gibByteSeconds,
			ExtendedSeconds:     map[string]int64{testGPUKey: 7200},
		},
		map[string]string{testDimTeam: testTeamML},
	)
	s2 := makeSummaryObject(
		testNSAlpha, "sum-day2", testMeterCluster,
		meteringv1alpha1.MeteredKindPod, testKindDeploy, testDeployTrainer,
		day2Start, day2End, 5, 18000, false,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds:        3600000,
			SnapshotStorageByteSeconds: 3 * gibByteSeconds,
			ExtendedSeconds:            map[string]int64{testGPUKey: 3600},
		},
		map[string]string{testDimTeam: testTeamML},
	)

	opts, _, _ := newFakeCLIOptions(t, testNSAlpha, s1, s2)
	out, _, err := runCLI(
		t, opts,
		testCmdQuery,
		"--source", SourceSummary,
		flagGroupBy, "namespace,workload,kind,"+testGroupDimTeam,
		flagOutputShort, outputJSON,
	)
	if err != nil {
		t.Fatalf("query --source summary failed: %v", err)
	}

	var rows []AggregateRow
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("unmarshal summary json: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	got := rows[0]
	if got.Records != 15 || got.Kind != testKindPod || got.Dimensions[testDimTeam] != testTeamML {
		t.Fatalf("unexpected summary row metadata: %+v", got)
	}
	assertFloatClose(t, "summary ActiveHours", got.ActiveHours, 15.0)
	assertFloatClose(t, "summary CPUCoreHours", got.CPUCoreHours, 3.0)
	assertFloatClose(t, "summary MemoryGiBHours", got.MemoryGiBHours, 4.0)
	assertFloatClose(t, "summary SnapshotGiBHours", got.SnapshotGiBHours, 3.0)
	assertFloatClose(t, "summary StorageGiBHours", got.StorageGiBHours, 3.0)
	assertFloatClose(t, "summary GPU", got.ExtendedUnitsHours[testGPUKey], 3.0)
}

func TestTimeWindowFilteringRelativeDurationsAndClosedOnly(t *testing.T) {
	now := fixedTestNow()
	// Windows relative to fixedTestNow (2026-12-08T12:00:00Z):
	// old:   8 days ago   [2026-11-30T11:00, 12:00), closed
	// mid:   20 hours ago [2026-12-07T16:00, 17:00), closed
	// open:  1 hour ago   [2026-12-08T11:00, 12:00), open
	oldClosed := makeUsageObject(
		testNSAlpha, "win-old", testMeterCluster,
		testKindPod, "old-pod", testKindDeploy, testDeployTrainer,
		now.Add(-8*24*time.Hour-time.Hour), now.Add(-8*24*time.Hour), 3600, true,
		meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000}, nil,
	)
	midClosed := makeUsageObject(
		testNSAlpha, "win-mid", testMeterCluster,
		testKindPod, "mid-pod", testKindDeploy, testDeployTrainer,
		now.Add(-20*time.Hour), now.Add(-19*time.Hour), 3600, true,
		meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 7200000}, nil,
	)
	recentOpen := makeUsageObject(
		testNSAlpha, "win-open", testMeterCluster,
		testKindPod, "open-pod", testKindDeploy, testDeployTrainer,
		now.Add(-time.Hour), now, 1800, false,
		meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 1800000}, nil,
	)

	// Verify ParseTimeOrDuration directly for 24h, 7d, RFC3339, and invalid inputs.
	got24h, err := ParseTimeOrDuration(testDur24h, now)
	if err != nil || !got24h.Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("ParseTimeOrDuration(24h) = (%v, %v), want %v", got24h, err, now.Add(-24*time.Hour))
	}
	got7d, err := ParseTimeOrDuration("7d", now)
	if err != nil || !got7d.Equal(now.Add(-7*24*time.Hour)) {
		t.Fatalf("ParseTimeOrDuration(7d) = (%v, %v), want %v", got7d, err, now.Add(-7*24*time.Hour))
	}
	if _, err := ParseTimeOrDuration("not-a-time", now); err == nil {
		t.Fatal("expected error for invalid time/duration")
	}

	opts, _, _ := newFakeCLIOptions(t, testNSAlpha, oldClosed, midClosed, recentOpen)

	// --from 7d includes midClosed + recentOpen (excludes 8d-old window).
	out7d, _, err := runCLI(t, opts, testCmdQuery, flagFrom, "7d", flagOutputShort, outputJSON)
	if err != nil {
		t.Fatalf("query --from 7d failed: %v", err)
	}
	var rows7d []AggregateRow
	if err := json.Unmarshal([]byte(out7d), &rows7d); err != nil {
		t.Fatalf("unmarshal 7d json: %v", err)
	}
	if len(rows7d) != 1 || rows7d[0].Records != 2 {
		t.Fatalf("7d rows = %+v, want 1 group with 2 records", rows7d)
	}
	assertFloatClose(t, "7d CPUCoreHours", rows7d[0].CPUCoreHours, 2.5)

	// --from 24h --closed-only includes ONLY midClosed.
	optsClosed, _, _ := newFakeCLIOptions(t, testNSAlpha, oldClosed, midClosed, recentOpen)
	outClosed, _, err := runCLI(
		t, optsClosed,
		testCmdQuery, flagFrom, testDur24h, "--closed-only", flagOutputShort, outputJSON,
	)
	if err != nil {
		t.Fatalf("query --from 24h --closed-only failed: %v", err)
	}
	var rowsClosed []AggregateRow
	if err := json.Unmarshal([]byte(outClosed), &rowsClosed); err != nil {
		t.Fatalf("unmarshal closed json: %v", err)
	}
	if len(rowsClosed) != 1 || rowsClosed[0].Records != 1 {
		t.Fatalf("24h closed-only rows = %+v, want 1 record", rowsClosed)
	}
	assertFloatClose(t, "24h closed-only CPUCoreHours", rowsClosed[0].CPUCoreHours, 2.0)

	// Half-open [from, to) boundary: --from at midClosed.WindowEnd excludes midClosed.
	optsBoundary, _, _ := newFakeCLIOptions(t, testNSAlpha, oldClosed, midClosed, recentOpen)
	boundaryFrom := now.Add(-19 * time.Hour).Format(time.RFC3339)
	boundaryTo := now.Format(time.RFC3339)
	outBoundary, _, err := runCLI(
		t, optsBoundary,
		testCmdQuery, flagFrom, boundaryFrom, "--to", boundaryTo, flagOutputShort, outputJSON,
	)
	if err != nil {
		t.Fatalf("query boundary failed: %v", err)
	}
	var rowsBoundary []AggregateRow
	if err := json.Unmarshal([]byte(outBoundary), &rowsBoundary); err != nil {
		t.Fatalf("unmarshal boundary json: %v", err)
	}
	if len(rowsBoundary) != 1 || rowsBoundary[0].Records != 1 {
		t.Fatalf("boundary rows = %+v, want only recentOpen (1 record)", rowsBoundary)
	}
	assertFloatClose(t, "boundary CPUCoreHours", rowsBoundary[0].CPUCoreHours, 0.5)
}

func TestQueryFiltersMeterWorkloadAndKind(t *testing.T) {
	objs := sampleQueryFixtureObjects()

	// Filter by --meter storage-meter and --kind pvc (alias for PersistentVolumeClaim).
	opts, _, _ := newFakeCLIOptions(t, testNSAlpha, objs...)
	out, _, err := runCLI(
		t, opts,
		testCmdQuery, "--meter", testMeterStorage, "--kind", "pvc",
		flagGroupBy, GroupKind, flagOutputShort, outputJSON,
	)
	if err != nil {
		t.Fatalf("query filter kind failed: %v", err)
	}
	var rows []AggregateRow
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatalf("unmarshal filtered json: %v", err)
	}
	if len(rows) != 1 || rows[0].Kind != testKindPVC {
		t.Fatalf("filtered rows = %+v, want single PVC group", rows)
	}
	assertFloatClose(t, "PVCStorageGiBHours", rows[0].PVCStorageGiBHours, 4.0)

	// Filter across namespaces by --workload Deployment/web-api.
	optsWL, _, _ := newFakeCLIOptions(t, testNSAlpha, objs...)
	outWL, _, err := runCLI(
		t, optsWL,
		testCmdQuery, "-A", "--workload", testKindDeploy+"/"+testDeployWeb,
		flagOutputShort, outputJSON,
	)
	if err != nil {
		t.Fatalf("query workload filter failed: %v", err)
	}
	var rowsWL []AggregateRow
	if err := json.Unmarshal([]byte(outWL), &rowsWL); err != nil {
		t.Fatalf("unmarshal workload json: %v", err)
	}
	if len(rowsWL) != 1 || rowsWL[0].Namespace != testNSBeta {
		t.Fatalf("workload filtered rows = %+v, want single team-beta row", rowsWL)
	}
}

func TestExportFormatsJSONLCSVAndFOCUS(t *testing.T) {
	now := fixedTestNow()
	wStart := now.Add(-2 * time.Hour)
	wEnd := now.Add(-1 * time.Hour)

	podRec := makeUsageObject(
		testNSAlpha, "exp-pod-0", testMeterCluster,
		testKindPod, testPodTrainer, testKindDeploy, testDeployTrainer,
		wStart, wEnd, 3600, true,
		meteringv1alpha1.UsageQuantities{
			CPUMilliCoreSeconds:         3600000,
			MemoryByteSeconds:           2 * gibByteSeconds,
			EphemeralStorageByteSeconds: gibByteSeconds / 2,
			StorageByteSeconds:          3 * gibByteSeconds,
			SnapshotStorageByteSeconds:  4 * gibByteSeconds,
			ExtendedSeconds: map[string]int64{
				testGPUKey: 7200,
				testAMDKey: 3600,
			},
		},
		map[string]string{testDimTeam: testTeamML, "env": "prod"},
	)

	t.Run("jsonl", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, podRec)
		out, _, err := runCLI(t, opts, testCmdExport, flagFormat, formatJSONL)
		if err != nil {
			t.Fatalf("export jsonl failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 1 {
			t.Fatalf("expected 1 JSONL line, got %d: %s", len(lines), out)
		}
		assertNoPricingKeys(t, []byte(lines[0]))

		var got exporter.ExportRecord
		if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
			t.Fatalf("unmarshal export jsonl: %v", err)
		}
		if got.RecordType != exporter.RecordTypeUsage ||
			got.Name != podRec.Name ||
			got.MeterRef != testMeterCluster ||
			got.Usage.SnapshotStorageByteSeconds != 4*gibByteSeconds {
			t.Fatalf("unexpected exported JSONL record: %+v", got)
		}
	})

	t.Run("csv", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, podRec)
		out, _, err := runCLI(t, opts, testCmdExport, flagFormat, formatCSV)
		if err != nil {
			t.Fatalf("export csv failed: %v", err)
		}
		cr := csv.NewReader(strings.NewReader(out))
		csvRows, err := cr.ReadAll()
		if err != nil {
			t.Fatalf("parse export csv: %v", err)
		}
		if len(csvRows) != 2 {
			t.Fatalf("export csv rows = %d, want 2", len(csvRows))
		}
		wantHeader := []string{
			GroupNamespace,
			"name",
			"meter",
			GroupKind,
			"workloadKind",
			"workloadName",
			"windowStart",
			"windowEnd",
			"activeSeconds",
			"cpuCoreHours",
			"memGiBHours",
			"storageGiBHours",
			"snapshotGiBHours",
			"extendedUnitsHours",
			"dimensions",
		}
		if !slices.Equal(csvRows[0], wantHeader) {
			t.Fatalf("export csv header = %v, want %v", csvRows[0], wantHeader)
		}

		r := csvRows[1]
		if r[0] != testNSAlpha || r[1] != podRec.Name || r[2] != testMeterCluster ||
			r[3] != testKindPod || r[4] != testKindDeploy || r[5] != testDeployTrainer {
			t.Fatalf("unexpected export csv identity columns: %v", r[:6])
		}
		if r[8] != "3600" || r[9] != "1" || r[10] != "2" || r[11] != "3.5" || r[12] != "4" {
			t.Fatalf("unexpected export csv metric columns: %v", r[8:13])
		}
		if r[13] != "amd.com/gpu=1.00, nvidia.com/gpu=2.00" {
			t.Fatalf("unexpected extendedUnitsHours column: %q", r[13])
		}
		var dims map[string]string
		if err := json.Unmarshal([]byte(r[14]), &dims); err != nil {
			t.Fatalf("unmarshal csv dimensions JSON %q: %v", r[14], err)
		}
		if dims[testDimTeam] != testTeamML || dims["env"] != "prod" {
			t.Fatalf("unexpected csv dimensions: %+v", dims)
		}
	})

	t.Run("focus-pure-metering-only", func(t *testing.T) {
		opts, _, _ := newFakeCLIOptions(t, testNSAlpha, podRec)
		out, _, err := runCLI(t, opts, testCmdExport, flagFormat, formatFOCUS)
		if err != nil {
			t.Fatalf("export focus failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 7 {
			t.Fatalf("expected 7 FOCUS JSONL lines, got %d:\n%s", len(lines), out)
		}

		byType := make(map[string]exporter.FOCUSRow, len(lines))
		for _, line := range lines {
			assertNoPricingKeys(t, []byte(line))
			var row exporter.FOCUSRow
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				t.Fatalf("unmarshal FOCUS line: %v\n%s", err, line)
			}
			byType[row.ResourceType] = row
			if row.SubAccountId != testNSAlpha || row.SubAccountName != testNSAlpha {
				t.Errorf("unexpected SubAccount on FOCUS row: %+v", row)
			}
			if row.XClusterName != testClusterProd ||
				row.XMeterRef != testMeterCluster ||
				row.XWorkloadKind != testKindDeploy ||
				row.XWorkloadName != testDeployTrainer {
				t.Errorf("unexpected x_ metadata on FOCUS row: %+v", row)
			}
			if !row.ChargePeriodStart.Equal(wStart) || !row.ChargePeriodEnd.Equal(wEnd) {
				t.Errorf("unexpected ChargePeriod [%v, %v)", row.ChargePeriodStart, row.ChargePeriodEnd)
			}
		}

		cpuRow := byType["Pod/cpu"]
		assertFloatClose(t, "FOCUS cpu", cpuRow.ConsumedQuantity, 1.0)
		if cpuRow.ConsumedUnit != "Core-Hours" {
			t.Errorf("cpu ConsumedUnit = %q, want Core-Hours", cpuRow.ConsumedUnit)
		}

		memRow := byType["Pod/memory"]
		assertFloatClose(t, "FOCUS memory", memRow.ConsumedQuantity, 2.0)
		if memRow.ConsumedUnit != "GiB-Hours" {
			t.Errorf("memory ConsumedUnit = %q, want GiB-Hours", memRow.ConsumedUnit)
		}

		assertFloatClose(t, "FOCUS ephemeral", byType["Pod/ephemeral-storage"].ConsumedQuantity, 0.5)
		assertFloatClose(t, "FOCUS storage", byType["Pod/storage"].ConsumedQuantity, 3.0)
		assertFloatClose(t, "FOCUS snapshot", byType["Pod/snapshot-storage"].ConsumedQuantity, 4.0)

		gpuRow := byType["Pod/"+testGPUKey]
		assertFloatClose(t, "FOCUS gpu", gpuRow.ConsumedQuantity, 2.0)
		if gpuRow.ConsumedUnit != "Unit-Hours" {
			t.Errorf("gpu ConsumedUnit = %q, want Unit-Hours", gpuRow.ConsumedUnit)
		}
		assertFloatClose(t, "FOCUS amd", byType["Pod/"+testAMDKey].ConsumedQuantity, 1.0)
	})
}

func TestKubeconfigContextNamespaceResolutionAndValidation(t *testing.T) {
	kubeconfigYAML := `apiVersion: v1
kind: Config
clusters:
- name: dev
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: alpha-ctx
  context:
    cluster: dev
    user: dev-user
    namespace: ` + testNSAlpha + `
- name: beta-ctx
  context:
    cluster: dev
    user: dev-user
    namespace: ` + testNSBeta + `
current-context: alpha-ctx
users:
- name: dev-user
  user:
    token: test-token
`
	tmpDir := t.TempDir()
	kubeCfgPath := filepath.Join(tmpDir, "config")
	if err := os.WriteFile(kubeCfgPath, []byte(kubeconfigYAML), 0o600); err != nil {
		t.Fatalf("write temp kubeconfig: %v", err)
	}

	// Explicit --kubeconfig uses current-context namespace.
	cfg, ns, err := ResolveKubeClientConfig(kubeCfgPath, "")
	if err != nil {
		t.Fatalf("ResolveKubeClientConfig explicit: %v", err)
	}
	if ns != testNSAlpha || cfg.Host != "https://127.0.0.1:6443" {
		t.Fatalf("got (host=%q, ns=%q), want ns=%q", cfg.Host, ns, testNSAlpha)
	}

	// Explicit --context switches context namespace.
	_, nsBeta, err := ResolveKubeClientConfig(kubeCfgPath, "beta-ctx")
	if err != nil {
		t.Fatalf("ResolveKubeClientConfig context override: %v", err)
	}
	if nsBeta != testNSBeta {
		t.Fatalf("context override ns = %q, want %q", nsBeta, testNSBeta)
	}

	// KUBECONFIG env var resolution when flag path is empty.
	t.Setenv("KUBECONFIG", kubeCfgPath)
	_, nsEnv, err := ResolveKubeClientConfig("", "")
	if err != nil {
		t.Fatalf("ResolveKubeClientConfig env: %v", err)
	}
	if nsEnv != testNSAlpha {
		t.Fatalf("KUBECONFIG env ns = %q, want %q", nsEnv, testNSAlpha)
	}

	// Error validations on CLI commands.
	opts, _, _ := newFakeCLIOptions(t, testNSAlpha)
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "namespace-and-all", args: []string{testCmdQuery, "-n", testNSAlpha, "-A"}},
		{name: "bad-output", args: []string{testCmdQuery, flagOutputShort, "yaml"}},
		{name: "bad-source", args: []string{testCmdQuery, "--source", "pod"}},
		{name: "bad-groupby", args: []string{testCmdQuery, flagGroupBy, "unknown"}},
		{name: "empty-dimension", args: []string{testCmdQuery, flagGroupBy, GroupDimensionPrefix}},
		{name: "from-after-to", args: []string{testCmdQuery, flagFrom, "1h", "--to", testDur24h}},
		{name: "bad-export-format", args: []string{testCmdExport, flagFormat, "parquet"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, cmdErr := runCLI(t, opts, tc.args...); cmdErr == nil {
				t.Fatalf("expected error for args %v", tc.args)
			}
		})
	}

	// Empty results produce valid outputs without errors.
	emptyOpts, _, _ := newFakeCLIOptions(t, testNSAlpha)
	if outTable, _, cmdErr := runCLI(t, emptyOpts, testCmdQuery); cmdErr != nil ||
		!strings.Contains(outTable, "No metering records found.") {
		t.Fatalf("empty table = (%q, %v)", outTable, cmdErr)
	}
	emptyJSONOpts, _, _ := newFakeCLIOptions(t, testNSAlpha)
	outJSON, _, cmdErr := runCLI(
		t, emptyJSONOpts, testCmdQuery, flagOutputShort, outputJSON,
	)
	if cmdErr != nil || strings.TrimSpace(outJSON) != "[]" {
		t.Fatalf("empty json = (%q, %v)", outJSON, cmdErr)
	}
}
