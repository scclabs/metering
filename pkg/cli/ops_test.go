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
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter/parquet"
)

func TestCLIExportParquetAndOpsCommands(t *testing.T) {
	const (
		opsNS      = "team-a"
		opsPodName = "app-0"
		opsPodUID  = "pod-uid-1"
		opsCluster = "prod"
	)
	now := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)
	settled := metav1.NewTime(now.Add(-30 * time.Minute))

	meters := meteringv1alpha1.ResourceMeterList{
		Items: []meteringv1alpha1.ResourceMeter{{
			ObjectMeta: metav1.ObjectMeta{Name: testMeter},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindPod},
				},
				Dimensions: meteringv1alpha1.DimensionExtractorSpec{
					BuiltinFields: []string{"schedulerName", "topologyZone"},
				},
			},
			Status: meteringv1alpha1.ResourceMeterStatus{
				ObservedNamespaces: 2,
				ObservedResources:  5,
				Shards:             []meteringv1alpha1.ShardStatus{{Index: 0, SettledWindowEnd: &settled}},
				Conditions:         []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}},
			},
		}},
	}

	u1 := usageFixture{
		ns: opsNS, name: "u1", meter: testMeter, kind: "Pod", resName: opsPodName,
		wlKind: "Deployment", wlName: "app", cluster: opsCluster, closed: true, active: 3600,
		start: time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC),
		usage: meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000},
	}.build()
	u1.Spec.ResourceRef.UID = opsPodUID
	u1.Labels[meteringv1alpha1.LabelExported] = "false"

	// u2 has a 1-hour gap after u1 (starts at 12:00 instead of 11:00) and saturated memory.
	u2 := usageFixture{
		ns: opsNS, name: "u2", meter: testMeter, kind: "Pod", resName: opsPodName,
		wlKind: "Deployment", wlName: "app", cluster: opsCluster, closed: true, active: 3600,
		start: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		usage: meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000, MemoryByteSeconds: math.MaxInt64},
	}.build()
	u2.Spec.ResourceRef.UID = opsPodUID

	// u3 overlaps u1 from a second meter on the same resource and windowStart.
	u3 := u1.DeepCopy()
	u3.Name = "u3"
	u3.Spec.MeterRef = "other-meter"

	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: opsNS, Labels: map[string]string{"env": opsCluster}}}
	podObj := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: opsPodName, Namespace: opsNS, UID: opsPodUID,
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		},
		Spec: corev1.PodSpec{
			NodeName:      "node-1",
			SchedulerName: "default-scheduler",
			Containers: []corev1.Container{{
				Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	nodeObj := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"topology.kubernetes.io/zone": "az-1"}},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/metering.scclabs.dev/v1alpha1/resourcemeters":
			_ = json.NewEncoder(w).Encode(meters)
		case "/apis/metering.scclabs.dev/v1alpha1/resourceusages":
			items := []meteringv1alpha1.ResourceUsage{u1, u2, *u3}
			if strings.Contains(r.URL.Query().Get("labelSelector"), "exported=false") {
				items = []meteringv1alpha1.ResourceUsage{u1}
			}
			_ = json.NewEncoder(w).Encode(meteringv1alpha1.ResourceUsageList{Items: items})
		case "/api/v1/namespaces/team-a":
			_ = json.NewEncoder(w).Encode(nsObj)
		case "/api/v1/namespaces/team-a/pods/app-0":
			_ = json.NewEncoder(w).Encode(podObj)
		case "/api/v1/nodes/node-1":
			_ = json.NewEncoder(w).Encode(nodeObj)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	run := func(args ...string) (bytes.Buffer, error) {
		var out, errOut bytes.Buffer
		err := Run(context.Background(), Options{
			LoadConfig: func(string, string) (*rest.Config, string, error) {
				return &rest.Config{Host: srv.URL}, opsNS, nil
			},
			Out: &out, ErrOut: &errOut, Now: func() time.Time { return now },
		}, args)
		return out, err
	}

	// 1. F1: export --format parquet
	out, err := run("export", "-A", "--format", "parquet", "--compression", "zstd")
	if err != nil {
		t.Fatalf("export parquet: %v", err)
	}
	rows, err := parquetgo.Read[parquet.Row](bytes.NewReader(out.Bytes()), int64(out.Len()))
	if err != nil || len(rows) == 0 {
		t.Fatalf("read exported parquet: err=%v rows=%d", err, len(rows))
	}

	// 2. F6: status --check-export -o json
	out, err = run("status", "--check-export", "-o", "json")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	var stRows []meterStatusRow
	if err := json.Unmarshal(out.Bytes(), &stRows); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if len(stRows) != 1 || stRows[0].PendingExportCnt == nil ||
		*stRows[0].PendingExportCnt != 1 || stRows[0].MaxLag != "30m0s" {
		t.Fatalf("unexpected status rows: %+v", stRows)
	}

	// 3. F6: explain pod/app-0 -n team-a -o json
	out, err = run("explain", "pod/app-0", "-n", opsNS, "-o", "json")
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	var expRep explainReport
	if err := json.Unmarshal(out.Bytes(), &expRep); err != nil {
		t.Fatalf("unmarshal explain: %v", err)
	}
	if len(expRep.Meters) != 1 || !expRep.Meters[0].Matched || !expRep.Meters[0].Active ||
		expRep.Meters[0].Dimensions["topologyZone"] != "az-1" {
		t.Fatalf("unexpected explain report: %+v", expRep)
	}

	// 4. F6: audit -A -o json
	out, err = run("audit", "-A", "-o", "json")
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	var audRep auditReport
	if err := json.Unmarshal(out.Bytes(), &audRep); err != nil {
		t.Fatalf("unmarshal audit: %v", err)
	}
	if audRep.WindowGaps != 1 || audRep.Overlaps != 1 || audRep.Saturated != 1 {
		t.Fatalf("unexpected audit report: %+v", audRep)
	}
}

func TestExplainGatewaySnapshotAndNodeMatching(t *testing.T) {
	const ns = "team-a"
	now := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)

	meters := meteringv1alpha1.ResourceMeterList{
		Items: []meteringv1alpha1.ResourceMeter{{
			ObjectMeta: metav1.ObjectMeta{Name: "infra-meter"},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				Selector: meteringv1alpha1.ResourceSelector{
					Namespaces: []string{ns},
					ResourceTypes: []meteringv1alpha1.MeteredResourceKind{
						meteringv1alpha1.MeteredKindGateway,
						meteringv1alpha1.MeteredKindVolumeSnapshot,
						meteringv1alpha1.MeteredKindNode,
					},
				},
				NodeMetering: &meteringv1alpha1.NodeMeteringPolicy{
					NodeSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"dedicated": "true"},
					},
				},
			},
		}},
	}

	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
	unmatchedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-node"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
		},
	}
	gwJSON := `{"apiVersion":"gateway.networking.k8s.io/v1","kind":"Gateway",` +
		`"metadata":{"name":"gw-1","namespace":"team-a","uid":"gw-uid",` +
		`"creationTimestamp":"2026-05-01T10:00:00Z"},` +
		`"spec":{"gatewayClassName":"envoy"},` +
		`"status":{"addresses":[{"value":"203.0.113.10"}],` +
		`"conditions":[{"type":"Programmed","status":"True","lastTransitionTime":"2026-05-01T10:01:00Z"}]}}`
	vsJSON := `{"apiVersion":"snapshot.storage.k8s.io/v1","kind":"VolumeSnapshot",` +
		`"metadata":{"name":"snap-1","namespace":"team-a","uid":"vs-uid",` +
		`"creationTimestamp":"2026-05-01T10:00:00Z"},` +
		`"spec":{"volumeSnapshotClassName":"csi-snap"},` +
		`"status":{"readyToUse":true,"restoreSize":"20Gi","creationTime":"2026-05-01T10:02:00Z"}}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/metering.scclabs.dev/v1alpha1/resourcemeters":
			_ = json.NewEncoder(w).Encode(meters)
		case "/api/v1/namespaces/team-a":
			_ = json.NewEncoder(w).Encode(nsObj)
		case "/api/v1/nodes/shared-node":
			_ = json.NewEncoder(w).Encode(unmatchedNode)
		case "/apis/gateway.networking.k8s.io/v1/namespaces/team-a/gateways/gw-1":
			_, _ = w.Write([]byte(gwJSON))
		case "/apis/snapshot.storage.k8s.io/v1/namespaces/team-a/volumesnapshots/snap-1":
			_, _ = w.Write([]byte(vsJSON))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	runExplain := func(target string) explainReport {
		var out, errOut bytes.Buffer
		err := Run(context.Background(), Options{
			LoadConfig: func(string, string) (*rest.Config, string, error) {
				return &rest.Config{Host: srv.URL}, ns, nil
			},
			Out: &out, ErrOut: &errOut, Now: func() time.Time { return now },
		}, []string{"explain", target, "-n", ns, "-o", "json"})
		if err != nil {
			t.Fatalf("explain %s: %v", target, err)
		}
		var rep explainReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("unmarshal explain %s: %v", target, err)
		}
		return rep
	}

	gwRep := runExplain("gw/gw-1")
	if !gwRep.Meters[0].Matched || !gwRep.Meters[0].Active ||
		gwRep.Meters[0].Dimensions["gatewayClassName"] != "envoy" {
		t.Fatalf("unexpected gateway explain: %+v", gwRep)
	}

	vsRep := runExplain("vs/snap-1")
	if !vsRep.Meters[0].Matched || !vsRep.Meters[0].Active ||
		vsRep.Meters[0].Dimensions["volumeSnapshotClassName"] != "csi-snap" {
		t.Fatalf("unexpected volumesnapshot explain: %+v", vsRep)
	}

	nodeRep := runExplain("node/shared-node")
	if nodeRep.Meters[0].Matched {
		t.Fatalf("expected unmatched node without tenant label to report Matched=false: %+v", nodeRep)
	}
}
