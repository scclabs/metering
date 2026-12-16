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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	opsLabelTrue = "true"
	opsAppName   = "app"
)

func TestCLIOpsStatusExplainAndAudit(t *testing.T) {
	const (
		opsNS      = "team-a"
		opsPodName = "app-0"
		opsPodUID  = "pod-uid-1"
		opsCluster = "prod"
	)
	now := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)
	settled := metav1.NewTime(now.Add(-30 * time.Minute))

	meters := meteringv1alpha1.ResourceMeterList{
		Items: []meteringv1alpha1.ResourceMeter{
			{
				ObjectMeta: metav1.ObjectMeta{Name: testMeter},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Selector: meteringv1alpha1.ResourceSelector{
						ResourceTypes: []meteringv1alpha1.MeteredResourceKind{
							meteringv1alpha1.MeteredKindPod,
							meteringv1alpha1.MeteredKindService,
						},
					},
					Dimensions: meteringv1alpha1.DimensionExtractorSpec{
						WorkloadLabels: []string{"app.kubernetes.io/name"},
						BuiltinFields:  []string{"schedulerName", "topologyZone", "draDeviceClass"},
					},
					Export: &meteringv1alpha1.ExportSpec{
						IncludeSummaries: true,
						Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
							Name: "sink-a",
							File: &meteringv1alpha1.FileSinkSpec{Directory: "/var/lib/metering"},
						}},
					},
				},
				Status: meteringv1alpha1.ResourceMeterStatus{
					ObservedNamespaces: 2,
					ObservedResources:  5,
					Shards:             []meteringv1alpha1.ShardStatus{{Index: 0, SettledWindowEnd: &settled}},
					Conditions: []metav1.Condition{
						{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Active"},
						{Type: "ExportConfigured", Status: metav1.ConditionTrue},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "unsettled-meter"},
				Spec: meteringv1alpha1.ResourceMeterSpec{
					Selector: meteringv1alpha1.ResourceSelector{Namespaces: []string{"other-ns"}},
				},
			},
		},
	}

	u1 := usageFixture{
		ns: opsNS, name: "u1", meter: testMeter, kind: "Pod", resName: opsPodName,
		wlKind: testDeploy, wlName: opsAppName, cluster: opsCluster, closed: true, active: 3600,
		start: time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC),
		usage: meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000},
	}.build()
	u1.Spec.ResourceRef.UID = opsPodUID
	u1.Labels[meteringv1alpha1.LabelExported] = "false"

	// u2 has a 1-hour gap after u1 (starts at 12:00 instead of 11:00) and saturated memory.
	u2 := usageFixture{
		ns: opsNS, name: "u2", meter: testMeter, kind: "Pod", resName: opsPodName,
		wlKind: testDeploy, wlName: opsAppName, cluster: opsCluster, closed: true, active: 3600,
		start: time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		usage: meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000, MemoryByteSeconds: math.MaxInt64},
	}.build()
	u2.Spec.ResourceRef.UID = opsPodUID
	u2.Labels[meteringv1alpha1.LabelExported] = opsLabelTrue
	u2.Status.Exported = true

	// u3 overlaps u1 from a second meter with a different window duration (15m inside 10:00..11:00).
	u3 := u1.DeepCopy()
	u3.Name = "u3"
	u3.Spec.MeterRef = "other-meter"
	u3.Spec.WindowStart = metav1.NewTime(time.Date(2026, 5, 1, 10, 15, 0, 0, time.UTC))
	u3.Spec.WindowEnd = metav1.NewTime(time.Date(2026, 5, 1, 10, 30, 0, 0, time.UTC))
	u3.Labels[meteringv1alpha1.LabelExported] = opsLabelTrue
	u3.Status.Exported = true

	sumPending := meteringv1alpha1.ResourceUsageSummary{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: opsNS, Name: "sum-1",
			Labels: map[string]string{
				meteringv1alpha1.LabelMeterName:    testMeter,
				meteringv1alpha1.LabelWindowClosed: opsLabelTrue,
				meteringv1alpha1.LabelExported:     "false",
			},
		},
		Spec: meteringv1alpha1.ResourceUsageSummarySpec{
			MeterRef:    testMeter,
			WindowStart: metav1.NewTime(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)),
			WindowEnd:   metav1.NewTime(time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)),
		},
		Status: meteringv1alpha1.ResourceUsageSummaryStatus{
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{WindowClosed: true},
		},
	}

	ctrl := true
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: opsNS, Labels: map[string]string{"env": opsCluster}}}
	claimName := "gpu-claim"
	podObj := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: opsPodName, Namespace: opsNS, UID: opsPodUID,
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "app-rs", UID: "rs-uid", Controller: &ctrl,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:       "node-1",
			SchedulerName:  "default-scheduler",
			ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu", ResourceClaimName: &claimName}},
			Containers: []corev1.Container{{
				Name: "c", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	rsMeta := metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name: "app-rs", Namespace: opsNS, UID: "rs-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: testDeploy, Name: opsAppName, UID: "dep-uid", Controller: &ctrl,
			}},
		},
	}
	depMeta := metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name: opsAppName, Namespace: opsNS, UID: "dep-uid",
			Labels: map[string]string{"app.kubernetes.io/name": "checkout"},
		},
	}
	draClaimJSON := `{"apiVersion":"resource.k8s.io/v1","kind":"ResourceClaim",` +
		`"metadata":{"name":"gpu-claim","namespace":"team-a"},` +
		`"status":{"allocation":{"devices":{"results":[{"request":"gpu","driver":"gpu.nvidia.com",` +
		`"device":"gpu-0","pool":"node-1"}],"config":[]}}},` +
		`"spec":{"devices":{"requests":[{"name":"gpu","deviceClassName":"nvidia-h100"}]}}}`
	lbClass := "service.k8s.aws/nlb"
	svcObj := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "edge-lb", Namespace: opsNS, UID: "svc-uid"},
		Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, LoadBalancerClass: &lbClass},
		Status: corev1.ServiceStatus{
			LoadBalancer: corev1.LoadBalancerStatus{Ingress: []corev1.LoadBalancerIngress{{IP: "203.0.113.5"}}},
		},
	}
	nodeObj := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"topology.kubernetes.io/zone": "az-1"}},
	}

	var sawPartialMetaAccept bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/metering.scclabs.dev/v1alpha1/resourcemeters":
			_ = json.NewEncoder(w).Encode(meters)
		case "/apis/metering.scclabs.dev/v1alpha1/resourceusages":
			if strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadataList") {
				sawPartialMetaAccept = true
			}
			items := []meteringv1alpha1.ResourceUsage{u1, u2, *u3}
			if strings.Contains(r.URL.Query().Get("labelSelector"), "exported=false") {
				items = []meteringv1alpha1.ResourceUsage{u1}
			}
			_ = json.NewEncoder(w).Encode(meteringv1alpha1.ResourceUsageList{Items: items})
		case "/apis/metering.scclabs.dev/v1alpha1/resourceusagesummaries":
			_ = json.NewEncoder(w).Encode(meteringv1alpha1.ResourceUsageSummaryList{
				Items: []meteringv1alpha1.ResourceUsageSummary{sumPending},
			})
		case "/api/v1/namespaces/team-a":
			_ = json.NewEncoder(w).Encode(nsObj)
		case "/api/v1/namespaces/team-a/pods/app-0":
			_ = json.NewEncoder(w).Encode(podObj)
		case "/api/v1/namespaces/team-a/services/edge-lb":
			_ = json.NewEncoder(w).Encode(svcObj)
		case "/apis/apps/v1/namespaces/team-a/replicasets/app-rs":
			_ = json.NewEncoder(w).Encode(rsMeta)
		case "/apis/apps/v1/namespaces/team-a/deployments/app":
			_ = json.NewEncoder(w).Encode(depMeta)
		case "/apis/resource.k8s.io/v1/namespaces/team-a/resourceclaims/gpu-claim":
			_, _ = w.Write([]byte(draClaimJSON))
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

	assertOpsStatus(t, run, &sawPartialMetaAccept)
	assertOpsExplainAndAudit(t, run, opsNS, lbClass)
}

func assertOpsStatus(t *testing.T, run func(...string) (bytes.Buffer, error), sawPartialMetaAccept *bool) {
	t.Helper()
	out, err := run("status", "--check-export", "-o", "json")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !*sawPartialMetaAccept {
		t.Fatalf("expected status --check-export to request PartialObjectMetadataList")
	}
	var stRows []meterStatusRow
	if err := json.Unmarshal(out.Bytes(), &stRows); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if len(stRows) != 2 || stRows[0].PendingExportCnt == nil ||
		*stRows[0].PendingExportCnt != 2 || stRows[0].MaxLag != "30m0s" ||
		stRows[0].ReadyReason != "Active" || stRows[0].ExportConfigured != "True" {
		t.Fatalf("unexpected status row 0: %+v", stRows)
	}
	if stRows[1].MaxLag != "n/a" {
		t.Fatalf("expected unsettled meter MaxLag=n/a, got %q", stRows[1].MaxLag)
	}
}

func assertOpsExplainAndAudit(t *testing.T, run func(...string) (bytes.Buffer, error), opsNS, lbClass string) {
	t.Helper()
	out, err := run("explain", "pod/app-0", "-n", opsNS, "-o", "json")
	if err != nil {
		t.Fatalf("explain pod: %v", err)
	}
	var expRep explainReport
	if err := json.Unmarshal(out.Bytes(), &expRep); err != nil {
		t.Fatalf("unmarshal explain: %v", err)
	}
	m0 := expRep.Meters[0]
	if !m0.Matched || !m0.Active || m0.Dimensions["topologyZone"] != "az-1" ||
		m0.Dimensions["app.kubernetes.io/name"] != "checkout" ||
		m0.WorkloadRef == nil || m0.WorkloadRef.Kind != testDeploy || m0.WorkloadRef.Name != opsAppName ||
		m0.Requests["dra.resource.k8s.io/nvidia-h100"] != "1" {
		t.Fatalf("unexpected explain pod report: %+v", m0)
	}

	out, err = run("explain", "svc/edge-lb", "-n", opsNS, "-o", "json")
	if err != nil {
		t.Fatalf("explain svc: %v", err)
	}
	var svcRep explainReport
	if err := json.Unmarshal(out.Bytes(), &svcRep); err != nil {
		t.Fatalf("unmarshal svc explain: %v", err)
	}
	if !svcRep.Meters[0].Active || svcRep.Meters[0].Dimensions["loadBalancerClass"] != lbClass {
		t.Fatalf("unexpected svc explain: %+v", svcRep.Meters[0])
	}

	out, err = run("audit", "-A", "-o", "json")
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	var audRep auditReport
	if err := json.Unmarshal(out.Bytes(), &audRep); err != nil {
		t.Fatalf("unmarshal audit: %v", err)
	}
	if audRep.WindowGaps != 1 || audRep.Overlaps != 1 || audRep.ExportBacklog != 1 || audRep.Saturated != 1 {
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
						MatchLabels: map[string]string{"dedicated": opsLabelTrue},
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
	dedicatedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-node",
			Labels: map[string]string{
				"dedicated": opsLabelTrue,
				meteringv1alpha1.DefaultTenantNamespaceLabel: ns,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16")},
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
		case "/api/v1/nodes/gpu-node":
			_ = json.NewEncoder(w).Encode(dedicatedNode)
		case "/apis/gateway.networking.k8s.io/v1/namespaces/team-a/gateways/gw-1":
			_, _ = w.Write([]byte(gwJSON))
		case "/apis/snapshot.storage.k8s.io/v1/namespaces/team-a/volumesnapshots/snap-1":
			_, _ = w.Write([]byte(vsJSON))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	runExplain := func(target string, extra ...string) explainReport {
		var out, errOut bytes.Buffer
		args := append([]string{"explain", target, "-o", "json"}, extra...)
		err := Run(context.Background(), Options{
			LoadConfig: func(string, string) (*rest.Config, string, error) {
				return &rest.Config{Host: srv.URL}, ns, nil
			},
			Out: &out, ErrOut: &errOut, Now: func() time.Time { return now },
		}, args)
		if err != nil {
			t.Fatalf("explain %s: %v", target, err)
		}
		var rep explainReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("unmarshal explain %s: %v", target, err)
		}
		return rep
	}

	gwRep := runExplain("gw/gw-1", "-n", ns)
	if !gwRep.Meters[0].Matched || !gwRep.Meters[0].Active ||
		gwRep.Meters[0].Dimensions["gatewayClassName"] != "envoy" {
		t.Fatalf("unexpected gateway explain: %+v", gwRep)
	}

	vsRep := runExplain("vs/snap-1", "-n", ns)
	if !vsRep.Meters[0].Matched || !vsRep.Meters[0].Active ||
		vsRep.Meters[0].Dimensions["volumeSnapshotClassName"] != "csi-snap" {
		t.Fatalf("unexpected volumesnapshot explain: %+v", vsRep)
	}

	nodeRep := runExplain("node/shared-node", "-n", "wrong-ns")
	if nodeRep.Namespace != "" || nodeRep.Meters[0].Matched {
		t.Fatalf("expected unmatched node to ignore -n and report Matched=false: %+v", nodeRep)
	}

	// Even if -n points to another namespace, Node resolves its tenant namespace from its label.
	dedRep := runExplain("node/gpu-node", "-n", "wrong-ns")
	if dedRep.Namespace != "" || !dedRep.Meters[0].Matched || !dedRep.Meters[0].Active ||
		dedRep.Meters[0].TenantNamespace != ns {
		t.Fatalf("expected dedicated node to resolve tenant namespace %q ignoring -n: %+v", ns, dedRep)
	}
}
