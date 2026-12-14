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
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

const statusUsage = `Show health, shard watermark lag, overlap warnings and optional export backlog for ResourceMeters.

Usage:
  kubectl-metering status [flags]

Flags:
      --check-export   Count sealed ResourceUsages with exported=false across all namespaces
  -o, --output FORMAT  Output format: table (default) or json
`

const explainUsage = `Explain how ResourceMeters match a Kubernetes resource and what requests/dimensions are extracted.

Usage:
  kubectl-metering explain <kind>/<name> [-n NAMESPACE] [flags]

Supported kinds:
  pod (po), pvc (persistentvolumeclaim), volumesnapshot (vs), service (svc),
  gateway (gw), node (no), resourcequota (quota)

Flags:
  -n, --namespace NS   Namespace of the resource (defaults to kubeconfig context namespace)
  -o, --output FORMAT  Output format: text (default) or json
`

const auditUsage = `Audit sealed metering records for window gaps, export backlog, overlapping meters and saturation.

Usage:
  kubectl-metering audit [flags]

Audit flags:
  -o, --output FORMAT  Output format: text (default) or json

` + selectionUsage

type meterStatusRow struct {
	Name             string   `json:"name"`
	LedgerMode       string   `json:"ledgerMode"`
	Window           string   `json:"window"`
	Paused           bool     `json:"paused"`
	DryRun           bool     `json:"dryRun"`
	Namespaces       int32    `json:"namespaces"`
	Resources        int32    `json:"resources"`
	Shards           int      `json:"shards"`
	MaxLag           string   `json:"maxLag"`
	Overlaps         []string `json:"overlaps,omitempty"`
	Ready            string   `json:"ready"`
	PendingExportCnt *int     `json:"pendingExportCount,omitempty"`
}

func runStatus(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var checkExport bool
	output := "table"
	fs := newFlagSet("status")
	g.register(fs)
	fs.BoolVar(&checkExport, "check-export", false, "count sealed ResourceUsages with exported=false")
	fs.StringVar(&output, "output", "table", "output format (table or json)")
	fs.StringVar(&output, "o", "table", "shorthand for --output")
	if err := parseSubcommand(fs, args); err != nil {
		return helpOrErr(err, opts.Out, statusUsage)
	}
	cfg, _, err := opts.LoadConfig(g.kubeconfig, g.kubeContext)
	if err != nil {
		return err
	}
	rc, err := newMeteringRESTClient(cfg)
	if err != nil {
		return err
	}
	var meters meteringv1alpha1.ResourceMeterList
	if err := rc.Get().Resource("resourcemeters").Do(ctx).Into(&meters); err != nil {
		return fmt.Errorf("list resourcemeters: %w", err)
	}

	pendingByMeter := map[string]int{}
	if checkExport {
		sel := meteringv1alpha1.LabelWindowClosed + "=true," + meteringv1alpha1.LabelExported + "=false"
		err := streamRecords(ctx, rc, listRequest{Source: SourceUsage, LabelSelector: sel}, func(lr listedRecord) error {
			pendingByMeter[lr.Export.MeterRef]++
			return nil
		})
		if err != nil {
			return err
		}
	}

	now := opts.Now().UTC()
	rows := make([]meterStatusRow, 0, len(meters.Items))
	for i := range meters.Items {
		m := &meters.Items[i]
		var maxLag time.Duration
		for _, sh := range m.Status.Shards {
			if sh.SettledWindowEnd != nil {
				if lag := now.Sub(sh.SettledWindowEnd.UTC()); lag > maxLag {
					maxLag = lag
				}
			}
		}
		ready := "Unknown"
		for _, c := range m.Status.Conditions {
			if c.Type == "Ready" {
				ready = string(c.Status)
				break
			}
		}
		row := meterStatusRow{
			Name:       m.Name,
			LedgerMode: string(m.Spec.EffectiveLedgerMode()),
			Window:     m.Spec.EffectiveWindowDuration().String(),
			Paused:     m.Spec.Paused,
			DryRun:     m.Spec.DryRun,
			Namespaces: m.Status.ObservedNamespaces,
			Resources:  m.Status.ObservedResources,
			Shards:     len(m.Status.Shards),
			MaxLag:     maxLag.Truncate(time.Second).String(),
			Overlaps:   m.Status.OverlappingMeters,
			Ready:      ready,
		}
		if checkExport {
			cnt := pendingByMeter[m.Name]
			row.PendingExportCnt = &cnt
		}
		rows = append(rows, row)
	}

	if strings.EqualFold(output, "json") {
		enc := json.NewEncoder(opts.Out)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}
	tw := tabwriter.NewWriter(opts.Out, 0, 2, 2, ' ', 0)
	if checkExport {
		_, _ = fmt.Fprintln(tw,
			"NAME\tLEDGER\tWINDOW\tPAUSED\tDRYRUN\tNS\tRES\tSHARDS\tMAX_LAG\tREADY\tOVERLAPS\tPENDING_EXPORT")
	} else {
		_, _ = fmt.Fprintln(tw, "NAME\tLEDGER\tWINDOW\tPAUSED\tDRYRUN\tNS\tRES\tSHARDS\tMAX_LAG\tREADY\tOVERLAPS")
	}
	for _, r := range rows {
		ov := "-"
		if len(r.Overlaps) > 0 {
			ov = strings.Join(r.Overlaps, ",")
		}
		if checkExport && r.PendingExportCnt != nil {
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%t\t%d\t%d\t%d\t%s\t%s\t%s\t%d\n",
				r.Name, r.LedgerMode, r.Window, r.Paused, r.DryRun, r.Namespaces, r.Resources,
				r.Shards, r.MaxLag, r.Ready, ov, *r.PendingExportCnt)
		} else {
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%t\t%d\t%d\t%d\t%s\t%s\t%s\n",
				r.Name, r.LedgerMode, r.Window, r.Paused, r.DryRun, r.Namespaces, r.Resources, r.Shards, r.MaxLag, r.Ready, ov)
		}
	}
	return tw.Flush()
}

type explainMeterMatch struct {
	Meter      string            `json:"meter"`
	Matched    bool              `json:"matched"`
	Reason     string            `json:"reason,omitempty"`
	Active     bool              `json:"active"`
	Requests   map[string]string `json:"requests,omitempty"`
	Dimensions map[string]string `json:"dimensions,omitempty"`
}

type explainReport struct {
	Kind      string              `json:"kind"`
	Namespace string              `json:"namespace,omitempty"`
	Name      string              `json:"name"`
	Protected bool                `json:"protectedNamespace,omitempty"`
	Meters    []explainMeterMatch `json:"meters"`
}

func runExplain(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var namespace string
	output := "text"
	fs := newFlagSet("explain")
	g.register(fs)
	fs.StringVar(&namespace, "namespace", "", "resource namespace")
	fs.StringVar(&namespace, "n", "", "shorthand for --namespace")
	fs.StringVar(&output, "output", "text", "output format (text or json)")
	fs.StringVar(&output, "o", "text", "shorthand for --output")
	// Support flags both before and after the positional <kind>/<name> argument, honoring "--".
	var posArgs, flagArgs []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if a == "-h" || a == "--help" {
			return helpOrErr(flag.ErrHelp, opts.Out, explainUsage)
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			flagArgs = append(flagArgs, a)
			if !strings.Contains(a, "=") {
				name := strings.TrimLeft(a, "-")
				if fl := fs.Lookup(name); fl != nil {
					if bf, isBool := fl.Value.(interface{ IsBoolFlag() bool }); !isBool || !bf.IsBoolFlag() {
						if i+1 < len(args) {
							i++
							flagArgs = append(flagArgs, args[i])
						}
					}
				} else if i+1 < len(args) {
					i++
					flagArgs = append(flagArgs, args[i])
				}
			}
			continue
		}
		posArgs = append(posArgs, a)
	}
	if err := fs.Parse(flagArgs); err != nil {
		return helpOrErr(err, opts.Out, explainUsage)
	}
	posArgs = append(posArgs, fs.Args()...)
	if len(posArgs) != 1 {
		return errors.New("explain requires one argument in <kind>/<name> format (for example pod/my-app)")
	}
	parts := strings.SplitN(posArgs[0], "/", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return fmt.Errorf("invalid resource argument %q: expected <kind>/<name>", posArgs[0])
	}
	kind, err := canonicalExplainKind(parts[0])
	if err != nil {
		return err
	}
	resName := strings.TrimSpace(parts[1])

	cfg, defNS, err := opts.LoadConfig(g.kubeconfig, g.kubeContext)
	if err != nil {
		return err
	}
	if kind != meteringv1alpha1.MeteredKindNode && strings.TrimSpace(namespace) == "" {
		namespace = defNS
	}
	coreRC, err := newCoreRESTClient(cfg)
	if err != nil {
		return err
	}
	meterRC, err := newMeteringRESTClient(cfg)
	if err != nil {
		return err
	}
	var meters meteringv1alpha1.ResourceMeterList
	if err := meterRC.Get().Resource("resourcemeters").Do(ctx).Into(&meters); err != nil {
		return fmt.Errorf("list resourcemeters: %w", err)
	}

	target, err := fetchExplainTarget(ctx, cfg, coreRC, kind, namespace, resName)
	if err != nil {
		return err
	}

	protected := namespace != "" && slices.Contains(meteringv1alpha1.ProtectedSystemNamespaces, namespace)
	rep := explainReport{Kind: string(kind), Namespace: namespace, Name: resName, Protected: protected}
	for i := range meters.Items {
		m := &meters.Items[i]
		match := explainOneMeter(ctx, coreRC, m, kind, target)
		rep.Meters = append(rep.Meters, match)
	}

	return writeExplainReport(opts.Out, rep, output)
}

type explainTarget struct {
	ns         *corev1.Namespace
	obj        metav1.Object
	pod        *corev1.Pod
	pvc        *corev1.PersistentVolumeClaim
	svc        *corev1.Service
	node       *corev1.Node
	rq         *corev1.ResourceQuota
	vs         *unstructured.Unstructured
	gw         *unstructured.Unstructured
	nodeLabels map[string]string
}

func fetchExplainTarget(
	ctx context.Context, cfg *rest.Config, coreRC rest.Interface,
	kind meteringv1alpha1.MeteredResourceKind, namespace, resName string,
) (explainTarget, error) {
	var t explainTarget
	if namespace != "" {
		var ns corev1.Namespace
		if err := coreRC.Get().Resource("namespaces").Name(namespace).Do(ctx).Into(&ns); err != nil {
			return t, fmt.Errorf("get namespace %q: %w", namespace, err)
		}
		t.ns = &ns
	}
	switch kind {
	case meteringv1alpha1.MeteredKindPod:
		t.pod = &corev1.Pod{}
		if err := coreRC.Get().Namespace(namespace).Resource("pods").Name(resName).Do(ctx).Into(t.pod); err != nil {
			return t, fmt.Errorf("get pod %s/%s: %w", namespace, resName, err)
		}
		t.obj = t.pod
	case meteringv1alpha1.MeteredKindPVC:
		t.pvc = &corev1.PersistentVolumeClaim{}
		err := coreRC.Get().Namespace(namespace).Resource("persistentvolumeclaims").Name(resName).Do(ctx).Into(t.pvc)
		if err != nil {
			return t, fmt.Errorf("get pvc %s/%s: %w", namespace, resName, err)
		}
		t.obj = t.pvc
	case meteringv1alpha1.MeteredKindService:
		t.svc = &corev1.Service{}
		if err := coreRC.Get().Namespace(namespace).Resource("services").Name(resName).Do(ctx).Into(t.svc); err != nil {
			return t, fmt.Errorf("get service %s/%s: %w", namespace, resName, err)
		}
		t.obj = t.svc
	case meteringv1alpha1.MeteredKindResourceQuota:
		t.rq = &corev1.ResourceQuota{}
		err := coreRC.Get().Namespace(namespace).Resource("resourcequotas").Name(resName).Do(ctx).Into(t.rq)
		if err != nil {
			return t, fmt.Errorf("get resourcequota %s/%s: %w", namespace, resName, err)
		}
		t.obj = t.rq
	case meteringv1alpha1.MeteredKindNode:
		t.node = &corev1.Node{}
		if err := coreRC.Get().Resource("nodes").Name(resName).Do(ctx).Into(t.node); err != nil {
			return t, fmt.Errorf("get node %s: %w", resName, err)
		}
		t.obj = t.node
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		u, err := fetchUnstructuredREST(ctx, cfg, metering.VolumeSnapshotGroup, "v1", "volumesnapshots", namespace, resName)
		if err != nil {
			return t, err
		}
		t.vs, t.obj = u, u
	case meteringv1alpha1.MeteredKindGateway:
		u, err := fetchUnstructuredREST(ctx, cfg, metering.GatewayGroup, "v1", "gateways", namespace, resName)
		if err != nil {
			return t, err
		}
		t.gw, t.obj = u, u
	}
	if t.pod != nil && t.pod.Spec.NodeName != "" {
		var n corev1.Node
		if err := coreRC.Get().Resource("nodes").Name(t.pod.Spec.NodeName).Do(ctx).Into(&n); err == nil {
			t.nodeLabels = n.Labels
		}
	} else if t.node != nil {
		t.nodeLabels = t.node.Labels
	}
	return t, nil
}

func fetchUnstructuredREST(
	ctx context.Context, base *rest.Config, group, version, resource, namespace, name string,
) (*unstructured.Unstructured, error) {
	rc, err := newCoreRESTClient(base)
	if err != nil {
		return nil, err
	}
	raw, err := rc.Get().AbsPath("/apis", group, version, "namespaces", namespace, resource, name).DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("get %s %s/%s: %w", resource, namespace, name, err)
	}
	u := &unstructured.Unstructured{}
	if err := json.Unmarshal(raw, &u.Object); err != nil {
		return nil, fmt.Errorf("decode %s %s/%s: %w", resource, namespace, name, err)
	}
	return u, nil
}

func writeExplainReport(out io.Writer, rep explainReport, output string) error {
	if strings.EqualFold(output, "json") {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	_, _ = fmt.Fprintf(out, "Resource: %s %s/%s\n", rep.Kind, rep.Namespace, rep.Name)
	if rep.Protected {
		_, _ = fmt.Fprintln(out, "Protected Namespace: true (never metered)")
	}
	for _, mm := range rep.Meters {
		_, _ = fmt.Fprintf(out, "\nMeter %q: matched=%t active=%t", mm.Meter, mm.Matched, mm.Active)
		if mm.Reason != "" {
			_, _ = fmt.Fprintf(out, " (%s)", mm.Reason)
		}
		_, _ = fmt.Fprintln(out)
		if len(mm.Requests) > 0 {
			_, _ = fmt.Fprintf(out, "  Requests: %v\n", mm.Requests)
		}
		if len(mm.Dimensions) > 0 {
			_, _ = fmt.Fprintf(out, "  Dimensions: %v\n", mm.Dimensions)
		}
	}
	return nil
}

func explainOneMeter(
	ctx context.Context, coreRC rest.Interface,
	m *meteringv1alpha1.ResourceMeter, kind meteringv1alpha1.MeteredResourceKind,
	t explainTarget,
) explainMeterMatch {
	ns, obj, pod, pvc, svc, node, rq, nodeLabels := t.ns, t.obj, t.pod, t.pvc, t.svc, t.node, t.rq, t.nodeLabels
	res := explainMeterMatch{Meter: m.Name}
	okObj, reasonObj := metering.MatchObject(&m.Spec, nil, nil, kind, obj, meteringv1alpha1.ProtectedSystemNamespaces)
	if !okObj {
		res.Reason = reasonObj
		return res
	}
	if kind == meteringv1alpha1.MeteredKindNode && ns == nil {
		lblKey := m.Spec.NodeMetering.EffectiveTenantNamespaceLabel()
		tenantNSName := strings.TrimSpace(obj.GetLabels()[lblKey])
		var tenantNS corev1.Namespace
		if err := coreRC.Get().Resource("namespaces").Name(tenantNSName).Do(ctx).Into(&tenantNS); err != nil {
			res.Reason = fmt.Sprintf("node tenant namespace %q not found", tenantNSName)
			return res
		}
		ns = &tenantNS
	}
	if ns != nil {
		if okNS, reasonNS := metering.MatchNamespace(
			m.Spec.Selector, nil, ns, meteringv1alpha1.ProtectedSystemNamespaces,
		); !okNS {
			res.Reason = reasonNS
			return res
		}
	}
	res.Matched = true
	if m.Spec.Paused {
		res.Reason = "meter is paused"
	} else if m.Spec.DryRun {
		res.Reason = "meter is in dryRun mode"
	}
	var reqs corev1.ResourceList
	var builtin, extra map[string]string
	switch kind {
	case meteringv1alpha1.MeteredKindPod:
		_, _, res.Active = metering.PodLifecycleWithPolicy(pod, nil, m.Spec.PodPolicy.EffectiveStartPolicy())
		reqs = metering.EffectivePodRequestsWithPolicy(pod, m.Spec.PodPolicy, nil)
		builtin = metering.AppendNodeTopologyBuiltinFields(metering.ExtractPodBuiltinFields(pod), nodeLabels)
	case meteringv1alpha1.MeteredKindPVC:
		res.Active = pvc.Status.Phase == corev1.ClaimBound
		reqs = metering.EffectivePVCRequests(pvc)
		extra = metering.PVCExtraDimensions(pvc)
	case meteringv1alpha1.MeteredKindService:
		reqs = metering.EffectiveLoadBalancerServiceRequests(svc)
		res.Active = len(reqs) > 0
	case meteringv1alpha1.MeteredKindResourceQuota:
		reqs = metering.EffectiveResourceQuotaRequests(rq)
		res.Active = len(reqs) > 0
	case meteringv1alpha1.MeteredKindNode:
		reqs = metering.EffectiveNodeRequests(node)
		res.Active = len(reqs) > 0
		base := map[string]string{metering.DimensionNodeName: node.Name}
		builtin = metering.AppendNodeTopologyBuiltinFields(base, nodeLabels)
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		info := metering.ParseVolumeSnapshot(t.vs)
		res.Active = info.ReadyToUse && info.RestoreSize != nil && info.RestoreSize.Sign() > 0
		reqs = metering.EffectiveVolumeSnapshotRequests(info.RestoreSize)
		if info.ClassName != "" {
			extra = map[string]string{metering.DimensionVolumeSnapshotClass: info.ClassName}
		}
	case meteringv1alpha1.MeteredKindGateway:
		info := metering.ParseGateway(t.gw)
		res.Active = info.Provisioned
		reqs = metering.EffectiveGatewayRequests(t.gw)
		if info.ClassName != "" {
			extra = map[string]string{metering.DimensionGatewayClass: info.ClassName}
		}
	}
	if len(reqs) > 0 {
		res.Requests = make(map[string]string, len(reqs))
		for k, q := range reqs {
			res.Requests[string(k)] = q.String()
		}
	}
	var nsLabels, nsAnns map[string]string
	if ns != nil {
		nsLabels, nsAnns = ns.Labels, ns.Annotations
	}
	res.Dimensions = metering.ExtractDimensions(m.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels: nsLabels, NamespaceAnnotations: nsAnns,
		NodeLabels: nodeLabels, ResourceLabels: obj.GetLabels(), ResourceAnnotations: obj.GetAnnotations(),
		BuiltinFields: builtin, Extra: extra,
	})
	return res
}

func canonicalExplainKind(raw string) (meteringv1alpha1.MeteredResourceKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pod", "pods", "po":
		return meteringv1alpha1.MeteredKindPod, nil
	case "pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims":
		return meteringv1alpha1.MeteredKindPVC, nil
	case "vs", "volumesnapshot", "volumesnapshots":
		return meteringv1alpha1.MeteredKindVolumeSnapshot, nil
	case "svc", "service", "services":
		return meteringv1alpha1.MeteredKindService, nil
	case "gw", "gateway", "gateways":
		return meteringv1alpha1.MeteredKindGateway, nil
	case "node", "nodes", "no":
		return meteringv1alpha1.MeteredKindNode, nil
	case "quota", "rq", "resourcequota", "resourcequotas":
		return meteringv1alpha1.MeteredKindResourceQuota, nil
	default:
		return "", fmt.Errorf("unsupported explain kind %q", raw)
	}
}

func newCoreRESTClient(base *rest.Config) (rest.Interface, error) {
	sc := runtime.NewScheme()
	if err := corev1.AddToScheme(sc); err != nil {
		return nil, err
	}
	cfg := rest.CopyConfig(base)
	gv := corev1.SchemeGroupVersion
	cfg.GroupVersion = &gv
	cfg.APIPath = "/api"
	cfg.ContentType = runtime.ContentTypeJSON
	cfg.AcceptContentTypes = runtime.ContentTypeJSON
	cfg.NegotiatedSerializer = serializer.NewCodecFactory(sc).WithoutConversion()
	return rest.RESTClientFor(cfg)
}

type auditFinding struct {
	Category string `json:"category"`
	Detail   string `json:"detail"`
}

type auditReport struct {
	ScannedRecords int            `json:"scannedRecords"`
	WindowGaps     int            `json:"windowGaps"`
	Overlaps       int            `json:"overlaps"`
	Saturated      int            `json:"saturated"`
	Findings       []auditFinding `json:"findings,omitempty"`
}

const maxAuditTrackedResources = 100000

func runAudit(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var sf SelectionFlags
	output := "text"
	maxTracked := maxAuditTrackedResources
	fs := newFlagSet("audit")
	g.register(fs)
	sf.register(fs)
	fs.StringVar(&output, "output", "text", "output format (text or json)")
	fs.StringVar(&output, "o", "text", "shorthand for --output")
	fs.IntVar(&maxTracked, "max-tracked-resources", maxAuditTrackedResources,
		"maximum distinct resources tracked in memory for gap/overlap checks")
	if err := parseSubcommand(fs, args); err != nil {
		return helpOrErr(err, opts.Out, auditUsage)
	}
	sf.ClosedOnly = true

	type resWin struct {
		start time.Time
		end   time.Time
	}
	byRes := map[string][]resWin{}
	byResWin := map[string]map[string]struct{}{}
	var rep auditReport

	err := forEachRecord(ctx, opts, g, sf, func(rec exporter.ExportRecord) error {
		rep.ScannedRecords++
		if isSaturatedUsage(rec.Usage) {
			rep.Saturated++
			rep.Findings = append(rep.Findings, auditFinding{
				Category: "saturated",
				Detail:   fmt.Sprintf("%s/%s (%s) has int64-saturated usage", rec.Namespace, rec.Name, rec.MeterRef),
			})
		}
		if rec.RecordType == exporter.RecordTypeUsage && rec.ResourceRef.UID != "" {
			rk := rec.MeterRef + "|" + rec.Namespace + "|" + rec.ResourceRef.UID
			if _, ok := byRes[rk]; ok || len(byRes) < maxTracked {
				byRes[rk] = append(byRes[rk], resWin{start: rec.WindowStart.UTC(), end: rec.WindowEnd.UTC()})
			}

			ovKey := fmt.Sprintf("%s|%s|%d", rec.Namespace, rec.ResourceRef.UID, rec.WindowStart.UTC().Unix())
			if _, ok := byResWin[ovKey]; ok || len(byResWin) < maxTracked {
				if byResWin[ovKey] == nil {
					byResWin[ovKey] = map[string]struct{}{}
				}
				byResWin[ovKey][rec.MeterRef] = struct{}{}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	for rk, wins := range byRes {
		if len(wins) < 2 {
			continue
		}
		slices.SortFunc(wins, func(a, b resWin) int { return a.start.Compare(b.start) })
		for i := 1; i < len(wins); i++ {
			if wins[i].start.After(wins[i-1].end) {
				rep.WindowGaps++
				rep.Findings = append(rep.Findings, auditFinding{
					Category: "window_gap",
					Detail: fmt.Sprintf("%s gap between %s and %s",
						rk, wins[i-1].end.Format(time.RFC3339), wins[i].start.Format(time.RFC3339)),
				})
			}
		}
	}
	for ovKey, meters := range byResWin {
		if len(meters) > 1 {
			rep.Overlaps++
			ms := make([]string, 0, len(meters))
			for m := range meters {
				ms = append(ms, m)
			}
			slices.Sort(ms)
			rep.Findings = append(rep.Findings, auditFinding{
				Category: "overlap",
				Detail:   fmt.Sprintf("%s metered by multiple policies: %s", ovKey, strings.Join(ms, ",")),
			})
		}
	}

	if strings.EqualFold(output, "json") {
		enc := json.NewEncoder(opts.Out)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	_, _ = fmt.Fprintf(opts.Out, "Audit Summary: scanned=%d windowGaps=%d overlaps=%d saturated=%d\n",
		rep.ScannedRecords, rep.WindowGaps, rep.Overlaps, rep.Saturated)
	for _, f := range rep.Findings {
		_, _ = fmt.Fprintf(opts.Out, "  [%s] %s\n", f.Category, f.Detail)
	}
	return nil
}

func isSaturatedUsage(u exporter.UsageQuantities) bool {
	if u.CPUMilliCoreSeconds == math.MaxInt64 || u.MemoryByteSeconds == math.MaxInt64 ||
		u.EphemeralStorageByteSeconds == math.MaxInt64 || u.StorageByteSeconds == math.MaxInt64 ||
		u.SnapshotStorageByteSeconds == math.MaxInt64 {
		return true
	}
	for _, v := range u.ExtendedSeconds {
		if v == math.MaxInt64 {
			return true
		}
	}
	return false
}
