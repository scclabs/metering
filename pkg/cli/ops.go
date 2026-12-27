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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	"github.com/scclabs/metering/pkg/metering"
)

const statusUsage = `Show health, shard watermark lag, overlap warnings and optional export backlog for ResourceMeters.

Usage:
  kubectl-metering status [flags]

Flags:
      --check-export     Count sealed ResourceUsages & ResourceUsageSummaries with exported=false across all namespaces
  -o, --output FORMAT    Output format: table (default) or json
      --kubeconfig PATH  Path to the kubeconfig file
      --context NAME     Kubeconfig context to use
`

const explainUsage = `Explain how ResourceMeters match a Kubernetes resource and what requests/dimensions are extracted.

Usage:
  kubectl-metering explain <kind>/<name> [-n NAMESPACE] [flags]

Supported kinds:
  pod (po), pvc (persistentvolumeclaim), volumesnapshot (vs), service (svc),
  gateway (gw), node (no), resourcequota (quota, rq)

Flags:
  -n, --namespace NS     Namespace of the resource (ignored for cluster-scoped Node)
  -o, --output FORMAT    Output format: text (default) or json
      --kubeconfig PATH  Path to the kubeconfig file
      --context NAME     Kubeconfig context to use
`

const auditUsage = `Audit sealed metering records for window gaps, export backlog, overlapping meters and saturation.

Usage:
  kubectl-metering audit [flags]

Audit flags:
  -o, --output FORMAT              Output format: text (default) or json
      --max-tracked-resources INT  Maximum distinct resources tracked in memory for gap/overlap checks (default 100000)

` + selectionUsage

const (
	partialMetadataAccept = "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io,application/json"

	maxAuditTrackedResources   = 100000
	maxAuditWindowsPerResource = 10000
	maxAuditFindings           = 5000
)

type meterStatusRow struct {
	Name                    string   `json:"name"`
	LedgerMode              string   `json:"ledgerMode"`
	Window                  string   `json:"window"`
	Paused                  bool     `json:"paused"`
	DryRun                  bool     `json:"dryRun"`
	Namespaces              int32    `json:"namespaces"`
	Resources               int32    `json:"resources"`
	Shards                  int      `json:"shards"`
	MaxLag                  string   `json:"maxLag"`
	Overlaps                []string `json:"overlaps,omitempty"`
	Ready                   string   `json:"ready"`
	ReadyReason             string   `json:"readyReason,omitempty"`
	ExportConfigured        string   `json:"exportConfigured,omitempty"`
	VolumeSnapshotAvailable string   `json:"volumeSnapshotAvailable,omitempty"`
	GatewayAvailable        string   `json:"gatewayAvailable,omitempty"`
	PendingExportCnt        *int     `json:"pendingExportCount,omitempty"`
}

func normalizeOutputFormat(raw string, allowed ...string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if slices.Contains(allowed, norm) {
		return norm, nil
	}
	return "", fmt.Errorf("unsupported --output %q: must be %s", raw, strings.Join(allowed, " or "))
}

func runStatus(ctx context.Context, opts Options, g *globalFlags, args []string) error {
	var checkExport bool
	output := "table"
	fs := newFlagSet("status")
	g.register(fs)
	fs.BoolVar(&checkExport, "check-export", false,
		"count sealed ResourceUsages and ResourceUsageSummaries with exported=false")
	fs.StringVar(&output, "output", "table", "output format (table or json)")
	fs.StringVar(&output, "o", "table", "shorthand for --output")
	if err := parseSubcommand(fs, args); err != nil {
		return helpOrErr(err, opts.Out, statusUsage)
	}
	outFmt, err := normalizeOutputFormat(output, "table", "json")
	if err != nil {
		return err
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

	var pendingByMeter map[string]int
	if checkExport {
		pendingByMeter, err = countPendingExports(ctx, rc, meters.Items)
		if err != nil {
			return err
		}
	}

	rows := buildStatusRows(meters.Items, opts.Now().UTC(), checkExport, pendingByMeter)
	if outFmt == outputJSON {
		enc := json.NewEncoder(opts.Out)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}
	return writeStatusTable(opts.Out, rows, checkExport)
}

func buildStatusRows(
	meters []meteringv1alpha1.ResourceMeter,
	now time.Time,
	checkExport bool,
	pendingByMeter map[string]int,
) []meterStatusRow {
	rows := make([]meterStatusRow, 0, len(meters))
	for i := range meters {
		m := &meters[i]
		var maxLag time.Duration
		hasSettled := false
		for _, sh := range m.Status.Shards {
			if sh.SettledWindowEnd != nil {
				hasSettled = true
				if lag := now.Sub(sh.SettledWindowEnd.UTC()); lag > maxLag {
					maxLag = lag
				}
			}
		}
		lagStr := "n/a"
		if hasSettled {
			lagStr = max(maxLag, 0).Truncate(time.Second).String()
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
			MaxLag:     lagStr,
			Overlaps:   m.Status.OverlappingMeters,
			Ready:      "Unknown",
		}
		for _, c := range m.Status.Conditions {
			switch c.Type {
			case "Ready":
				row.Ready = string(c.Status)
				row.ReadyReason = c.Reason
			case "ExportConfigured":
				row.ExportConfigured = string(c.Status)
			case "VolumeSnapshotAvailable":
				row.VolumeSnapshotAvailable = string(c.Status)
			case "GatewayAvailable":
				row.GatewayAvailable = string(c.Status)
			}
		}
		if checkExport {
			cnt := pendingByMeter[m.Name]
			row.PendingExportCnt = &cnt
		}
		rows = append(rows, row)
	}
	return rows
}

func writeStatusTable(out io.Writer, rows []meterStatusRow, checkExport bool) error {
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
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
				r.Name, r.LedgerMode, r.Window, r.Paused, r.DryRun, r.Namespaces, r.Resources,
				r.Shards, r.MaxLag, r.Ready, ov)
		}
	}
	return tw.Flush()
}

type partialMetaList struct {
	Metadata struct {
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []struct {
		Metadata struct {
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			MeterRef string `json:"meterRef"`
		} `json:"spec"`
	} `json:"items"`
}

// countPendingExports counts sealed, unexported ResourceUsages and ResourceUsageSummaries using
// PartialObjectMetadataList to avoid transferring full ledger spec/status payloads over the wire.
func countPendingExports(
	ctx context.Context,
	rc rest.Interface,
	meters []meteringv1alpha1.ResourceMeter,
) (map[string]int, error) {
	labelToMeter := make(map[string]string, len(meters))
	for i := range meters {
		name := meters[i].Name
		labelToMeter[name] = name
		labelToMeter[metering.SanitizeLabelValue(name)] = name
	}
	counts := map[string]int{}
	sel := meteringv1alpha1.LabelWindowClosed + "=true," + meteringv1alpha1.LabelExported + "=false"
	for _, resource := range []string{resourceUsages, resourceUsageSummaries} {
		for cont := ""; ; {
			r := rc.Get().Resource(resource).
				SetHeader("Accept", partialMetadataAccept).
				Param("limit", strconv.Itoa(listPageSize)).
				Param("labelSelector", sel)
			if cont != "" {
				r = r.Param("continue", cont)
			}
			raw, err := r.DoRaw(ctx)
			if err != nil {
				return nil, fmt.Errorf("list %s metadata: %w", resource, err)
			}
			var page partialMetaList
			if err := json.Unmarshal(raw, &page); err != nil {
				return nil, fmt.Errorf("decode %s metadata: %w", resource, err)
			}
			for i := range page.Items {
				it := &page.Items[i]
				meterName := it.Spec.MeterRef
				if meterName == "" {
					lbl := it.Metadata.Labels[meteringv1alpha1.LabelMeterName]
					if mapped, ok := labelToMeter[lbl]; ok {
						meterName = mapped
					} else {
						meterName = lbl
					}
				}
				if meterName != "" {
					counts[meterName]++
				}
			}
			if page.Metadata.Continue == "" {
				break
			}
			cont = page.Metadata.Continue
		}
	}
	return counts, nil
}

type explainMeterMatch struct {
	Meter           string                             `json:"meter"`
	Matched         bool                               `json:"matched"`
	Reason          string                             `json:"reason,omitempty"`
	Active          bool                               `json:"active"`
	TenantNamespace string                             `json:"tenantNamespace,omitempty"`
	WorkloadRef     *meteringv1alpha1.ObjectReference  `json:"workloadRef,omitempty"`
	OwnerChain      []meteringv1alpha1.ObjectReference `json:"ownerChain,omitempty"`
	Requests        map[string]string                  `json:"requests,omitempty"`
	Dimensions      map[string]string                  `json:"dimensions,omitempty"`
}

type explainReport struct {
	Kind        string              `json:"kind"`
	Namespace   string              `json:"namespace,omitempty"`
	Name        string              `json:"name"`
	Protected   bool                `json:"protectedNamespace,omitempty"`
	Terminating bool                `json:"namespaceTerminating,omitempty"`
	Meters      []explainMeterMatch `json:"meters"`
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
	posArgs, flagArgs, helpRequested := splitExplainArgs(fs, args)
	if helpRequested {
		return helpOrErr(flag.ErrHelp, opts.Out, explainUsage)
	}
	if err := fs.Parse(flagArgs); err != nil {
		return helpOrErr(err, opts.Out, explainUsage)
	}
	outFmt, err := normalizeOutputFormat(output, "text", "json")
	if err != nil {
		return err
	}
	posArgs = append(posArgs, fs.Args()...)
	if len(posArgs) != 1 {
		return errors.New("explain requires one argument in <kind>/<name> format (for example pod/my-app)")
	}
	kind, resName, err := parseExplainResourceArg(posArgs[0])
	if err != nil {
		return err
	}

	cfg, defNS, err := opts.LoadConfig(g.kubeconfig, g.kubeContext)
	if err != nil {
		return err
	}
	if kind == meteringv1alpha1.MeteredKindNode {
		// Node is cluster-scoped; tenant namespace is always resolved from node labels per meter.
		namespace = ""
	} else if strings.TrimSpace(namespace) == "" {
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

	target, err := fetchExplainTarget(ctx, coreRC, kind, namespace, resName)
	if err != nil {
		return err
	}

	protected := namespace != "" && slices.Contains(meteringv1alpha1.ProtectedSystemNamespaces, namespace)
	terminating := target.ns != nil &&
		(target.ns.DeletionTimestamp != nil || target.ns.Status.Phase == corev1.NamespaceTerminating)
	rep := explainReport{
		Kind:        string(kind),
		Namespace:   namespace,
		Name:        resName,
		Protected:   protected,
		Terminating: terminating,
	}
	getter := newRESTObjectGetter(coreRC)
	resolver := metering.NewWorkloadResolver()
	// Populate annotation projection whitelist from fetched meters so WorkloadResolver preserves
	// workloadAnnotations identically to the controller runtime.
	metering.SetAnnotationWhitelist(metering.AnnotationKeysForMeters(meters.Items))
	draCache := metering.NewLookupCache[[]metering.DRAClaimAllocation](time.Minute, 128)
	now := opts.Now().UTC()
	for i := range meters.Items {
		m := &meters.Items[i]
		rep.Meters = append(rep.Meters, explainOneMeter(ctx, coreRC, getter, resolver, draCache, m, kind, target, now))
	}

	return writeExplainReport(opts.Out, rep, outFmt)
}

func splitExplainArgs(fs *flag.FlagSet, args []string) (posArgs, flagArgs []string, help bool) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if a == "-h" || a == "--help" {
			return nil, nil, true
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
	return posArgs, flagArgs, false
}

func parseExplainResourceArg(arg string) (meteringv1alpha1.MeteredResourceKind, string, error) {
	parts := strings.SplitN(arg, "/", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return "", "", fmt.Errorf("invalid resource argument %q: expected <kind>/<name>", arg)
	}
	kind, ok := canonicalKind(parts[0])
	if !ok {
		return "", "", fmt.Errorf("unsupported explain kind %q", parts[0])
	}
	return kind, strings.TrimSpace(parts[1]), nil
}

type explainTarget struct {
	ns         *corev1.Namespace
	obj        metav1.Object
	apiVersion string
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
	ctx context.Context, coreRC rest.Interface,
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
		t.obj, t.apiVersion = t.pod, "v1"
	case meteringv1alpha1.MeteredKindPVC:
		t.pvc = &corev1.PersistentVolumeClaim{}
		err := coreRC.Get().Namespace(namespace).Resource("persistentvolumeclaims").Name(resName).Do(ctx).Into(t.pvc)
		if err != nil {
			return t, fmt.Errorf("get pvc %s/%s: %w", namespace, resName, err)
		}
		t.obj, t.apiVersion = t.pvc, "v1"
	case meteringv1alpha1.MeteredKindService:
		t.svc = &corev1.Service{}
		if err := coreRC.Get().Namespace(namespace).Resource("services").Name(resName).Do(ctx).Into(t.svc); err != nil {
			return t, fmt.Errorf("get service %s/%s: %w", namespace, resName, err)
		}
		t.obj, t.apiVersion = t.svc, "v1"
	case meteringv1alpha1.MeteredKindResourceQuota:
		t.rq = &corev1.ResourceQuota{}
		err := coreRC.Get().Namespace(namespace).Resource("resourcequotas").Name(resName).Do(ctx).Into(t.rq)
		if err != nil {
			return t, fmt.Errorf("get resourcequota %s/%s: %w", namespace, resName, err)
		}
		t.obj, t.apiVersion = t.rq, "v1"
	case meteringv1alpha1.MeteredKindNode:
		t.node = &corev1.Node{}
		if err := coreRC.Get().Resource("nodes").Name(resName).Do(ctx).Into(t.node); err != nil {
			return t, fmt.Errorf("get node %s: %w", resName, err)
		}
		t.obj, t.apiVersion = t.node, "v1"
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		u, err := fetchUnstructuredREST(
			ctx, coreRC, metering.VolumeSnapshotGroup, "v1", "volumesnapshots", namespace, resName,
		)
		if err != nil {
			return t, err
		}
		t.vs, t.obj, t.apiVersion = u, u, metering.VolumeSnapshotAPIVersion
	case meteringv1alpha1.MeteredKindGateway:
		u, err := fetchUnstructuredREST(ctx, coreRC, metering.GatewayGroup, "v1", "gateways", namespace, resName)
		if err != nil {
			return t, err
		}
		t.gw, t.obj, t.apiVersion = u, u, metering.GatewayAPIVersion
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
	ctx context.Context, coreRC rest.Interface, group, version, resource, namespace, name string,
) (*unstructured.Unstructured, error) {
	raw, err := coreRC.Get().AbsPath("/apis", group, version, "namespaces", namespace, resource, name).DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("get %s %s/%s: %w", resource, namespace, name, err)
	}
	u := &unstructured.Unstructured{}
	if err := json.Unmarshal(raw, &u.Object); err != nil {
		return nil, fmt.Errorf("decode %s %s/%s: %w", resource, namespace, name, err)
	}
	return u, nil
}

func newRESTObjectGetter(coreRC rest.Interface) metering.ObjectGetter {
	return func(ctx context.Context, key types.NamespacedName, obj runtime.Object) error {
		gvk := obj.GetObjectKind().GroupVersionKind()
		if gvk.Kind == "" {
			return fmt.Errorf("missing GVK on object %T", obj)
		}
		parts := gvkObjectPath(gvk, key)
		req := coreRC.Get().AbsPath(parts...)
		if _, isMeta := obj.(*metav1.PartialObjectMetadata); isMeta {
			req = req.SetHeader("Accept", "application/json;as=PartialObjectMetadata;v=v1;g=meta.k8s.io,application/json")
		}
		raw, err := req.DoRaw(ctx)
		if err != nil {
			return err
		}
		switch dst := obj.(type) {
		case *metav1.PartialObjectMetadata:
			return json.Unmarshal(raw, dst)
		case *unstructured.Unstructured:
			return json.Unmarshal(raw, &dst.Object)
		default:
			return json.Unmarshal(raw, obj)
		}
	}
}

func gvkObjectPath(gvk schema.GroupVersionKind, key types.NamespacedName) []string {
	res := pluralizeKind(gvk.Kind)
	var parts []string
	if gvk.Group == "" {
		parts = append(parts, "/api", gvk.Version)
	} else {
		parts = append(parts, "/apis", gvk.Group, gvk.Version)
	}
	if key.Namespace != "" {
		parts = append(parts, "namespaces", key.Namespace)
	}
	return append(parts, res, key.Name)
}

func pluralizeKind(kind string) string {
	low := strings.ToLower(kind)
	switch low {
	case "endpoints":
		return low
	case "ingress":
		return "ingresses"
	case "networkpolicy":
		return "networkpolicies"
	}
	if strings.HasSuffix(low, "y") && len(low) > 1 {
		switch low[len(low)-2] {
		case 'a', 'e', 'i', 'o', 'u':
		default:
			return low[:len(low)-1] + "ies"
		}
	}
	if strings.HasSuffix(low, "s") || strings.HasSuffix(low, "x") ||
		strings.HasSuffix(low, "ch") || strings.HasSuffix(low, "sh") {
		return low + "es"
	}
	return low + "s"
}

func writeExplainReport(out io.Writer, rep explainReport, output string) error {
	if output == outputJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	if rep.Namespace != "" {
		_, _ = fmt.Fprintf(out, "Resource: %s %s/%s\n", rep.Kind, rep.Namespace, rep.Name)
	} else {
		_, _ = fmt.Fprintf(out, "Resource: %s %s\n", rep.Kind, rep.Name)
	}
	if rep.Protected {
		_, _ = fmt.Fprintln(out, "Protected Namespace: true (never metered)")
	}
	if rep.Terminating {
		_, _ = fmt.Fprintln(out, "Namespace Terminating: true (no new metering windows started)")
	}
	for _, mm := range rep.Meters {
		_, _ = fmt.Fprintf(out, "\nMeter %q: matched=%t active=%t", mm.Meter, mm.Matched, mm.Active)
		if mm.Reason != "" {
			_, _ = fmt.Fprintf(out, " (%s)", mm.Reason)
		}
		_, _ = fmt.Fprintln(out)
		if mm.TenantNamespace != "" {
			_, _ = fmt.Fprintf(out, "  TenantNamespace: %s\n", mm.TenantNamespace)
		}
		if mm.WorkloadRef != nil && mm.WorkloadRef.Name != "" {
			_, _ = fmt.Fprintf(out, "  WorkloadRef: %s/%s\n", mm.WorkloadRef.Kind, mm.WorkloadRef.Name)
		}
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
	ctx context.Context,
	coreRC rest.Interface,
	getter metering.ObjectGetter,
	resolver *metering.WorkloadResolver,
	draCache *metering.LookupCache[[]metering.DRAClaimAllocation],
	m *meteringv1alpha1.ResourceMeter,
	kind meteringv1alpha1.MeteredResourceKind,
	t explainTarget,
	now time.Time,
) explainMeterMatch {
	ns, obj, nodeLabels := t.ns, t.obj, t.nodeLabels
	res := explainMeterMatch{Meter: m.Name}
	okObj, reasonObj := metering.MatchObject(&m.Spec, nil, nil, kind, obj, meteringv1alpha1.ProtectedSystemNamespaces)
	if !okObj {
		res.Reason = reasonObj
		return res
	}
	if kind == meteringv1alpha1.MeteredKindNode {
		lblKey := m.Spec.NodeMetering.EffectiveTenantNamespaceLabel()
		tenantNSName := strings.TrimSpace(obj.GetLabels()[lblKey])
		var tenantNS corev1.Namespace
		if err := coreRC.Get().Resource("namespaces").Name(tenantNSName).Do(ctx).Into(&tenantNS); err != nil {
			res.Reason = fmt.Sprintf("node tenant namespace %q not found", tenantNSName)
			return res
		}
		ns = &tenantNS
		res.TenantNamespace = tenantNSName
	}
	if ns != nil {
		if ns.DeletionTimestamp != nil || ns.Status.Phase == corev1.NamespaceTerminating {
			res.Reason = "namespace is terminating"
			return res
		}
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
	res.Active, reqs, builtin, extra = explainKindMetrics(ctx, getter, draCache, m, kind, t, now)
	if len(reqs) > 0 {
		res.Requests = make(map[string]string, len(reqs))
		for k, q := range reqs {
			res.Requests[string(k)] = q.String()
		}
	}

	var nsName string
	var nsLabels, nsAnns map[string]string
	if ns != nil {
		nsName, nsLabels, nsAnns = ns.Name, ns.Labels, ns.Annotations
	}
	selfRef := meteringv1alpha1.ObjectReference{
		APIVersion: t.apiVersion, Kind: string(kind), Name: obj.GetName(), UID: string(obj.GetUID()),
	}
	resolved := metering.ResolvedWorkload{WorkloadRef: selfRef}
	if kind != meteringv1alpha1.MeteredKindNode {
		resolved = resolver.ResolveWithMetadata(ctx, getter, nsName, selfRef, obj.GetOwnerReferences())
	}
	if resolved.WorkloadRef.Name != "" {
		wf := resolved.WorkloadRef
		res.WorkloadRef = &wf
	}
	res.OwnerChain = resolved.OwnerChain
	res.Dimensions = metering.ExtractDimensions(m.Spec.Dimensions, metering.DimensionSources{
		NamespaceLabels:      nsLabels,
		NamespaceAnnotations: nsAnns,
		WorkloadLabels:       resolved.Labels,
		WorkloadAnnotations:  resolved.Annotations,
		NodeLabels:           nodeLabels,
		ResourceLabels:       obj.GetLabels(),
		ResourceAnnotations:  obj.GetAnnotations(),
		BuiltinFields:        builtin,
		Extra:                extra,
	})
	return res
}

func explainKindMetrics(
	ctx context.Context,
	getter metering.ObjectGetter,
	draCache *metering.LookupCache[[]metering.DRAClaimAllocation],
	m *meteringv1alpha1.ResourceMeter,
	kind meteringv1alpha1.MeteredResourceKind,
	t explainTarget,
	now time.Time,
) (active bool, reqs corev1.ResourceList, builtin, extra map[string]string) {
	switch kind {
	case meteringv1alpha1.MeteredKindPod:
		var end *time.Time
		_, end, active = metering.PodLifecycleWithPolicy(t.pod, nil, m.Spec.PodPolicy.EffectiveStartPolicy())
		var claims []metering.DRAClaimAllocation
		if m.Spec.PodPolicy.EffectiveIncludeDRA() &&
			(len(t.pod.Spec.ResourceClaims) > 0 || len(t.pod.Status.ResourceClaimStatuses) > 0) {
			claims, _ = metering.ResolvePodDRAClaims(ctx, getter, draCache, t.pod, now)
		}
		reqs = metering.EffectivePodRequestsWithPolicy(t.pod, m.Spec.PodPolicy, claims)
		active = active && end == nil && len(reqs) > 0
		builtin = metering.AppendNodeTopologyBuiltinFields(metering.ExtractPodBuiltinFields(t.pod), t.nodeLabels)
		builtin = metering.AppendDRABuiltinFields(builtin, claims)
	case meteringv1alpha1.MeteredKindPVC:
		reqs = metering.EffectivePVCRequests(t.pvc)
		active = t.pvc.Status.Phase == corev1.ClaimBound && t.pvc.DeletionTimestamp == nil && len(reqs) > 0
		extra = metering.PVCExtraDimensions(t.pvc)
	case meteringv1alpha1.MeteredKindService:
		reqs = metering.EffectiveLoadBalancerServiceRequests(t.svc)
		active = len(reqs) > 0
		if t.svc.Spec.LoadBalancerClass != nil && strings.TrimSpace(*t.svc.Spec.LoadBalancerClass) != "" {
			extra = map[string]string{
				metering.DimensionLoadBalancerClass: strings.TrimSpace(*t.svc.Spec.LoadBalancerClass),
			}
		}
	case meteringv1alpha1.MeteredKindResourceQuota:
		reqs = metering.EffectiveResourceQuotaRequests(t.rq)
		active = len(reqs) > 0
	case meteringv1alpha1.MeteredKindNode:
		reqs = metering.EffectiveNodeRequests(t.node)
		active = t.node.DeletionTimestamp == nil && len(reqs) > 0
		base := map[string]string{metering.DimensionNodeName: t.node.Name}
		builtin = metering.AppendNodeTopologyBuiltinFields(base, t.nodeLabels)
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		info := metering.ParseVolumeSnapshot(t.vs)
		active = info.ReadyToUse && info.RestoreSize != nil && info.RestoreSize.Sign() > 0
		reqs = metering.EffectiveVolumeSnapshotRequests(info.RestoreSize)
		if info.ClassName != "" {
			extra = map[string]string{metering.DimensionVolumeSnapshotClass: info.ClassName}
		}
	case meteringv1alpha1.MeteredKindGateway:
		info := metering.ParseGateway(t.gw)
		active = info.Provisioned
		reqs = metering.EffectiveGatewayRequests(t.gw)
		if info.ClassName != "" {
			extra = map[string]string{metering.DimensionGatewayClass: info.ClassName}
		}
	}
	return active, reqs, builtin, extra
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
	ExportBacklog  int            `json:"exportBacklog"`
	Saturated      int            `json:"saturated"`
	Truncated      bool           `json:"truncated,omitempty"`
	Findings       []auditFinding `json:"findings,omitempty"`
}

type auditMeterExportPolicy struct {
	hasSinks         bool
	exportsSummaries bool
}

type auditWindow struct {
	meter string
	start time.Time
	end   time.Time
}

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
	outFmt, err := normalizeOutputFormat(output, "text", "json")
	if err != nil {
		return err
	}
	if maxTracked <= 0 {
		return fmt.Errorf("--max-tracked-resources must be positive, got %d", maxTracked)
	}
	closedExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "closed-only" {
			closedExplicit = true
		}
	})
	if closedExplicit && !sf.ClosedOnly {
		return fmt.Errorf("audit only inspects sealed windows (--closed-only=false is unsupported)")
	}
	sf.ClosedOnly = true
	if strings.EqualFold(strings.TrimSpace(sf.Source), SourceSummary) && opts.ErrOut != nil {
		_, _ = fmt.Fprintln(opts.ErrOut,
			"warning: --source=summary checks export backlog and saturation only; "+
				"window gaps and meter overlaps require --source=usage")
	}

	// Best-effort lookup of ResourceMeters to know which policies expect export delivery.
	exportPolicies := loadAuditExportPolicies(ctx, opts, g)

	byMeterRes := map[string][]auditWindow{}
	byRes := map[string][]auditWindow{}
	var rep auditReport
	addFinding := func(cat, detail string) {
		if len(rep.Findings) < maxAuditFindings {
			rep.Findings = append(rep.Findings, auditFinding{Category: cat, Detail: detail})
		} else {
			rep.Truncated = true
		}
	}

	err = forEachListedRecord(ctx, opts, g, sf, func(item listedRecord) error {
		rec := item.Export
		rep.ScannedRecords++
		if isSaturatedUsage(rec.Usage) {
			rep.Saturated++
			addFinding("saturated", fmt.Sprintf("%s/%s (%s) has int64-saturated usage", rec.Namespace, rec.Name, rec.MeterRef))
		}
		if isExportBacklogItem(item, exportPolicies) {
			rep.ExportBacklog++
			addFinding("export_backlog",
				fmt.Sprintf("%s %s/%s (%s) is sealed but not exported", rec.RecordType, rec.Namespace, rec.Name, rec.MeterRef))
		}
		if rec.RecordType == exporter.RecordTypeUsage && rec.ResourceRef.UID != "" {
			win := auditWindow{meter: rec.MeterRef, start: rec.WindowStart.UTC(), end: rec.WindowEnd.UTC()}
			rk := rec.MeterRef + "|" + rec.Namespace + "|" + rec.ResourceRef.UID
			if wins, ok := byMeterRes[rk]; ok || len(byMeterRes) < maxTracked {
				if len(wins) < maxAuditWindowsPerResource {
					byMeterRes[rk] = append(wins, win)
				} else {
					rep.Truncated = true
				}
			} else {
				rep.Truncated = true
			}

			// Key overlap checks by globally unique (kind, UID) so cross-namespace Node double-metering is caught.
			ovKey := rec.ResourceRef.Kind + "|" + rec.ResourceRef.UID
			if wins, ok := byRes[ovKey]; ok || len(byRes) < maxTracked {
				if len(wins) < maxAuditWindowsPerResource {
					byRes[ovKey] = append(wins, win)
				} else {
					rep.Truncated = true
				}
			} else {
				rep.Truncated = true
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	detectAuditGapsAndOverlaps(&rep, byMeterRes, byRes, addFinding)
	slices.SortFunc(rep.Findings, func(a, b auditFinding) int {
		return cmp.Or(cmp.Compare(a.Category, b.Category), cmp.Compare(a.Detail, b.Detail))
	})

	if rep.Truncated && opts.ErrOut != nil {
		_, _ = fmt.Fprintln(opts.ErrOut,
			"warning: audit reached tracking or findings cap; "+
				"narrow the query with -n/--meter/--from/--to or raise --max-tracked-resources")
	}
	if outFmt == outputJSON {
		enc := json.NewEncoder(opts.Out)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	_, _ = fmt.Fprintf(opts.Out, "Audit Summary: scanned=%d windowGaps=%d overlaps=%d exportBacklog=%d saturated=%d\n",
		rep.ScannedRecords, rep.WindowGaps, rep.Overlaps, rep.ExportBacklog, rep.Saturated)
	for _, f := range rep.Findings {
		_, _ = fmt.Fprintf(opts.Out, "  [%s] %s\n", f.Category, f.Detail)
	}
	return nil
}

func loadAuditExportPolicies(ctx context.Context, opts Options, g *globalFlags) map[string]auditMeterExportPolicy {
	cfg, _, err := opts.LoadConfig(g.kubeconfig, g.kubeContext)
	if err != nil {
		return nil
	}
	rc, err := newMeteringRESTClient(cfg)
	if err != nil {
		return nil
	}
	var meters meteringv1alpha1.ResourceMeterList
	if err := rc.Get().Resource("resourcemeters").Do(ctx).Into(&meters); err != nil {
		return nil
	}
	policies := make(map[string]auditMeterExportPolicy, len(meters.Items))
	for i := range meters.Items {
		m := &meters.Items[i]
		policies[m.Name] = auditMeterExportPolicy{
			hasSinks:         m.Spec.Export.HasSinks(),
			exportsSummaries: m.Spec.Export.ExportsSummaries(),
		}
	}
	return policies
}

func isExportBacklogItem(item listedRecord, policies map[string]auditMeterExportPolicy) bool {
	if !item.WindowClosed || item.Exported || item.ExportLabel == "true" {
		return false
	}
	if pol, ok := policies[item.Export.MeterRef]; ok {
		if item.Export.RecordType == exporter.RecordTypeSummary {
			return pol.exportsSummaries
		}
		return pol.hasSinks
	}
	// Fallback when ResourceMeter list is unavailable (e.g. tenant-scoped RBAC): rely on the
	// controller's explicit exported=false label, which is only set on export-enabled meters.
	return item.ExportLabel == "false"
}

func detectAuditGapsAndOverlaps(
	rep *auditReport,
	byMeterRes map[string][]auditWindow,
	byRes map[string][]auditWindow,
	addFinding func(category, detail string),
) {
	for rk, wins := range byMeterRes {
		if len(wins) < 2 {
			continue
		}
		slices.SortFunc(wins, func(a, b auditWindow) int {
			return cmp.Or(a.start.Compare(b.start), a.end.Compare(b.end))
		})
		maxEnd := wins[0].end
		for i := 1; i < len(wins); i++ {
			if wins[i].start.After(maxEnd) {
				rep.WindowGaps++
				addFinding("window_gap", fmt.Sprintf("%s gap between %s and %s",
					rk, maxEnd.Format(time.RFC3339), wins[i].start.Format(time.RFC3339)))
			}
			if wins[i].end.After(maxEnd) {
				maxEnd = wins[i].end
			}
		}
	}

	// True interval overlap detection across different meters (catches mixed window durations, e.g. 15m vs 1h).
	for resKey, wins := range byRes {
		if len(wins) < 2 {
			continue
		}
		slices.SortFunc(wins, func(a, b auditWindow) int {
			return cmp.Or(a.start.Compare(b.start), a.end.Compare(b.end), cmp.Compare(a.meter, b.meter))
		})
		for i := range wins {
			a := wins[i]
			for j := i + 1; j < len(wins); j++ {
				b := wins[j]
				if !b.start.Before(a.end) {
					break
				}
				if a.meter == b.meter || !a.start.Before(b.end) {
					continue
				}
				rep.Overlaps++
				m1, m2 := a.meter, b.meter
				if m1 > m2 {
					m1, m2 = m2, m1
				}
				ovStart := a.start
				if b.start.After(ovStart) {
					ovStart = b.start
				}
				ovEnd := a.end
				if b.end.Before(ovEnd) {
					ovEnd = b.end
				}
				addFinding("overlap", fmt.Sprintf("%s metered by %s and %s during %s..%s",
					resKey, m1, m2, ovStart.Format(time.RFC3339), ovEnd.Format(time.RFC3339)))
			}
		}
	}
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
