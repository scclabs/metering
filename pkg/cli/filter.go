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
	"flag"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
)

const (
	// SourceUsage selects ResourceUsage records.
	SourceUsage = "usage"
	// SourceSummary selects ResourceUsageSummary rollup records.
	SourceSummary = "summary"
)

// selectionUsage documents the flags shared by query, export, and audit.
const selectionUsage = `Selection flags:
  -n, --namespace NS      Tenant namespace (default: kubeconfig context namespace)
  -A, --all-namespaces    List across all namespaces
      --source SRC        Record CRD: usage (ResourceUsage) or summary (ResourceUsageSummary) (default usage)
      --meter NAME        ResourceMeter name (server-side label selector)
      --kind KIND         Metered kind: Pod|pvc|vs|Service|gw|Node|ResourceQuota (server-side label selector)
      --cluster NAME      Source cluster name (server-side label selector)
      --closed-only       Only sealed windows (server-side label selector)
      --workload REF      Root workload <name> or <kind>/<name> (client-side)
      --from T            Window overlap start (inclusive): RFC3339, "now", or a relative
                          lookback such as 30m, 36h, 7d, 2w, 1d12h (max 3650d)
      --to T              Window overlap end (exclusive), same syntax as --from
      --kubeconfig PATH   Path to the kubeconfig file
      --context NAME      Kubeconfig context to use
`

// SelectionFlags captures the namespace, policy, time-window and source filters shared by
// the query, export, and audit subcommands.
type SelectionFlags struct {
	Namespace     string
	AllNamespaces bool
	Meter         string
	Workload      string
	Kind          string
	Cluster       string
	From          string
	To            string
	Source        string
	ClosedOnly    bool
}

func (sf *SelectionFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&sf.Namespace, "namespace", "", "tenant namespace")
	fs.StringVar(&sf.Namespace, "n", "", "shorthand for --namespace")
	fs.BoolVar(&sf.AllNamespaces, "all-namespaces", false, "list across all namespaces")
	fs.BoolVar(&sf.AllNamespaces, "A", false, "shorthand for --all-namespaces")
	fs.StringVar(&sf.Meter, "meter", "", "ResourceMeter name")
	fs.StringVar(&sf.Workload, "workload", "", "root workload <name> or <kind>/<name>")
	fs.StringVar(&sf.Kind, "kind", "", "metered resource kind")
	fs.StringVar(&sf.Cluster, "cluster", "", "source cluster name")
	fs.StringVar(&sf.From, "from", "", "window overlap start")
	fs.StringVar(&sf.To, "to", "", "window overlap end")
	fs.StringVar(&sf.Source, "source", SourceUsage, "usage or summary")
	fs.BoolVar(&sf.ClosedOnly, "closed-only", false, "only sealed windows")
}

// FilterCriteria holds validated selection parameters applied to every listed record.
type FilterCriteria struct {
	Meter      string
	Workload   string
	Kind       string
	Cluster    string
	From       time.Time
	To         time.Time
	ClosedOnly bool
}

// resolve validates the flags and returns the list request (explicit namespace scope plus
// server-side label selector) together with the client-side criteria.
func (sf SelectionFlags) resolve(now time.Time) (listRequest, FilterCriteria, error) {
	var req listRequest
	if sf.AllNamespaces && strings.TrimSpace(sf.Namespace) != "" {
		return req, FilterCriteria{}, fmt.Errorf("cannot specify both --namespace and --all-namespaces")
	}
	switch strings.ToLower(strings.TrimSpace(sf.Source)) {
	case "", SourceUsage:
		req.Source = SourceUsage
	case SourceSummary:
		req.Source = SourceSummary
	default:
		return req, FilterCriteria{}, fmt.Errorf(
			"unsupported --source %q: must be %q or %q", sf.Source, SourceUsage, SourceSummary)
	}

	from, err := ParseTimeOrDuration(sf.From, now)
	if err != nil {
		return req, FilterCriteria{}, fmt.Errorf("invalid --from value: %w", err)
	}
	to, err := ParseTimeOrDuration(sf.To, now)
	if err != nil {
		return req, FilterCriteria{}, fmt.Errorf("invalid --to value: %w", err)
	}
	if !from.IsZero() && !to.IsZero() && !from.Before(to) {
		return req, FilterCriteria{}, fmt.Errorf("--from (%s) must be before --to (%s)",
			from.Format(time.RFC3339), to.Format(time.RFC3339))
	}

	req.Namespace = strings.TrimSpace(sf.Namespace)
	criteria := FilterCriteria{
		Meter:      strings.TrimSpace(sf.Meter),
		Workload:   strings.TrimSpace(sf.Workload),
		Kind:       strings.TrimSpace(sf.Kind),
		Cluster:    strings.TrimSpace(sf.Cluster),
		From:       from,
		To:         to,
		ClosedOnly: sf.ClosedOnly,
	}
	req.LabelSelector = criteria.labelSelector()
	return req, criteria, nil
}

// labelSelector pushes exact-match filters to the API server. Values that are not valid label
// values (the controller sanitizes or hashes those) are only filtered client-side.
func (c FilterCriteria) labelSelector() string {
	set := labels.Set{}
	addIfValid := func(key, val string) {
		if val != "" && len(validation.IsValidLabelValue(val)) == 0 {
			set[key] = val
		}
	}
	addIfValid(meteringv1alpha1.LabelMeterName, c.Meter)
	addIfValid(meteringv1alpha1.LabelClusterName, c.Cluster)
	if kind, ok := canonicalKind(c.Kind); ok {
		set[meteringv1alpha1.LabelResourceKind] = string(kind)
	}
	if c.ClosedOnly {
		set[meteringv1alpha1.LabelWindowClosed] = "true"
	}
	if len(set) == 0 {
		return ""
	}
	return set.String()
}

// canonicalKind maps user-friendly kind spellings and aliases across all 7 metered kinds.
func canonicalKind(raw string) (meteringv1alpha1.MeteredResourceKind, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pod", "pods", "po":
		return meteringv1alpha1.MeteredKindPod, true
	case "persistentvolumeclaim", "persistentvolumeclaims", "pvc", "pvcs":
		return meteringv1alpha1.MeteredKindPVC, true
	case "volumesnapshot", "volumesnapshots", "vs":
		return meteringv1alpha1.MeteredKindVolumeSnapshot, true
	case "service", "services", "svc":
		return meteringv1alpha1.MeteredKindService, true
	case "gateway", "gateways", "gw":
		return meteringv1alpha1.MeteredKindGateway, true
	case "node", "nodes", "no":
		return meteringv1alpha1.MeteredKindNode, true
	case "resourcequota", "resourcequotas", "quota", "rq":
		return meteringv1alpha1.MeteredKindResourceQuota, true
	default:
		return "", false
	}
}

// MatchesFilter reports whether rec satisfies the criteria, including half-open [From, To)
// window overlap. It re-checks server-side terms so results stay exact even when a value could
// not be pushed down as a label selector.
func MatchesFilter(rec exporter.ExportRecord, closed bool, c FilterCriteria) bool {
	if c.ClosedOnly && !closed {
		return false
	}
	if c.Meter != "" && rec.MeterRef != c.Meter {
		return false
	}
	if c.Cluster != "" && rec.ClusterName != c.Cluster {
		return false
	}
	if !matchesKind(rec.ResourceRef.Kind, c.Kind) || !matchesWorkload(rec.WorkloadRef, c.Workload) {
		return false
	}
	start, end := rec.WindowStart.UTC(), rec.WindowEnd.UTC()
	if end.IsZero() {
		end = start
	}
	if !c.From.IsZero() && !c.To.IsZero() && !c.From.Before(c.To) {
		return false
	}
	if !c.From.IsZero() && !end.After(c.From) {
		return false
	}
	return c.To.IsZero() || start.Before(c.To)
}

func matchesKind(recKind, filter string) bool {
	if filter == "" {
		return true
	}
	if kind, ok := canonicalKind(filter); ok {
		return recKind == string(kind)
	}
	return strings.EqualFold(recKind, filter)
}

func matchesWorkload(ref exporter.ObjectReference, filter string) bool {
	if filter == "" {
		return true
	}
	if kind, name, ok := strings.Cut(filter, "/"); ok {
		return strings.EqualFold(ref.Kind, strings.TrimSpace(kind)) && ref.Name == strings.TrimSpace(name)
	}
	return ref.Name == filter
}

// forEachRecord resolves kubeconfig and selection flags, then streams every matching record to fn.
func forEachRecord(
	ctx context.Context,
	opts Options,
	g *globalFlags,
	sf SelectionFlags,
	fn func(exporter.ExportRecord) error,
) error {
	return forEachListedRecord(ctx, opts, g, sf, func(item listedRecord) error {
		return fn(item.Export)
	})
}

func forEachListedRecord(
	ctx context.Context,
	opts Options,
	g *globalFlags,
	sf SelectionFlags,
	fn func(listedRecord) error,
) error {
	req, criteria, err := sf.resolve(opts.Now())
	if err != nil {
		return err
	}
	restCfg, defaultNS, err := opts.LoadConfig(g.kubeconfig, g.kubeContext)
	if err != nil {
		return err
	}
	if !sf.AllNamespaces && req.Namespace == "" {
		req.Namespace = strings.TrimSpace(defaultNS)
	}
	c, err := newMeteringRESTClient(restCfg)
	if err != nil {
		return err
	}
	return streamRecords(ctx, c, req, func(item listedRecord) error {
		if !MatchesFilter(item.Export, item.WindowClosed, criteria) {
			return nil
		}
		return fn(item)
	})
}
