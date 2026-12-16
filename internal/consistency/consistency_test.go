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

// Package consistency is the 16-gate documentation / deployment-artefact consistency suite run by
// `make verify-consistency`. It keeps cmd/main.go flags & Duration defaults, charts/metering/values.yaml,
// the generated CRDs, RBAC, dashboards, dist/install.yaml, and the reference docs from drifting apart.
package consistency

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/prometheus/client_golang/prometheus"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
	"github.com/scclabs/metering/pkg/metering/prommetrics"
)

const repoRoot = "../.."

// Helm wrapper emitted by hack/syncmanifests (keep in sync with hack/syncmanifests/main.go).
const (
	crdHeader         = "{{- $crd := .Values.crd | default dict }}\n{{- if $crd.enabled }}\n"
	crdFooter         = "{{- end }}\n"
	crdKeepAnnotation = "    {{- if $crd.keep }}\n    \"helm.sh/resource-policy\": keep\n    {{- end }}\n"
)

// zapFlags are registered by zap.Options.BindFlags (controller-runtime) rather than by a literal
// flag.XxxVar call in cmd/main.go, so they are added to the code-side set explicitly.
var zapFlags = []string{"zap-devel", "zap-encoder", "zap-log-level", "zap-stacktrace-level", "zap-time-encoding"}

// valuesIgnore lists values.yaml key paths intentionally not documented one-by-one.
var valuesIgnore = map[string]bool{}

func readFile(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(b)
}

// section returns the markdown text below the first heading containing title, up to the next heading
// of the same or a higher level.
func section(t *testing.T, doc, title string) string {
	t.Helper()
	lines := strings.Split(doc, "\n")
	start, level := -1, 0
	for i, l := range lines {
		if !strings.HasPrefix(l, "#") {
			continue
		}
		lv := len(l) - len(strings.TrimLeft(l, "#"))
		if start < 0 {
			if strings.Contains(l, title) {
				start, level = i+1, lv
			}
			continue
		}
		if lv <= level {
			return strings.Join(lines[start:i], "\n")
		}
	}
	if start < 0 {
		t.Fatalf("section %q not found", title)
	}
	return strings.Join(lines[start:], "\n")
}

// tableKeys returns the backticked first-column cells of markdown table rows, together with the
// raw second column.
func tableKeys(text string) map[string]string {
	re := regexp.MustCompile("^\\|\\s*`([^`]+)`\\s*\\|([^|]*)\\|")
	out := map[string]string{}
	for l := range strings.SplitSeq(text, "\n") {
		if m := re.FindStringSubmatch(strings.TrimSpace(l)); m != nil {
			out[m[1]] = strings.TrimSpace(m[2])
		}
	}
	return out
}

func diff(t *testing.T, what string, want, got map[string]bool) {
	t.Helper()
	var missing []string
	for k := range want {
		if !got[k] {
			missing = append(missing, k)
		}
	}
	slices.Sort(missing)
	if len(missing) > 0 {
		t.Errorf("%s:\n  %s", what, strings.Join(missing, "\n  "))
	}
}

type codeFlag struct {
	name   string
	def    string // literal default value
	lit    bool   // true when default is a basic literal
	dur    time.Duration
	hasDur bool // true when default is a parsed time.Duration expression
}

// codeFlags parses every non-test Go file directly under cmd/ (the manager binary).
func codeFlags(t *testing.T) map[string]codeFlag {
	t.Helper()
	fset := token.NewFileSet()
	files, err := filepath.Glob(filepath.Join(repoRoot, "cmd", "*.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no Go files under cmd/: %v", err)
	}
	nameArg := map[string]int{
		"StringVar": 1, "BoolVar": 1, "IntVar": 1, "Int64Var": 1, "UintVar": 1, "Uint64Var": 1,
		"Float64Var": 1, "DurationVar": 1, "Var": 1, "TextVar": 1, "Func": 0, "BoolFunc": 0,
		"String": 0, "Bool": 0, "Int": 0, "Int64": 0, "Uint": 0, "Uint64": 0, "Float64": 0, "Duration": 0,
	}
	out := map[string]codeFlag{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		ast.Inspect(af, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			recv, ok := sel.X.(*ast.Ident)
			if !ok || recv.Name != "flag" {
				return true
			}
			idx, ok := nameArg[sel.Sel.Name]
			if !ok || len(call.Args) <= idx {
				return true
			}
			lit, ok := call.Args[idx].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			name, _ := strconv.Unquote(lit.Value)
			cf := codeFlag{name: name}
			switch sel.Sel.Name {
			case "Var", "TextVar", "Func", "BoolFunc":
				// no literal default argument
			case "DurationVar", "Duration":
				if len(call.Args) > idx+1 {
					if d, ok := evalDurationExpr(call.Args[idx+1]); ok {
						cf.dur, cf.hasDur = d, true
					}
				}
			default:
				if len(call.Args) > idx+1 {
					cf.def, cf.lit = literal(call.Args[idx+1])
				}
			}
			out[name] = cf
			return true
		})
	}
	return out
}

func evalDurationExpr(e ast.Expr) (time.Duration, bool) {
	switch v := e.(type) {
	case *ast.BasicLit:
		if v.Kind == token.INT {
			n, err := strconv.ParseInt(v.Value, 10, 64)
			return time.Duration(n), err == nil
		}
	case *ast.SelectorExpr:
		id, ok := v.X.(*ast.Ident)
		if !ok || id.Name != "time" {
			return 0, false
		}
		switch v.Sel.Name {
		case "Nanosecond":
			return time.Nanosecond, true
		case "Microsecond":
			return time.Microsecond, true
		case "Millisecond":
			return time.Millisecond, true
		case "Second":
			return time.Second, true
		case "Minute":
			return time.Minute, true
		case "Hour":
			return time.Hour, true
		}
	case *ast.BinaryExpr:
		a, okA := evalDurationExpr(v.X)
		b, okB := evalDurationExpr(v.Y)
		if !okA || !okB {
			return 0, false
		}
		switch v.Op {
		case token.MUL:
			return a * b, true
		case token.ADD:
			return a + b, true
		case token.SUB:
			return a - b, true
		}
	}
	return 0, false
}

func literal(e ast.Expr) (string, bool) {
	switch v := e.(type) {
	case *ast.BasicLit:
		if v.Kind == token.STRING {
			s, err := strconv.Unquote(v.Value)
			return s, err == nil
		}
		return v.Value, true
	case *ast.Ident:
		if v.Name == "true" || v.Name == "false" {
			return v.Name, true
		}
	case *ast.UnaryExpr:
		if v.Op == token.SUB {
			if s, ok := literal(v.X); ok {
				return "-" + s, true
			}
		}
	}
	return "", false
}

// normDefault strips markdown/quoting noise and trailing remarks in parentheses from a doc default cell.
func normDefault(s string) string {
	if i := strings.IndexAny(s, "（("); i >= 0 {
		s = s[:i]
	}
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "`")
	s = strings.Trim(s, "\"")
	return s
}

// (a) cmd/main.go flags <-> docs/deployment.md flag table.
func TestManagerFlagsDocumented(t *testing.T) {
	doc := section(t, readFile(t, "docs/deployment.md"), "算子命令行参数")
	rows := tableKeys(doc)
	docFlags := map[string]bool{}
	for k := range rows {
		if name, ok := strings.CutPrefix(k, "--"); ok {
			docFlags[name] = true
		}
	}
	flags := codeFlags(t)
	code := map[string]bool{}
	for n := range flags {
		code[n] = true
	}
	for _, z := range zapFlags {
		code[z] = true
	}
	diff(t, "flags registered in cmd/ but missing from the docs/deployment.md flag table", code, docFlags)
	diff(t, "flags documented in docs/deployment.md but not registered in cmd/", docFlags, code)

	for n, f := range flags {
		cell, ok := rows["--"+n]
		if !ok || !f.lit {
			continue
		}
		if got := normDefault(cell); got != f.def {
			t.Errorf("--%s: documented default %q, code default %q", n, got, f.def)
		}
	}
}

func flattenValues(prefix string, v any, leaves map[string]any, nodes map[string]bool) {
	m, ok := v.(map[string]any)
	if prefix != "" {
		nodes[prefix] = true
	}
	if !ok || len(m) == 0 {
		if prefix != "" {
			leaves[prefix] = v
		}
		return
	}
	for k, c := range m {
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		flattenValues(p, c, leaves, nodes)
	}
}

// (b) values.yaml key paths <-> docs/deployment.md chart parameter table.
func TestHelmValuesDocumented(t *testing.T) {
	var values map[string]any
	if err := yaml.Unmarshal([]byte(readFile(t, "charts/metering/values.yaml")), &values); err != nil {
		t.Fatalf("parse values.yaml: %v", err)
	}
	leaves, nodes := map[string]any{}, map[string]bool{}
	flattenValues("", values, leaves, nodes)

	rows := tableKeys(section(t, readFile(t, "docs/deployment.md"), "Helm Chart 参数"))
	documented := map[string]bool{}
	for k := range rows {
		documented[k] = true
	}

	undocumented := map[string]bool{}
	for leaf := range leaves {
		if valuesIgnore[leaf] {
			continue
		}
		covered := false
		parts := strings.Split(leaf, ".")
		for i := len(parts); i > 0; i-- {
			if documented[strings.Join(parts[:i], ".")] {
				covered = true
				break
			}
		}
		if !covered {
			undocumented[leaf] = true
		}
	}
	diff(t, "values.yaml keys missing from the docs/deployment.md Helm table", undocumented, map[string]bool{})

	stale := map[string]bool{}
	for k := range documented {
		if !nodes[k] {
			stale[k] = true
		}
	}
	diff(t, "docs/deployment.md Helm table rows that do not exist in values.yaml", stale, map[string]bool{})
}

type xValidation struct {
	Rule    string `json:"rule"`
	Message string `json:"message"`
}

type schema struct {
	Type                 string             `json:"type"`
	Properties           map[string]*schema `json:"properties"`
	Items                *schema            `json:"items"`
	AdditionalProperties any                `json:"additionalProperties"`
	XValidations         []xValidation      `json:"x-kubernetes-validations"`
}

type crdDoc struct {
	Spec struct {
		Names    struct{ Kind string } `json:"names"`
		Versions []struct {
			Schema struct {
				OpenAPIV3Schema schema `json:"openAPIV3Schema"`
			} `json:"schema"`
		} `json:"versions"`
	} `json:"spec"`
}

func specPaths(prefix string, s *schema, out map[string]bool) {
	if s == nil {
		return
	}
	if s.Type == "array" && s.Items != nil {
		specPaths(prefix+"[]", s.Items, out)
		return
	}
	// Stop at metav1.LabelSelector; its sub-fields are standard Kubernetes API.
	if _, ok := s.Properties["matchLabels"]; ok {
		return
	}
	for k, c := range s.Properties {
		p := prefix + "." + k
		out[p] = true
		specPaths(p, c, out)
	}
}

// (c) every ResourceMeter spec field path (spec.<a>[.<b>...]) is referenced in docs/crd.md.
func TestResourceMeterFieldsDocumented(t *testing.T) {
	var crd crdDoc
	if err := yaml.Unmarshal([]byte(readFile(t, "config/crd/bases/metering.scclabs.dev_resourcemeters.yaml")), &crd); err != nil {
		t.Fatalf("parse CRD: %v", err)
	}
	if len(crd.Spec.Versions) == 0 {
		t.Fatal("ResourceMeter CRD has no versions")
	}
	paths := map[string]bool{}
	specPaths("spec", crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"], paths)
	if len(paths) == 0 {
		t.Fatal("no spec paths found")
	}
	doc := readFile(t, "docs/crd.md")
	missing := map[string]bool{}
	for p := range paths {
		if !strings.Contains(doc, "`"+p+"`") {
			missing[p] = true
		}
	}
	diff(t, "ResourceMeter spec fields not referenced as `spec.<path>` in docs/crd.md", missing, map[string]bool{})
}

// (d) chart CRD templates are byte-identical to config/crd/bases modulo the Helm wrapper.
func TestChartCRDsInSync(t *testing.T) {
	bases, err := filepath.Glob(filepath.Join(repoRoot, "config/crd/bases/*.yaml"))
	if err != nil || len(bases) == 0 {
		t.Fatalf("no CRDs in config/crd/bases: %v", err)
	}
	type meta struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	}
	want := map[string]string{}
	for _, f := range bases {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var m meta
		if err := yaml.Unmarshal(b, &m); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		want[m.Metadata.Name+".yaml"] = strings.TrimPrefix(string(b), "---\n")
	}
	chart, _ := filepath.Glob(filepath.Join(repoRoot, "charts/metering/templates/crd/*.yaml"))
	var got []string
	for _, f := range chart {
		name := filepath.Base(f)
		got = append(got, name)
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		body := string(b)
		if !strings.HasPrefix(body, crdHeader) || !strings.HasSuffix(body, crdFooter) {
			t.Errorf("%s: missing Helm crd.enabled wrapper; run hack/sync-manifests.sh", name)
			continue
		}
		body = strings.TrimSuffix(strings.TrimPrefix(body, crdHeader), crdFooter)
		if strings.Count(body, crdKeepAnnotation) != 1 {
			t.Errorf("%s: missing crd.keep annotation block; run hack/sync-manifests.sh", name)
			continue
		}
		body = strings.Replace(body, crdKeepAnnotation, "", 1)
		w, ok := want[name]
		if !ok {
			t.Errorf("%s: no matching CRD in config/crd/bases; run hack/sync-manifests.sh", name)
			continue
		}
		if body != w {
			t.Errorf("%s differs from config/crd/bases; run hack/sync-manifests.sh", name)
		}
	}
	for name := range want {
		if !slices.Contains(got, name) {
			t.Errorf("%s missing from charts/metering/templates/crd; run hack/sync-manifests.sh", name)
		}
	}
}

// (e) Architecture decoupling & least-privilege RBAC gates:
//   - pkg/exporter MUST be 100% pure Go stdlib (zero external or K8s imports);
//   - pkg/metering must never import controller-runtime or prometheus;
//   - pkg/cli and cmd/kubectl-metering must never import controller-runtime, prometheus, franz-go,
//     deprecated client auth, or server-side pkg/exporter/sinks;
//   - ClusterRole in config/rbac/role.yaml must never grant secrets or private external CRDs.
func TestArchitectureDecouplingGates(t *testing.T) {
	checkDir := func(dir string, forbidden []string, stdlibOnly bool) {
		files, err := filepath.Glob(filepath.Join(repoRoot, dir, "*.go"))
		if err != nil {
			t.Fatalf("glob %s: %v", dir, err)
		}
		fset := token.NewFileSet()
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			af, err := parser.ParseFile(fset, f, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", f, err)
			}
			for _, imp := range af.Imports {
				p, _ := strconv.Unquote(imp.Path.Value)
				if stdlibOnly {
					firstSeg, _, _ := strings.Cut(p, "/")
					if strings.Contains(firstSeg, ".") {
						t.Errorf("%s imports non-stdlib package %q (pkg/exporter must be 100%% pure stdlib)", f, p)
					}
				}
				for _, bad := range forbidden {
					if strings.HasPrefix(p, bad) {
						t.Errorf("%s imports forbidden package %q (decoupling gate)", f, p)
					}
				}
			}
		}
	}

	const (
		pkgControllerRuntime = "sigs.k8s.io/controller-runtime"
		pkgPrometheus        = "github.com/prometheus/client_golang"
		pkgFranzGo           = "github.com/twmb/franz-go"
		pkgDeprecatedAuth    = "k8s.io/client-go/plugin/pkg/client/auth"
		pkgExporterSinks     = "github.com/scclabs/metering/pkg/exporter/sinks"
	)
	checkDir("pkg/exporter", nil, true)
	checkDir("pkg/metering", []string{pkgControllerRuntime, pkgPrometheus}, false)
	checkDir("pkg/cli", []string{pkgControllerRuntime, pkgPrometheus, pkgFranzGo, pkgDeprecatedAuth, pkgExporterSinks}, false)
	checkDir("cmd/kubectl-metering",
		[]string{pkgControllerRuntime, pkgPrometheus, pkgFranzGo, pkgDeprecatedAuth, pkgExporterSinks}, false)

	roleYAML := readFile(t, "config/rbac/role.yaml")
	clusterSection, _, _ := strings.Cut(roleYAML, "\n---\n")
	if strings.Contains(clusterSection, "- secrets") {
		t.Errorf("ClusterRole in config/rbac/role.yaml must never grant secrets permissions")
	}
	if strings.Contains(clusterSection, "devbox.scclabs.dev") {
		t.Errorf("ClusterRole in config/rbac/role.yaml must not hardcode private external group devbox.scclabs.dev")
	}
}

// (f) Pure-metering boundary gate: CRD schemas must never introduce pricing/billing fields.
func TestNoPricingFieldsInAPI(t *testing.T) {
	forbidden := []string{"\"cost", "\"price", "\"currency", "\"unitPrice", "\"billingAmount"}
	files, err := filepath.Glob(filepath.Join(repoRoot, "api", "v1alpha1", "*_types.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("glob api/v1alpha1: %v", err)
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lower := strings.ToLower(string(raw))
		for _, bad := range forbidden {
			if strings.Contains(lower, "json:"+strings.ToLower(bad)) {
				t.Errorf("%s contains forbidden pricing JSON tag %s", f, bad)
			}
		}
	}
}

// (g) Every CLI subcommand registered in pkg/cli/cli.go is documented in docs/deployment.md.
func TestCLISubcommandsDocumented(t *testing.T) {
	cliSrc := readFile(t, "pkg/cli/cli.go")
	depDoc := readFile(t, "docs/deployment.md")
	re := regexp.MustCompile(`"([a-z]+)":\s*\{usage:`)
	for _, m := range re.FindAllStringSubmatch(cliSrc, -1) {
		cmd := m[1]
		if !strings.Contains(depDoc, "kubectl metering "+cmd) {
			t.Errorf("CLI subcommand %q registered in pkg/cli/cli.go is not documented in docs/deployment.md", cmd)
		}
	}
}

// (h) Every ResourceUsage and ResourceUsageSummary spec.* / status.* field path is documented in docs/crd.md.
func TestLedgerFieldsDocumented(t *testing.T) {
	doc := readFile(t, "docs/crd.md")
	for _, crdFile := range []string{
		"config/crd/bases/metering.scclabs.dev_resourceusages.yaml",
		"config/crd/bases/metering.scclabs.dev_resourceusagesummaries.yaml",
	} {
		var crd crdDoc
		if err := yaml.Unmarshal([]byte(readFile(t, crdFile)), &crd); err != nil {
			t.Fatalf("parse %s: %v", crdFile, err)
		}
		if len(crd.Spec.Versions) == 0 {
			t.Fatalf("%s has no versions", crdFile)
		}
		root := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties
		paths := map[string]bool{}
		specPaths("spec", root["spec"], paths)
		specPaths("status", root["status"], paths)
		missing := map[string]bool{}
		for p := range paths {
			if !strings.Contains(doc, "`"+p+"`") {
				missing[p] = true
			}
		}
		diff(t, crd.Spec.Names.Kind+" fields missing from docs/crd.md", missing, map[string]bool{})
	}
}

// (i) 3-way Prometheus metrics parity:
//   - Every metric registered in pkg/metering/prommetrics <-> docs/deployment.md Prometheus table;
//   - Every metering_* metric referenced in Grafana dashboard and PrometheusRule exists in code.
func TestPrometheusMetricsParity(t *testing.T) {
	descCh := make(chan *prometheus.Desc, 64)
	go func() {
		for _, c := range prommetrics.AllCollectors() {
			c.Describe(descCh)
		}
		close(descCh)
	}()
	fqRe := regexp.MustCompile(`fqName:\s*"([^"]+)"`)
	codeMetrics := map[string]bool{}
	for d := range descCh {
		if m := fqRe.FindStringSubmatch(d.String()); m != nil {
			codeMetrics[m[1]] = true
		}
	}
	if len(codeMetrics) == 0 {
		t.Fatal("no Prometheus metrics described by prommetrics.AllCollectors()")
	}

	promSec := section(t, readFile(t, "docs/deployment.md"), "Prometheus 指标")
	docRows := tableKeys(promSec)
	docMetrics := map[string]bool{}
	for k := range docRows {
		docMetrics[k] = true
	}
	diff(t, "metrics registered in prommetrics but missing from docs/deployment.md", codeMetrics, docMetrics)
	diff(t, "metrics in docs/deployment.md but not registered in prommetrics", docMetrics, codeMetrics)

	metricRefRe := regexp.MustCompile(`\b(metering_[a-z0-9_]+)\b`)
	checkRefs := func(rel string) {
		raw := readFile(t, rel)
		for _, m := range metricRefRe.FindAllStringSubmatch(raw, -1) {
			name := m[1]
			if codeMetrics[name] {
				continue
			}
			for _, suffix := range []string{"_bucket", "_count", "_sum"} {
				if base, ok := strings.CutSuffix(name, suffix); ok && codeMetrics[base] {
					name = base
					break
				}
			}
			if !codeMetrics[name] {
				t.Errorf("%s references unregistered Prometheus metric %q", rel, m[1])
			}
		}
	}
	checkRefs("examples/dashboards/metering-overview.json")
	checkRefs("charts/metering/templates/prometheus/prometheus-rule.yaml")
}

// (j) Every MeteredResourceKind, BuiltinField, and ResourceMeter Condition is documented in docs/crd.md.
func TestResourceMeterEnumsAndConditionsDocumented(t *testing.T) {
	doc := readFile(t, "docs/crd.md")
	for _, k := range meteringv1alpha1.AllMeteredResourceKinds {
		if !strings.Contains(doc, "`"+string(k)+"`") {
			t.Errorf("MeteredResourceKind %q is not documented in docs/crd.md", k)
		}
	}
	builtins := []string{
		metering.DimensionPriorityClassName,
		metering.DimensionRuntimeClassName,
		metering.DimensionQOSClass,
		metering.DimensionNodeName,
		metering.DimensionSchedulerName,
		metering.DimensionServiceAccountName,
		metering.DimensionTopologyZone,
		metering.DimensionTopologyRegion,
		metering.DimensionInstanceType,
		metering.DimensionArch,
		metering.DimensionDRADeviceClasses,
	}
	for _, b := range builtins {
		if !strings.Contains(doc, "`"+b+"`") {
			t.Errorf("builtin dimension field %q is not documented in docs/crd.md", b)
		}
	}
	conditions := []string{
		meteringv1alpha1.ConditionReady,
		meteringv1alpha1.ConditionPaused,
		meteringv1alpha1.ConditionOverlapDetected,
		meteringv1alpha1.ConditionExportConfigured,
		meteringv1alpha1.ConditionDryRun,
		meteringv1alpha1.ConditionVolumeSnapshotAvailable,
		meteringv1alpha1.ConditionGatewayAvailable,
	}
	for _, c := range conditions {
		if !strings.Contains(doc, "`"+c+"`") {
			t.Errorf("ResourceMeter condition %q is not documented in docs/crd.md", c)
		}
	}
}

// (k) 3-way header denylist parity: pkg/exporter/sinks runtime denylist <-> CRD CEL rules
// (legacy webhook/otlp AND named sinks[].webhook/otlp) <-> docs/crd.md.
func TestDeniedHeadersMatchCRDCEL(t *testing.T) {
	var crd crdDoc
	if err := yaml.Unmarshal([]byte(readFile(t, "config/crd/bases/metering.scclabs.dev_resourcemeters.yaml")), &crd); err != nil {
		t.Fatalf("parse ResourceMeter CRD: %v", err)
	}
	expProps := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["export"].Properties
	sinkItemProps := expProps["sinks"].Items.Properties
	targets := map[string]*schema{
		"webhook.headers":         expProps["webhook"].Properties["headers"],
		"otlp.headers":            expProps["otlp"].Properties["headers"],
		"sinks[].webhook.headers": sinkItemProps["webhook"].Properties["headers"],
		"sinks[].otlp.headers":    sinkItemProps["otlp"].Properties["headers"],
	}
	names := sinks.DeniedHeaderNames()
	prefixes := sinks.DeniedHeaderPrefixes()
	if len(names) == 0 || len(prefixes) == 0 {
		t.Fatal("sinks denied header sets must not be empty")
	}
	for label, s := range targets {
		if s == nil || len(s.XValidations) == 0 {
			t.Fatalf("%s has no x-kubernetes-validations CEL rules in generated CRD", label)
		}
		var combined strings.Builder
		for _, xv := range s.XValidations {
			combined.WriteString(strings.ToLower(xv.Rule))
			combined.WriteByte('\n')
		}
		cel := combined.String()
		for _, n := range names {
			if !strings.Contains(cel, "'"+n+"'") && !strings.Contains(cel, "\""+n+"\"") {
				t.Errorf("%s CRD CEL rule is missing runtime denied header %q", label, n)
			}
		}
		for _, p := range prefixes {
			if !strings.Contains(cel, "'"+p+"'") && !strings.Contains(cel, "\""+p+"\"") {
				t.Errorf("%s CRD CEL rule is missing runtime denied header prefix %q", label, p)
			}
		}
	}

	docLower := strings.ToLower(readFile(t, "docs/crd.md"))
	for _, n := range names {
		if !strings.Contains(docLower, "`"+n+"`") {
			t.Errorf("docs/crd.md is missing denied header %q", n)
		}
	}
	for _, p := range prefixes {
		if !strings.Contains(docLower, "`"+p+"*`") {
			t.Errorf("docs/crd.md is missing denied header prefix %q", p+"*")
		}
	}
}

// (l) Every docs/*.md file is indexed in README.md and every docs/*.md link in README.md exists on disk.
func TestDocumentationIndexParity(t *testing.T) {
	readme := readFile(t, "README.md")
	linkRe := regexp.MustCompile(`\(?(docs/[a-zA-Z0-9._-]+\.md)\)?`)
	linked := map[string]bool{}
	for _, m := range linkRe.FindAllStringSubmatch(readme, -1) {
		linked[m[1]] = true
		if _, err := os.Stat(filepath.Join(repoRoot, m[1])); err != nil {
			t.Errorf("README.md links to non-existent document %q", m[1])
		}
	}
	onDisk, err := filepath.Glob(filepath.Join(repoRoot, "docs", "*.md"))
	if err != nil || len(onDisk) == 0 {
		t.Fatalf("glob docs/*.md: %v", err)
	}
	for _, f := range onDisk {
		rel := "docs/" + filepath.Base(f)
		if !linked[rel] {
			t.Errorf("document %q exists under docs/ but is not indexed in README.md", rel)
		}
	}
}

// (m) Duration defaults in cmd/main.go and scalar defaults in charts/metering/values.yaml match docs/deployment.md.
func TestDurationAndHelmDefaultsParity(t *testing.T) {
	depDoc := readFile(t, "docs/deployment.md")

	// Part 1: cmd/main.go Duration flags.
	flagRows := tableKeys(section(t, depDoc, "算子命令行参数"))
	checkedDur := 0
	for n, f := range codeFlags(t) {
		if !f.hasDur {
			continue
		}
		cell, ok := flagRows["--"+n]
		if !ok {
			continue
		}
		gotStr := normDefault(cell)
		gotDur, err := time.ParseDuration(gotStr)
		if err != nil {
			t.Errorf("--%s: documented duration default %q is not a valid Go duration: %v", n, gotStr, err)
			continue
		}
		if gotDur != f.dur {
			t.Errorf("--%s: documented default %v (%q) != code default %v", n, gotDur, gotStr, f.dur)
		}
		checkedDur++
	}
	if checkedDur == 0 {
		t.Fatal("expected at least one Duration flag parsed from cmd/main.go")
	}

	// Part 2: charts/metering/values.yaml scalar defaults vs docs/deployment.md Helm table.
	var values map[string]any
	if err := yaml.Unmarshal([]byte(readFile(t, "charts/metering/values.yaml")), &values); err != nil {
		t.Fatalf("parse values.yaml: %v", err)
	}
	leaves, nodes := map[string]any{}, map[string]bool{}
	flattenValues("", values, leaves, nodes)
	helmRows := tableKeys(section(t, depDoc, "Helm Chart 参数"))
	for k, v := range leaves {
		cell, direct := helmRows[k]
		if !direct {
			continue
		}
		got := normDefault(cell)
		switch val := v.(type) {
		case string:
			if got != val {
				t.Errorf("values.yaml %s: documented default %q != values.yaml %q", k, got, val)
			}
		case bool:
			want := strconv.FormatBool(val)
			if got != want {
				t.Errorf("values.yaml %s: documented default %q != values.yaml %q", k, got, want)
			}
		case float64:
			want := strconv.FormatFloat(val, 'f', -1, 64)
			if got != want {
				t.Errorf("values.yaml %s: documented default %q != values.yaml %q", k, got, want)
			}
		case int64:
			want := strconv.FormatInt(val, 10)
			if got != want {
				t.Errorf("values.yaml %s: documented default %q != values.yaml %q", k, got, want)
			}
		case nil:
			if got != "null" {
				t.Errorf("values.yaml %s: documented default %q != null", k, got)
			}
		}
	}
}

// (n) Every ResourceMeter status.* field path is documented in docs/crd.md.
func TestResourceMeterStatusFieldsDocumented(t *testing.T) {
	var crd crdDoc
	if err := yaml.Unmarshal([]byte(readFile(t, "config/crd/bases/metering.scclabs.dev_resourcemeters.yaml")), &crd); err != nil {
		t.Fatalf("parse ResourceMeter CRD: %v", err)
	}
	if len(crd.Spec.Versions) == 0 {
		t.Fatal("ResourceMeter CRD has no versions")
	}
	paths := map[string]bool{}
	specPaths("status", crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["status"], paths)
	if len(paths) == 0 {
		t.Fatal("no ResourceMeter status paths found")
	}
	doc := readFile(t, "docs/crd.md")
	missing := map[string]bool{}
	for p := range paths {
		if !strings.Contains(doc, "`"+p+"`") {
			missing[p] = true
		}
	}
	diff(t, "ResourceMeter status fields not referenced as `status.<path>` in docs/crd.md", missing, map[string]bool{})
}

// (o) dist/install.yaml integrity:
//   - Cluster-scoped ValidatingAdmissionPolicy* objects have no metadata.namespace (AUTH-01);
//   - Every ValidatingAdmissionPolicyBinding.spec.policyName matches a policy in dist/install.yaml,
//     and both protect-usage-records and protect-node-tenant-label are present (AUTH-03);
//   - No container ships with placeholder `image: controller:latest`.
func TestDistInstallYAMLIntegrity(t *testing.T) {
	raw := readFile(t, "dist/install.yaml")
	if strings.Contains(raw, "image: controller:latest") {
		t.Errorf("dist/install.yaml must not contain placeholder image: controller:latest")
	}

	type k8sDoc struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"metadata"`
		Spec struct {
			PolicyName string `json:"policyName"`
		} `json:"spec"`
	}
	policies := map[string]bool{}
	bindings := map[string]string{}
	for doc := range strings.SplitSeq(raw, "\n---\n") {
		doc = strings.TrimSpace(doc)
		if doc == "" {
			continue
		}
		var obj k8sDoc
		if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
			t.Fatalf("parse YAML doc in dist/install.yaml: %v", err)
		}
		switch obj.Kind {
		case "ValidatingAdmissionPolicy":
			if obj.Metadata.Namespace != "" {
				t.Errorf("ValidatingAdmissionPolicy %q in dist/install.yaml must not set metadata.namespace (%q)",
					obj.Metadata.Name, obj.Metadata.Namespace)
			}
			policies[obj.Metadata.Name] = true
		case "ValidatingAdmissionPolicyBinding":
			if obj.Metadata.Namespace != "" {
				t.Errorf("ValidatingAdmissionPolicyBinding %q in dist/install.yaml must not set metadata.namespace (%q)",
					obj.Metadata.Name, obj.Metadata.Namespace)
			}
			bindings[obj.Metadata.Name] = obj.Spec.PolicyName
		}
	}
	if len(policies) < 2 {
		t.Fatalf("expected at least 2 ValidatingAdmissionPolicies in dist/install.yaml, got %v", policies)
	}
	for _, wantSuffix := range []string{"protect-usage-records", "protect-node-tenant-label"} {
		found := false
		for p := range policies {
			if strings.HasSuffix(p, wantSuffix) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("dist/install.yaml missing ValidatingAdmissionPolicy ending in %q (have %v)", wantSuffix, policies)
		}
	}
	for bName, pName := range bindings {
		if !policies[pName] {
			t.Errorf("ValidatingAdmissionPolicyBinding %q references unknown policyName %q", bName, pName)
		}
	}
}

// (p) Chart dashboard copy and manager-role RBAC template stay synchronized with source manifests.
func TestChartDashboardAndRBACInSync(t *testing.T) {
	srcDash := readFile(t, "examples/dashboards/metering-overview.json")
	chartDash := readFile(t, "charts/metering/dashboards/metering-overview.json")
	if srcDash != chartDash {
		t.Errorf("charts/metering/dashboards/metering-overview.json differs from examples/dashboards/metering-overview.json; run make sync-manifests")
	}

	type policyRule struct {
		APIGroups []string `json:"apiGroups"`
		Resources []string `json:"resources"`
		Verbs     []string `json:"verbs"`
	}
	type rbacDoc struct {
		Kind  string       `json:"kind"`
		Rules []policyRule `json:"rules"`
	}
	roleYAML := readFile(t, "config/rbac/role.yaml")
	chartRole := readFile(t, "charts/metering/templates/rbac/manager-role.yaml")
	for doc := range strings.SplitSeq(roleYAML, "\n---\n") {
		var r rbacDoc
		if err := yaml.Unmarshal([]byte(doc), &r); err != nil {
			t.Fatalf("parse config/rbac/role.yaml: %v", err)
		}
		for _, rule := range r.Rules {
			for _, res := range rule.Resources {
				needle := fmt.Sprintf("- %s", res)
				if !strings.Contains(chartRole, needle) {
					t.Errorf("charts/metering/templates/rbac/manager-role.yaml is missing resource %q from config/rbac/role.yaml; run make sync-manifests", res)
				}
			}
		}
	}
}
