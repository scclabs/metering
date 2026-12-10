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

// Package consistency is the documentation / deployment-artefact consistency gate run by
// `make verify-consistency`. It keeps cmd/main.go flags, charts/metering/values.yaml,
// the generated CRDs and the Chinese reference docs from drifting apart.
package consistency

import (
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

	"sigs.k8s.io/yaml"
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
	name string
	def  string // literal default value
	lit  bool   // false when the default is not a basic literal (e.g. 2*time.Second)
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

func flattenValues(prefix string, v any, leaves, nodes map[string]bool) {
	m, ok := v.(map[string]any)
	if prefix != "" {
		nodes[prefix] = true
	}
	if !ok || len(m) == 0 {
		if prefix != "" {
			leaves[prefix] = true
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
	leaves, nodes := map[string]bool{}, map[string]bool{}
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

type schema struct {
	Type                 string             `json:"type"`
	Properties           map[string]*schema `json:"properties"`
	Items                *schema            `json:"items"`
	AdditionalProperties any                `json:"additionalProperties"`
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
//   - pkg/metering must never import controller-runtime;
//   - pkg/exporter core and pkg/cli must never import franz-go or controller-runtime;
//   - ClusterRole in config/rbac/role.yaml must never grant secrets or private external CRDs.
func TestArchitectureDecouplingGates(t *testing.T) {
	checkDir := func(dir string, forbidden []string) {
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
		pkgFranzGo           = "github.com/twmb/franz-go"
	)
	checkDir("pkg/metering", []string{pkgControllerRuntime})
	checkDir("pkg/exporter", []string{pkgControllerRuntime, pkgFranzGo})
	checkDir("pkg/cli", []string{pkgControllerRuntime, pkgFranzGo})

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
