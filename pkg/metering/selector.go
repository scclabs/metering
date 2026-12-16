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

package metering

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// WildcardSubshard enables object-level sub-sharding across every tenant Namespace.
const WildcardSubshard = "*"

// ParseSubshardNamespaces parses a comma-separated list of oversized tenant Namespaces (or "*")
// whose metered resources are distributed across all shards by (namespace, kind, name).
func ParseSubshardNamespaces(raw string) map[string]struct{} {
	var out map[string]struct{}
	for item := range strings.SplitSeq(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if out == nil {
			out = make(map[string]struct{})
		}
		out[item] = struct{}{}
	}
	return out
}

// IsSubshardedNamespace reports whether ns is configured for object-level sub-sharding.
func IsSubshardedNamespace(ns string, shardTotal int, subshard map[string]struct{}) bool {
	if shardTotal <= 1 || len(subshard) == 0 || ns == "" {
		return false
	}
	_, all := subshard[WildcardSubshard]
	if all {
		return true
	}
	_, ok := subshard[ns]
	return ok
}

func fnv1aWriteString(h uint64, s string) uint64 {
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= fnv64Prime
	}
	return h
}

func fnv1aWriteByte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	return h * fnv64Prime
}

// ShardFor computes the deterministic owning shard index in [0, max(shardTotal,1)) with zero allocations.
// Standard tenant Namespaces hash solely by ns so all resources of a tenant stay on one shard;
// oversized Namespaces listed in subshard hash by "ns/kind/name" to scale across all shards.
func ShardFor(
	ns string,
	kind meteringv1alpha1.MeteredResourceKind,
	name string,
	shardTotal int,
	subshard map[string]struct{},
) int {
	if shardTotal <= 1 {
		return 0
	}
	h := fnv1aWriteString(fnv64Offset1, ns)
	if name != "" && kind != "" && IsSubshardedNamespace(ns, shardTotal, subshard) {
		h = fnv1aWriteByte(h, '/')
		h = fnv1aWriteString(h, string(kind))
		h = fnv1aWriteByte(h, '/')
		h = fnv1aWriteString(h, name)
	}
	return int(h % uint64(shardTotal))
}

// CompileLabelSelector compiles sel, returning labels.Everything() when nil and labels.Nothing() on error.
func CompileLabelSelector(sel *metav1.LabelSelector) labels.Selector {
	if sel == nil {
		return labels.Everything()
	}
	s, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return labels.Nothing()
	}
	return s
}

// MatchNamespace evaluates whether tenant Namespace ns is matched by sel and not protected,
// returning a human-readable mismatch reason when false.
func MatchNamespace(
	sel meteringv1alpha1.ResourceSelector,
	compiledNS labels.Selector,
	ns *corev1.Namespace,
	protected []string,
) (bool, string) {
	if ns == nil || ns.Name == "" {
		return false, "namespace is empty"
	}
	if slices.Contains(protected, ns.Name) {
		return false, "namespace is a protected system namespace"
	}
	if slices.Contains(sel.ExcludeNamespaces, ns.Name) {
		return false, "namespace is in selector.excludeNamespaces"
	}
	if len(sel.Namespaces) > 0 && !slices.Contains(sel.Namespaces, ns.Name) {
		return false, "namespace is not in selector.namespaces allowlist"
	}
	if compiledNS == nil {
		compiledNS = CompileLabelSelector(sel.NamespaceSelector)
	}
	if !compiledNS.Matches(labels.Set(ns.Labels)) {
		return false, "namespace labels do not match selector.namespaceSelector"
	}
	return true, ""
}

// MatchObject evaluates whether an object of kind matches spec's resourceTypes and label/node selectors.
func MatchObject(
	spec *meteringv1alpha1.ResourceMeterSpec,
	compiledObj, compiledNode labels.Selector,
	kind meteringv1alpha1.MeteredResourceKind,
	obj metav1.Object,
	protected []string,
) (bool, string) {
	if !spec.MetersKind(kind) {
		return false, fmt.Sprintf("resourceTypes does not include %s", kind)
	}
	if kind == meteringv1alpha1.MeteredKindNode {
		lblKey := spec.NodeMetering.EffectiveTenantNamespaceLabel()
		tenantNS := strings.TrimSpace(obj.GetLabels()[lblKey])
		if tenantNS == "" {
			return false, fmt.Sprintf("node does not carry tenant label %q", lblKey)
		}
		if slices.Contains(protected, tenantNS) {
			return false, fmt.Sprintf("node tenant namespace %q is a protected system namespace", tenantNS)
		}
		if compiledNode == nil && spec.NodeMetering != nil {
			compiledNode = CompileLabelSelector(spec.NodeMetering.NodeSelector)
		}
		if compiledNode != nil && !compiledNode.Matches(labels.Set(obj.GetLabels())) {
			return false, "node labels do not match nodeMetering.nodeSelector"
		}
		return true, ""
	}
	if compiledObj == nil {
		compiledObj = CompileLabelSelector(spec.Selector.LabelSelector)
	}
	if !compiledObj.Matches(labels.Set(obj.GetLabels())) {
		return false, "resource labels do not match selector.labelSelector"
	}
	return true, ""
}
