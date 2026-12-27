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
	"context"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

// ObjectGetter fetches a Kubernetes object by key into obj (e.g. *unstructured.Unstructured or
// *metav1.PartialObjectMetadata), decoupling pkg/metering from controller-runtime.
type ObjectGetter func(ctx context.Context, key types.NamespacedName, obj runtime.Object) error

const (
	resourceClaimAPIGroup        = "resource.k8s.io"
	resourceClaimKind            = "ResourceClaim"
	resourceClaimV1              = "v1"
	resourceClaimV1Beta1         = "v1beta1"
	fieldAPIVersion              = "apiVersion"
	fieldKind                    = "kind"
	fieldMetadata                = "metadata"
	fieldSpec                    = "spec"
	fieldStatus                  = "status"
	fieldDevices                 = "devices"
	fieldRequests                = "requests"
	fieldRequest                 = "request"
	fieldDeviceClassName         = "deviceClassName"
	fieldCount                   = "count"
	fieldName                    = "name"
	fieldDriver                  = "driver"
	fieldAllocation              = "allocation"
	fieldResults                 = "results"
	fieldReadyToUse              = "readyToUse"
	fieldRestoreSize             = "restoreSize"
	fieldVolumeSnapshotClassName = "volumeSnapshotClassName"

	// VolumeSnapshotGroup is the API group of CSI VolumeSnapshots.
	VolumeSnapshotGroup = "snapshot.storage.k8s.io"
	// VolumeSnapshotAPIVersion is the served VolumeSnapshot apiVersion.
	VolumeSnapshotAPIVersion = VolumeSnapshotGroup + "/v1"

	// GatewayGroup is the API group of Kubernetes Gateway API.
	GatewayGroup = "gateway.networking.k8s.io"
	// GatewayAPIVersion is the served Gateway apiVersion.
	GatewayAPIVersion = GatewayGroup + "/v1"
	fieldGatewayClass = "gatewayClassName"
	fieldAddresses    = "addresses"
	fieldConditions   = "conditions"
	fieldCondType     = "type"
	condProgrammed    = "Programmed"
	condStatusTrue    = "True"
)

// VolumeSnapshotGVK identifies snapshot.storage.k8s.io/v1 VolumeSnapshot.
var VolumeSnapshotGVK = schema.GroupVersionKind{Group: VolumeSnapshotGroup, Version: "v1", Kind: "VolumeSnapshot"}

// GatewayGVK identifies gateway.networking.k8s.io/v1 Gateway.
var GatewayGVK = schema.GroupVersionKind{Group: GatewayGroup, Version: "v1", Kind: "Gateway"}

// LookupCache is an O(1) two-generation TTL cache storing positive and negative lookup results
// so hot reconcile paths never hammer the API server or suffer O(max) eviction thrashing.
type LookupCache[V any] struct {
	mu     sync.Mutex
	ttl    time.Duration
	genCap int
	curr   map[string]lookupEntry[V]
	prev   map[string]lookupEntry[V]
}

type lookupEntry[V any] struct {
	val V
	ok  bool
	exp time.Time
}

// NewLookupCache returns a generational cache with the given TTL and total capacity.
func NewLookupCache[V any](ttl time.Duration, maxEntries int) *LookupCache[V] {
	genCap := max(maxEntries/2, 1)
	return &LookupCache[V]{
		ttl:    ttl,
		genCap: genCap,
		curr:   make(map[string]lookupEntry[V]),
	}
}

// Get returns (value, found, cached) in O(1), promoting warm hits from the previous generation.
func (c *LookupCache[V]) Get(key string, now time.Time) (V, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, hit := c.curr[key]; hit {
		if now.After(e.exp) {
			delete(c.curr, key)
			var zero V
			return zero, false, false
		}
		return e.val, e.ok, true
	}
	if c.prev != nil {
		if e, hit := c.prev[key]; hit {
			if now.After(e.exp) {
				delete(c.prev, key)
				var zero V
				return zero, false, false
			}
			c.putLocked(key, e)
			return e.val, e.ok, true
		}
	}
	var zero V
	return zero, false, false
}

// Put stores a positive (ok=true) or negative (ok=false) result in O(1).
func (c *LookupCache[V]) Put(key string, val V, ok bool, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(key, lookupEntry[V]{val: val, ok: ok, exp: now.Add(c.ttl)})
}

func (c *LookupCache[V]) putLocked(key string, e lookupEntry[V]) {
	if len(c.curr) >= c.genCap {
		c.prev = c.curr
		c.curr = make(map[string]lookupEntry[V], min(c.genCap, 1024))
	}
	c.curr[key] = e
}

// ResolvePodDRAClaims resolves the allocated DRA device classes of every ResourceClaim referenced by pod.
// Missing, forbidden and unserved claims are cached negatively and skipped.
func ResolvePodDRAClaims(
	ctx context.Context,
	get ObjectGetter,
	cache *LookupCache[[]DRAClaimAllocation],
	pod *corev1.Pod,
	now time.Time,
) ([]DRAClaimAllocation, error) {
	if get == nil {
		return nil, nil
	}
	var out []DRAClaimAllocation
	for _, name := range collectPodResourceClaimNames(pod) {
		key := pod.Namespace + "/" + name
		if v, ok, hit := cache.Get(key, now); hit {
			if ok {
				out = append(out, v...)
			}
			continue
		}
		claim, err := fetchResourceClaim(ctx, get, pod.Namespace, name)
		if err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || meta.IsNoMatchError(err) {
				cache.Put(key, nil, false, now)
				continue
			}
			return nil, err
		}
		if claim == nil {
			cache.Put(key, nil, false, now)
			continue
		}
		allocs := parseResourceClaimAllocations(claim)
		// Only cache allocated claims positively; pending allocations are re-read next time.
		if len(allocs) > 0 {
			cache.Put(key, allocs, true, now)
		}
		out = append(out, allocs...)
	}
	return out, nil
}

// LookupPVCreationTime returns the creation time of the bound PersistentVolume (cached, including misses).
func LookupPVCreationTime(
	ctx context.Context,
	get ObjectGetter,
	cache *LookupCache[time.Time],
	pvName string,
	now time.Time,
) *time.Time {
	pvName = strings.TrimSpace(pvName)
	if pvName == "" || get == nil {
		return nil
	}
	if v, ok, hit := cache.Get(pvName, now); hit {
		if !ok {
			return nil
		}
		return &v
	}
	pv := &metav1.PartialObjectMetadata{}
	pv.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("PersistentVolume"))
	if err := get(ctx, types.NamespacedName{Name: pvName}, pv); err != nil || pv.CreationTimestamp.IsZero() {
		if err == nil || apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			cache.Put(pvName, time.Time{}, false, now)
		}
		return nil
	}
	t := pv.CreationTimestamp.UTC()
	cache.Put(pvName, t, true, now)
	return &t
}

// VolumeSnapshotInfo is the metering-relevant projection of an unstructured VolumeSnapshot.
type VolumeSnapshotInfo struct {
	ClassName   string
	ReadyToUse  bool
	RestoreSize *resource.Quantity
}

// Equal compares two VolumeSnapshotInfo values by content (comparing RestoreSize quantities by value).
func (v VolumeSnapshotInfo) Equal(other VolumeSnapshotInfo) bool {
	if v.ClassName != other.ClassName || v.ReadyToUse != other.ReadyToUse {
		return false
	}
	if v.RestoreSize == nil && other.RestoreSize == nil {
		return true
	}
	if v.RestoreSize == nil || other.RestoreSize == nil {
		return false
	}
	return v.RestoreSize.Cmp(*other.RestoreSize) == 0
}

// ParseVolumeSnapshot extracts class, readiness and restore size from an unstructured VolumeSnapshot.
func ParseVolumeSnapshot(vs *unstructured.Unstructured) VolumeSnapshotInfo {
	if vs == nil {
		return VolumeSnapshotInfo{}
	}
	cls, _, _ := unstructured.NestedString(vs.Object, fieldSpec, fieldVolumeSnapshotClassName)
	ready, _, _ := unstructured.NestedBool(vs.Object, fieldStatus, fieldReadyToUse)
	return VolumeSnapshotInfo{
		ClassName: strings.TrimSpace(cls), ReadyToUse: ready, RestoreSize: extractRestoreSize(vs.Object),
	}
}

// CompactVolumeSnapshotForCache strips a VolumeSnapshot to the fields used by metering.
func CompactVolumeSnapshotForCache(obj any) (any, error) {
	vs, ok := obj.(*unstructured.Unstructured)
	if !ok || vs == nil {
		return obj, nil
	}
	if !keepFullCachedObject(vs.GetNamespace(), meteringv1alpha1.MeteredKindVolumeSnapshot, vs.GetName()) {
		objMeta := map[string]any{
			"name":            vs.GetName(),
			"namespace":       vs.GetNamespace(),
			"uid":             string(vs.GetUID()),
			"resourceVersion": vs.GetResourceVersion(),
		}
		if dt := vs.GetDeletionTimestamp(); dt != nil {
			objMeta["deletionTimestamp"] = dt.UTC().Format(time.RFC3339)
		}
		vs.Object = map[string]any{
			fieldAPIVersion: vs.GetAPIVersion(),
			fieldKind:       vs.GetKind(),
			fieldMetadata:   objMeta,
		}
		return vs, nil
	}
	info := ParseVolumeSnapshot(vs)
	out := map[string]any{
		fieldAPIVersion: vs.GetAPIVersion(),
		fieldKind:       vs.GetKind(),
		fieldMetadata:   vs.Object[fieldMetadata],
	}
	spec := map[string]any{}
	if info.ClassName != "" {
		spec[fieldVolumeSnapshotClassName] = info.ClassName
	}
	status := map[string]any{fieldReadyToUse: info.ReadyToUse}
	if info.RestoreSize != nil {
		status[fieldRestoreSize] = info.RestoreSize.String()
	}
	out[fieldSpec], out[fieldStatus] = spec, status
	vs.Object = out
	vs.SetManagedFields(nil)
	vs.SetFinalizers(nil)
	vs.SetAnnotations(projectAnnotations(vs.GetAnnotations()))
	return vs, nil
}

// GatewayInfo holds the fields extracted from a gateway.networking.k8s.io/v1 Gateway.
type GatewayInfo struct {
	ClassName   string
	Provisioned bool
}

// ParseGateway extracts gatewayClassName and readiness/address provisioning state from an unstructured Gateway.
func ParseGateway(gw *unstructured.Unstructured) GatewayInfo {
	if gw == nil {
		return GatewayInfo{}
	}
	cls, _, _ := unstructured.NestedString(gw.Object, fieldSpec, fieldGatewayClass)
	provisioned := false
	if addrs, ok, _ := unstructured.NestedSlice(gw.Object, fieldStatus, fieldAddresses); ok && len(addrs) > 0 {
		provisioned = true
	}
	if !provisioned {
		if conds, ok, _ := unstructured.NestedSlice(gw.Object, fieldStatus, fieldConditions); ok {
			for _, raw := range conds {
				cm, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				if cm[fieldCondType] == condProgrammed && cm[fieldStatus] == condStatusTrue {
					provisioned = true
					break
				}
			}
		}
	}
	return GatewayInfo{ClassName: strings.TrimSpace(cls), Provisioned: provisioned}
}

// EffectiveGatewayRequests returns {gateway.networking.k8s.io/gateway: 1} when the Gateway is provisioned.
func EffectiveGatewayRequests(gw *unstructured.Unstructured) corev1.ResourceList {
	if !ParseGateway(gw).Provisioned {
		return nil
	}
	return corev1.ResourceList{
		ResourceGateway: *resource.NewQuantity(1, resource.DecimalSI),
	}
}

// CompactGatewayForCache strips a Gateway to the fields used by metering.
func CompactGatewayForCache(obj any) (any, error) {
	gw, ok := obj.(*unstructured.Unstructured)
	if !ok || gw == nil {
		return obj, nil
	}
	if !keepFullCachedObject(gw.GetNamespace(), meteringv1alpha1.MeteredKindGateway, gw.GetName()) {
		objMeta := map[string]any{
			"name":            gw.GetName(),
			"namespace":       gw.GetNamespace(),
			"uid":             string(gw.GetUID()),
			"resourceVersion": gw.GetResourceVersion(),
		}
		if dt := gw.GetDeletionTimestamp(); dt != nil {
			objMeta["deletionTimestamp"] = dt.UTC().Format(time.RFC3339)
		}
		gw.Object = map[string]any{
			fieldAPIVersion: gw.GetAPIVersion(),
			fieldKind:       gw.GetKind(),
			fieldMetadata:   objMeta,
		}
		return gw, nil
	}
	info := ParseGateway(gw)
	out := map[string]any{
		fieldAPIVersion: gw.GetAPIVersion(),
		fieldKind:       gw.GetKind(),
		fieldMetadata:   gw.Object[fieldMetadata],
	}
	spec := map[string]any{}
	if info.ClassName != "" {
		spec[fieldGatewayClass] = info.ClassName
	}
	status := map[string]any{}
	if info.Provisioned {
		status[fieldConditions] = []any{map[string]any{fieldCondType: condProgrammed, fieldStatus: condStatusTrue}}
	}
	out[fieldSpec], out[fieldStatus] = spec, status
	gw.Object = out
	gw.SetManagedFields(nil)
	gw.SetFinalizers(nil)
	gw.SetAnnotations(projectAnnotations(gw.GetAnnotations()))
	return gw, nil
}

func collectPodResourceClaimNames(pod *corev1.Pod) []string {
	statusByClaim := make(map[string]string, len(pod.Status.ResourceClaimStatuses))
	for i := range pod.Status.ResourceClaimStatuses {
		st := &pod.Status.ResourceClaimStatuses[i]
		if st.ResourceClaimName != nil && strings.TrimSpace(*st.ResourceClaimName) != "" {
			statusByClaim[st.Name] = strings.TrimSpace(*st.ResourceClaimName)
		}
	}

	seen := make(map[string]struct{}, len(pod.Spec.ResourceClaims)+len(pod.Status.ResourceClaimStatuses))
	names := make([]string, 0, len(pod.Spec.ResourceClaims))
	addName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, exists := seen[name]; exists {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}

	for i := range pod.Spec.ResourceClaims {
		prc := &pod.Spec.ResourceClaims[i]
		if prc.ResourceClaimName != nil && strings.TrimSpace(*prc.ResourceClaimName) != "" {
			addName(*prc.ResourceClaimName)
			continue
		}
		if resolvedName, ok := statusByClaim[prc.Name]; ok {
			addName(resolvedName)
		}
	}
	for _, stName := range statusByClaim {
		addName(stName)
	}
	return names
}

func fetchResourceClaim(
	ctx context.Context,
	get ObjectGetter,
	namespace, name string,
) (*unstructured.Unstructured, error) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	for _, version := range []string{resourceClaimV1, resourceClaimV1Beta1} {
		claim := &unstructured.Unstructured{}
		claim.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   resourceClaimAPIGroup,
			Version: version,
			Kind:    resourceClaimKind,
		})
		err := get(ctx, key, claim)
		if err == nil {
			return claim, nil
		}
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			continue
		}
		return nil, err
	}
	return nil, nil
}

func parseResourceClaimAllocations(claim *unstructured.Unstructured) []DRAClaimAllocation {
	if claim == nil {
		return nil
	}
	reqClassByName, reqFallback := extractDRASpecRequests(claim.Object)

	allocMap, hasAlloc, _ := unstructured.NestedMap(claim.Object, fieldStatus, fieldAllocation)
	results, hasResults, _ := unstructured.NestedSlice(
		claim.Object, fieldStatus, fieldAllocation, fieldDevices, fieldResults,
	)
	if hasResults && len(results) > 0 {
		out := make([]DRAClaimAllocation, 0, len(results))
		for _, item := range results {
			rMap, ok := item.(map[string]any)
			if !ok {
				continue
			}
			cls, _ := rMap[fieldDeviceClassName].(string)
			if cls == "" {
				reqName, _ := rMap[fieldRequest].(string)
				cls = reqClassByName[reqName]
			}
			if cls == "" {
				cls, _ = rMap[fieldDriver].(string)
			}
			cnt := nestedInt64DefaultOne(rMap, fieldCount)
			if cls != "" && cnt > 0 {
				out = append(out, DRAClaimAllocation{
					DeviceClassName: cls,
					Count:           cnt,
				})
			}
		}
		return out
	}

	if hasAlloc && len(allocMap) > 0 && len(reqFallback) > 0 {
		return reqFallback
	}
	return nil
}

func extractDRASpecRequests(obj map[string]any) (map[string]string, []DRAClaimAllocation) {
	reqs, ok, _ := unstructured.NestedSlice(obj, fieldSpec, fieldDevices, fieldRequests)
	if !ok || len(reqs) == 0 {
		return nil, nil
	}

	classByName := make(map[string]string, len(reqs))
	fallback := make([]DRAClaimAllocation, 0, len(reqs))
	for _, item := range reqs {
		reqMap, isMap := item.(map[string]any)
		if !isMap {
			continue
		}
		reqName, _ := reqMap[fieldName].(string)
		if cls, _ := reqMap[fieldDeviceClassName].(string); cls != "" {
			if reqName != "" {
				classByName[reqName] = cls
			}
			fallback = append(fallback, DRAClaimAllocation{
				DeviceClassName: cls,
				Count:           nestedInt64DefaultOne(reqMap, fieldCount),
			})
			continue
		}
		if exact, isExact := reqMap["exactly"].(map[string]any); isExact {
			if cls, _ := exact[fieldDeviceClassName].(string); cls != "" {
				if reqName != "" {
					classByName[reqName] = cls
				}
				fallback = append(fallback, DRAClaimAllocation{
					DeviceClassName: cls,
					Count:           nestedInt64DefaultOne(exact, fieldCount),
				})
			}
		}
		if subs, hasSub := reqMap["firstAvailable"].([]any); hasSub {
			for _, subItem := range subs {
				subMap, isSub := subItem.(map[string]any)
				if !isSub {
					continue
				}
				subName, _ := subMap[fieldName].(string)
				if cls, _ := subMap[fieldDeviceClassName].(string); cls != "" {
					if reqName != "" && subName != "" {
						classByName[reqName+"/"+subName] = cls
					}
					if reqName != "" && classByName[reqName] == "" {
						classByName[reqName] = cls
					}
				}
			}
		}
	}
	return classByName, fallback
}

func nestedInt64DefaultOne(m map[string]any, key string) int64 {
	raw, exists := m[key]
	if !exists || raw == nil {
		return 1
	}
	switch v := raw.(type) {
	case int64:
		if v > 0 {
			return v
		}
	case int32:
		if v > 0 {
			return int64(v)
		}
	case int:
		if v > 0 {
			return int64(v)
		}
	case float64:
		if v > 0 {
			return int64(v)
		}
	}
	return 1
}

func PVCExtraDimensions(pvc *corev1.PersistentVolumeClaim) map[string]string {
	if pvc == nil {
		return nil
	}
	extra := make(map[string]string, 2)
	if pvc.Spec.StorageClassName != nil {
		if scName := strings.TrimSpace(*pvc.Spec.StorageClassName); scName != "" {
			extra[DimensionStorageClass] = scName
		}
	}
	if pvc.Spec.VolumeMode != nil {
		if volMode := strings.TrimSpace(string(*pvc.Spec.VolumeMode)); volMode != "" {
			extra[DimensionVolumeMode] = volMode
		}
	}
	if len(extra) == 0 {
		return nil
	}
	return extra
}

func extractRestoreSize(obj map[string]any) *resource.Quantity {
	raw, found, err := unstructured.NestedFieldNoCopy(obj, fieldStatus, fieldRestoreSize)
	if err != nil || !found || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case string:
		q, parseErr := resource.ParseQuantity(v)
		if parseErr != nil {
			return nil
		}
		return &q
	case resource.Quantity:
		q := v.DeepCopy()
		return &q
	case *resource.Quantity:
		if v == nil {
			return nil
		}
		q := v.DeepCopy()
		return &q
	case int64:
		q := *resource.NewQuantity(v, resource.BinarySI)
		return &q
	case float64:
		q := *resource.NewQuantity(int64(v), resource.BinarySI)
		return &q
	default:
		return nil
	}
}
