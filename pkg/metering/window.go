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

// Package metering provides the in-memory slot engine that integrates lossless resource-seconds on
// UTC-aligned windows, KEP-753 pod request calculation, generic ownerReference workload resolution,
// declarative dimension extraction and deterministic ledger record naming.
package metering

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const maxK8sNameLength = 63

// WindowStamp formats a UTC bucket boundary as YYYYMMDDHHMM for labels and object names.
func WindowStamp(bucketStart time.Time) string {
	var buf [12]byte
	return string(bucketStart.UTC().AppendFormat(buf[:0], "200601021504"))
}

// WindowRecordName returns a deterministic <=63 char DNS-1123 name for one resource window slice.
// The 16-hex fingerprint of (meter, uid) is always kept, so truncating long meter or resource names
// never makes two resources (or a deleted and recreated one with the same name) collide.
func WindowRecordName(
	meterName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceName, uid string,
	bucketStart time.Time,
) string {
	stamp := WindowStamp(bucketStart)
	sum := sha256.Sum256([]byte(meterName + "/" + string(kind) + "/" + resourceName + "/" + uid))
	var fp [16]byte
	hex.Encode(fp[:], sum[:8])
	suffix := "-" + string(fp[:]) + "-" + stamp

	var b strings.Builder
	b.Grow(len(meterName) + len(resourceName) + 8)
	appendSanitizedDNS(&b, meterName)
	appendSanitizedPart(&b, shortKindPrefix(kind))
	appendSanitizedPart(&b, resourceName)
	prefix := b.String()
	if maxPrefix := maxK8sNameLength - len(suffix); len(prefix) > maxPrefix {
		prefix = strings.Trim(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		prefix = "ru"
	}
	return prefix + suffix
}

// SummaryRecordName returns a deterministic <=63 char DNS-1123 name for one ResourceUsageSummary bucket.
func SummaryRecordName(meterName string, bucketStart time.Time, groupKeyHash string) string {
	stamp := WindowStamp(bucketStart)

	var b strings.Builder
	b.Grow(len(meterName) + len(groupKeyHash) + 20)
	appendSanitizedDNS(&b, meterName)
	appendSanitizedPart(&b, "sum")
	if groupKeyHash != "" {
		appendSanitizedPart(&b, groupKeyHash)
	}

	prefixLen := b.Len()
	if prefixLen > 0 && prefixLen+1+len(stamp) <= maxK8sNameLength &&
		isCleanDNSSegment(meterName) && (groupKeyHash == "" || isCleanDNSSegment(groupKeyHash)) {
		b.WriteByte('-')
		b.WriteString(stamp)
		return b.String()
	}

	return buildHashedName(b.String(), "sum", stamp, meterName, "summary", groupKeyHash)
}

func shortKindPrefix(kind meteringv1alpha1.MeteredResourceKind) string {
	switch kind {
	case meteringv1alpha1.MeteredKindPod:
		return "pod"
	case meteringv1alpha1.MeteredKindPVC:
		return "pvc"
	case meteringv1alpha1.MeteredKindVolumeSnapshot:
		return "vs"
	case meteringv1alpha1.MeteredKindService:
		return "svc"
	case meteringv1alpha1.MeteredKindNode:
		return "node"
	case meteringv1alpha1.MeteredKindResourceQuota:
		return "quota"
	case meteringv1alpha1.MeteredKindGateway:
		return "gw"
	default:
		return string(kind)
	}
}

func buildHashedName(prefix, fallback, stamp string, hashParts ...string) string {
	h := sha256.New()
	for _, part := range hashParts {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{'/'})
	}
	_, _ = h.Write([]byte(stamp))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])

	var hexBuf [8]byte
	hex.Encode(hexBuf[:], sum[:4])
	suffix := "-" + string(hexBuf[:]) + "-" + stamp
	maxPrefix := maxK8sNameLength - len(suffix)
	if len(prefix) > maxPrefix {
		prefix = strings.Trim(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		return fallback + suffix
	}
	return prefix + suffix
}

func isCleanDNSSegment(s string) bool {
	if s == "" || s[0] == '-' || s[len(s)-1] == '-' || strings.Contains(s, "--") {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func appendSanitizedPart(b *strings.Builder, s string) {
	appendSanitizedPartMax(b, s, len(s))
}

func appendSanitizedPartMax(b *strings.Builder, s string, limit int) {
	if s == "" || limit <= 0 {
		return
	}
	startLen := b.Len()
	if startLen > 0 {
		b.WriteByte('-')
	}
	before := b.Len()
	appendSanitizedDNSLimit(b, s, limit)
	if b.Len() == before && startLen > 0 {
		// Nothing written; trim trailing '-' by rebuilding only when empty.
		cur := b.String()
		b.Reset()
		b.WriteString(cur[:startLen])
	}
}

func appendSanitizedDNS(b *strings.Builder, s string) {
	appendSanitizedDNSLimit(b, s, len(s))
}

func appendSanitizedDNSLimit(b *strings.Builder, s string, limit int) {
	lastDash := false
	written := 0
	for i := 0; i < len(s) && written < limit; i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			lastDash = false
			written++
			continue
		}
		if !lastDash && written > 0 {
			b.WriteByte('-')
			lastDash = true
			written++
		}
	}
	if lastDash {
		cur := b.String()
		b.Reset()
		b.WriteString(strings.TrimRight(cur, "-"))
	}
}

// SanitizeLabelValue normalizes an arbitrary string into a valid <=63-char Kubernetes label value.
func SanitizeLabelValue(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return "unknown"
	}
	if isCleanLabelValue(val) {
		return val
	}

	var b strings.Builder
	b.Grow(len(val))
	for _, r := range val {
		isValid := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
		if isValid {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	cleaned := strings.TrimFunc(b.String(), func(r rune) bool {
		return !isASCIIAlnum(r)
	})
	if cleaned == "" {
		return "unknown"
	}
	if len(cleaned) <= maxK8sNameLength {
		return cleaned
	}
	sum := sha256.Sum256([]byte(val))
	suffix := "-" + hex.EncodeToString(sum[:3])
	prefix := strings.TrimRight(cleaned[:maxK8sNameLength-len(suffix)], "-_.")
	return prefix + suffix
}

func isCleanLabelValue(val string) bool {
	if len(val) == 0 || len(val) > maxK8sNameLength {
		return false
	}
	if !isASCIIAlnumByte(val[0]) || !isASCIIAlnumByte(val[len(val)-1]) {
		return false
	}
	for i := range len(val) {
		c := val[i]
		if !isASCIIAlnumByte(c) && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

func isASCIIAlnumByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// AddUsage adds src into dst in-place.
func AddUsage(dst *meteringv1alpha1.UsageQuantities, src meteringv1alpha1.UsageQuantities) {
	dst.CPUMilliCoreSeconds = satAdd(dst.CPUMilliCoreSeconds, src.CPUMilliCoreSeconds)
	dst.MemoryByteSeconds = satAdd(dst.MemoryByteSeconds, src.MemoryByteSeconds)
	dst.EphemeralStorageByteSeconds = satAdd(dst.EphemeralStorageByteSeconds, src.EphemeralStorageByteSeconds)
	dst.StorageByteSeconds = satAdd(dst.StorageByteSeconds, src.StorageByteSeconds)
	dst.SnapshotStorageByteSeconds = satAdd(dst.SnapshotStorageByteSeconds, src.SnapshotStorageByteSeconds)
	for k, v := range src.ExtendedSeconds {
		if v <= 0 {
			continue
		}
		if dst.ExtendedSeconds == nil {
			dst.ExtendedSeconds = make(map[string]int64, len(src.ExtendedSeconds))
		}
		dst.ExtendedSeconds[k] = satAdd(dst.ExtendedSeconds[k], v)
	}
}

func cloneResourceList(in corev1.ResourceList) corev1.ResourceList {
	if len(in) == 0 {
		return nil
	}
	out := make(corev1.ResourceList, len(in))
	for k, v := range in {
		out[k] = v.DeepCopy()
	}
	return out
}

func isASCIIAlnum(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
}
