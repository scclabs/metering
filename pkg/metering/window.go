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

// Package metering provides deterministic UTC bucket slicing, KEP-753 pod
// resource request calculation, generic ownerReference workload resolution,
// and lossless watermark usage integration.
package metering

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	maxK8sNameLength = 63
	maxWindowSlices  = 10000
)

// WindowSlice represents one aligned UTC bucket [BucketStart, BucketEnd)
// together with a resource's active overlap [ActiveStart, ActiveEnd).
type WindowSlice struct {
	BucketStart time.Time
	BucketEnd   time.Time
	ActiveStart time.Time
	ActiveEnd   time.Time
	Closed      bool
}

// SliceWindows slices [activeStart, activeEnd) into UTC-aligned buckets of size step.
// If floor is non-zero, intervals strictly before floor are skipped to bound historical backfill.
func SliceWindows(
	activeStart time.Time,
	activeEnd *time.Time,
	floor time.Time,
	now time.Time,
	step time.Duration,
) []WindowSlice {
	if step <= 0 {
		step = time.Hour
	} else if step < time.Minute {
		step = time.Minute
	}
	startUTC := activeStart.UTC()
	if !floor.IsZero() && startUTC.Before(floor.UTC()) {
		startUTC = floor.UTC()
	}

	nowUTC := now.UTC()
	effectiveEnd := nowUTC
	terminated := false
	if activeEnd != nil && !activeEnd.IsZero() {
		endUTC := activeEnd.UTC()
		if !endUTC.After(nowUTC) {
			terminated = true
		}
		if endUTC.Before(effectiveEnd) {
			effectiveEnd = endUTC
		}
	}

	if effectiveEnd.Before(startUTC) {
		return nil
	}
	if terminated && effectiveEnd.Equal(startUTC) {
		return nil
	}

	// Special case: a resource just became active at exact nowUTC (0s elapsed so far, still running).
	if !terminated && effectiveEnd.Equal(startUTC) {
		bStart := startUTC.Truncate(step)
		bEnd := bStart.Add(step)
		return []WindowSlice{{
			BucketStart: bStart,
			BucketEnd:   bEnd,
			ActiveStart: startUTC,
			ActiveEnd:   startUTC,
			Closed:      false,
		}}
	}

	maxSpan := time.Duration(maxWindowSlices-1) * step
	if effectiveEnd.Sub(startUTC) > maxSpan {
		clampedStart := effectiveEnd.Add(-maxSpan).Truncate(step)
		if clampedStart.After(startUTC) {
			startUTC = clampedStart
		}
	}

	est := min(int(effectiveEnd.Sub(startUTC)/step)+2, maxWindowSlices)
	windows := make([]WindowSlice, 0, est)
	cur := startUTC
	for cur.Before(effectiveEnd) && len(windows) < maxWindowSlices {
		bStart := cur.Truncate(step)
		bEnd := bStart.Add(step)

		aEnd := bEnd
		closed := !nowUTC.Before(bEnd)
		if effectiveEnd.Before(bEnd) {
			aEnd = effectiveEnd
			closed = terminated && !nowUTC.Before(effectiveEnd)
		}
		if aEnd.Before(cur) {
			break
		}
		windows = append(windows, WindowSlice{
			BucketStart: bStart,
			BucketEnd:   bEnd,
			ActiveStart: cur,
			ActiveEnd:   aEnd,
			Closed:      closed,
		})
		cur = bEnd
	}
	return windows
}

// WindowStamp formats a UTC bucket boundary as YYYYMMDDHHMM for labels and object names.
func WindowStamp(bucketStart time.Time) string {
	var buf [12]byte
	return string(bucketStart.UTC().AppendFormat(buf[:0], "200601021504"))
}

// WindowRecordName returns a deterministic <=63 char DNS-1123 name for one resource window slice.
// Incorporating a short UID prefix prevents collisions when identically named resources
// are deleted and recreated within the same UTC window.
func WindowRecordName(
	meterName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceName, uid string,
	bucketStart time.Time,
) string {
	stamp := WindowStamp(bucketStart)
	kindShort := shortKindPrefix(kind)

	var b strings.Builder
	b.Grow(len(meterName) + len(kindShort) + len(resourceName) + 24)
	appendSanitizedDNS(&b, meterName)
	appendSanitizedPart(&b, kindShort)
	appendSanitizedPart(&b, resourceName)
	if uid != "" {
		appendSanitizedPartMax(&b, uid, 6)
	}

	prefixLen := b.Len()
	if prefixLen > 0 && prefixLen+1+len(stamp) <= maxK8sNameLength {
		b.WriteByte('-')
		b.WriteString(stamp)
		return b.String()
	}

	return buildHashedName(b.String(), "ru", stamp, meterName, string(kind), resourceName, uid)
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
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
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

// IntegrateWindow advances the watermark of a ResourceUsageStatus over win using lossless integer math,
// returning the newly accumulated UsageQuantities delta for metrics reporting.
func IntegrateWindow(
	status *meteringv1alpha1.ResourceUsageStatus,
	kind meteringv1alpha1.MeteredResourceKind,
	win WindowSlice,
	currentReqs corev1.ResourceList,
) meteringv1alpha1.UsageQuantities {
	if status.ActiveRange == nil {
		deltaSecs := max(int64(win.ActiveEnd.Sub(win.ActiveStart).Seconds()), 0)
		sampleTime := win.ActiveStart.Add(time.Duration(deltaSecs) * time.Second)

		ar := &meteringv1alpha1.ActiveTimeRange{
			StartTime:      metav1.NewTime(win.ActiveStart),
			LastSampleTime: metav1.NewTime(sampleTime),
		}
		if win.Closed {
			endMeta := metav1.NewTime(win.ActiveEnd)
			ar.EndTime = &endMeta
			ar.LastSampleTime = endMeta
		}
		status.ActiveRange = ar

		delta := MultiplyRequestsBySeconds(kind, currentReqs, deltaSecs)
		AddUsage(&status.Usage, delta)
		status.ActiveSeconds = deltaSecs
		status.Requests = cloneResourceList(currentReqs)
		status.WindowClosed = win.Closed
		return delta
	}

	prevSample := status.ActiveRange.LastSampleTime.UTC()
	prevReqs := status.Requests
	if len(prevReqs) == 0 {
		prevReqs = currentReqs
	}

	var deltaSecs int64
	if win.ActiveEnd.After(prevSample) {
		deltaSecs = int64(win.ActiveEnd.Sub(prevSample).Seconds())
	}

	var delta meteringv1alpha1.UsageQuantities
	if deltaSecs > 0 {
		delta = MultiplyRequestsBySeconds(kind, prevReqs, deltaSecs)
		AddUsage(&status.Usage, delta)
		status.ActiveSeconds += deltaSecs
		status.ActiveRange.LastSampleTime = metav1.NewTime(prevSample.Add(time.Duration(deltaSecs) * time.Second))
	}

	if win.Closed {
		endMeta := metav1.NewTime(win.ActiveEnd)
		status.ActiveRange.EndTime = &endMeta
		status.ActiveRange.LastSampleTime = endMeta
		status.WindowClosed = true
	}
	if len(currentReqs) > 0 && !ResourceListsEqual(status.Requests, currentReqs) {
		status.Requests = cloneResourceList(currentReqs)
	}
	return delta
}

// MultiplyRequestsBySeconds multiplies a ResourceList snapshot by seconds into UsageQuantities.
func MultiplyRequestsBySeconds(
	kind meteringv1alpha1.MeteredResourceKind,
	reqs corev1.ResourceList,
	secs int64,
) meteringv1alpha1.UsageQuantities {
	var u meteringv1alpha1.UsageQuantities
	if secs <= 0 || len(reqs) == 0 {
		return u
	}

	for name, q := range reqs {
		if q.Sign() <= 0 {
			continue
		}
		switch name {
		case corev1.ResourceCPU:
			u.CPUMilliCoreSeconds += q.MilliValue() * secs
		case corev1.ResourceMemory:
			u.MemoryByteSeconds += q.Value() * secs
		case corev1.ResourceEphemeralStorage:
			u.EphemeralStorageByteSeconds += q.Value() * secs
		case corev1.ResourceStorage:
			switch kind {
			case meteringv1alpha1.MeteredKindPVC, meteringv1alpha1.MeteredKindResourceQuota:
				u.StorageByteSeconds += q.Value() * secs
			case meteringv1alpha1.MeteredKindVolumeSnapshot:
				u.SnapshotStorageByteSeconds += q.Value() * secs
			default:
				u.EphemeralStorageByteSeconds += q.Value() * secs
			}
		default:
			if val := q.Value(); val > 0 {
				if u.ExtendedSeconds == nil {
					u.ExtendedSeconds = make(map[string]int64)
				}
				u.ExtendedSeconds[string(name)] += val * secs
			}
		}
	}
	return u
}

// AddUsage adds src into dst in-place.
func AddUsage(dst *meteringv1alpha1.UsageQuantities, src meteringv1alpha1.UsageQuantities) {
	dst.CPUMilliCoreSeconds += src.CPUMilliCoreSeconds
	dst.MemoryByteSeconds += src.MemoryByteSeconds
	dst.EphemeralStorageByteSeconds += src.EphemeralStorageByteSeconds
	dst.StorageByteSeconds += src.StorageByteSeconds
	dst.SnapshotStorageByteSeconds += src.SnapshotStorageByteSeconds
	for k, v := range src.ExtendedSeconds {
		if v <= 0 {
			continue
		}
		if dst.ExtendedSeconds == nil {
			dst.ExtendedSeconds = make(map[string]int64, len(src.ExtendedSeconds))
		}
		dst.ExtendedSeconds[k] += v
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
