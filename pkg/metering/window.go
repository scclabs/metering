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
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const maxK8sNameLength = 63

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

	var slices []WindowSlice
	cur := startUTC
	for cur.Before(effectiveEnd) {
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
		slices = append(slices, WindowSlice{
			BucketStart: bStart,
			BucketEnd:   bEnd,
			ActiveStart: cur,
			ActiveEnd:   aEnd,
			Closed:      closed,
		})
		cur = bEnd
	}
	return slices
}

// WindowStamp formats a UTC bucket boundary as YYYYMMDDHHMM for labels and object names.
func WindowStamp(bucketStart time.Time) string {
	return bucketStart.UTC().Format("200601021504")
}

// WindowRecordName returns a deterministic <=63 char DNS-1123 name for one resource window slice.
// Incorporating a short UID prefix prevents collisions when identically named Pods/PVCs
// are deleted and recreated within the same UTC window.
func WindowRecordName(
	meterName string,
	kind meteringv1alpha1.MeteredResourceKind,
	resourceName, uid string,
	bucketStart time.Time,
) string {
	stamp := WindowStamp(bucketStart)
	kindShort := strings.ToLower(string(kind))
	if kind == meteringv1alpha1.MeteredKindPVC {
		kindShort = "pvc"
	}

	rawParts := []string{meterName, kindShort, resourceName}
	if uidClean := sanitizeDNSLabel(uid); uidClean != "" {
		if len(uidClean) > 6 {
			uidClean = uidClean[:6]
		}
		rawParts = append(rawParts, uidClean)
	}

	prefix := sanitizeDNSLabel(strings.Join(rawParts, "-"))
	candidate := prefix + "-" + stamp
	if prefix != "" && len(candidate) <= maxK8sNameLength {
		return candidate
	}

	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%s/%s/%s",
		meterName, kind, resourceName, uid, stamp)))
	shortHash := hex.EncodeToString(sum[:4])
	suffix := "-" + shortHash + "-" + stamp
	maxPrefix := maxK8sNameLength - len(suffix)
	if len(prefix) > maxPrefix {
		prefix = strings.Trim(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		return "ru" + suffix
	}
	return prefix + suffix
}

// SanitizeLabelValue normalizes an arbitrary string into a valid <=63-char Kubernetes label value.
func SanitizeLabelValue(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return "unknown"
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
	if len(currentReqs) > 0 {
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
			if kind == meteringv1alpha1.MeteredKindPVC {
				u.StorageByteSeconds += q.Value() * secs
			} else {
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

func sanitizeDNSLabel(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for _, r := range strings.ToLower(s) {
		isAlnum := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if isAlnum {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}
