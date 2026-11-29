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

// Package metering provides deterministic UTC window slicing, sidecar-aware
// pod resource aggregation, and tenant/billing dimension extraction.
package metering

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const maxRecordNameLength = 63

// Window represents a deterministic contiguous metering interval [Start, End).
type Window struct {
	Start  time.Time
	End    time.Time
	Closed bool
}

// SliceWindows slices [start, effectiveEnd) into contiguous UTC-aligned intervals
// of size step. A window is marked Closed once now has passed its upper bound
// or once a terminated resource ended before that boundary.
func SliceWindows(start time.Time, end *time.Time, now time.Time, step time.Duration) []Window {
	if step <= 0 {
		step = time.Hour
	}
	startUTC := start.UTC()
	nowUTC := now.UTC()
	effectiveEnd := nowUTC
	terminated := false
	if end != nil && !end.IsZero() {
		endUTC := end.UTC()
		if !endUTC.After(nowUTC) {
			terminated = true
		}
		if endUTC.Before(effectiveEnd) {
			effectiveEnd = endUTC
		}
	}
	if !effectiveEnd.After(startUTC) {
		return nil
	}

	var windows []Window
	cur := startUTC
	for cur.Before(effectiveEnd) {
		wEnd := cur.Truncate(step).Add(step)
		closed := !nowUTC.Before(wEnd)
		if effectiveEnd.Before(wEnd) {
			wEnd = effectiveEnd
			closed = terminated && !nowUTC.Before(effectiveEnd)
		}
		if !wEnd.After(cur) {
			break
		}
		windows = append(windows, Window{
			Start:  cur,
			End:    wEnd,
			Closed: closed,
		})
		cur = wEnd
	}
	return windows
}

// WindowRecordName returns a deterministic <=63 char DNS-1123 object name
// for one metered resource window ending in -YYYYMMDDHHMM.
func WindowRecordName(
	meterName, kind, resourceNamespace, resourceName string,
	windowStart time.Time,
) string {
	stamp := windowStart.UTC().Format("200601021504")
	rawParts := []string{meterName, strings.ToLower(kind), resourceNamespace, resourceName}
	candidate := sanitizeDNSLabel(strings.Join(append(slicesClone(rawParts), stamp), "-"))
	if len(candidate) <= maxRecordNameLength && candidate != "" {
		return candidate
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%s/%s/%s",
		meterName, kind, resourceNamespace, resourceName, stamp)))
	shortHash := hex.EncodeToString(sum[:4])
	suffix := "-" + shortHash + "-" + stamp
	maxPrefix := maxRecordNameLength - len(suffix)
	prefix := sanitizeDNSLabel(strings.Join(rawParts, "-"))
	if len(prefix) > maxPrefix {
		prefix = strings.Trim(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		return "ru" + suffix
	}
	return prefix + suffix
}

func slicesClone(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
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
