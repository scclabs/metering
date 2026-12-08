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
	"fmt"
	"strings"
	"time"
)

// MaxRelativeDuration bounds relative --from/--to offsets (about ten years).
const MaxRelativeDuration = 3650 * 24 * time.Hour

var durationUnits = map[string]time.Duration{
	"s": time.Second,
	"m": time.Minute,
	"h": time.Hour,
	"d": 24 * time.Hour,
	"w": 7 * 24 * time.Hour,
}

// ParseTimeOrDuration parses an RFC3339 timestamp, "now", or a relative lookback such as
// "36h", "7d" or "1d12h" (optionally prefixed with "-" for the past, the default, or "+"
// for the future) relative to now. An empty string yields the zero time (unbounded).
func ParseTimeOrDuration(raw string, now time.Time) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, nil
	}
	nowUTC := now.UTC()
	if strings.EqualFold(trimmed, "now") {
		return nowUTC, nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return parsed.UTC(), nil
	}

	sign := time.Duration(-1)
	if rest, ok := strings.CutPrefix(trimmed, "+"); ok {
		sign, trimmed = 1, rest
	} else if rest, ok := strings.CutPrefix(trimmed, "-"); ok {
		trimmed = rest
	}
	dur, err := ParseRelativeDuration(trimmed)
	if err != nil {
		return time.Time{}, fmt.Errorf("expected RFC3339 timestamp or duration (e.g. 36h, 7d): %w", err)
	}
	return nowUTC.Add(sign * dur), nil
}

// ParseRelativeDuration parses a sequence of <integer><unit> segments (units s, m, h, d, w)
// using overflow-checked integer arithmetic and rejects totals above MaxRelativeDuration.
func ParseRelativeDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty duration")
	}
	var total time.Duration
	for i := 0; i < len(raw); {
		start := i
		var n int64
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			n = n*10 + int64(raw[i]-'0')
			if time.Duration(n) > MaxRelativeDuration {
				return 0, fmt.Errorf("duration %q exceeds the %dd maximum", raw, maxRelativeDays)
			}
			i++
		}
		if i == start {
			return 0, fmt.Errorf("invalid duration %q: expected <integer><unit>", raw)
		}
		unitStart := i
		for i < len(raw) && (raw[i] < '0' || raw[i] > '9') {
			i++
		}
		unit, ok := durationUnits[raw[unitStart:i]]
		if !ok {
			return 0, fmt.Errorf("invalid duration %q: unit must be one of s, m, h, d, w", raw)
		}
		// n and total are each <= MaxRelativeDuration, so the checks below cannot overflow.
		if time.Duration(n) > (MaxRelativeDuration-total)/unit {
			return 0, fmt.Errorf("duration %q exceeds the %dd maximum", raw, maxRelativeDays)
		}
		total += time.Duration(n) * unit
	}
	return total, nil
}

const maxRelativeDays = int64(MaxRelativeDuration / (24 * time.Hour))
