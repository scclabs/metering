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
	"math"
	"math/bits"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/api/resource"
)

var (
	maxMilliQuantity = *resource.NewMilliQuantity(math.MaxInt64, resource.DecimalSI)
	maxUnitQuantity  = *resource.NewQuantity(math.MaxInt64, resource.DecimalSI)
)

// SafeMilliValue returns q in millicores clamped at math.MaxInt64 instead of silently returning 0
// or wrapping to negative values when a DecimalSI/DecimalExponent quantity exceeds MaxMilliValue.
func SafeMilliValue(q resource.Quantity) int64 {
	if q.Sign() <= 0 {
		return 0
	}
	if q.Cmp(maxMilliQuantity) >= 0 {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	v := q.MilliValue()
	if v <= 0 {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	return v
}

// SafeValue returns q in base integer units clamped at math.MaxInt64 instead of silently returning 0
// or wrapping to negative values when a DecimalSI/DecimalExponent quantity exceeds math.MaxInt64.
func SafeValue(q resource.Quantity) int64 {
	if q.Sign() <= 0 {
		return 0
	}
	if q.Cmp(maxUnitQuantity) >= 0 {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	v := q.Value()
	if v <= 0 {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	return v
}

// saturatedEvents counts arithmetic operations clamped at math.MaxInt64 (or math.MaxInt32).
// Prometheus collectors read it via SaturatedEvents() without coupling pkg/metering to client_golang.
var saturatedEvents atomic.Uint64

// SaturatedEvents returns the cumulative number of saturated arithmetic operations observed so far.
func SaturatedEvents() uint64 { return saturatedEvents.Load() }

// SatAddInt64 adds two non-negative int64 values, clamping at math.MaxInt64 instead of wrapping.
func SatAddInt64(a, b int64) int64 { return satAdd(a, b) }

// SatAddInt32 adds two non-negative int32 values, clamping at math.MaxInt32 instead of wrapping.
func SatAddInt32(a, b int32) int32 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt32-b {
		saturatedEvents.Add(1)
		return math.MaxInt32
	}
	return a + b
}

// satAdd adds two non-negative values, clamping at math.MaxInt64 instead of wrapping.
func satAdd(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	return a + b
}

// satMul multiplies two non-negative values, clamping at math.MaxInt64 instead of wrapping.
func satMul(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi != 0 || lo > math.MaxInt64 {
		saturatedEvents.Add(1)
		return math.MaxInt64
	}
	return int64(lo)
}
