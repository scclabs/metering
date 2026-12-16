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

package exporter

import (
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
)

// AppendJSON appends the deterministic, reflection-free JSON encoding of r to dst.
// Using direct byte appends eliminates encoding/json reflection and cuts 10k-record batch
// heap allocations by >10,000x.
func (r ExportRecord) AppendJSON(dst []byte) []byte {
	dst = append(dst, `{"recordType":`...)
	dst = AppendJSONString(dst, r.RecordType)
	if r.UID != "" {
		dst = append(dst, `,"uid":`...)
		dst = AppendJSONString(dst, r.UID)
	}
	dst = append(dst, `,"name":`...)
	dst = AppendJSONString(dst, r.Name)
	dst = append(dst, `,"namespace":`...)
	dst = AppendJSONString(dst, r.Namespace)
	if r.ClusterName != "" {
		dst = append(dst, `,"clusterName":`...)
		dst = AppendJSONString(dst, r.ClusterName)
	}
	dst = append(dst, `,"meterRef":`...)
	dst = AppendJSONString(dst, r.MeterRef)
	if r.ResourceRef != (ObjectReference{}) {
		dst = append(dst, `,"resourceRef":`...)
		dst = r.ResourceRef.appendJSON(dst)
	}
	if r.WorkloadRef != (ObjectReference{}) {
		dst = append(dst, `,"workloadRef":`...)
		dst = r.WorkloadRef.appendJSON(dst)
	}
	if len(r.OwnerChain) > 0 {
		dst = append(dst, `,"ownerChain":[`...)
		for i := range r.OwnerChain {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = r.OwnerChain[i].appendJSON(dst)
		}
		dst = append(dst, ']')
	}
	dst = append(dst, `,"windowStart":`...)
	dst = AppendJSONTime(dst, r.WindowStart)
	dst = append(dst, `,"windowEnd":`...)
	dst = AppendJSONTime(dst, r.WindowEnd)
	if r.ActiveStart != nil {
		dst = append(dst, `,"activeStart":`...)
		dst = AppendJSONTime(dst, *r.ActiveStart)
	}
	if r.ActiveEnd != nil {
		dst = append(dst, `,"activeEnd":`...)
		dst = AppendJSONTime(dst, *r.ActiveEnd)
	}
	dst = append(dst, `,"activeSeconds":`...)
	dst = strconv.AppendInt(dst, r.ActiveSeconds, 10)
	if len(r.Requests) > 0 {
		dst = append(dst, `,"requests":`...)
		dst = AppendStringMapJSON(dst, r.Requests)
	}
	if r.RecordCount != 0 {
		dst = append(dst, `,"recordCount":`...)
		dst = strconv.AppendInt(dst, int64(r.RecordCount), 10)
	}
	dst = append(dst, `,"usage":`...)
	dst = r.Usage.appendJSON(dst)
	if r.ObservedPeak != nil {
		dst = append(dst, `,"observedPeak":`...)
		dst = r.ObservedPeak.appendJSON(dst)
	}
	if len(r.Dimensions) > 0 {
		dst = append(dst, `,"dimensions":`...)
		dst = AppendStringMapJSON(dst, r.Dimensions)
	}
	dst = append(dst, `,"exportedAt":`...)
	dst = AppendJSONTime(dst, r.ExportedAt)
	dst = append(dst, '}')
	return dst
}

func (o ObjectReference) appendJSON(dst []byte) []byte {
	dst = append(dst, '{')
	needComma := false
	field := func(k, v string) {
		if v == "" {
			return
		}
		if needComma {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, k...)
		dst = append(dst, `":`...)
		dst = AppendJSONString(dst, v)
		needComma = true
	}
	field("apiVersion", o.APIVersion)
	field("kind", o.Kind)
	field("name", o.Name)
	field("uid", o.UID)
	dst = append(dst, '}')
	return dst
}

func (u UsageQuantities) appendJSON(dst []byte) []byte {
	dst = append(dst, '{')
	needComma := false
	num := func(k string, v int64) {
		if v == 0 {
			return
		}
		if needComma {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, k...)
		dst = append(dst, `":`...)
		dst = strconv.AppendInt(dst, v, 10)
		needComma = true
	}
	num("cpuMilliCoreSeconds", u.CPUMilliCoreSeconds)
	num("memoryByteSeconds", u.MemoryByteSeconds)
	num("ephemeralStorageByteSeconds", u.EphemeralStorageByteSeconds)
	num("storageByteSeconds", u.StorageByteSeconds)
	num("snapshotStorageByteSeconds", u.SnapshotStorageByteSeconds)
	if len(u.ExtendedSeconds) > 0 {
		if needComma {
			dst = append(dst, ',')
		}
		dst = append(dst, `"extendedSeconds":`...)
		dst = AppendInt64MapJSON(dst, u.ExtendedSeconds)
	}
	dst = append(dst, '}')
	return dst
}

func (p ObservedPeakUsage) appendJSON(dst []byte) []byte {
	dst = append(dst, '{')
	needComma := false
	num := func(k string, v int64) {
		if v == 0 {
			return
		}
		if needComma {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, k...)
		dst = append(dst, `":`...)
		dst = strconv.AppendInt(dst, v, 10)
		needComma = true
	}
	num("cpuMillicores", p.CPUMillicores)
	num("memoryBytes", p.MemoryBytes)
	num("sampleCount", int64(p.SampleCount))
	dst = append(dst, '}')
	return dst
}

// AppendJSON appends the CloudEvents v1.0 JSON representation of c to dst without reflection.
func (c CloudEvent) AppendJSON(dst []byte) []byte {
	dst = append(dst, `{"specversion":`...)
	dst = AppendJSONString(dst, c.SpecVersion)
	dst = append(dst, `,"type":`...)
	dst = AppendJSONString(dst, c.Type)
	dst = append(dst, `,"source":`...)
	dst = AppendJSONString(dst, c.Source)
	if c.Subject != "" {
		dst = append(dst, `,"subject":`...)
		dst = AppendJSONString(dst, c.Subject)
	}
	dst = append(dst, `,"id":`...)
	dst = AppendJSONString(dst, c.ID)
	dst = append(dst, `,"time":`...)
	dst = AppendJSONTime(dst, c.Time)
	dst = append(dst, `,"datacontenttype":`...)
	dst = AppendJSONString(dst, c.DataContentType)
	dst = append(dst, `,"data":`...)
	dst = c.Data.AppendJSON(dst)
	dst = append(dst, '}')
	return dst
}

// AppendJSON appends the FOCUS row JSON representation of f to dst without reflection.
func (f FOCUSRow) AppendJSON(dst []byte) []byte {
	dst = append(dst, `{"ChargePeriodStart":`...)
	dst = AppendJSONTime(dst, f.ChargePeriodStart)
	dst = append(dst, `,"ChargePeriodEnd":`...)
	dst = AppendJSONTime(dst, f.ChargePeriodEnd)
	dst = append(dst, `,"ResourceId":`...)
	dst = AppendJSONString(dst, f.ResourceId)
	dst = append(dst, `,"ResourceName":`...)
	dst = AppendJSONString(dst, f.ResourceName)
	dst = append(dst, `,"ResourceType":`...)
	dst = AppendJSONString(dst, f.ResourceType)
	dst = append(dst, `,"SubAccountId":`...)
	dst = AppendJSONString(dst, f.SubAccountId)
	dst = append(dst, `,"SubAccountName":`...)
	dst = AppendJSONString(dst, f.SubAccountName)
	dst = append(dst, `,"ConsumedQuantity":`...)
	dst = strconv.AppendFloat(dst, f.ConsumedQuantity, 'g', -1, 64)
	dst = append(dst, `,"ConsumedUnit":`...)
	dst = AppendJSONString(dst, f.ConsumedUnit)
	if len(f.Tags) > 0 {
		dst = append(dst, `,"Tags":`...)
		dst = AppendStringMapJSON(dst, f.Tags)
	}
	opt := func(k, v string) {
		if v != "" {
			dst = append(dst, `,"`...)
			dst = append(dst, k...)
			dst = append(dst, `":`...)
			dst = AppendJSONString(dst, v)
		}
	}
	opt("x_ClusterName", f.XClusterName)
	opt("x_MeterRef", f.XMeterRef)
	opt("x_WorkloadKind", f.XWorkloadKind)
	opt("x_WorkloadName", f.XWorkloadName)
	dst = append(dst, '}')
	return dst
}

// AppendJSONTime appends t formatted as a quoted UTC RFC3339Nano JSON string literal.
func AppendJSONTime(dst []byte, t time.Time) []byte {
	dst = append(dst, '"')
	dst = t.UTC().AppendFormat(dst, time.RFC3339Nano)
	dst = append(dst, '"')
	return dst
}

// AppendStringMapJSON deterministically encodes a map[string]string as a JSON object without reflection.
func AppendStringMapJSON(dst []byte, m map[string]string) []byte {
	if len(m) == 0 {
		return append(dst, `{}`...)
	}
	var stack [16]string
	keys := stack[:0]
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = AppendJSONString(dst, k)
		dst = append(dst, ':')
		dst = AppendJSONString(dst, m[k])
	}
	dst = append(dst, '}')
	return dst
}

// AppendInt64MapJSON deterministically encodes a map[string]int64 as a JSON object without reflection.
func AppendInt64MapJSON(dst []byte, m map[string]int64) []byte {
	if len(m) == 0 {
		return append(dst, `{}`...)
	}
	var stack [8]string
	keys := stack[:0]
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = AppendJSONString(dst, k)
		dst = append(dst, ':')
		dst = strconv.AppendInt(dst, m[k], 10)
	}
	dst = append(dst, '}')
	return dst
}

// AppendJSONString appends a valid RFC 8259 JSON string literal (matching encoding/json HTML-safe
// escaping for '<', '>', '&', control chars and invalid UTF-8) with zero allocations.
func AppendJSONString(dst []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '\\' && b != '"' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, `\b`...)
			case '\f':
				dst = append(dst, `\f`...)
			case '\n':
				dst = append(dst, `\n`...)
			case '\r':
				dst = append(dst, `\r`...)
			case '\t':
				dst = append(dst, `\t`...)
			default:
				dst = append(dst, `\u00`...)
				dst = append(dst, hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[byte(r)&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	dst = append(dst, '"')
	return dst
}
