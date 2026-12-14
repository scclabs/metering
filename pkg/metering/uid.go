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

import "crypto/sha256"

// UIDKey is a 16-byte pointer-free value key representing a Kubernetes object UID.
// Using UIDKey as a map key eliminates heap string headers and makes map buckets 100% noscan for GC.
type UIDKey [16]byte

var hexNibbleLUT = func() [256]uint8 {
	var t [256]uint8
	for i := range t {
		t[i] = 0xff
	}
	for c := byte('0'); c <= '9'; c++ {
		t[c] = c - '0'
	}
	for c := byte('a'); c <= 'f'; c++ {
		t[c] = c - 'a' + 10
	}
	return t
}()

// ParseUIDKey parses a canonical 36-char lowercase RFC 4122 UUID ("8-4-4-4-12") with zero allocations,
// returning canonical=true when raw can be losslessly reconstructed via FormatUUID. Arbitrary non-UUID
// strings (such as synthetic unit-test UIDs) fall back to an inline/SHA-256 key with canonical=false.
func ParseUIDKey(raw string) (UIDKey, bool) {
	var out UIDKey
	if len(raw) == 36 && raw[8] == '-' && raw[13] == '-' && raw[18] == '-' && raw[23] == '-' {
		var bad uint8
		dec := func(i, off int) {
			hi := hexNibbleLUT[raw[off]]
			lo := hexNibbleLUT[raw[off+1]]
			bad |= hi | lo
			out[i] = (hi << 4) | lo
		}
		dec(0, 0)
		dec(1, 2)
		dec(2, 4)
		dec(3, 6)
		dec(4, 9)
		dec(5, 11)
		dec(6, 14)
		dec(7, 16)
		dec(8, 19)
		dec(9, 21)
		dec(10, 24)
		dec(11, 26)
		dec(12, 28)
		dec(13, 30)
		dec(14, 32)
		dec(15, 34)
		if bad != 0xff && bad < 16 {
			return out, true
		}
	}
	sum := sha256.Sum256([]byte(raw))
	copy(out[:], sum[:16])
	return out, false
}

// FormatUUID reconstructs the canonical 36-char lowercase UUID string from k.
func FormatUUID(k UIDKey) string {
	const hexDigits = "0123456789abcdef"
	var buf [36]byte
	enc := func(i, off int) {
		b := k[i]
		buf[off] = hexDigits[b>>4]
		buf[off+1] = hexDigits[b&0x0f]
	}
	enc(0, 0)
	enc(1, 2)
	enc(2, 4)
	enc(3, 6)
	enc(4, 9)
	enc(5, 11)
	enc(6, 14)
	enc(7, 16)
	enc(8, 19)
	enc(9, 21)
	enc(10, 24)
	enc(11, 26)
	enc(12, 28)
	enc(13, 30)
	enc(14, 32)
	enc(15, 34)
	buf[8], buf[13], buf[18], buf[23] = '-', '-', '-', '-'
	return string(buf[:])
}
