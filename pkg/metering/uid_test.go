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
	"strings"
	"testing"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

func TestUIDKeyRoundtripAndFallback(t *testing.T) {
	uuid := "550e8400-e29b-41d4-a716-446655440000"
	k, isUUID := ParseUIDKey(uuid)
	if !isUUID {
		t.Fatalf("expected canonical UUID to parse as UUID")
	}
	if got := FormatUUID(k); got != uuid {
		t.Fatalf("FormatUUID() = %q, want %q", got, uuid)
	}

	// Uppercase UUID falls back to SHA-256 non-canonical key without panicking or colliding.
	kUpper, isUUIDUpper := ParseUIDKey(strings.ToUpper(uuid))
	if isUUIDUpper || kUpper == (UIDKey{}) {
		t.Fatalf("expected uppercase UUID to use deterministic hash fallback: (%v, %v)", isUUIDUpper, kUpper)
	}

	nonUUID := "pod-custom-uid-123"
	kCustom, isUUIDCustom := ParseUIDKey(nonUUID)
	if isUUIDCustom {
		t.Fatalf("expected non-UUID %q to use SHA-256 fallback", nonUUID)
	}
	if kCustom == (UIDKey{}) {
		t.Fatalf("expected non-zero fallback UIDKey")
	}
}

func FuzzParseUIDKey(f *testing.F) {
	f.Add("550e8400-e29b-41d4-a716-446655440000")
	f.Add("00000000-0000-0000-0000-000000000000")
	f.Add("FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF")
	f.Add("custom-uid")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		k, isUUID := ParseUIDKey(s)
		if isUUID {
			if len(s) != 36 {
				t.Fatalf("isUUID=true for len=%d", len(s))
			}
			formatted := FormatUUID(k)
			if formatted != s {
				t.Fatalf("roundtrip mismatch: got %q, want %q", formatted, s)
			}
		}
	})
}

func TestSubshardRoutingAndHotAnnotationWiden(t *testing.T) {
	const shards = 4
	sub := ParseSubshardNamespaces("ai-mega, shared-gpu ,")
	if !IsSubshardedNamespace("ai-mega", shards, sub) || !IsSubshardedNamespace("shared-gpu", shards, sub) {
		t.Fatalf("expected subsharded namespaces to match: %+v", sub)
	}
	if IsSubshardedNamespace("team-a", shards, sub) {
		t.Fatalf("unexpected subshard match for team-a")
	}

	hits := make([]int, shards)
	for i := range 200 {
		s := ShardFor("ai-mega", meteringv1alpha1.MeteredKindPod, fmt.Sprintf("pod-%d", i), shards, sub)
		if s < 0 || s >= shards {
			t.Fatalf("invalid shard %d", s)
		}
		hits[s]++
	}
	for i, c := range hits {
		if c == 0 {
			t.Fatalf("expected subsharded objects to spread across all shards, shard %d got 0", i)
		}
	}

	// Non-subsharded namespace always routes every object to the exact same shard.
	want := ShardFor("team-a", "", "", shards, nil)
	for i := range 20 {
		got := ShardFor("team-a", meteringv1alpha1.MeteredKindPod, fmt.Sprintf("pod-%d", i), shards, sub)
		if got != want {
			t.Fatalf("non-subsharded shard = %d, want %d", got, want)
		}
	}

	// CLN-06: hot-widening annotation whitelist preserves new keys without restart.
	SetAnnotationWhitelist([]string{"a"})
	if widened := AddAnnotationWhitelist([]string{"a", "b"}); !widened {
		t.Fatalf("expected AddAnnotationWhitelist to report widening")
	}
	if widened := AddAnnotationWhitelist([]string{"b"}); widened {
		t.Fatalf("expected duplicate AddAnnotationWhitelist to report false")
	}
	if !HasWhitelistedAnnotationChange(map[string]string{"b": "1"}, map[string]string{"b": "2"}) {
		t.Fatalf("expected hot-widened annotation 'b' change to be detected")
	}
}
