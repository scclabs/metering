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
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// Tombstone is the final state of a deleted object and the time its deletion was observed.
type Tombstone[V any] struct {
	Obj V
	At  time.Time
}

// Tombstones buffers deleted objects per key until they are reconciled. When full, the oldest key
// is evicted and onEvict is called with it.
type Tombstones[K comparable, V any] struct {
	mu      sync.Mutex
	max, n  int
	items   map[K][]Tombstone[V]
	onEvict func(K)
}

// NewTombstones creates a buffer bounded to maxEntries tombstones.
func NewTombstones[K comparable, V any](maxEntries int, onEvict func(K)) *Tombstones[K, V] {
	return &Tombstones[K, V]{max: maxEntries, items: map[K][]Tombstone[V]{}, onEvict: onEvict}
}

// Record appends a tombstone for k.
func (b *Tombstones[K, V]) Record(k K, obj V, at time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.n >= b.max {
		var oldest K
		var oldestAt time.Time
		for key, es := range b.items {
			if oldestAt.IsZero() || es[0].At.Before(oldestAt) {
				oldest, oldestAt = key, es[0].At
			}
		}
		b.n -= len(b.items[oldest])
		delete(b.items, oldest)
		if b.onEvict != nil {
			b.onEvict(oldest)
		}
	}
	b.items[k] = append(b.items[k], Tombstone[V]{Obj: obj, At: at})
	b.n++
}

// Pop removes and returns every tombstone of k.
func (b *Tombstones[K, V]) Pop(k K) []Tombstone[V] {
	b.mu.Lock()
	defer b.mu.Unlock()
	es := b.items[k]
	delete(b.items, k)
	b.n -= len(es)
	return es
}

// Has reports whether k has pending tombstones.
func (b *Tombstones[K, V]) Has(k K) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.items[k]) > 0
}

// Requeue puts popped tombstones back in front of any recorded since.
func (b *Tombstones[K, V]) Requeue(k K, es []Tombstone[V]) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.items[k] = append(es, b.items[k]...)
	b.n += len(es)
}

// FirstSeen remembers when a condition (LoadBalancer provisioned, PVC bound) was first observed.
type FirstSeen struct {
	mu sync.Mutex
	m  map[types.UID]time.Time
}

// NewFirstSeen creates an empty FirstSeen.
func NewFirstSeen() *FirstSeen { return &FirstSeen{m: map[types.UID]time.Time{}} }

// Observe returns the first time uid was observed, recording now if it is new.
func (f *FirstSeen) Observe(uid types.UID, now time.Time) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := f.m[uid]; ok {
		return t
	}
	if len(f.m) > 200000 {
		clear(f.m)
	}
	f.m[uid] = now
	return now
}

// Forget drops uid.
func (f *FirstSeen) Forget(uid types.UID) {
	f.mu.Lock()
	delete(f.m, uid)
	f.mu.Unlock()
}
