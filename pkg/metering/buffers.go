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

const maxFirstSeenGen = 100000

// Tombstone is the final state of a deleted object and the time its deletion was observed.
type Tombstone[V any] struct {
	Obj V
	At  time.Time
}

type tombNode[K comparable, V any] struct {
	key        K
	entries    []Tombstone[V]
	prev, next *tombNode[K, V]
}

// Tombstones buffers deleted objects per key in O(1) FIFO order until they are reconciled.
// When full, the oldest key is evicted in O(1) and onEvict is called outside the eviction loop.
type Tombstones[K comparable, V any] struct {
	mu      sync.Mutex
	max, n  int
	items   map[K]*tombNode[K, V]
	head    *tombNode[K, V]
	tail    *tombNode[K, V]
	onEvict func(K)
}

// NewTombstones creates an O(1) FIFO tombstone buffer bounded to maxEntries tombstones.
func NewTombstones[K comparable, V any](maxEntries int, onEvict func(K)) *Tombstones[K, V] {
	if maxEntries <= 0 {
		maxEntries = 1
	}
	return &Tombstones[K, V]{
		max:     maxEntries,
		items:   make(map[K]*tombNode[K, V]),
		onEvict: onEvict,
	}
}

// Record appends a tombstone for k in O(1), evicting oldest keys if full.
func (b *Tombstones[K, V]) Record(k K, obj V, at time.Time) {
	var evicted []K
	b.mu.Lock()
	for b.n >= b.max && b.head != nil {
		old := b.head
		b.unlinkLocked(old)
		delete(b.items, old.key)
		b.n -= len(old.entries)
		if b.onEvict != nil {
			for range len(old.entries) {
				evicted = append(evicted, old.key)
			}
		}
	}
	if node, ok := b.items[k]; ok {
		node.entries = append(node.entries, Tombstone[V]{Obj: obj, At: at})
	} else {
		node := &tombNode[K, V]{key: k, entries: []Tombstone[V]{{Obj: obj, At: at}}}
		b.pushBackLocked(node)
		b.items[k] = node
	}
	b.n++
	b.mu.Unlock()
	for _, key := range evicted {
		b.onEvict(key)
	}
}

// Pop removes and returns every tombstone of k in O(1).
func (b *Tombstones[K, V]) Pop(k K) []Tombstone[V] {
	b.mu.Lock()
	defer b.mu.Unlock()
	node, ok := b.items[k]
	if !ok {
		return nil
	}
	b.unlinkLocked(node)
	delete(b.items, k)
	b.n -= len(node.entries)
	return node.entries
}

// Has reports whether k has pending tombstones.
func (b *Tombstones[K, V]) Has(k K) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	node, ok := b.items[k]
	return ok && len(node.entries) > 0
}

// Requeue puts popped tombstones back in front of any recorded since while respecting b.max.
func (b *Tombstones[K, V]) Requeue(k K, es []Tombstone[V]) {
	if len(es) == 0 {
		return
	}
	var evicted []K
	b.mu.Lock()
	if node, ok := b.items[k]; ok {
		node.entries = append(es, node.entries...)
		b.unlinkLocked(node)
		b.pushFrontLocked(node)
		b.n += len(es)
	} else {
		node := &tombNode[K, V]{key: k, entries: es}
		b.pushFrontLocked(node)
		b.items[k] = node
		b.n += len(es)
	}
	for b.n > b.max && b.tail != nil && b.tail.key != k {
		old := b.tail
		b.unlinkLocked(old)
		delete(b.items, old.key)
		b.n -= len(old.entries)
		if b.onEvict != nil {
			for range len(old.entries) {
				evicted = append(evicted, old.key)
			}
		}
	}
	b.mu.Unlock()
	for _, key := range evicted {
		b.onEvict(key)
	}
}

func (b *Tombstones[K, V]) pushBackLocked(n *tombNode[K, V]) {
	n.prev = b.tail
	n.next = nil
	if b.tail != nil {
		b.tail.next = n
	} else {
		b.head = n
	}
	b.tail = n
}

func (b *Tombstones[K, V]) pushFrontLocked(n *tombNode[K, V]) {
	n.prev = nil
	n.next = b.head
	if b.head != nil {
		b.head.prev = n
	} else {
		b.tail = n
	}
	b.head = n
}

func (b *Tombstones[K, V]) unlinkLocked(n *tombNode[K, V]) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		b.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		b.tail = n.prev
	}
	n.prev, n.next = nil, nil
}

// FirstSeen remembers when a condition (LoadBalancer provisioned, PVC bound, VolumeSnapshot ready,
// Gateway programmed) was first observed, using two-generation rotation to prevent cliff wipes.
type FirstSeen struct {
	mu   sync.Mutex
	curr map[types.UID]time.Time
	prev map[types.UID]time.Time
}

// NewFirstSeen creates an empty generational FirstSeen tracker.
func NewFirstSeen() *FirstSeen { return &FirstSeen{curr: make(map[types.UID]time.Time)} }

// Observe returns the first time uid was observed, recording now if it is new.
func (f *FirstSeen) Observe(uid types.UID, now time.Time) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := f.curr[uid]; ok {
		return t
	}
	if f.prev != nil {
		if t, ok := f.prev[uid]; ok {
			f.insertLocked(uid, t)
			return t
		}
	}
	f.insertLocked(uid, now)
	return now
}

func (f *FirstSeen) insertLocked(uid types.UID, t time.Time) {
	if len(f.curr) >= maxFirstSeenGen {
		f.prev = f.curr
		f.curr = make(map[types.UID]time.Time, 1024)
	}
	f.curr[uid] = t
}

// Forget drops uid from both generations.
func (f *FirstSeen) Forget(uid types.UID) {
	f.mu.Lock()
	delete(f.curr, uid)
	if f.prev != nil {
		delete(f.prev, uid)
	}
	f.mu.Unlock()
}
