package store

import (
	"sync"

	"github.com/phroggyy/synccache/internal/version"
)

const (
	// evictionShare makes the budget for eviction tombstones 1/16 of MaxBytes. A 30 MB
	// table holds about 20,000, which covers one 30s anti-entropy pass at about 680
	// evictions a second (derived).
	evictionShare = 16
	// evictionBytes is the most one tombstone costs: its ring slot, its map slot, and
	// the map's spare capacity. It measures 49 to 85 bytes, depending on how full the
	// map is, and TestEvictionBudgetHoldsOnTheHeap holds it to the heap.
	evictionBytes = 96
	minEvictions  = 1024
)

// evictions holds a table's eviction tombstones. They are not records: a node may
// drop one at any moment, so digests must not depend on them, and they hold no key,
// so Read could not return them. Dropping one can only let a replica refill the
// key, because a tombstone guards nothing newer than the victim it replaced.
//
// Lock order is shard, then evictions. A nil evictions is a table that does not
// evict.
type evictions struct {
	mu     sync.Mutex
	slots  int64
	latest map[uint64]version.Version
	order  []uint64 // a ring of key hashes, in the order each was first evicted
	oldest int
}

func newEvictions(slots int64) *evictions {
	return &evictions{slots: slots, latest: make(map[uint64]version.Version)}
}

func (ev *evictions) add(keyHash uint64, v version.Version) {
	if ev == nil {
		return
	}
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if held, ok := ev.latest[keyHash]; ok {
		if v.After(held) {
			ev.latest[keyHash] = v
		}
		return
	}
	if int64(len(ev.order)) < ev.slots {
		ev.order = append(ev.order, keyHash)
	} else {
		delete(ev.latest, ev.order[ev.oldest])
		ev.order[ev.oldest] = keyHash
		ev.oldest = (ev.oldest + 1) % len(ev.order)
	}
	ev.latest[keyHash] = v
}

// covers includes a tombstone's own version, so a victim cannot return from a
// replica that has not applied the eviction yet. An expired tombstone covers only
// entries that have expired too, so it needs no sweep and waits for its slot to be
// reused.
func (ev *evictions) covers(keyHash uint64, v version.Version) bool {
	if ev == nil {
		return false
	}
	ev.mu.Lock()
	defer ev.mu.Unlock()
	held, ok := ev.latest[keyHash]
	return ok && !v.After(held)
}
