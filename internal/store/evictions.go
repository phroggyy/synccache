package store

import (
	"hash/maphash"
	"sync"

	"github.com/phroggyy/synccache/internal/version"
)

const (
	// evictionShare makes the budget for eviction tombstones 1/16 of MaxBytes. A 30 MB
	// table holds about 14,600, which covers one 30s anti-entropy pass at about 490
	// evictions a second (derived).
	evictionShare = 16
	// evictionBytes is the most one tombstone costs: its ring slot, its map slot, and
	// the map's spare capacity. It measures 65 to 111 bytes, depending on how full the
	// map is, and TestEvictionBudgetHoldsOnTheHeap holds it to the heap.
	evictionBytes = 128
	minEvictions  = 1024
)

type eviction struct {
	fingerprint uint64
	version     version.Version
}

// evictions holds a table's eviction tombstones. They are not records: a node may
// drop one at any moment, so digests must not depend on them, and they hold no key,
// so Read could not return them. A tombstone guards only live entries at or below
// its version, so dropping one can only let a replica refill the key.
//
// A tombstone is found by a fingerprint under a seed this node drew. The key hash
// is unseeded wire format, so a client could craft two keys that share one, and a
// tombstone for the first would then refuse writes to the second.
//
// Lock order is shard, then evictions. A nil evictions is a table that does not
// evict.
type evictions struct {
	mu     sync.Mutex
	seed   maphash.Seed
	slots  int64
	latest map[uint64]version.Version
	// order is a ring, so the slot after the newest holds the oldest. Raising a
	// tombstone adds a slot and leaves the old one stale.
	order  []eviction
	oldest int
}

func newEvictions(slots int64) *evictions {
	return &evictions{seed: maphash.MakeSeed(), slots: slots, latest: make(map[uint64]version.Version)}
}

func (ev *evictions) add(key string, v version.Version) {
	e := eviction{maphash.String(ev.seed, key), v}
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if held, ok := ev.latest[e.fingerprint]; ok && !v.After(held) {
		return
	}
	ev.latest[e.fingerprint] = v
	if int64(len(ev.order)) < ev.slots {
		ev.order = append(ev.order, e)
		return
	}
	dropped := ev.order[ev.oldest]
	if ev.latest[dropped.fingerprint] == dropped.version {
		delete(ev.latest, dropped.fingerprint)
	}
	ev.order[ev.oldest] = e
	ev.oldest = (ev.oldest + 1) % len(ev.order)
}

// covers includes a tombstone's own version, so a victim cannot return from a
// replica that has not applied the eviction yet. An expired tombstone covers only
// entries that have expired too, so it needs no sweep and waits for its slot to be
// reused.
func (ev *evictions) covers(key string, v version.Version) bool {
	if ev == nil {
		return false
	}
	fingerprint := maphash.String(ev.seed, key)
	ev.mu.Lock()
	defer ev.mu.Unlock()
	held, ok := ev.latest[fingerprint]
	return ok && !v.After(held)
}
