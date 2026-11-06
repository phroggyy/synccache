package store

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/phroggyy/synccache/internal/placement"
)

const (
	bucketBits = 6
	Buckets    = 1 << bucketBits
)

type bucket struct {
	records map[string]*record
	digest  Digest
}

// Shard is one (table, partition), the unit of placement, sync, and handoff.
type Shard struct {
	store *Store
	mu    sync.RWMutex
	// sealed changes only under mu. It is atomic so the LRU walk can skip sealed
	// shards without taking a shard lock under the LRU lock.
	sealed  atomic.Bool
	buckets [Buckets]bucket
}

func (sh *Shard) bucketOf(keyHash uint64) *bucket {
	return &sh.buckets[keyHash<<placement.PartitionBits>>(64-bucketBits)]
}

// Seal freezes the shard and returns the digest of what it froze. Nothing changes
// a sealed shard: writes are refused, and sweeps and evictions pass over it.
func (sh *Shard) Seal() Digest {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.sealed.Store(true)
	return sh.digest()
}

func (sh *Shard) Unseal() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.sealed.Store(false)
}

func (sh *Shard) Digest() Digest {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.digest()
}

func (sh *Shard) digest() Digest {
	var d Digest
	for i := range sh.buckets {
		d ^= sh.buckets[i].digest
	}
	return d
}

func (sh *Shard) BucketDigests() [Buckets]Digest {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	var digests [Buckets]Digest
	for i := range sh.buckets {
		digests[i] = sh.buckets[i].digest
	}
	return digests
}

// Refs lists one bucket in key-hash order, so a seeded simulation replays exactly.
func (sh *Shard) Refs(bucket int) []Ref {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	refs := make([]Ref, 0, len(sh.buckets[bucket].records))
	for _, r := range sh.buckets[bucket].records {
		refs = append(refs, Ref{r.keyHash, r.hash})
	}
	slices.SortFunc(refs, func(a, b Ref) int {
		return cmp.Or(cmp.Compare(a.KeyHash, b.KeyHash), cmp.Compare(a.EntryHash, b.EntryHash))
	})
	return refs
}

// Read returns the bucket's entries for these key hashes, in key order. A key the
// bucket no longer holds is left out.
func (sh *Shard) Read(bucket int, keyHashes []uint64) []Entry {
	want := make(map[uint64]struct{}, len(keyHashes))
	for _, h := range keyHashes {
		want[h] = struct{}{}
	}
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	entries := make([]Entry, 0, len(keyHashes))
	for _, r := range sh.buckets[bucket].records {
		if _, ok := want[r.keyHash]; ok {
			entries = append(entries, r.entry())
		}
	}
	slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.Key, b.Key) })
	return entries
}

func (sh *Shard) apply(r *record) error {
	s := sh.store
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() {
		return ErrSealed
	}
	if s.expired(r.version, s.nowMilli()) || s.evictions.covers(r.keyHash, r.version) {
		return nil
	}
	b := sh.bucketOf(r.keyHash)
	old := b.records[r.key]
	next := s.join(old, r)
	if next == old {
		return nil
	}
	if !s.admit(old, next) {
		return ErrFull
	}
	sh.replace(b, old, next)
	return nil
}

func (sh *Shard) replace(b *bucket, old, next *record) {
	if b.records == nil {
		b.records = make(map[string]*record)
	}
	if old != nil {
		b.digest ^= Digest(old.hash)
	}
	b.digest ^= Digest(next.hash)
	b.records[next.key] = next
	sh.store.lru.replace(old, next)
	sh.store.noteExpiry(next)
}

// applyEviction removes what the eviction beats, and keeps the tombstone even when
// nothing is held, because the victim may still be on its way here. A delete at or
// below the version goes too: the victim was a later write, and it replaces that
// delete on every replica it reaches.
func (sh *Shard) applyEviction(e Entry) error {
	keyHash := placement.KeyHash(e.Key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() {
		return ErrSealed
	}
	b := sh.bucketOf(keyHash)
	old := b.records[e.Key]
	if old != nil && old.version.After(e.Version) {
		return nil
	}
	if old != nil {
		sh.remove(b, old)
	}
	sh.store.evictions.add(keyHash, e.Version)
	return nil
}

// evict removes victim, but only if victim is still the record the key holds. A
// write that landed after the LRU walk replaced the record, and that write stays.
func (sh *Shard) evict(victim *record) (Entry, bool) {
	s := sh.store
	sh.mu.Lock()
	defer sh.mu.Unlock()
	b := sh.bucketOf(victim.keyHash)
	if sh.sealed.Load() || b.records[victim.key] != victim {
		return Entry{}, false
	}
	sh.remove(b, victim)
	s.evictions.add(victim.keyHash, victim.version)
	return Entry{Key: victim.key, Version: victim.version, Kind: Evict}, true
}

func (sh *Shard) remove(b *bucket, r *record) {
	delete(b.records, r.key)
	b.digest ^= Digest(r.hash)
	sh.store.used.Add(-r.cost())
	sh.store.lru.remove(r)
}

func (sh *Shard) sweep(now int64) (removed bool) {
	s := sh.store
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sealed := sh.sealed.Load()
	for i := range sh.buckets {
		b := &sh.buckets[i]
		for _, r := range b.records {
			if sealed || !s.expired(r.version, now) {
				s.noteExpiry(r)
				continue
			}
			sh.remove(b, r)
			removed = true
		}
	}
	return removed
}
