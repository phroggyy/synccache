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

// minRebuild is the smallest map worth rebuilding. A map of up to 8 records is one
// group that cannot shrink further.
const minRebuild = 16

// index maps keys to records and gives memory back. A Go map keeps the capacity of
// its largest size for good, so an index that has lost half its records moves to a
// new map. A rebuild copies n records after at least n removals, so it adds at most
// one insert per removal.
type index struct {
	records map[string]*record
	peak    int
}

func (x *index) put(r *record) {
	if x.records == nil {
		x.records = make(map[string]*record)
	}
	x.records[r.key] = r
	x.peak = max(x.peak, len(x.records))
}

func (x *index) remove(key string) {
	delete(x.records, key)
	if x.peak < minRebuild || 2*len(x.records) >= x.peak {
		return
	}
	rebuilt := make(map[string]*record, len(x.records))
	for key, r := range x.records {
		rebuilt[key] = r
	}
	x.records, x.peak = rebuilt, len(rebuilt)
}

// Shard is one (table, partition), the unit of placement, sync, and handoff.
type Shard struct {
	store *Store
	mu    sync.RWMutex
	// sealed changes only under mu. It is atomic so the LRU walk can skip sealed
	// shards without taking a shard lock under the LRU lock.
	sealed atomic.Bool
	// entries holds each key's newest entry. A bucket is only a digest. A Go map costs
	// about 250 bytes empty, and 64 of them per shard outweighed the entries they held.
	entries index
	// shadowed holds the newest delete under each live entry, on a table that evicts.
	// It is an entry like any other: charged, digested, listed, read, and swept. That
	// is why evicting the live entry frees all of it, and why the delete survives a
	// handoff.
	shadowed index
	digests  [Buckets]Digest
	// generation counts frees, and only Free changes it. See Generation.
	generation Generation
}

// Generation names one stretch of a shard's life between frees. The exchange compares
// a shard in one step and acknowledges in a later one, and a receiver that freed the
// shard between those steps no longer holds what it compared. So a receiver hands out
// its generation when it compares, and refuses to acknowledge at any other.
type Generation uint64

// AnyGeneration is for a write, which is not the end of a comparison.
const AnyGeneration Generation = 0

// Comparison is what a receiver knows about its shard at one moment under the lock.
type Comparison struct {
	Same    bool
	Buckets [Buckets]Digest
	Held    Generation
}

func bucketOf(keyHash uint64) int {
	return int(keyHash << placement.PartitionBits >> (64 - bucketBits))
}

func (sh *Shard) flip(r *record) {
	sh.digests[bucketOf(r.keyHash)] ^= Digest(r.hash)
}

// Seal freezes the shard and returns the digest of what it froze. Nothing changes
// a sealed shard: writes are refused, and sweeps and evictions pass over it.
func (sh *Shard) Seal() Digest {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if !sh.sealed.Swap(true) {
		sh.pin(1)
	}
	return sh.digest()
}

func (sh *Shard) Unseal() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Swap(false) {
		sh.pin(-1)
	}
}

// pin tells the LRU list that eviction cannot reach this shard's live bytes, or that
// it can again. Nothing changes a sealed shard, so both directions sum the same.
func (sh *Shard) pin(sign int64) {
	l := sh.store.lru
	if l == nil {
		return
	}
	var bytes int64
	for _, r := range sh.entries.records {
		if !r.tombstone {
			bytes += r.cost()
		}
	}
	l.pin(sign * bytes)
}

// Free drops everything a sealed shard holds and unseals it. Holding the lock for the
// whole shard costs about what a rebuild of its map costs.
func (sh *Shard) Free() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if !sh.sealed.Load() {
		return
	}
	s := sh.store
	sh.pin(-1)
	sh.held(func(r *record) {
		s.used.Add(-r.cost())
		s.lru.remove(r)
	})
	sh.entries, sh.shadowed = index{}, index{}
	sh.digests = [Buckets]Digest{}
	sh.generation++
	sh.sealed.Store(false)
}

// Empty counts entries and not digests, because a digest of zero proves nothing.
func (sh *Shard) Empty() bool {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return len(sh.entries.records) == 0 && len(sh.shadowed.records) == 0
}

// Compare checks admit and the seal, and compares offered, under one hold of the lock.
// A match is an acknowledgement, so it must be as true as a merge. ErrSealed means
// this shard must not acknowledge.
func (sh *Shard) Compare(admit func() bool, offered Digest) (Comparison, error) {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if sh.sealed.Load() || !admit() {
		return Comparison{}, ErrSealed
	}
	return Comparison{Same: sh.digest() == offered, Buckets: sh.digests, Held: sh.generation}, nil
}

func (sh *Shard) Digest() Digest {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.digest()
}

func (sh *Shard) digest() Digest {
	var d Digest
	for _, b := range sh.digests {
		d ^= b
	}
	return d
}

func (sh *Shard) BucketDigests() [Buckets]Digest {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.digests
}

// held calls visit for every entry the shard holds.
func (sh *Shard) held(visit func(r *record)) {
	for _, r := range sh.entries.records {
		visit(r)
	}
	for _, r := range sh.shadowed.records {
		visit(r)
	}
}

// Refs lists the given buckets in key-hash order, so a seeded simulation replays
// exactly. It scans the whole shard, so a caller with many buckets should name them
// in one call.
func (sh *Shard) Refs(buckets ...int) []Ref {
	var wanted [Buckets]bool
	for _, b := range buckets {
		wanted[b] = true
	}
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	var refs []Ref
	sh.held(func(r *record) {
		if wanted[bucketOf(r.keyHash)] {
			refs = append(refs, r.ref())
		}
	})
	slices.SortFunc(refs, func(a, b Ref) int {
		return cmp.Or(cmp.Compare(a.KeyHash, b.KeyHash), cmp.Compare(a.EntryHash, b.EntryHash))
	})
	return refs
}

// Lacks returns the key hashes of the refs whose entries a merge here would change, in
// the order of refs. A receiver that keeps taking writes soon holds something newer
// than a sealed shard does, and asking for all of that would send the whole shard on
// every attempt and keep none of it.
func (sh *Shard) Lacks(refs []Ref) []uint64 {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	var want []uint64
	for _, ref := range refs {
		if sh.lacks(ref.record()) {
			want = append(want, ref.KeyHash)
		}
	}
	return slices.Compact(want)
}

// lacks answers for merge, and differs from join only where a merge rule would need the
// value, so a merge table lacks whatever it does not hold exactly.
func (sh *Shard) lacks(r *record) bool {
	if sh.needsNoHolder(r) {
		return false
	}
	old := sh.entries.records[r.key]
	switch {
	case old == nil:
		return true
	case old.hash == r.hash:
		return false
	case sh.store.cfg.Merge != nil, r.beats(old):
		return true
	}
	return sh.shadows(r)
}

// Read returns the shard's entries for these key hashes, in key order. A key the
// shard no longer holds is left out.
func (sh *Shard) Read(keyHashes []uint64) []Entry {
	want := make(map[uint64]struct{}, len(keyHashes))
	for _, h := range keyHashes {
		want[h] = struct{}{}
	}
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	entries := make([]Entry, 0, len(keyHashes))
	sh.held(func(r *record) {
		if _, ok := want[r.keyHash]; ok {
			entries = append(entries, r.entry())
		}
	})
	slices.SortFunc(entries, func(a, b Entry) int {
		return cmp.Or(cmp.Compare(a.Key, b.Key), cmp.Compare(a.Kind, b.Kind))
	})
	return entries
}

func (sh *Shard) apply(r *record) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() {
		return ErrSealed
	}
	return sh.merge(r)
}

// receive merges a batch under one hold of the lock, so that a nil result proves the
// shard was unsealed, admit held, and every entry landed, all at one instant. A retry
// after ErrFull repeats what already landed, which changes nothing.
func (sh *Shard) receive(admit func() bool, held Generation, batch []inbound) (*record, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() || !admit() {
		return nil, ErrSealed
	}
	if held != AnyGeneration && held != sh.generation {
		return nil, ErrFreed
	}
	for _, in := range batch {
		if in.record == nil {
			sh.mergeEviction(in.eviction)
			continue
		}
		if err := sh.merge(in.record); err != nil {
			return in.record, err
		}
	}
	return nil, nil
}

func (sh *Shard) merge(r *record) error {
	s := sh.store
	if sh.needsNoHolder(r) {
		return nil
	}
	old := sh.entries.records[r.key]
	next := s.join(old, r)
	if next == old {
		sh.shadow(r)
		return nil
	}
	if !s.admit(old, next) {
		return ErrFull
	}
	sh.replace(old, next)
	return nil
}

func (sh *Shard) needsNoHolder(r *record) bool {
	s := sh.store
	return s.expired(r.version, s.nowMilli()) || (!r.tombstone && s.evictions.covers(r.key, r.version))
}

// shadows reports whether d, which lost to the key's entry, should go under it.
func (sh *Shard) shadows(d *record) bool {
	if sh.store.lru == nil || !d.tombstone || sh.entries.records[d.key].tombstone {
		return false
	}
	held := sh.shadowed.records[d.key]
	return held == nil || d.beats(held)
}

// shadow keeps a delete that lost to a live record, so eviction can put it back.
func (sh *Shard) shadow(d *record) {
	s := sh.store
	if !sh.shadows(d) {
		return
	}
	if held := sh.shadowed.records[d.key]; held != nil {
		sh.unshadow(held)
	}
	sh.shadowed.put(d)
	sh.flip(d)
	s.used.Add(d.cost())
	s.noteExpiry(d)
}

func (sh *Shard) unshadow(d *record) {
	sh.shadowed.remove(d.key)
	sh.flip(d)
	sh.store.used.Add(-d.cost())
}

func (sh *Shard) replace(old, next *record) {
	s := sh.store
	switch {
	case s.buries(old, next):
		sh.shadowed.put(old)
	case old != nil:
		sh.flip(old)
	}
	if d := sh.shadowed.records[next.key]; d != nil && next.tombstone {
		sh.unshadow(d)
	}
	sh.flip(next)
	sh.entries.put(next)
	s.lru.replace(old, next)
	s.noteExpiry(next)
}

// applyEviction keeps the tombstone even when nothing is held, because the victim
// may still be on its way here. A table that does not evict has nowhere to hold
// one, so it keeps its record until that expires, and no record goes unguarded.
func (sh *Shard) applyEviction(e Entry) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() {
		return ErrSealed
	}
	sh.mergeEviction(e)
	return nil
}

func (sh *Shard) mergeEviction(e Entry) {
	s := sh.store
	if s.evictions == nil {
		return
	}
	old := sh.entries.records[e.Key]
	if old != nil && old.version.After(e.Version) {
		return
	}
	if old != nil && !old.tombstone {
		sh.retire(old)
	}
	s.evictions.add(e.Key, e.Version)
}

// evict removes victim, but only if victim is still the record the key holds. A
// write that landed after the LRU walk replaced the record, and that write stays.
func (sh *Shard) evict(victim *record) (Entry, bool) {
	s := sh.store
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.sealed.Load() || sh.entries.records[victim.key] != victim {
		return Entry{}, false
	}
	sh.retire(victim)
	s.evictions.add(victim.key, victim.version)
	return Entry{Key: victim.key, Version: victim.version, Kind: Evict}, true
}

// retire takes a live record out for an eviction. The delete under it, if it still
// holds, becomes the key's entry, and it was charged and digested all along.
func (sh *Shard) retire(r *record) {
	s := sh.store
	sh.remove(r)
	d := sh.shadowed.records[r.key]
	if d == nil {
		return
	}
	if s.expired(d.version, s.nowMilli()) {
		sh.unshadow(d)
		return
	}
	sh.shadowed.remove(d.key)
	sh.entries.put(d)
}

func (sh *Shard) remove(r *record) {
	sh.entries.remove(r.key)
	sh.flip(r)
	sh.store.used.Add(-r.cost())
	sh.store.lru.remove(r)
}

func (sh *Shard) sweep(now int64) (removed bool) {
	s := sh.store
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sealed := sh.sealed.Load()
	// A rebuild during this loop leaves it on the old map, which still lists every
	// record the loop has not reached.
	for _, r := range sh.entries.records {
		if sealed || !s.expired(r.version, now) {
			s.noteExpiry(r)
			continue
		}
		sh.remove(r)
		removed = true
	}
	for _, d := range sh.shadowed.records {
		if sealed || !s.expired(d.version, now) {
			s.noteExpiry(d)
			continue
		}
		sh.unshadow(d)
		removed = true
	}
	return removed
}
