// Package store holds one table's entries on one node. It knows nothing of peers:
// the exchange reads digests, refs, and entries from it, and feeds entries back
// through Apply.
package store

import (
	"cmp"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/version"
)

var (
	ErrNoTTL    = errors.New("synccache: a table needs a TTL of at least 1ms")
	ErrMergeLRU = errors.New("synccache: a merge table cannot use LRU eviction")

	ErrSealed         = errors.New("store: shard is sealed")
	ErrFreed          = errors.New("store: shard was freed after it was compared")
	ErrFull           = errors.New("synccache: table is at MaxBytes")
	ErrAhead          = errors.New("synccache: stamp is too far ahead of this node's clock")
	ErrMergeTombstone = errors.New("synccache: a merge table has no tombstones")
)

type Eviction uint8

const (
	TTLOnly Eviction = iota
	LRU
)

type Config struct {
	TTL time.Duration
	// MaxBytes caps what the table charges for its entries, which is not its heap.
	// docs/design.md has the measured bound. Zero means no limit.
	MaxBytes int64
	Eviction Eviction
	// Merge must be commutative, associative, and idempotent on the bytes it
	// returns, because replicas compare hashes of those bytes. It must not change
	// its arguments.
	Merge func(a, b []byte) []byte
}

func (c Config) Validate() error {
	if c.TTL < time.Millisecond {
		return ErrNoTTL
	}
	if c.Merge != nil && c.Eviction == LRU {
		return ErrMergeLRU
	}
	return nil
}

type Kind uint8

const (
	Write Kind = iota
	Delete
	// Evict beats every live entry at or below its Version, and no delete. An eviction
	// carries its victim's Version, so it cannot delete a write the evicting node
	// never saw.
	Evict
)

// Entry is one write as it crosses the store's boundary. It has no expiry field,
// because a write's expiry is its stamp plus the table's TTL. A later write then
// always expires later on every clock, so a tombstone outlives whatever it beat,
// and a swept key cannot come back from a stale replica.
//
// The store keeps Value without copying it, and the outbox and a link's queue keep it too,
// so nobody may change it afterwards.
type Entry struct {
	Key     string
	Value   []byte
	Version version.Version
	Kind    Kind
}

// Ref is an entry without its value, which is enough for a receiver to decide whether
// it lacks the entry. It names the key itself, because a key hash can be forged, and a
// newer entry under a forged hash must not pass for this one.
type Ref struct {
	KeyHash   uint64
	EntryHash uint64
	Key       string
	Version   version.Version
	Tombstone bool
}

type Digest uint64

// Store is one table on one node. MaxBytes and LRU order span all of its shards.
type Store struct {
	cfg       Config
	clock     *version.Clock
	shards    [placement.Partitions]Shard
	lru       *lru       // nil unless the table evicts
	evictions *evictions // nil unless the table evicts

	used             atomic.Int64
	earliest         atomic.Int64 // no record expires before this, in unix milliseconds
	earliestThisPass atomic.Int64
	nextReclaim      atomic.Int64 // unix milliseconds
	sweeping         sync.Mutex
	cursor           int // the next shard of this pass, guarded by sweeping
}

func New(cfg Config, clock *version.Clock) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Store{cfg: cfg, clock: clock}
	s.earliest.Store(math.MaxInt64)
	s.earliestThisPass.Store(math.MaxInt64)
	if cfg.Eviction == LRU {
		s.lru = &lru{}
		s.evictions = newEvictions(max(minEvictions, cfg.MaxBytes/evictionShare/evictionBytes))
	}
	for i := range s.shards {
		s.shards[i].store = s
		s.shards[i].generation = AnyGeneration + 1
	}
	return s, nil
}

func (s *Store) Shard(p placement.Partition) *Shard { return &s.shards[p] }

func (s *Store) Bytes() int64 { return s.used.Load() }

// Merges reports whether two writes to a key combine. If so, neither replaces the
// other, and a queue of writes must not fold them together.
func (s *Store) Merges() bool { return s.cfg.Merge != nil }

func (s *Store) shardOf(keyHash uint64) *Shard {
	return s.Shard(placement.PartitionOf(keyHash))
}

// Get returns a key's live value. A delete reads as a miss here, and Lookup tells them apart.
func (s *Store) Get(key string) ([]byte, bool) {
	e, held := s.Lookup(key)
	if !held || e.Kind == Delete {
		return nil, false
	}
	return e.Value, true
}

// Lookup returns a key's newest entry that has not expired, which is a delete if that came last.
// It answers from a sealed shard too, because a draining node keeps serving reads. It changes
// nothing but LRU order, which is what lets it run beside Shard.Lacks with no node lock.
func (s *Store) Lookup(key string) (Entry, bool) {
	h := placement.KeyHash(key)
	sh := s.shardOf(h)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	r := sh.entries.records[key]
	if r == nil || s.expired(r.version, s.nowMilli()) {
		return Entry{}, false
	}
	if !r.tombstone {
		s.lru.touch(r)
	}
	return r.entry(), true
}

// Apply merges one entry into its shard. A nil error means this store holds the
// entry or something newer, or that the entry needs no holder because it has
// expired or an eviction covers it. Any other outcome is a refusal, and the store
// did not take the entry.
//
// The returned entries are evictions this call made to free room. They are
// ordinary writes that the caller must replicate. They come back with any error,
// because a seal or a delete can land between an eviction and the retry.
func (s *Store) Apply(e Entry) (evicted []Entry, err error) {
	if e.Kind != Write && s.cfg.Merge != nil {
		return nil, ErrMergeTombstone
	}
	if !s.clock.Observe(e.Version.Stamp) {
		return nil, ErrAhead
	}
	if e.Kind == Evict {
		return nil, s.shardOf(placement.KeyHash(e.Key)).applyEviction(e)
	}
	r := newRecord(e)
	sh := s.shardOf(r.keyHash)
	for {
		err := sh.apply(r)
		if !errors.Is(err, ErrFull) {
			return evicted, err
		}
		if !s.makeRoom(r, &evicted) {
			return evicted, ErrFull
		}
	}
}

// inbound is one entry of a batch: a record, or an eviction, which is not a record.
type inbound struct {
	record   *record
	eviction Entry
}

// Receive merges entries from a peer into partition p. A nil error proves that, at one
// instant under the shard lock, the shard was unsealed, admit returned true, the shard
// was still at generation held, and it held every entry, or something newer, or an
// eviction covered the entry. That instant is what an acknowledgement rests on, so a
// node checks its phase in admit. Keep a batch short, because the lock is held for all
// of it.
//
// An entry this node cannot take, such as a stamp too far ahead, is skipped so that
// the rest still land, and the error says the batch did not all land. The returned
// entries are evictions, and they come back with any error, as they do from Apply.
func (s *Store) Receive(p placement.Partition, admit func() bool, held Generation, entries []Entry) (evicted []Entry, err error) {
	var skipped error
	batch := make([]inbound, 0, len(entries))
	for _, e := range entries {
		switch {
		case e.Kind != Write && s.cfg.Merge != nil:
			skipped = ErrMergeTombstone
		case !s.clock.Observe(e.Version.Stamp):
			skipped = ErrAhead
		case e.Kind == Evict:
			batch = append(batch, inbound{eviction: e})
		default:
			batch = append(batch, inbound{record: newRecord(e)})
		}
	}
	sh := s.Shard(p)
	for {
		blocked, err := sh.receive(admit, held, batch)
		if !errors.Is(err, ErrFull) {
			return evicted, cmp.Or(err, skipped)
		}
		if !s.makeRoom(blocked, &evicted) {
			return evicted, ErrFull
		}
	}
}

// Fits reports whether a replica with nothing else in it could take e.
func (s *Store) Fits(e Entry) bool {
	r := record{key: e.Key, value: e.Value}
	return e.Kind != Write || s.cfg.MaxBytes == 0 || r.cost() <= s.cfg.MaxBytes
}

// Held reports the versions of the newest entry and the newest delete this node holds
// for key, with zero versions for none. It leaves LRU order alone, so a check that
// watches a table cannot change which key it evicts next.
func (s *Store) Held(key string) (newest, deleted version.Version) {
	sh := s.shardOf(placement.KeyHash(key))
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if r := sh.entries.records[key]; r != nil {
		newest = r.version
		if r.tombstone {
			deleted = r.version
		}
	}
	if d := sh.shadowed.records[key]; d != nil {
		deleted = d.version
	}
	return newest, deleted
}

// makeRoom reports whether a retry of r can succeed, and appends any eviction it made.
func (s *Store) makeRoom(r *record, evicted *[]Entry) bool {
	if s.reclaim() {
		return true
	}
	if !s.evictionCanFit(r) {
		return false
	}
	eviction, ok := s.evict()
	if !ok {
		return false
	}
	*evicted = append(*evicted, eviction)
	return true
}

// reclaimsPerTTL bounds the scans that writes pay for. A scan takes about 25ns per
// record (measured), and the oldest record of a full table expires every few
// milliseconds, so without a bound a write would stall on a scan at each refusal.
const reclaimsPerTTL = 64

func (s *Store) reclaim() bool {
	now := s.nowMilli()
	if now < max(s.earliest.Load(), s.nextReclaim.Load()) {
		return false
	}
	s.nextReclaim.Store(now + s.cfg.TTL.Milliseconds()/reclaimsPerTTL)
	return s.Sweep()
}

// Sweep removes expired records from every unsealed shard, and reports whether it
// removed any. It costs one comparison until a record has really expired.
func (s *Store) Sweep() (removed bool) {
	now := s.nowMilli()
	if now < s.earliest.Load() || !s.sweeping.TryLock() {
		return false
	}
	defer s.sweeping.Unlock()
	s.cursor = 0
	return s.sweepShards(now, len(s.shards))
}

// SweepNext carries on a pass over the shards for count more shards. A timer calls it under
// the node's lock, and a whole pass over a large table would hold that lock for tens of
// milliseconds. Like Sweep, it costs one comparison until a record has really expired.
func (s *Store) SweepNext(count int) (removed bool) {
	if !s.sweeping.TryLock() {
		return false
	}
	defer s.sweeping.Unlock()
	now := s.nowMilli()
	if s.cursor == 0 && now < s.earliest.Load() {
		return false
	}
	return s.sweepShards(now, count)
}

// sweepShards moves the pass on. The end of a pass is the only moment earliest can rise,
// because only then has every record been seen.
func (s *Store) sweepShards(now int64, count int) (removed bool) {
	if s.cursor == 0 {
		s.earliestThisPass.Store(math.MaxInt64)
	}
	for range count {
		if s.shards[s.cursor].sweep(now) {
			removed = true
		}
		s.cursor++
		if s.cursor == len(s.shards) {
			s.cursor = 0
			s.earliest.Store(s.earliestThisPass.Load())
			break
		}
	}
	return removed
}

// evictionCanFit reports whether evicting all it may would make room for r. A write
// that eviction cannot save must evict nothing, because an eviction removes the key
// from every replica and a refused write gains nothing from that. Delete tombstones
// and sealed shards hold bytes that no eviction frees.
func (s *Store) evictionCanFit(r *record) bool {
	return s.lru != nil && s.used.Load()-s.lru.evictable()+r.cost() <= s.cfg.MaxBytes
}

func (s *Store) evict() (Entry, bool) {
	for {
		victim := s.lru.oldestUnsealed(s)
		if victim == nil {
			return Entry{}, false
		}
		if eviction, ok := s.shardOf(victim.keyHash).evict(victim); ok {
			return eviction, true
		}
	}
}

// join is the rule every replica applies, so it must give one answer for a set of
// entries in any order. The hash settles a tie, because Origin is only a tag and
// two writers can share a Version.
func (s *Store) join(old, r *record) *record {
	switch {
	case old == nil:
		return r
	case old.hash == r.hash:
		return old
	case s.cfg.Merge != nil:
		v := old.version
		if r.version.After(v) {
			v = r.version
		}
		return newRecord(Entry{Key: r.key, Value: s.cfg.Merge(old.value, r.value), Version: v})
	case r.beats(old):
		return r
	default:
		return old
	}
}

// admit charges a change to the byte budget. Only a write that adds a key can be
// refused. Refusing a change to a key the node already holds would leave a replica
// stale, and refusing a tombstone would let a deleted key survive here.
func (s *Store) admit(old, next *record) bool {
	delta := next.cost() - old.cost()
	if s.buries(old, next) {
		delta = next.cost()
	}
	used := s.used.Add(delta)
	addsKey := !next.tombstone && (old == nil || old.tombstone)
	if s.cfg.MaxBytes > 0 && addsKey && used > s.cfg.MaxBytes {
		s.used.Add(-delta)
		return false
	}
	return true
}

// buries reports whether next goes on top of a delete that stays held under it.
func (s *Store) buries(old, next *record) bool {
	return s.lru != nil && old != nil && old.tombstone && !next.tombstone
}

func (s *Store) expiresAt(v version.Version) int64 {
	return v.Stamp.UnixMilli() + s.cfg.TTL.Milliseconds()
}

func (s *Store) expired(v version.Version, now int64) bool { return now >= s.expiresAt(v) }

func (s *Store) nowMilli() int64 { return s.clock.Now().UnixMilli() }

func (s *Store) noteExpiry(r *record) {
	at := s.expiresAt(r.version)
	lower(&s.earliest, at)
	lower(&s.earliestThisPass, at)
}

func lower(bound *atomic.Int64, to int64) {
	for {
		held := bound.Load()
		if to >= held || bound.CompareAndSwap(held, to) {
			return
		}
	}
}

// record is an Entry at rest. It never changes after it is stored, except for its
// LRU links. A new write replaces the whole record.
type record struct {
	key       string
	value     []byte
	version   version.Version
	keyHash   uint64
	hash      uint64
	tombstone bool

	newer, older *record // guarded by lru.mu
}

// recordOverhead approximates the record, its map slot, and allocator rounding.
// TestChargeTracksHeap holds it to the measured heap.
const recordOverhead = 160

func newRecord(e Entry) *record {
	tombstone := e.Kind == Delete
	if tombstone {
		e.Value = nil
	}
	keyHash := placement.KeyHash(e.Key)
	return &record{
		key:       e.Key,
		value:     e.Value,
		version:   e.Version,
		keyHash:   keyHash,
		hash:      entryHash(keyHash, e.Version, tombstone, e.Value),
		tombstone: tombstone,
	}
}

func (r *record) ref() Ref {
	return Ref{KeyHash: r.keyHash, EntryHash: r.hash, Key: r.key, Version: r.version, Tombstone: r.tombstone}
}

func (ref Ref) record() *record {
	return &record{key: ref.Key, version: ref.Version, keyHash: ref.KeyHash, hash: ref.EntryHash, tombstone: ref.Tombstone}
}

func (r *record) entry() Entry {
	e := Entry{Key: r.key, Value: r.value, Version: r.version}
	if r.tombstone {
		e.Kind = Delete
	}
	return e
}

func (r *record) cost() int64 {
	if r == nil {
		return 0
	}
	return int64(len(r.key) + len(r.value) + recordOverhead)
}

func (r *record) beats(o *record) bool {
	if r.version != o.version {
		return r.version.After(o.version)
	}
	return r.hash > o.hash
}

// entryHash is wire format, because replicas compare digests across images. Every
// field before the value has a fixed width, so no two entries share an encoding.
func entryHash(keyHash uint64, v version.Version, tombstone bool, value []byte) uint64 {
	var head [25]byte
	binary.BigEndian.PutUint64(head[0:], keyHash)
	binary.BigEndian.PutUint64(head[8:], uint64(v.Stamp))
	binary.BigEndian.PutUint64(head[16:], v.Origin)
	if tombstone {
		head[24] = 1
	}
	h := fnv.New64a()
	h.Write(head[:])
	h.Write(value)
	return placement.Mix(h.Sum64())
}
