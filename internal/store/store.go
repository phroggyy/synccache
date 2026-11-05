// Package store holds one table's entries on one node. It knows nothing of peers:
// the exchange reads digests, refs, and entries from it, and feeds entries back
// through Apply.
package store

import (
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
	ErrNoTTL    = errors.New("store: a table needs a TTL of at least 1ms")
	ErrMergeLRU = errors.New("store: a merge table cannot use LRU eviction")

	ErrSealed         = errors.New("store: shard is sealed")
	ErrFull           = errors.New("store: table is at MaxBytes")
	ErrAhead          = errors.New("store: stamp is too far ahead of this node's clock")
	ErrMergeTombstone = errors.New("store: a merge table has no tombstones")
)

type Eviction uint8

const (
	TTLOnly Eviction = iota
	LRU
)

type Config struct {
	TTL      time.Duration
	MaxBytes int64 // zero means no limit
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

// Entry is one write as it crosses the store's boundary. It has no expiry field,
// because a write's expiry is its stamp plus the table's TTL. A later write then
// always expires later on every clock, so a tombstone outlives whatever it beat,
// and a swept key cannot come back from a stale replica.
//
// The store keeps Value without copying it, so nobody may change it afterwards.
type Entry struct {
	Key       string
	Value     []byte
	Version   version.Version
	Tombstone bool
}

type Ref struct {
	KeyHash   uint64
	EntryHash uint64
}

type Digest uint64

// Store is one table on one node. MaxBytes and LRU order span all of its shards.
type Store struct {
	cfg    Config
	clock  *version.Clock
	origin uint64
	shards [placement.Partitions]Shard
	lru    *lru // nil unless the table evicts

	used        atomic.Int64
	earliest    atomic.Int64 // no record expires before this, in unix milliseconds
	nextReclaim atomic.Int64 // unix milliseconds
	sweeping    sync.Mutex
}

func New(cfg Config, clock *version.Clock, origin uint64) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Store{cfg: cfg, clock: clock, origin: origin}
	s.earliest.Store(math.MaxInt64)
	if cfg.Eviction == LRU {
		s.lru = &lru{}
	}
	for i := range s.shards {
		s.shards[i].store = s
	}
	return s, nil
}

func (s *Store) Shard(p placement.Partition) *Shard { return &s.shards[p] }

func (s *Store) shardOf(keyHash uint64) *Shard {
	return s.Shard(placement.PartitionOf(keyHash))
}

// Get answers from a sealed shard too, because a draining node keeps serving reads.
func (s *Store) Get(key string) ([]byte, bool) {
	h := placement.KeyHash(key)
	sh := s.shardOf(h)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	r := sh.bucketOf(h).records[key]
	if r == nil || r.tombstone || s.expired(r, s.nowMilli()) {
		return nil, false
	}
	s.lru.touch(r)
	return r.value, true
}

// Apply merges one entry into its shard. A nil error means this store holds the
// entry or something newer, or that the entry had already expired and needs no
// holder. Any other outcome is a refusal, and the store did not take the entry.
//
// The returned entries are tombstones this call wrote to make room. They are
// ordinary writes that the caller must replicate, and they come back even with
// ErrFull.
func (s *Store) Apply(e Entry) (evicted []Entry, err error) {
	if e.Tombstone && s.cfg.Merge != nil {
		return nil, ErrMergeTombstone
	}
	// Observing every stored stamp is what lets an eviction stamp beat its victim
	// when the victim came from a clock ahead of this one.
	if !s.clock.Observe(e.Version.Stamp) {
		return nil, ErrAhead
	}
	r := newRecord(e)
	sh := s.shardOf(r.keyHash)
	for {
		err := sh.apply(r)
		if !errors.Is(err, ErrFull) {
			return evicted, err
		}
		if s.reclaim() {
			continue
		}
		if s.lru == nil || r.cost() > s.cfg.MaxBytes {
			return evicted, ErrFull
		}
		tombstone, ok := s.evict()
		if !ok {
			return evicted, ErrFull
		}
		evicted = append(evicted, tombstone)
	}
}

// reclaimsPerTTL bounds the scans that writes pay for. A scan takes about 60ns per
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
	s.earliest.Store(math.MaxInt64)
	for i := range s.shards {
		if s.shards[i].sweep(now) {
			removed = true
		}
	}
	return removed
}

func (s *Store) evict() (Entry, bool) {
	for {
		victim := s.lru.oldestUnsealed(s)
		if victim == nil {
			return Entry{}, false
		}
		if tombstone, ok := s.shardOf(victim.keyHash).evict(victim); ok {
			return tombstone, true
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
	used := s.used.Add(delta)
	addsKey := !next.tombstone && (old == nil || old.tombstone)
	if s.cfg.MaxBytes > 0 && addsKey && used > s.cfg.MaxBytes {
		s.used.Add(-delta)
		return false
	}
	return true
}

func (s *Store) expiresAt(r *record) int64 {
	return r.version.Stamp.UnixMilli() + s.cfg.TTL.Milliseconds()
}

func (s *Store) expired(r *record, now int64) bool { return now >= s.expiresAt(r) }

func (s *Store) nowMilli() int64 { return s.clock.Now().UnixMilli() }

func (s *Store) noteExpiry(r *record) {
	at := s.expiresAt(r)
	for {
		earliest := s.earliest.Load()
		if at >= earliest || s.earliest.CompareAndSwap(earliest, at) {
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
	if e.Tombstone {
		e.Value = nil
	}
	keyHash := placement.KeyHash(e.Key)
	return &record{
		key:       e.Key,
		value:     e.Value,
		version:   e.Version,
		keyHash:   keyHash,
		hash:      entryHash(keyHash, e.Version, e.Tombstone, e.Value),
		tombstone: e.Tombstone,
	}
}

func (r *record) entry() Entry {
	return Entry{Key: r.key, Value: r.value, Version: r.version, Tombstone: r.tombstone}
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
