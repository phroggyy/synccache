package store

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/version"
)

const (
	ttl   = time.Minute
	start = int64(1_700_000_000_000)
)

type testClock struct{ ms atomic.Int64 }

func (c *testClock) now() time.Time          { return time.UnixMilli(c.ms.Load()) }
func (c *testClock) advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

func newStoreAt(t testing.TB, cfg Config, ms int64) (*Store, *testClock) {
	t.Helper()
	if cfg.TTL == 0 {
		cfg.TTL = ttl
	}
	c := &testClock{}
	c.ms.Store(ms)
	s, err := New(cfg, version.NewClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	return s, c
}

func newStore(t testing.TB, cfg Config) (*Store, *testClock) { return newStoreAt(t, cfg, start) }

// at is a Version written d after the test's start.
func at(d time.Duration, origin uint64) version.Version {
	return version.Version{Stamp: version.Stamp(start+d.Milliseconds()) << 16, Origin: origin}
}

func set(key, value string, v version.Version) Entry {
	return Entry{Key: key, Value: []byte(value), Version: v}
}

func del(key string, v version.Version) Entry {
	return Entry{Key: key, Version: v, Kind: Delete}
}

func evict(key string, v version.Version) Entry {
	return Entry{Key: key, Version: v, Kind: Evict}
}

func mustApply(t testing.TB, s *Store, entries ...Entry) {
	t.Helper()
	for _, e := range entries {
		if _, err := s.Apply(e); err != nil {
			t.Fatalf("Apply(%q): %v", e.Key, err)
		}
	}
}

func shardOf(s *Store, key string) *Shard {
	return s.Shard(placement.PartitionOf(placement.KeyHash(key)))
}

func wantValue(t testing.TB, s *Store, key, want string) {
	t.Helper()
	got, ok := s.Get(key)
	if !ok || string(got) != want {
		t.Fatalf("Get(%q) = %q, %v, want %q", key, got, ok, want)
	}
}

func wantMiss(t testing.TB, s *Store, key string) {
	t.Helper()
	if got, ok := s.Get(key); ok {
		t.Fatalf("Get(%q) = %q, want a miss", key, got)
	}
}

// contents is everything a peer can observe of a store through the exchange.
func contents(s *Store) map[placement.Partition][]Entry {
	all := make(map[placement.Partition][]Entry)
	for p := range placement.Partition(placement.Partitions) {
		sh := s.Shard(p)
		for b, d := range sh.BucketDigests() {
			if d == 0 {
				continue
			}
			var hashes []uint64
			for _, ref := range sh.Refs(b) {
				hashes = append(hashes, ref.KeyHash)
			}
			all[p] = append(all[p], sh.Read(hashes)...)
		}
	}
	return all
}

func digests(s *Store) (all [placement.Partitions]Digest) {
	for p := range all {
		all[p] = s.Shard(placement.Partition(p)).Digest()
	}
	return all
}

func TestEntryHashAndBucketMatchAnIndependentImplementation(t *testing.T) {
	tests := []struct {
		entry  Entry
		part   placement.Partition
		bucket int
		hash   Digest
	}{
		{
			entry:  Entry{Key: "upstream-limits/acct-42", Value: []byte("remaining=7"), Version: version.Version{Stamp: 0x0190123456780003, Origin: 0xfeed}},
			part:   716,
			bucket: 52,
			hash:   0xb55debd2333b9bc7,
		},
		{
			entry:  Entry{Key: "upstream-limits/acct-42", Version: version.Version{Stamp: 0x0190123456780004, Origin: 0xfeed}, Kind: Delete},
			part:   716,
			bucket: 52,
			hash:   0x6ea987608467ac5a,
		},
		{
			entry:  Entry{Key: "", Version: version.Version{Stamp: 1 << 16, Origin: 1}},
			part:   980,
			bucket: 42,
			hash:   0x591647d0fcfe8be2,
		},
		{
			entry: Entry{
				Key: "clé-ñ-日本語",
				Value: func() []byte {
					b := make([]byte, 64)
					for i := range b {
						b[i] = byte(i)
					}
					return b
				}(),
				Version: version.Version{Stamp: 0x0190123456780003, Origin: 0xbeef},
			},
			part:   878,
			bucket: 17,
			hash:   0x507a303035e1bfd7,
		},
	}
	for _, tt := range tests {
		s, _ := newStoreAt(t, Config{}, tt.entry.Version.Stamp.UnixMilli())
		mustApply(t, s, tt.entry)
		var want [Buckets]Digest
		want[tt.bucket] = tt.hash
		if got := s.Shard(tt.part).BucketDigests(); got != want {
			t.Errorf("%q: bucket %d of partition %d does not hold %#x", tt.entry.Key, tt.bucket, tt.part, tt.hash)
		}
	}
}

func TestEntryHashKeepsItsFieldsApart(t *testing.T) {
	hash := func(e Entry) uint64 { return newRecord(e).hash }
	v := at(0, 1)
	base := hash(set("key", "value", v))
	for name, other := range map[string]Entry{
		"value":   set("key", "valuf", v),
		"key":     set("kez", "value", v),
		"stamp":   set("key", "value", at(time.Millisecond, 1)),
		"origin":  set("key", "value", at(0, 2)),
		"deleted": del("key", v),
	} {
		if hash(other) == base {
			t.Errorf("changing the %s did not change the hash", name)
		}
	}
	if hash(set("ab", "c", v)) == hash(set("a", "bc", v)) {
		t.Error(`key "ab" with value "c" collides with key "a" with value "bc"`)
	}
	if hash(del("key", v)) != hash(Entry{Key: "key", Value: []byte("ignored"), Version: v, Kind: Delete}) {
		t.Error("a tombstone's hash depends on a value it does not keep")
	}
}

func TestKeysOfOneShardSpreadOverEveryBucket(t *testing.T) {
	const perBucket = 40
	s, _ := newStore(t, Config{})
	target := placement.Partition(7)
	seen := 0
	for i := 0; seen < Buckets*perBucket; i++ {
		key := fmt.Sprintf("acct-%d", i)
		if placement.PartitionOf(placement.KeyHash(key)) == target {
			mustApply(t, s, set(key, "v", at(0, 1)))
			seen++
		}
	}
	for b := range Buckets {
		if got := len(s.Shard(target).Refs(b)); got < perBucket/3 || got > perBucket*3 {
			t.Errorf("bucket %d holds %d keys, want about %d", b, got, perBucket)
		}
	}
}

// maxPerSlot merges comma-separated "slot=count" pairs into canonical bytes.
func maxPerSlot(a, b []byte) []byte {
	slots := map[string]string{}
	for _, value := range [][]byte{a, b} {
		for pair := range strings.SplitSeq(string(value), ",") {
			if slot, count, ok := strings.Cut(pair, "="); ok && count > slots[slot] {
				slots[slot] = count
			}
		}
	}
	pairs := make([]string, 0, len(slots))
	for slot, count := range slots {
		pairs = append(pairs, slot+"="+count)
	}
	slices.Sort(pairs)
	return []byte(strings.Join(pairs, ","))
}

func randomEntries(rng *rand.Rand, cfg Config) []Entry {
	entries := make([]Entry, 2+rng.IntN(40))
	for i := range entries {
		key := fmt.Sprintf("key-%d", rng.IntN(6))
		v := at(time.Duration(rng.IntN(5))*time.Millisecond, uint64(rng.IntN(2)))
		switch {
		case cfg.Merge != nil:
			entries[i] = set(key, fmt.Sprintf("slot%d=%d", rng.IntN(4), rng.IntN(10)), v)
		case cfg.Eviction == LRU && rng.IntN(4) == 0:
			entries[i] = evict(key, v)
		case rng.IntN(4) == 0:
			entries[i] = del(key, v)
		default:
			entries[i] = set(key, fmt.Sprintf("value-%d", rng.IntN(3)), v)
		}
	}
	return entries
}

func TestApplyOrderDoesNotChangeTheResult(t *testing.T) {
	for name, cfg := range map[string]Config{
		"last writer wins": {},
		"merge":            {Merge: maxPerSlot},
		"eviction":         {Eviction: LRU},
	} {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, 2))
			for range 100 {
				entries := randomEntries(rng, cfg)
				first, _ := newStore(t, cfg)
				mustApply(t, first, entries...)
				for range 3 {
					shuffled := slices.Clone(entries)
					rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
					other, _ := newStore(t, cfg)
					mustApply(t, other, shuffled...)
					if digests(first) != digests(other) {
						t.Fatalf("orders disagree on a digest for %+v", entries)
					}
					if got, want := fmt.Sprint(contents(other)), fmt.Sprint(contents(first)); got != want {
						t.Fatalf("orders disagree on contents:\n%s\n%s", got, want)
					}
				}
			}
		})
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	for name, cfg := range map[string]Config{
		"last writer wins": {},
		"merge":            {Merge: maxPerSlot},
		"eviction":         {Eviction: LRU},
	} {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(3, 4))
			for range 100 {
				entries := randomEntries(rng, cfg)
				once, _ := newStore(t, cfg)
				mustApply(t, once, entries...)
				replayed, _ := newStore(t, cfg)
				for _, e := range entries {
					mustApply(t, replayed, e, e)
				}
				mustApply(t, replayed, entries...)
				if digests(once) != digests(replayed) {
					t.Fatalf("replay changed a digest for %+v", entries)
				}
			}
		})
	}
}

// A key's state is three maximums: its newest delete, its newest eviction, and its
// newest live entry above that eviction. It holds the delete, and the live entry
// too if that is the higher of the two.
func TestApplyHoldsWhatTheThreeMaximumsOfEachKeySay(t *testing.T) {
	higher := func(a, b Entry) bool {
		if a.Version != b.Version {
			return a.Version.After(b.Version)
		}
		return newRecord(a).hash > newRecord(b).hash
	}
	rng := rand.New(rand.NewPCG(7, 8))
	cfg := Config{Eviction: LRU}
	for range 300 {
		entries := randomEntries(rng, cfg)
		newest := func(keep func(Entry) bool) map[string]Entry {
			held := make(map[string]Entry)
			for _, e := range entries {
				if old, ok := held[e.Key]; keep(e) && (!ok || higher(e, old)) {
					held[e.Key] = e
				}
			}
			return held
		}
		evicted := newest(func(e Entry) bool { return e.Kind == Evict })
		deletes := newest(func(e Entry) bool { return e.Kind == Delete })
		lives := newest(func(e Entry) bool {
			gone, ok := evicted[e.Key]
			return e.Kind == Write && (!ok || e.Version.After(gone.Version))
		})
		want := make(map[string][]Entry)
		for key, e := range lives {
			if d, ok := deletes[key]; !ok || higher(e, d) {
				want[key] = []Entry{e}
			}
		}
		for key, d := range deletes {
			want[key] = append(want[key], d)
		}
		s, _ := newStore(t, cfg)
		mustApply(t, s, entries...)
		got := make(map[string][]Entry)
		for _, held := range contents(s) {
			for _, e := range held {
				got[e.Key] = append(got[e.Key], e)
			}
		}
		same := func(a, b Entry) bool {
			return a.Version == b.Version && a.Kind == b.Kind && bytes.Equal(a.Value, b.Value)
		}
		if len(got) != len(want) {
			t.Fatalf("holds %+v, want %+v, after %+v", got, want, entries)
		}
		for key, e := range want {
			if !slices.EqualFunc(got[key], e, same) {
				t.Fatalf("%q holds %+v, want %+v, after %+v", key, got[key], e, entries)
			}
		}
	}
}

func TestLaterVersionWins(t *testing.T) {
	older, newer := set("k", "old", at(0, 9)), set("k", "new", at(time.Millisecond, 1))
	for _, order := range [][]Entry{{older, newer}, {newer, older}} {
		s, _ := newStore(t, Config{})
		mustApply(t, s, order...)
		wantValue(t, s, "k", "new")
	}
}

func TestSameVersionWithDifferentValuesStillConverges(t *testing.T) {
	a, b := set("k", "a", at(0, 1)), set("k", "b", at(0, 1))
	x, _ := newStore(t, Config{})
	y, _ := newStore(t, Config{})
	mustApply(t, x, a, b)
	mustApply(t, y, b, a)
	if digests(x) != digests(y) {
		t.Fatal("stores disagree after a tie")
	}
}

func TestMergeKeepsBothSidesOfASharedVersion(t *testing.T) {
	s, _ := newStore(t, Config{Merge: maxPerSlot})
	mustApply(t, s, set("k", "a=1", at(0, 1)), set("k", "b=2", at(0, 1)), set("k", "c=3", at(-time.Second, 1)))
	wantValue(t, s, "k", "a=1,b=2,c=3")
}

func TestMergeTableRefusesATombstone(t *testing.T) {
	s, _ := newStore(t, Config{Merge: maxPerSlot})
	mustApply(t, s, set("k", "a=1", at(0, 1)))
	for _, e := range []Entry{del("k", at(time.Second, 1)), evict("k", at(time.Second, 1))} {
		if _, err := s.Apply(e); !errors.Is(err, ErrMergeTombstone) {
			t.Fatalf("kind %d: err = %v, want ErrMergeTombstone", e.Kind, err)
		}
	}
	wantValue(t, s, "k", "a=1")
}

func TestDigestsFollowEveryChange(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	check := func(step string) {
		t.Helper()
		for p := range placement.Partition(placement.Partitions) {
			sh := s.Shard(p)
			var total Digest
			for b, d := range sh.BucketDigests() {
				var refs Digest
				for _, ref := range sh.Refs(b) {
					refs ^= Digest(ref.EntryHash)
				}
				if refs != d {
					t.Fatalf("%s: bucket %d digest %#x, its refs give %#x", step, b, d, refs)
				}
				total ^= d
			}
			if total != sh.Digest() {
				t.Fatalf("%s: shard digest %#x, its buckets give %#x", step, sh.Digest(), total)
			}
		}
	}
	mustApply(t, s, set("a", "1", at(0, 1)), set("b", "2", at(0, 1)))
	for i := range 4 * placement.Partitions {
		mustApply(t, s, set(fmt.Sprintf("acct-%d", i), "v", at(0, 1)))
	}
	check("insert")
	mustApply(t, s, set("a", "3", at(time.Millisecond, 1)))
	check("overwrite")
	mustApply(t, s, del("b", at(time.Millisecond, 1)))
	check("delete")
	mustApply(t, s, evict("a", at(time.Millisecond, 1)))
	check("eviction")
	c.advance(2 * ttl)
	s.Sweep()
	check("sweep")
	if digests(s) != ([placement.Partitions]Digest{}) {
		t.Fatal("an empty store has a digest")
	}
}

func TestReadReturnsTheEntriesARefNames(t *testing.T) {
	s, _ := newStore(t, Config{})
	mustApply(t, s, set("a", "1", at(0, 1)), del("b", at(0, 2)))
	for _, e := range []Entry{set("a", "1", at(0, 1)), del("b", at(0, 2))} {
		h := placement.KeyHash(e.Key)
		sh := shardOf(s, e.Key)
		got := sh.Read([]uint64{h})
		if len(got) != 1 || got[0].Key != e.Key || got[0].Version != e.Version || got[0].Kind != e.Kind || !bytes.Equal(got[0].Value, e.Value) {
			t.Fatalf("Read(%q) = %+v", e.Key, got)
		}
		if got := sh.Read([]uint64{h + 1}); len(got) != 0 {
			t.Fatalf("Read of an unknown hash = %+v", got)
		}
	}
}

func TestRefsAndReadAreInAFixedOrder(t *testing.T) {
	s, _ := newStore(t, Config{})
	sh := s.Shard(3)
	var keys []string
	for i := 0; len(keys) < 40*Buckets; i++ {
		if key := fmt.Sprintf("acct-%d", i); shardOf(s, key) == sh {
			keys = append(keys, key)
			mustApply(t, s, set(key, "v", at(0, 1)))
		}
	}
	for b := range Buckets {
		refs := sh.Refs(b)
		if !slices.IsSortedFunc(refs, func(x, y Ref) int { return cmp.Compare(x.KeyHash, y.KeyHash) }) {
			t.Fatalf("bucket %d refs are out of order", b)
		}
		hashes := make([]uint64, len(refs))
		for i, ref := range refs {
			hashes[i] = ref.KeyHash
		}
		if !slices.IsSortedFunc(sh.Read(hashes), func(x, y Entry) int { return cmp.Compare(x.Key, y.Key) }) {
			t.Fatalf("bucket %d entries are out of order", b)
		}
	}
}

func TestReadSurvivesAKeyHashCollision(t *testing.T) {
	s, _ := newStore(t, Config{})
	a, b := newRecord(set("a", "1", at(0, 1))), newRecord(set("b", "2", at(0, 1)))
	b.keyHash = a.keyHash
	sh := s.shardOf(a.keyHash)
	for _, r := range []*record{a, b} {
		if err := sh.apply(r); err != nil {
			t.Fatal(err)
		}
	}
	if got := sh.Read([]uint64{a.keyHash}); len(got) != 2 {
		t.Fatalf("Read = %+v, want both keys", got)
	}
}

func TestSealedShardRefusesAllInboundData(t *testing.T) {
	inbound := map[string]Entry{
		"new key":   set("other-key-in-any-bucket", "v", at(0, 1)),
		"newer":     set("k", "newer", at(time.Second, 1)),
		"older":     set("k", "older", at(-time.Second, 1)),
		"duplicate": set("k", "held", at(0, 1)),
		"tombstone": del("k", at(time.Second, 1)),
		"eviction":  evict("k", at(0, 1)),
		"expired":   set("k", "dead", at(-2*ttl, 1)),
	}
	for name, e := range inbound {
		t.Run(name, func(t *testing.T) {
			s, _ := newStore(t, Config{Eviction: LRU})
			mustApply(t, s, set("k", "held", at(0, 1)))
			sh := shardOf(s, e.Key)
			sealed := sh.Seal()
			before := sh.BucketDigests()
			if _, err := s.Apply(e); !errors.Is(err, ErrSealed) {
				t.Fatalf("err = %v, want ErrSealed", err)
			}
			if sh.Digest() != sealed || sh.BucketDigests() != before {
				t.Fatal("a refused write changed the shard")
			}
			wantValue(t, s, "k", "held")
			sh.Unseal()
			if _, err := s.Apply(e); err != nil {
				t.Fatalf("after Unseal: %v", err)
			}
		})
	}
}

func TestSealCoversOneShard(t *testing.T) {
	s, _ := newStore(t, Config{})
	shardOf(s, "k").Seal()
	key := "acct-0"
	for i := 1; shardOf(s, key) == shardOf(s, "k"); i++ {
		key = fmt.Sprintf("acct-%d", i)
	}
	mustApply(t, s, set(key, "v", at(0, 1)))
}

func TestSealIsAPointAfterWhichNothingLands(t *testing.T) {
	s, _ := newStore(t, Config{})
	sh := s.Shard(5)
	var keys []string
	for i := 0; len(keys) < 64; i++ {
		if key := fmt.Sprintf("acct-%d", i); shardOf(s, key) == sh {
			keys = append(keys, key)
		}
	}

	var accepted [8]atomic.Int64
	var refused atomic.Int64
	var wg sync.WaitGroup
	for w := range accepted {
		wg.Go(func() {
			for i := 1; ; i++ {
				// i counts logical ticks, because a starved writer 0 leaves the rest running
				// for millions of writes, and one millisecond each would pass version.MaxAhead.
				v := at(0, uint64(w))
				v.Stamp += version.Stamp(i)
				_, err := s.Apply(set(keys[(w*8+i)%len(keys)], "v", v))
				if errors.Is(err, ErrSealed) {
					refused.Add(1)
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				accepted[w].Add(1)
			}
		})
	}
	for accepted[0].Load() < 100 {
		time.Sleep(time.Millisecond)
	}
	sealed := sh.Seal()
	wg.Wait()
	if got := sh.Digest(); got != sealed {
		t.Fatalf("digest moved from %#x to %#x after the seal", sealed, got)
	}
	if refused.Load() != int64(len(accepted)) {
		t.Fatalf("%d writers saw the seal, want %d", refused.Load(), len(accepted))
	}
}

// Lacks must answer for merge without the value. A wrong "no" would be a false ack. A
// wrong "yes" would only move data, and a sealed shard would then be sent whole forever.
func TestLacksAgreesWithWhatAMergeWouldDo(t *testing.T) {
	configs := map[string]Config{
		"ttl only": {},
		"lru":      {MaxBytes: 1 << 20, Eviction: LRU},
		"merge": {Merge: func(a, b []byte) []byte {
			if string(a) > string(b) {
				return a
			}
			return b
		}},
	}
	for name, cfg := range configs {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, 2))
			keys := sameShard(t, 4)
			for range 1000 {
				s, _ := newStore(t, cfg)
				sh := s.Shard(placement.PartitionOf(placement.KeyHash(keys[0])))
				for range rng.IntN(6) {
					_, _ = s.Apply(randomEntry(rng, keys, cfg, true))
				}
				e := randomEntry(rng, keys, cfg, false)
				ref := newRecord(e).ref()
				before := sh.Digest()
				lacks := len(sh.Lacks([]Ref{ref})) > 0
				if _, err := s.Apply(e); err != nil {
					t.Fatal(err)
				}
				// A merge rule needs the value, so a merge table can only say yes to be safe.
				changed := sh.Digest() != before
				if changed && !lacks || lacks && !changed && cfg.Merge == nil {
					t.Fatalf("Lacks said %v for %+v, and the merge changed the shard: %v", lacks, ref, changed)
				}
			}
		})
	}
}

func sameShard(t *testing.T, n int) []string {
	t.Helper()
	var keys []string
	for i := 0; len(keys) < n; i++ {
		key := fmt.Sprintf("acct-%d", i)
		if placement.PartitionOf(placement.KeyHash(key)) == 5 {
			keys = append(keys, key)
		}
	}
	return keys
}

// randomEntry draws versions from a small range, so that ties and repeats come up.
func randomEntry(rng *rand.Rand, keys []string, cfg Config, evictions bool) Entry {
	key := keys[rng.IntN(len(keys))]
	v := at(time.Duration(rng.IntN(5))*time.Millisecond, uint64(rng.IntN(2)))
	switch n := rng.IntN(6); {
	case cfg.Merge == nil && n < 2:
		return del(key, v)
	case cfg.Eviction == LRU && evictions && n == 2:
		return evict(key, v)
	}
	return set(key, string(rune('a'+rng.IntN(3))), v)
}

func TestLacksIsNotFooledByANewerEntryUnderTheSameKeyHash(t *testing.T) {
	s, _ := newStore(t, Config{})
	mustApply(t, s, set("held", "v", at(time.Second, 1)))
	forged := newRecord(set("offered", "v", at(0, 1))).ref()
	forged.KeyHash = placement.KeyHash("held")
	if got := shardOf(s, "held").Lacks([]Ref{forged}); !slices.Equal(got, []uint64{forged.KeyHash}) {
		t.Fatalf("lacks %v", got)
	}
}

func TestSweepPassesOverASealedShard(t *testing.T) {
	s, c := newStore(t, Config{})
	mustApply(t, s, set("k", "v", at(0, 1)))
	sh := shardOf(s, "k")
	sealed := sh.Seal()
	c.advance(ttl)
	s.Sweep()
	if sh.Digest() != sealed {
		t.Fatal("a sweep changed a sealed shard")
	}
	wantMiss(t, s, "k")
	sh.Unseal()
	s.Sweep()
	if sh.Digest() != 0 {
		t.Fatal("a sweep after Unseal left the expired record")
	}
}

func TestEntryExpiresAtItsStampPlusTTL(t *testing.T) {
	s, c := newStore(t, Config{})
	mustApply(t, s, set("k", "v", at(0, 1)))
	c.advance(ttl - time.Millisecond)
	wantValue(t, s, "k", "v")
	c.advance(time.Millisecond)
	wantMiss(t, s, "k")
}

func TestEntryExpiredOnArrivalIsAcceptedAndNotHeld(t *testing.T) {
	s, _ := newStore(t, Config{})
	mustApply(t, s, set("k", "dead", at(-ttl, 1)))
	wantMiss(t, s, "k")
	if shardOf(s, "k").Digest() != 0 {
		t.Fatal("the store kept an entry that had expired")
	}
}

func TestTombstoneHoldsUntilItsTTLEnds(t *testing.T) {
	s, c := newStore(t, Config{})
	mustApply(t, s, del("k", at(0, 1)))
	sh := shardOf(s, "k")

	c.advance(ttl - time.Millisecond)
	s.Sweep()
	if sh.Digest() == 0 {
		t.Fatal("the tombstone went before its TTL ended")
	}
	mustApply(t, s, set("k", "stale", at(-time.Millisecond, 1)))
	wantMiss(t, s, "k")

	c.advance(time.Millisecond)
	s.Sweep()
	if sh.Digest() != 0 {
		t.Fatal("the tombstone outlived its TTL")
	}
}

func TestLookupReportsADeleteAndGetCallsItAMiss(t *testing.T) {
	s, c := newStore(t, Config{})
	mustApply(t, s, set("k", "v", at(0, 1)))
	if e, held := s.Lookup("k"); !held || e.Kind != Write || string(e.Value) != "v" || e.Version != at(0, 1) {
		t.Fatalf("a live key: %+v %v", e, held)
	}
	mustApply(t, s, del("k", at(time.Second, 1)))
	if e, held := s.Lookup("k"); !held || e.Kind != Delete || e.Value != nil || e.Version != at(time.Second, 1) {
		t.Fatalf("a deleted key: %+v %v", e, held)
	}
	if v, ok := s.Get("k"); ok || v != nil {
		t.Fatalf("Get found %q", v)
	}
	if e, held := s.Lookup("absent"); held {
		t.Fatalf("an absent key: %+v", e)
	}
	c.advance(ttl + time.Second)
	if e, held := s.Lookup("k"); held {
		t.Fatalf("a delete past its TTL: %+v", e)
	}
}

func TestDeletedKeyStaysDeletedWhenTheWriterClockRanAhead(t *testing.T) {
	s, c := newStore(t, Config{})
	fastWrite := set("k", "stale", at(4*time.Second, 1))
	mustApply(t, s, fastWrite)

	clock := s.clock
	deletedAt := version.Version{Stamp: clock.Next(), Origin: 2}
	if !deletedAt.After(fastWrite.Version) {
		t.Fatal("the local clock did not observe the write it saw")
	}
	mustApply(t, s, del("k", deletedAt))

	c.advance(ttl + 4*time.Second)
	s.Sweep()
	if shardOf(s, "k").Digest() != 0 {
		t.Fatal("the tombstone did not expire")
	}
	mustApply(t, s, fastWrite)
	wantMiss(t, s, "k")
	if shardOf(s, "k").Digest() != 0 {
		t.Fatal("a stale replica brought a swept key back")
	}
}

func TestStampTooFarAheadIsRefused(t *testing.T) {
	s, _ := newStore(t, Config{})
	_, err := s.Apply(set("k", "v", at(version.MaxAhead+time.Second, 1)))
	if !errors.Is(err, ErrAhead) {
		t.Fatalf("err = %v, want ErrAhead", err)
	}
	wantMiss(t, s, "k")
	mustApply(t, s, set("k", "v", at(version.MaxAhead-time.Second, 1)))
	wantValue(t, s, "k", "v")
	if _, err := s.Apply(evict("k", at(version.MaxAhead+time.Second, 1))); !errors.Is(err, ErrAhead) {
		t.Fatalf("eviction: err = %v, want ErrAhead", err)
	}
	wantValue(t, s, "k", "v")
}

func TestConfigValidation(t *testing.T) {
	merge := func(a, b []byte) []byte { return a }
	tests := []struct {
		name string
		cfg  Config
		want error
	}{
		{"defaults with a TTL", Config{TTL: ttl}, nil},
		{"merge with TTL-only", Config{TTL: ttl, Merge: merge}, nil},
		{"LRU", Config{TTL: ttl, Eviction: LRU, MaxBytes: 1}, nil},
		{"LRU with no real limit", Config{TTL: ttl, Eviction: LRU, MaxBytes: math.MaxInt64}, nil},
		{"no TTL", Config{}, ErrNoTTL},
		{"negative TTL", Config{TTL: -time.Second}, ErrNoTTL},
		{"TTL under a millisecond", Config{TTL: time.Microsecond}, ErrNoTTL},
		{"merge with LRU", Config{TTL: ttl, Eviction: LRU, Merge: merge}, ErrMergeLRU},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.cfg.Validate(); !errors.Is(err, tt.want) {
				t.Fatalf("Validate() = %v, want %v", err, tt.want)
			}
			s, err := New(tt.cfg, version.NewClock(time.Now))
			if !errors.Is(err, tt.want) || (err != nil) != (s == nil) {
				t.Fatalf("New() = %v, %v, want %v", s, err, tt.want)
			}
		})
	}
}

func entryCost(key, value string) int64 {
	return newRecord(set(key, value, at(0, 1))).cost()
}

func TestFullTableRefusesNewKeysOnly(t *testing.T) {
	s, _ := newStore(t, Config{MaxBytes: entryCost("a", "1") + entryCost("b", "2")})
	mustApply(t, s, set("a", "1", at(0, 1)), set("b", "2", at(0, 1)))
	digest := digests(s)

	if _, err := s.Apply(set("c", "3", at(0, 1))); !errors.Is(err, ErrFull) {
		t.Fatalf("new key: err = %v, want ErrFull", err)
	}
	wantMiss(t, s, "c")
	if digests(s) != digest {
		t.Fatal("a refused write changed the store")
	}

	mustApply(t, s, set("a", "a longer value than before", at(time.Millisecond, 1)))
	wantValue(t, s, "a", "a longer value than before")

	mustApply(t, s, del("never-held", at(time.Millisecond, 1)))
	mustApply(t, s, set("never-held", "stale", at(0, 1)))
	wantMiss(t, s, "never-held")

	if evicted, err := s.Apply(set("c", "3", at(0, 1))); !errors.Is(err, ErrFull) || evicted != nil {
		t.Fatalf("TTL-only table: evicted %v, err %v", evicted, err)
	}
}

func TestSetOverATombstoneCountsAsANewKey(t *testing.T) {
	s, _ := newStore(t, Config{MaxBytes: entryCost("a", "") + entryCost("b", "2")})
	mustApply(t, s, del("a", at(0, 1)), set("b", "2", at(0, 1)))
	if _, err := s.Apply(set("a", "1", at(time.Millisecond, 1))); !errors.Is(err, ErrFull) {
		t.Fatalf("err = %v, want ErrFull", err)
	}
	wantMiss(t, s, "a")
}

func TestFullTableTakesNewKeysOnceEntriesExpire(t *testing.T) {
	s, c := newStore(t, Config{MaxBytes: entryCost("a", "1")})
	mustApply(t, s, set("a", "1", at(0, 1)))
	if _, err := s.Apply(set("b", "2", at(0, 1))); !errors.Is(err, ErrFull) {
		t.Fatalf("err = %v, want ErrFull", err)
	}
	c.advance(ttl - time.Millisecond)
	if _, err := s.Apply(set("b", "2", at(ttl-time.Millisecond, 1))); !errors.Is(err, ErrFull) {
		t.Fatalf("one millisecond early: err = %v, want ErrFull", err)
	}
	c.advance(time.Millisecond)
	mustApply(t, s, set("b", "2", at(ttl, 1)))
	wantValue(t, s, "b", "2")
}

func TestRefusedWritesScanAtABoundedRate(t *testing.T) {
	s, c := newStore(t, Config{MaxBytes: 2 * entryCost("a", "1")})
	mustApply(t, s, set("a", "1", at(0, 1)), set("b", "2", at(time.Millisecond, 1)))

	c.advance(ttl)
	mustApply(t, s, set("c", "3", at(ttl, 1)))

	c.advance(time.Millisecond)
	if _, err := s.Apply(set("d", "4", at(ttl+time.Millisecond, 1))); !errors.Is(err, ErrFull) {
		t.Fatalf("second scan in one interval: err = %v, want ErrFull", err)
	}
	wantMiss(t, s, "b")

	c.advance(ttl / reclaimsPerTTL)
	mustApply(t, s, set("d", "4", at(ttl+ttl/reclaimsPerTTL, 1)))
	wantValue(t, s, "d", "4")
}

func TestBudgetIsReturnedByEveryRemoval(t *testing.T) {
	const rounds, keys = 5, 20
	cost := entryCost("key-00", "value-00")
	s, c := newStore(t, Config{MaxBytes: keys * cost})
	key := func(i int) string { return fmt.Sprintf("key-%02d", i) }
	for round := range rounds {
		v := at(time.Duration(round)*2*ttl, 1)
		for i := range keys {
			mustApply(t, s, set(key(i), "value-00", v))
		}
		if _, err := s.Apply(set("key-xx", "value-00", v)); !errors.Is(err, ErrFull) {
			t.Fatalf("round %d: err = %v, want ErrFull", round, err)
		}
		for i := range keys / 2 {
			mustApply(t, s, set(key(i), "value-11", at(time.Duration(round)*2*ttl+time.Millisecond, 1)))
			mustApply(t, s, del(key(i), at(time.Duration(round)*2*ttl+2*time.Millisecond, 1)))
		}
		c.advance(2 * ttl)
	}
}

// These tests use values large enough that a table's slack for a few delete
// tombstones never fits one more entry.
func pad(value string) string { return value + strings.Repeat(".", 1024) }

func fat(key, value string, v version.Version) Entry { return set(key, pad(value), v) }

func lruTable(t testing.TB, keys int) (*Store, *testClock) {
	return newStore(t, Config{Eviction: LRU, MaxBytes: int64(keys)*entryCost("a", pad("1")) + 4*entryCost("a", "")})
}

func TestLRUEvictsTheLeastRecentlyUsedKey(t *testing.T) {
	s, _ := lruTable(t, 3)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)), fat("c", "3", at(0, 1)))
	wantValue(t, s, "a", pad("1"))
	mustApply(t, s, fat("b", "4", at(time.Millisecond, 1)))

	evicted, err := s.Apply(fat("d", "5", at(0, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if len(evicted) != 1 || evicted[0].Key != "c" || evicted[0].Kind != Evict {
		t.Fatalf("evicted %+v, want an eviction of c", evicted)
	}
	wantMiss(t, s, "c")
	wantValue(t, s, "a", pad("1"))
	wantValue(t, s, "b", pad("4"))
	wantValue(t, s, "d", pad("5"))
}

func TestEvictionCarriesItsVictimsVersionAndExpiresWithIt(t *testing.T) {
	s, c := lruTable(t, 1)
	victim := fat("a", "1", at(0, 1))
	mustApply(t, s, victim)
	c.advance(time.Second)
	evicted, err := s.Apply(fat("b", "2", at(time.Second, 1)))
	if err != nil || len(evicted) != 1 {
		t.Fatalf("evicted %+v, err %v", evicted, err)
	}
	if e := evicted[0]; e.Key != "a" || e.Kind != Evict || e.Version != victim.Version {
		t.Fatalf("eviction %+v, want a at the victim's version", e)
	}

	replica, _ := newStoreAt(t, Config{Eviction: LRU}, start+time.Second.Milliseconds())
	mustApply(t, replica, victim, evicted[0])
	wantMiss(t, replica, "a")
	if shardOf(replica, "a").Digest() != shardOf(s, "a").Digest() {
		t.Fatal("the replica and the evicting node disagree")
	}

	c.advance(ttl - time.Second - time.Millisecond)
	mustApply(t, s, victim)
	wantMiss(t, s, "a")
	c.advance(time.Millisecond)
	mustApply(t, s, victim)
	wantMiss(t, s, "a")
	mustApply(t, s, fat("a", "new", at(ttl, 1)))
	wantValue(t, s, "a", pad("new"))
}

func TestEvictionBeatsAVictimAheadOfTheLocalClock(t *testing.T) {
	s, _ := lruTable(t, 1)
	victim := fat("a", "1", at(4*time.Second, 1))
	mustApply(t, s, victim)
	if evicted, err := s.Apply(fat("b", "2", at(0, 1))); err != nil || len(evicted) != 1 {
		t.Fatalf("evicted %+v, err %v", evicted, err)
	}
	mustApply(t, s, victim)
	wantMiss(t, s, "a")
}

func TestNewerSetBeatsAnEvictionInEitherOrder(t *testing.T) {
	gone, newer := evict("a", at(0, 1)), set("a", "new", at(0, 2))
	for _, order := range [][]Entry{{gone, newer}, {newer, gone}} {
		replica, _ := newStore(t, Config{Eviction: LRU})
		mustApply(t, replica, set("a", "1", at(0, 1)))
		mustApply(t, replica, order...)
		wantValue(t, replica, "a", "new")
	}
}

func TestEvictionBeatsAnEqualVersionInEitherOrder(t *testing.T) {
	v := at(0, 1)
	for _, order := range [][]Entry{{set("a", "1", v), evict("a", v)}, {evict("a", v), set("a", "1", v)}} {
		s, _ := newStore(t, Config{Eviction: LRU})
		mustApply(t, s, order...)
		wantMiss(t, s, "a")
		if shardOf(s, "a").Digest() != 0 {
			t.Fatal("the store kept its victim")
		}
	}
}

func TestDeleteNewerThanAnEvictionHoldsInEitherOrder(t *testing.T) {
	gone, deleted := evict("a", at(0, 1)), del("a", at(2*time.Millisecond, 1))
	for _, order := range [][]Entry{{gone, deleted}, {deleted, gone}} {
		s, c := newStore(t, Config{Eviction: LRU})
		mustApply(t, s, order...)
		c.advance(ttl)
		mustApply(t, s, set("a", "stale", at(time.Millisecond, 1)))
		wantMiss(t, s, "a")
		if shardOf(s, "a").Digest() == 0 {
			t.Fatal("the delete tombstone went before its own TTL ended")
		}
	}
}

func TestEvictionFromAPeerFreesRoomAndCostsNoBytes(t *testing.T) {
	s, _ := lruTable(t, 1)
	mustApply(t, s, fat("a", "1", at(0, 1)))
	mustApply(t, s, evict("a", at(0, 1)))
	if got := s.used.Load(); got != 0 {
		t.Fatalf("%d bytes used after the only entry was evicted", got)
	}
	if evicted, err := s.Apply(fat("b", "2", at(0, 1))); err != nil || len(evicted) != 0 {
		t.Fatalf("evicted %+v, err %v, want room", evicted, err)
	}
}

func TestFullEvictionBudgetDropsTheOldestTombstone(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU})
	s.evictions = newEvictions(2)
	stale := func(key string) Entry { return set(key, "stale", at(0, 1)) }
	mustApply(t, s, evict("a", at(0, 1)), evict("b", at(0, 1)), evict("c", at(0, 1)), evict("d", at(0, 1)))
	mustApply(t, s, stale("a"), stale("b"), stale("c"), stale("d"))
	wantValue(t, s, "a", "stale")
	wantValue(t, s, "b", "stale")
	wantMiss(t, s, "c")
	wantMiss(t, s, "d")
}

func TestEvictionBudgetIsASixteenthOfMaxBytes(t *testing.T) {
	const maxBytes = 1 << 24
	s, _ := newStore(t, Config{Eviction: LRU, MaxBytes: maxBytes})
	key := func(i int) string { return fmt.Sprintf("acct-%d", i) }
	for i := range maxBytes / 16 / evictionBytes {
		mustApply(t, s, evict(key(i), at(0, 1)))
	}
	mustApply(t, s, set(key(0), "stale", at(0, 1)))
	wantMiss(t, s, key(0))

	mustApply(t, s, evict("one-too-many", at(0, 1)))
	mustApply(t, s, set(key(0), "stale", at(0, 1)), set(key(1), "stale", at(0, 1)))
	wantValue(t, s, key(0), "stale")
	wantMiss(t, s, key(1))
}

func TestDeleteTombstoneOutlivesAFullEvictionBudget(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	s.evictions = newEvictions(1)
	mustApply(t, s, del("a", at(0, 1)))
	for i := range 100 {
		mustApply(t, s, evict(fmt.Sprintf("other-%d", i), at(0, 1)))
	}
	c.advance(ttl - time.Millisecond)
	mustApply(t, s, set("a", "stale", at(0, 0)))
	wantMiss(t, s, "a")
	if shardOf(s, "a").Digest() == 0 {
		t.Fatal("eviction pressure dropped a delete tombstone")
	}
}

func TestEvictionTombstonesStayOutOfDigestsAndRefs(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU})
	s.evictions = newEvictions(1)
	mustApply(t, s, set("kept", "1", at(0, 1)))
	want := digests(s)
	for _, key := range []string{"a", "b", "c"} {
		mustApply(t, s, evict(key, at(0, 1)))
		if digests(s) != want {
			t.Fatalf("holding or dropping an eviction of %q changed a digest", key)
		}
	}
	if got := contents(s); len(got) != 1 {
		t.Fatalf("the exchange can see an eviction tombstone: %+v", got)
	}
}

func TestDroppedEvictionTombstoneLetsAReplicaRefillTheKey(t *testing.T) {
	a, _ := newStore(t, Config{Eviction: LRU})
	b, _ := newStore(t, Config{Eviction: LRU})
	a.evictions = newEvictions(1)
	mustApply(t, a, set("k", "1", at(0, 1)), set("kept", "1", at(0, 1)))
	mustApply(t, b, set("k", "1", at(0, 1)), set("kept", "1", at(0, 1)))

	mustApply(t, a, evict("k", at(0, 1)))
	exchange(t, a, b)
	wantMiss(t, a, "k")
	if digests(a) == digests(b) {
		t.Fatal("a replica that missed the eviction should still differ")
	}

	mustApply(t, a, evict("other", at(0, 1)))
	exchange(t, a, b)
	wantValue(t, a, "k", "1")
	if digests(a) != digests(b) {
		t.Fatal("the replicas still differ after the tombstone was dropped")
	}
}

func heldRecord(s *Store, key string) *record {
	h := placement.KeyHash(key)
	return s.shardOf(h).entries.records[key]
}

// Any entry can miss any replica, and a budget of a few slots drops tombstones
// freely. The exchange then has to leave only differences that an eviction
// tombstone explains, and those must end by the time the victim expires.
func TestDigestsConvergeWhenEvictionTombstonesExpireOrDrop(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	cfg := Config{Eviction: LRU}
	mismatches := 0
	for range 500 {
		a, ca := newStore(t, cfg)
		b, cb := newStore(t, cfg)
		a.evictions, b.evictions = newEvictions(1+rng.Int64N(4)), newEvictions(1+rng.Int64N(4))
		var entries []Entry
		for _, e := range randomEntries(rng, cfg) {
			entries = append(entries, e)
			if rng.IntN(3) > 0 {
				mustApply(t, a, e)
			}
			if rng.IntN(3) > 0 {
				mustApply(t, b, e)
			}
		}
		exchange(t, a, b)

		for key := range 6 {
			k := fmt.Sprintf("key-%d", key)
			x, y := heldRecord(a, k), heldRecord(b, k)
			if x == y || (x != nil && y != nil && x.hash == y.hash) {
				continue
			}
			covered := func(r *record, by *Store) bool {
				return r != nil && !r.tombstone && by.evictions.covers(k, r.version)
			}
			if !covered(x, b) && !covered(y, a) {
				t.Fatalf("%q differs with no tombstone to explain it: %+v, %+v after %+v", k, x, y, entries)
			}
		}
		if digests(a) != digests(b) {
			mismatches++
		}

		ca.advance(ttl + 5*time.Millisecond)
		cb.advance(ttl + 5*time.Millisecond)
		fresh := set("fresh", "v", at(ttl+5*time.Millisecond, 1))
		mustApply(t, a, fresh)
		mustApply(t, b, fresh)
		a.Sweep()
		b.Sweep()
		exchange(t, a, b)
		if digests(a) != digests(b) {
			t.Fatalf("the replicas still differ after every victim expired, for %+v", entries)
		}
		if digests(a) == ([placement.Partitions]Digest{}) {
			t.Fatal("the replicas hold nothing, so equal digests prove nothing")
		}
	}
	if mismatches == 0 {
		t.Fatal("no schedule left a mismatch, so the test never saw a tombstone expire one")
	}
	t.Logf("%d of 500 schedules differed until their victims expired", mismatches)
}

func TestEvictionLeavesAWriteThatLandedAfterTheVictimWasPicked(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)))
	victim := s.lru.oldestUnsealed(s)
	if victim.key != "a" {
		t.Fatalf("victim %q", victim.key)
	}
	mustApply(t, s, fat("a", "newer", at(time.Millisecond, 1)))
	if _, ok := s.shardOf(victim.keyHash).evict(victim); ok {
		t.Fatal("eviction replaced a write it never saw")
	}
	wantValue(t, s, "a", pad("newer"))
}

func TestEvictionLeavesAShardSealedAfterTheVictimWasPicked(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)))
	victim := s.lru.oldestUnsealed(s)
	sh := s.shardOf(victim.keyHash)
	sealed := sh.Seal()
	if _, ok := sh.evict(victim); ok || sh.Digest() != sealed {
		t.Fatal("eviction changed a shard sealed after it picked the victim")
	}
}

func TestEvictionNeverLosesAWriteAheadOfItsTombstone(t *testing.T) {
	const hot = "hot"
	s, _ := lruTable(t, 4)
	var newestSet, hotEvictions atomic.Uint64
	var newestTombstone atomic.Uint64
	stop := make(chan struct{})
	var hotWriter, coldWriters sync.WaitGroup

	hotWriter.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Microsecond):
			}
			stamp := s.clock.Next()
			_, err := s.Apply(fat(hot, "v", version.Version{Stamp: stamp, Origin: 1}))
			if err == nil {
				newestSet.Store(uint64(stamp))
			} else if !errors.Is(err, ErrFull) {
				t.Error(err)
				return
			}
		}
	})
	for w := range 4 {
		coldWriters.Go(func() {
			for i := range 20000 {
				key := fmt.Sprintf("cold-%d-%d", w, i%8)
				evicted, err := s.Apply(fat(key, "v", version.Version{Stamp: s.clock.Next(), Origin: 2}))
				if err != nil && !errors.Is(err, ErrFull) {
					t.Error(err)
					return
				}
				for _, e := range evicted {
					if e.Key == hot {
						hotEvictions.Add(1)
						for {
							seen := newestTombstone.Load()
							if uint64(e.Version.Stamp) <= seen || newestTombstone.CompareAndSwap(seen, uint64(e.Version.Stamp)) {
								break
							}
						}
					}
				}
			}
		})
	}
	coldWriters.Wait()
	close(stop)
	hotWriter.Wait()

	if hotEvictions.Load() == 0 {
		t.Fatal("the run never evicted the hot key, so it proves nothing")
	}
	if newestTombstone.Load() < newestSet.Load() {
		wantValue(t, s, hot, pad("v"))
	}
}

func TestLRUSkipsASealedShard(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)))
	sh := shardOf(s, "a")
	sealed := sh.Seal()

	evicted, err := s.Apply(fat("c", "3", at(0, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if len(evicted) != 1 || evicted[0].Key != "b" {
		t.Fatalf("evicted %+v, want b", evicted)
	}
	if sh.Digest() != sealed {
		t.Fatal("eviction changed a sealed shard")
	}
	wantValue(t, s, "a", pad("1"))
}

func TestLRUReturnsErrFullWhenOnlyTombstonesRemain(t *testing.T) {
	s, c := lruTable(t, 2)
	for i := range 64 {
		mustApply(t, s, del(fmt.Sprintf("gone-%d", i), at(0, 1)))
	}
	evicted, err := s.Apply(fat("c", "3", at(0, 1)))
	if !errors.Is(err, ErrFull) || len(evicted) != 0 {
		t.Fatalf("evicted %+v, err %v, want ErrFull", evicted, err)
	}
	c.advance(ttl)
	mustApply(t, s, fat("c", "3", at(ttl, 1)))
}

func TestLRUKeepsItsKeysWhenAnEntryCanNeverFit(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)))
	evicted, err := s.Apply(set("huge", strings.Repeat("v", 100_000), at(0, 1)))
	if !errors.Is(err, ErrFull) || len(evicted) != 0 {
		t.Fatalf("evicted %+v, err %v, want ErrFull and no eviction", evicted, err)
	}
	wantValue(t, s, "a", pad("1"))
}

func TestLRUDropsExpiredEntriesBeforeEvicting(t *testing.T) {
	s, c := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)))
	c.advance(time.Second)
	mustApply(t, s, fat("b", "2", at(time.Second, 1)))
	c.advance(ttl - time.Second)
	evicted, err := s.Apply(fat("c", "3", at(ttl, 1)))
	if err != nil || len(evicted) != 0 {
		t.Fatalf("evicted %+v, err %v, want room from the expired key", evicted, err)
	}
	wantValue(t, s, "b", pad("2"))
}

func TestSweptKeyLeavesTheLRUOrder(t *testing.T) {
	s, c := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)))
	c.advance(time.Second)
	mustApply(t, s, fat("b", "2", at(time.Second, 1)))
	c.advance(ttl - time.Second)
	s.Sweep()
	mustApply(t, s, fat("c", "3", at(ttl, 1)))
	evicted, err := s.Apply(fat("d", "4", at(ttl, 1)))
	if err != nil || len(evicted) != 1 || evicted[0].Key != "b" {
		t.Fatalf("evicted %+v, err %v, want b", evicted, err)
	}
}

func TestLRUOrderSurvivesDeletes(t *testing.T) {
	s, _ := lruTable(t, 3)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)), fat("c", "3", at(0, 1)))
	mustApply(t, s, del("a", at(time.Millisecond, 1)), fat("d", "4", at(0, 1)))
	evicted, err := s.Apply(fat("e", "5", at(0, 1)))
	if err != nil || len(evicted) != 1 || evicted[0].Key != "b" {
		t.Fatalf("evicted %+v, err %v, want b", evicted, err)
	}
}

// pull is one direction of the exchange: compare bucket digests, list refs, and
// apply whatever dst lacks.
func pull(t testing.TB, dst, src *Store) {
	t.Helper()
	for p := range placement.Partition(placement.Partitions) {
		from, to := src.Shard(p), dst.Shard(p)
		have, offered := to.BucketDigests(), from.BucketDigests()
		for b := range Buckets {
			if have[b] == offered[b] {
				continue
			}
			mustApply(t, dst, from.Read(to.Lacks(from.Refs(b)))...)
		}
	}
}

func exchange(t testing.TB, a, b *Store) {
	t.Helper()
	pull(t, a, b)
	pull(t, b, a)
}

func TestLRUTableTakesNewKeysPastOneTableOfChurnInOneTTL(t *testing.T) {
	const room, keys = 1000, 1400
	value := strings.Repeat("v", 64)
	key := func(i int) string { return fmt.Sprintf("worker-tier/k-%07d", i) }
	s, _ := newStore(t, Config{Eviction: LRU, MaxBytes: room * entryCost(key(0), value)})
	refused := 0
	for i := range keys {
		if _, err := s.Apply(set(key(i), value, at(0, 1))); errors.Is(err, ErrFull) {
			refused++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	live := 0
	for i := range keys {
		if _, ok := s.Get(key(i)); ok {
			live++
		}
	}
	if refused != 0 {
		t.Errorf("refused %d of %d new keys with ErrFull", refused, keys)
	}
	if live < room*95/100 || live > room {
		t.Errorf("%d live entries after %d new keys, want about %d", live, keys, room)
	}
}

func TestEvictionKeepsANewerWriteTheEvictingNodeNeverSaw(t *testing.T) {
	a, ca := lruTable(t, 1)
	b, cb := lruTable(t, 1)
	v2 := fat("k", "v2", at(time.Second, 2))
	mustApply(t, a, fat("k", "v1", at(0, 1)))
	mustApply(t, b, v2)

	ca.advance(2 * time.Second)
	cb.advance(2 * time.Second)
	evicted, err := a.Apply(fat("other", "x", at(2*time.Second, 1)))
	if err != nil || len(evicted) != 1 || evicted[0].Key != "k" {
		t.Fatalf("evicted %+v, err %v, want k", evicted, err)
	}

	mustApply(t, b, evicted...)
	exchange(t, a, b)
	wantValue(t, b, "k", pad("v2"))
	wantValue(t, a, "k", pad("v2"))
}

func TestDeleteTombstoneSurvivesAnEvictionAndAFullBudget(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	s.evictions = newEvictions(1)
	older := set("k", "stale", at(0, 1))
	mustApply(t, s, del("k", at(time.Millisecond, 1)), evict("k", at(2*time.Millisecond, 1)))
	mustApply(t, s, evict("fills-the-budget", at(0, 1)))

	mustApply(t, s, older)
	wantMiss(t, s, "k")
	c.advance(ttl - time.Millisecond)
	mustApply(t, s, older)
	wantMiss(t, s, "k")
	if shardOf(s, "k").Digest() == 0 {
		t.Fatal("an eviction removed a delete tombstone before its TTL ended")
	}
	c.advance(2 * time.Millisecond)
	s.Sweep()
	if shardOf(s, "k").Digest() != 0 {
		t.Fatal("the delete tombstone outlived its TTL")
	}
}

func TestEvictingALaterWriteLeavesTheDeleteItReplaced(t *testing.T) {
	older := set("k", "before the delete", at(0, 1))
	deleted := del("k", at(time.Millisecond, 1))
	later := set("k", "after the delete", at(2*time.Millisecond, 1))
	gone := evict("k", later.Version)

	only, _ := newStore(t, Config{Eviction: LRU})
	mustApply(t, only, deleted)
	want := shardOf(only, "k").Digest()

	for _, order := range [][]Entry{
		{deleted, later, gone},
		{later, deleted, gone},
		{later, gone, deleted},
		{gone, deleted, later},
		{deleted, gone, later},
		{gone, later, deleted},
	} {
		s, _ := newStore(t, Config{Eviction: LRU})
		s.evictions = newEvictions(1)
		mustApply(t, s, order...)
		mustApply(t, s, evict("fills-the-budget", at(0, 1)))
		mustApply(t, s, older)
		wantMiss(t, s, "k")
		if got := shardOf(s, "k").Digest(); got != want {
			t.Fatalf("order %+v: digest %#x, want the delete's %#x", order, got, want)
		}
	}
}

func TestLocalEvictionLeavesTheDeleteItsVictimReplaced(t *testing.T) {
	s, _ := lruTable(t, 1)
	s.evictions = newEvictions(1)
	older := fat("k", "before the delete", at(0, 1))
	mustApply(t, s, del("k", at(time.Millisecond, 1)), fat("k", "after", at(2*time.Millisecond, 1)))
	if evicted, err := s.Apply(fat("other", "x", at(2*time.Millisecond, 1))); err != nil || len(evicted) != 1 {
		t.Fatalf("evicted %+v, err %v", evicted, err)
	}
	mustApply(t, s, evict("fills-the-budget", at(0, 1)))
	mustApply(t, s, older)
	wantMiss(t, s, "k")
	if got, want := s.used.Load(), entryCost("k", "")+entryCost("other", pad("x")); got != want {
		t.Fatalf("%d bytes used, want %d for the delete and the new key", got, want)
	}
}

func TestEvictionPutsBackNoDeleteThatHasExpired(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	later := set("k", "later", at(time.Second, 1))
	mustApply(t, s, del("k", at(0, 1)), later)
	c.advance(ttl)
	mustApply(t, s, evict("k", later.Version))
	if shardOf(s, "k").Digest() != 0 {
		t.Fatal("an eviction brought back a delete past its TTL")
	}
}

func TestRaisingAnEvictionTombstoneMakesItTheNewest(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU})
	s.evictions = newEvictions(2)
	mustApply(t, s, evict("a", at(0, 1)), evict("b", at(0, 1)), evict("a", at(time.Millisecond, 1)), evict("c", at(0, 1)))
	mustApply(t, s, set("a", "stale", at(0, 1)), set("b", "stale", at(0, 1)))
	wantMiss(t, s, "a")
	wantValue(t, s, "b", "stale")
}

func TestTableThatDoesNotEvictKeepsTheRecordAnEvictionNames(t *testing.T) {
	s, _ := newStore(t, Config{})
	mustApply(t, s, set("a", "1", at(0, 1)), del("b", at(0, 1)))
	want := digests(s)
	mustApply(t, s, evict("a", at(0, 1)), evict("b", at(0, 1)))
	wantValue(t, s, "a", "1")
	if digests(s) != want {
		t.Fatal("an eviction removed a record on a table with no tombstone to guard it")
	}
}

func TestEvictionTombstoneDoesNotCoverAKeyWithTheSameHash(t *testing.T) {
	const crafted, victim = "f62a1ed3b754c0a8", "49734ba25fb6d564"
	if placement.KeyHash(crafted) != placement.KeyHash(victim) {
		t.Fatal("these keys no longer collide, so this test proves nothing")
	}
	s, _ := newStore(t, Config{Eviction: LRU})
	mustApply(t, s, evict(crafted, at(time.Second, 1)))
	mustApply(t, s, set(crafted, "stale", at(0, 1)), set(victim, "live", at(0, 1)))
	wantMiss(t, s, crafted)
	wantValue(t, s, victim, "live")
}

func liveKeys(s *Store, keys []string) int {
	live := 0
	for _, key := range keys {
		if _, ok := s.Get(key); ok {
			live++
		}
	}
	return live
}

func TestLRUTableOfEntriesThatBeatADeleteStillTakesNewKeys(t *testing.T) {
	const room = 5000
	key := func(i int) string { return fmt.Sprintf("acct-%05d", i) }
	s, _ := newStore(t, Config{Eviction: LRU, MaxBytes: room * entryCost(key(0), "")})
	var keys []string
	for i := 0; ; i++ {
		keys = append(keys, key(i))
		mustApply(t, s, del(key(i), at(0, 1)))
		evicted, err := s.Apply(set(key(i), "", at(time.Millisecond, 1)))
		if err != nil {
			t.Fatalf("key %d: %d evictions and %v, with %d live keys left", i, len(evicted), err, liveKeys(s, keys))
		}
		if len(evicted) > 0 {
			if len(evicted) > 2 {
				t.Errorf("key %d took %d evictions, want the two that make its room", i, len(evicted))
			}
			break
		}
	}
	if got, want := liveKeys(s, keys), len(keys)-2; got != want {
		t.Fatalf("%d live keys, want %d", got, want)
	}
}

func TestLRUEvictsNothingForAWriteEvictionCannotSave(t *testing.T) {
	s, _ := lruTable(t, 4)
	keys := []string{"a", "b", "c", "d"}
	for _, key := range keys {
		mustApply(t, s, fat(key, "1", at(0, 1)))
	}
	for i := range 40 {
		mustApply(t, s, del(fmt.Sprintf("gone-%d", i), at(0, 1)))
	}
	for used := s.used.Load(); used < 5*entryCost("a", pad("1")); used = s.used.Load() {
		mustApply(t, s, del(fmt.Sprintf("gone-%d", used), at(0, 1)))
	}
	evicted, err := s.Apply(fat("e", "5", at(0, 1)))
	if !errors.Is(err, ErrFull) || len(evicted) != 0 {
		t.Fatalf("%d evictions, err %v, want ErrFull and none", len(evicted), err)
	}
	if got := liveKeys(s, keys); got != len(keys) {
		t.Fatalf("%d of %d keys left after a refused write", got, len(keys))
	}
}

func TestLRUEvictsNothingWhenSealedShardsHoldTheRoomItNeeds(t *testing.T) {
	s, _ := lruTable(t, 3)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)))
	small := set("c", "3", at(0, 1))
	mustApply(t, s, small)
	shardOf(s, "a").Seal()
	shardOf(s, "b").Seal()
	evicted, err := s.Apply(set("huge", pad(pad("v")), at(0, 1)))
	if !errors.Is(err, ErrFull) || len(evicted) != 0 {
		t.Fatalf("evicted %+v, err %v, want ErrFull and none", evicted, err)
	}
	wantValue(t, s, "c", "3")

	shardOf(s, "a").Unseal()
	shardOf(s, "b").Unseal()
	if _, err := s.Apply(set("huge", pad(pad("v")), at(0, 1))); err != nil {
		t.Fatalf("after Unseal: %v", err)
	}
	wantValue(t, s, "huge", pad(pad("v")))
}

// A replica that missed the delete still holds the value from before it. The new
// owner must refuse that value after eviction takes the live entry and a full
// budget takes the marker, even though the node that took the delete has left.
func TestDeleteUnderALiveEntrySurvivesAHandoff(t *testing.T) {
	before := set("k", "before the delete", at(0, 1))
	deleted := del("k", at(time.Millisecond, 1))
	after := set("k", "after the delete", at(2*time.Millisecond, 1))
	for name, heldAlready := range map[string]bool{
		"owner holds nothing":       false,
		"owner holds the new value": true,
	} {
		t.Run(name, func(t *testing.T) {
			leaving, _ := newStore(t, Config{Eviction: LRU})
			mustApply(t, leaving, deleted, after)
			stale, _ := newStore(t, Config{Eviction: LRU})
			mustApply(t, stale, before)
			owner, _ := newStore(t, Config{Eviction: LRU})
			owner.evictions = newEvictions(1)
			if heldAlready {
				mustApply(t, owner, after)
			}

			pull(t, owner, leaving)
			wantValue(t, owner, "k", "after the delete")
			if digests(owner) != digests(leaving) {
				t.Fatal("the handoff left the two nodes with different digests")
			}

			mustApply(t, owner, evict("k", after.Version), evict("fills-the-budget", at(0, 1)))
			pull(t, owner, stale)
			wantMiss(t, owner, "k")
		})
	}
}

func TestDeleteUnderAnEntrySpreadsByAntiEntropyAlone(t *testing.T) {
	deleted := del("k", at(time.Millisecond, 1))
	after := set("k", "after the delete", at(2*time.Millisecond, 1))
	a, _ := newStore(t, Config{Eviction: LRU})
	b, _ := newStore(t, Config{Eviction: LRU})
	c, _ := newStore(t, Config{Eviction: LRU})
	mustApply(t, a, after, deleted)
	mustApply(t, b, after)
	mustApply(t, c, after)
	exchange(t, a, b)
	exchange(t, b, c)
	if digests(a) != digests(c) {
		t.Fatal("the delete did not reach the replica that never saw it")
	}
	mustApply(t, c, evict("k", after.Version))
	wantMiss(t, c, "k")
	if shardOf(c, "k").Digest() == 0 {
		t.Fatal("evicting the entry did not put the delete back")
	}
}

func TestDeleteUnderAnEntryExpiresOnItsOwnTTL(t *testing.T) {
	deleted, after := del("k", at(0, 1)), set("k", "after", at(time.Second, 1))
	for _, order := range [][]Entry{{deleted, after}, {after, deleted}} {
		s, c := newStore(t, Config{Eviction: LRU})
		mustApply(t, s, order...)
		alone, _ := newStoreAt(t, Config{Eviction: LRU}, start+ttl.Milliseconds())
		mustApply(t, alone, after)

		c.advance(ttl)
		if !s.Sweep() {
			t.Fatal("the sweep removed nothing")
		}
		if got, want := shardOf(s, "k").Digest(), shardOf(alone, "k").Digest(); got != want {
			t.Fatalf("digest %#x after the delete expired, want the entry's %#x", got, want)
		}
		if got, want := s.used.Load(), entryCost("k", "after"); got != want {
			t.Fatalf("%d bytes used after the delete expired, want %d", got, want)
		}
		wantValue(t, s, "k", "after")
	}
}

func TestSweepThatFindsAnotherExpiryStillNotesADeleteUnderAnEntry(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	mustApply(t, s, set("first", "v", at(0, 1)), del("k", at(time.Second, 1)), set("k", "after", at(2*time.Second, 1)))
	c.advance(ttl)
	s.Sweep()
	wantMiss(t, s, "first")
	c.advance(time.Second)
	if !s.Sweep() {
		t.Fatal("the sweep did not come back for the delete")
	}
	if got, want := s.used.Load(), entryCost("k", "after"); got != want {
		t.Fatalf("%d bytes used, want %d", got, want)
	}
}

func TestSweepPassesOverADeleteUnderAnEntryInASealedShard(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	mustApply(t, s, del("k", at(0, 1)), set("k", "after", at(time.Second, 1)))
	sh := shardOf(s, "k")
	sealed := sh.Seal()
	c.advance(ttl)
	s.Sweep()
	if sh.Digest() != sealed {
		t.Fatal("a sweep changed a sealed shard")
	}
}

func TestReadListsEachEntryAboveTheDeleteUnderIt(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU})
	keys := sameShardKeys(s, 64)
	hashes := make([]uint64, len(keys))
	for i, key := range keys {
		hashes[i] = placement.KeyHash(key)
		mustApply(t, s, del(key, at(0, 1)), set(key, "after", at(time.Second, 1)))
	}
	slices.Sort(keys)
	got := shardOf(s, keys[0]).Read(hashes)
	if len(got) != 2*len(keys) {
		t.Fatalf("Read returned %d entries for %d keys", len(got), len(keys))
	}
	for i, key := range keys {
		if live, deleted := got[2*i], got[2*i+1]; live.Key != key || live.Kind != Write || deleted.Key != key || deleted.Kind != Delete {
			t.Fatalf("entries %d and %d are %+v and %+v, want %q and its delete", 2*i, 2*i+1, live, deleted, key)
		}
	}
}

func TestNewerDeleteReplacesTheDeleteUnderAnEntry(t *testing.T) {
	first, second := del("k", at(0, 1)), del("k", at(time.Millisecond, 1))
	after := set("k", "after", at(time.Second, 1))
	for _, order := range [][]Entry{{first, after, second}, {second, after, first}} {
		s, _ := newStore(t, Config{Eviction: LRU})
		mustApply(t, s, order...)
		mustApply(t, s, evict("k", after.Version))
		only, _ := newStore(t, Config{Eviction: LRU})
		mustApply(t, only, second)
		if digests(s) != digests(only) {
			t.Fatalf("order %+v did not leave the newer delete", order)
		}
	}
}

func TestDeleteAboveAnEntryReturnsTheDeleteUnderIt(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU})
	mustApply(t, s, del("k", at(0, 1)), set("k", "after", at(time.Second, 1)), del("k", at(2*time.Second, 1)))
	only, _ := newStore(t, Config{Eviction: LRU})
	mustApply(t, only, del("k", at(2*time.Second, 1)))
	if digests(s) != digests(only) {
		t.Fatal("the older delete stayed under a delete")
	}
	if got, want := s.used.Load(), entryCost("k", ""); got != want {
		t.Fatalf("%d bytes used, want %d", got, want)
	}
}

func TestTableThatDoesNotEvictKeepsNoDeleteUnderAnEntry(t *testing.T) {
	s, _ := newStore(t, Config{})
	after := set("k", "after", at(time.Second, 1))
	mustApply(t, s, del("k", at(0, 1)), after)
	alone, _ := newStore(t, Config{})
	mustApply(t, alone, after)
	if digests(s) != digests(alone) {
		t.Fatal("a table that does not evict digests a delete that nothing can bring back")
	}
	if got, want := s.used.Load(), entryCost("k", "after"); got != want {
		t.Fatalf("%d bytes used, want %d", got, want)
	}
}

// sameShardKeys returns n keys that all land in one shard, so a test can move that
// shard's maps past the size a rebuild needs.
func sameShardKeys(s *Store, n int) []string {
	want := shardOf(s, "acct-0")
	keys := make([]string, 0, n)
	for i := 0; len(keys) < n; i++ {
		if key := fmt.Sprintf("acct-%d", i); shardOf(s, key) == want {
			keys = append(keys, key)
		}
	}
	return keys
}

func TestShardKeepsEveryEntryWhenItsMapIsRebuilt(t *testing.T) {
	s, c := newStore(t, Config{Eviction: LRU})
	keys := sameShardKeys(s, 4*minRebuild)
	keep, expire := keys[:minRebuild], keys[minRebuild:]
	mustApply(t, s, del(keep[0], at(0, 1)))
	for _, key := range expire {
		mustApply(t, s, set(key, "short", at(0, 1)))
	}
	for _, key := range keep {
		mustApply(t, s, set(key, "long", at(time.Second, 1)))
	}
	want, _ := newStoreAt(t, Config{Eviction: LRU}, start+ttl.Milliseconds())
	for _, key := range keep {
		mustApply(t, want, set(key, "long", at(time.Second, 1)))
	}

	c.advance(ttl)
	if !s.Sweep() {
		t.Fatal("the sweep removed nothing")
	}
	for _, key := range expire {
		wantMiss(t, s, key)
	}
	for _, key := range keep {
		wantValue(t, s, key, "long")
	}
	if digests(s) != digests(want) {
		t.Fatal("a rebuild changed what the shard holds")
	}
	for _, key := range keep {
		mustApply(t, s, evict(key, at(time.Second, 1)))
		wantMiss(t, s, key)
	}
	if got := s.used.Load(); got != 0 {
		t.Fatalf("%d bytes used after every entry left", got)
	}
}

func TestSealingTwiceCountsAShardsBytesOnce(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "2", at(0, 1)))
	live := s.lru.evictable()
	sh := shardOf(s, "a")
	sh.Seal()
	sh.Seal()
	if got, want := s.lru.evictable(), live-entryCost("a", pad("1")); got != want {
		t.Fatalf("%d bytes evictable while sealed, want %d", got, want)
	}
	sh.Unseal()
	sh.Unseal()
	if got := s.lru.evictable(); got != live {
		t.Fatalf("%d bytes evictable after Unseal, want %d", got, live)
	}
}

// Every byte the table charges belongs to an entry a peer can see, and eviction can
// reach every live byte, whatever order writes, deletes, and evictions came in.
func TestChargesMatchWhatTheStoreHolds(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	cfg := Config{Eviction: LRU}
	for range 300 {
		s, c := newStore(t, cfg)
		mustApply(t, s, randomEntries(rng, cfg)...)
		if rng.IntN(2) == 0 {
			c.advance(ttl + time.Duration(rng.IntN(5))*time.Millisecond)
			s.Sweep()
		}
		var charged, live int64
		for _, held := range contents(s) {
			for _, e := range held {
				cost := newRecord(e).cost()
				charged += cost
				if e.Kind == Write {
					live += cost
				}
			}
		}
		if got := s.used.Load(); got != charged {
			t.Fatalf("%d bytes used, the store holds %d", got, charged)
		}
		if got := s.lru.evictable(); got != live {
			t.Fatalf("%d bytes evictable, the store holds %d live", got, live)
		}
		for p := range placement.Partition(placement.Partitions) {
			s.Shard(p).Seal()
		}
		if got := s.lru.evictable(); got != 0 {
			t.Fatalf("%d bytes evictable with every shard sealed", got)
		}
		for p := range placement.Partition(placement.Partitions) {
			s.Shard(p).Unseal()
		}
		if got := s.lru.evictable(); got != live {
			t.Fatalf("%d bytes evictable after Unseal, the store holds %d live", got, live)
		}
	}
}

func TestLRUEvictsToAnExactFit(t *testing.T) {
	s, _ := newStore(t, Config{Eviction: LRU, MaxBytes: entryCost("a", "1")})
	mustApply(t, s, set("a", "1", at(0, 1)))
	evicted, err := s.Apply(set("b", "2", at(0, 1)))
	if err != nil || len(evicted) != 1 {
		t.Fatalf("evicted %+v, err %v", evicted, err)
	}
	wantValue(t, s, "b", "2")
}

func TestIndexRebuildsAtMostOncePerHalving(t *testing.T) {
	const records = 4096
	var x index
	keys := make([]string, records)
	for i := range keys {
		keys[i] = fmt.Sprintf("acct-%d", i)
		x.put(newRecord(set(keys[i], "v", at(0, 1))))
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for _, key := range keys {
		x.remove(key)
	}
	runtime.ReadMemStats(&after)
	if got := after.Mallocs - before.Mallocs; got > records/8 {
		t.Fatalf("%d allocations to empty an index of %d records", got, records)
	}
	if len(x.records) != 0 {
		t.Fatalf("%d records left", len(x.records))
	}
}

func always() bool { return true }

func TestFreeEmptiesAShardAndReturnsItsBudget(t *testing.T) {
	s, _ := lruTable(t, 4)
	mustApply(t, s, fat("a", "1", at(0, 1)), del("a", at(time.Millisecond, 1)), fat("a", "2", at(2*time.Millisecond, 1)))
	sh := shardOf(s, "a")
	before := s.used.Load()
	if before == 0 || sh.Empty() {
		t.Fatal("shard holds nothing to free")
	}
	sh.Seal()
	sh.Free()
	if !sh.Empty() || sh.Digest() != 0 || s.used.Load() != 0 {
		t.Fatalf("freed shard: empty %v, digest %x, used %d", sh.Empty(), sh.Digest(), s.used.Load())
	}
	mustApply(t, s, fat("a", "3", at(3*time.Millisecond, 1)))
	if s.lru.evictable() != s.used.Load() {
		t.Fatalf("LRU counts %d evictable of %d used after a free", s.lru.evictable(), s.used.Load())
	}
}

func TestFreeLeavesAnUnsealedShardAlone(t *testing.T) {
	s, _ := newStore(t, Config{TTL: time.Minute})
	mustApply(t, s, set("a", "1", at(0, 1)))
	shardOf(s, "a").Free()
	wantValue(t, s, "a", "1")
}

func TestCompareRefusesASealAndAFailedAdmit(t *testing.T) {
	s, _ := newStore(t, Config{TTL: time.Minute})
	mustApply(t, s, set("a", "1", at(0, 1)))
	sh := shardOf(s, "a")
	digest := sh.Digest()
	if _, err := sh.Compare(func() bool { return false }, digest); !errors.Is(err, ErrSealed) {
		t.Fatalf("compare with a failed admit: %v", err)
	}
	c, err := sh.Compare(always, digest)
	if err != nil || !c.Same {
		t.Fatalf("compare of equal digests: %+v, %v", c, err)
	}
	sh.Seal()
	if _, err := sh.Compare(always, digest); !errors.Is(err, ErrSealed) {
		t.Fatalf("compare on a sealed shard: %v", err)
	}
}

func TestReceiveRefusesAtAGenerationAFreeEnded(t *testing.T) {
	s, _ := newStore(t, Config{TTL: time.Minute})
	mustApply(t, s, set("a", "1", at(0, 1)))
	sh := shardOf(s, "a")
	c, err := sh.Compare(always, 0)
	if err != nil {
		t.Fatal(err)
	}
	sh.Seal()
	sh.Free()
	part := placement.PartitionOf(placement.KeyHash("a"))
	if _, err := s.Receive(part, always, c.Held, nil); !errors.Is(err, ErrFreed) {
		t.Fatalf("an empty confirmation after a free: %v", err)
	}
	if _, err := s.Receive(part, always, AnyGeneration, []Entry{set("a", "2", at(time.Millisecond, 1))}); err != nil {
		t.Fatalf("a write after a free: %v", err)
	}
}

func TestReceiveChecksAdmitAndTheSealBeforeItMerges(t *testing.T) {
	s, _ := newStore(t, Config{TTL: time.Minute})
	part := placement.PartitionOf(placement.KeyHash("a"))
	entry := []Entry{set("a", "1", at(0, 1))}
	if _, err := s.Receive(part, func() bool { return false }, AnyGeneration, entry); !errors.Is(err, ErrSealed) {
		t.Fatalf("a failed admit: %v", err)
	}
	wantMiss(t, s, "a")
	shardOf(s, "a").Seal()
	if _, err := s.Receive(part, always, AnyGeneration, entry); !errors.Is(err, ErrSealed) {
		t.Fatalf("a sealed shard: %v", err)
	}
	shardOf(s, "a").Unseal()
	wantMiss(t, s, "a")
}

func TestReceiveLandsTheRestOfABatchPastAStampItRefuses(t *testing.T) {
	s, _ := newStore(t, Config{TTL: time.Minute})
	part := placement.PartitionOf(placement.KeyHash("a"))
	batch := []Entry{set("a", "ahead", at(10*version.MaxAhead, 1)), del("a", at(0, 1))}
	if _, err := s.Receive(part, always, AnyGeneration, batch); !errors.Is(err, ErrAhead) {
		t.Fatalf("a stamp too far ahead: %v", err)
	}
	if _, deleted := s.Held("a"); deleted != at(0, 1) {
		t.Fatalf("the rest of the batch did not land: %+v", deleted)
	}
}

func TestReceiveEvictsToFitAndReturnsTheEviction(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)), fat("b", "1", at(1, 1)))
	part := placement.PartitionOf(placement.KeyHash("c"))
	evicted, err := s.Receive(part, always, AnyGeneration, []Entry{fat("c", "1", at(2, 1))})
	if err != nil || len(evicted) != 1 || evicted[0].Key != "a" {
		t.Fatalf("evicted %+v, err %v", evicted, err)
	}
	wantValue(t, s, "c", pad("1"))
}

func TestReceiveAppliesAnEvictionOnTheWritePath(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, fat("a", "1", at(0, 1)))
	part := placement.PartitionOf(placement.KeyHash("a"))
	if _, err := s.Receive(part, always, AnyGeneration, []Entry{evict("a", at(0, 1))}); err != nil {
		t.Fatal(err)
	}
	wantMiss(t, s, "a")
}

func TestHeldReportsADeleteUnderALiveEntryAndLeavesLRUOrderAlone(t *testing.T) {
	s, _ := lruTable(t, 2)
	mustApply(t, s, del("a", at(0, 1)), fat("a", "1", at(1, 1)), fat("b", "1", at(2, 1)))
	newest, deleted := s.Held("a")
	if newest != at(1, 1) || deleted != at(0, 1) {
		t.Fatalf("held %+v and delete %+v", newest, deleted)
	}
	mustApply(t, s, fat("c", "1", at(3, 1)))
	wantMiss(t, s, "a")
}
