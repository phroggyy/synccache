package store

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strconv"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/version"
)

const (
	benchKeys  = 1 << 18
	valueBytes = 64
)

func benchKey(i int) string { return fmt.Sprintf("worker-tier/k-%07d", i) } // 20 bytes

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// heapPerEntry applies n distinct entries and returns the heap they hold, with the
// empty store's fixed cost left out.
func heapPerEntry(t testing.TB, cfg Config, n int, makeEntry func(key string, v version.Version) Entry) float64 {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = benchKey(i)
	}
	s, _ := newStore(t, cfg)
	before := heapInUse()
	v := at(0, 1)
	for _, key := range keys {
		e := makeEntry(string([]byte(key)), v)
		mustApply(t, s, e)
	}
	after := heapInUse()
	runtime.KeepAlive(s)
	runtime.KeepAlive(keys)
	return float64(after-before) / float64(n)
}

func liveEntry(key string, v version.Version) Entry {
	return Entry{Key: key, Value: make([]byte, valueBytes), Version: v}
}

func deadEntry(key string, v version.Version) Entry {
	return Entry{Key: key, Version: v, Kind: Delete}
}

func TestBytesPerEntryStayUnderThePlanLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a large table")
	}
	const limit = 400
	for name, cfg := range map[string]Config{"TTL-only": {}, "LRU": {Eviction: LRU}} {
		got := heapPerEntry(t, cfg, benchKeys, liveEntry)
		t.Logf("%s: %.0f bytes per entry", name, got)
		if got >= limit {
			t.Errorf("%s: %.0f bytes per 64-byte entry, limit %d", name, got, limit)
		}
	}
}

func TestChargeTracksHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a large table")
	}
	for name, makeEntry := range map[string]func(string, version.Version) Entry{"entry": liveEntry, "tombstone": deadEntry} {
		cfg := Config{Eviction: LRU}
		got := heapPerEntry(t, cfg, benchKeys, makeEntry)
		charged := float64(newRecord(makeEntry(benchKey(0), at(0, 1))).cost())
		t.Logf("%s: heap %.0f bytes, charged %.0f", name, got, charged)
		if charged < got*0.75 || charged > got*1.25 {
			t.Errorf("%s: charged %.0f bytes for %.0f on the heap", name, charged, got)
		}
	}
}

func TestEvictionBudgetHoldsOnTheHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a large table")
	}
	const turnovers = 20
	for _, slots := range []int{minEvictions, 1462, 1800, 3000, 20_000, 100_000, 233_000} {
		before := heapInUse()
		ev := newEvictions(int64(slots))
		for i := range turnovers * slots {
			ev.add(strconv.Itoa(i), at(0, 1))
		}
		after := heapInUse()
		runtime.KeepAlive(ev)
		got := float64(after-before) / float64(slots)
		t.Logf("%d slots: %.0f bytes each, %d held", slots, got, len(ev.latest))
		if got > evictionBytes {
			t.Errorf("%d slots: %.0f bytes each, budget %d", slots, got, evictionBytes)
		}
		if len(ev.latest) != slots {
			t.Errorf("%d slots hold %d tombstones", slots, len(ev.latest))
		}
	}
}

func filled(b *testing.B, cfg Config) (*Store, []string) {
	s, _ := newStore(b, cfg)
	keys := make([]string, benchKeys)
	for i := range keys {
		keys[i] = benchKey(i)
		mustApply(b, s, set(keys[i], string(make([]byte, valueBytes)), at(0, 1)))
	}
	debug.FreeOSMemory()
	return s, keys
}

func BenchmarkGet(b *testing.B) {
	for name, cfg := range map[string]Config{"ttl": {}, "lru": {Eviction: LRU}} {
		b.Run(name, func(b *testing.B) {
			s, keys := filled(b, cfg)
			b.ResetTimer()
			i := 0
			for b.Loop() {
				if _, ok := s.Get(keys[i&(benchKeys-1)]); !ok {
					b.Fatal("miss")
				}
				i += 7919
			}
		})
		b.Run(name+"-parallel", func(b *testing.B) {
			s, keys := filled(b, cfg)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if _, ok := s.Get(keys[i&(benchKeys-1)]); !ok {
						b.Fatal("miss")
					}
					i += 7919
				}
			})
		})
	}
}

// BenchmarkApply overwrites with a new Version each time, so every iteration takes
// the winning path and none is an idempotent no-op.
func BenchmarkApply(b *testing.B) {
	merge := func(a, b []byte) []byte { return b }
	for name, cfg := range map[string]Config{"ttl": {}, "lru": {Eviction: LRU}, "merge": {Merge: merge}} {
		b.Run(name, func(b *testing.B) {
			s, keys := filled(b, cfg)
			value := make([]byte, valueBytes)
			writer := version.NewClock(func() time.Time { return time.UnixMilli(start) })
			applied := 0
			b.ResetTimer()
			i := 0
			for b.Loop() {
				e := Entry{Key: keys[i&(benchKeys-1)], Value: value, Version: version.Version{Stamp: writer.Next(), Origin: 1}}
				if _, err := s.Apply(e); err != nil {
					b.Fatal(err)
				}
				applied++
				i += 7919
			}
			b.StopTimer()
			if digests(s) == ([1024]Digest{}) || applied == 0 {
				b.Fatal("nothing was applied")
			}
		})
	}
}

// BenchmarkEvict is a new key on a full LRU table, including the evictions it
// causes.
func BenchmarkEvict(b *testing.B) {
	s, c := newStore(b, Config{Eviction: LRU, MaxBytes: 1 << 24})
	value := make([]byte, 1024)
	writer := version.NewClock(c.now)
	evictions, i := 0, 0
	for b.Loop() {
		evicted, err := s.Apply(Entry{Key: benchKey(i), Value: value, Version: version.Version{Stamp: writer.Next(), Origin: 1}})
		if err != nil {
			b.Fatal(err)
		}
		evictions += len(evicted)
		i++
	}
	b.ReportMetric(float64(evictions)/float64(b.N), "evictions/op")
	if evictions == 0 {
		b.Fatal("nothing was evicted")
	}
}

// BenchmarkRefs is what the exchange pays to list a shard: one differing bucket, and
// all 64 when the receiver is empty.
func BenchmarkRefs(b *testing.B) {
	all := make([]int, Buckets)
	for i := range all {
		all[i] = i
	}
	for _, perShard := range []int{128, 1024, 4096} {
		s, _ := newStore(b, Config{})
		for i := range perShard * placement.Partitions {
			mustApply(b, s, set(benchKey(i), string(make([]byte, valueBytes)), at(0, 1)))
		}
		for name, buckets := range map[string][]int{"one-bucket": all[:1], "whole-shard": all} {
			b.Run(fmt.Sprintf("%s/%d-per-shard", name, perShard), func(b *testing.B) {
				listed, i := 0, 0
				for b.Loop() {
					listed += len(s.Shard(placement.Partition(i % placement.Partitions)).Refs(buckets...))
					i += 7
				}
				if listed == 0 {
					b.Fatal("nothing was listed")
				}
			})
		}
	}
}

// BenchmarkSweep is one scan of a full table that has nothing to remove yet, which
// is what a table pays each time its oldest record expires.
func BenchmarkSweep(b *testing.B) {
	s, keys := filled(b, Config{})
	mustApply(b, s, set(keys[0], "old", at(-ttl+time.Second, 1)))
	now := s.nowMilli()
	b.ResetTimer()
	for b.Loop() {
		for i := range s.shards {
			s.shards[i].sweep(now)
		}
	}
}

// BenchmarkReceive is one chunk of a handoff, which holds the shard lock for all of it.
func BenchmarkReceive(b *testing.B) {
	for _, n := range []int{128, 1024} {
		b.Run(fmt.Sprintf("%d-entries", n), func(b *testing.B) {
			s, _ := newStore(b, Config{TTL: time.Hour})
			var part placement.Partition
			var chunk []Entry
			for i := 0; len(chunk) < n; i++ {
				key := fmt.Sprintf("key-%d", i)
				if placement.PartitionOf(placement.KeyHash(key)) == part {
					chunk = append(chunk, set(key, "value", at(0, 1)))
				}
			}
			for b.Loop() {
				if _, err := s.Receive(part, always, AnyGeneration, chunk); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
