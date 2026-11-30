package store

import (
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"
)

const (
	mib = int64(1) << 20

	// heapFactor is the most live heap a table holds per byte of MaxBytes, past its
	// tombstones and fixed cost. Go rounds a 32,769-byte value up to 40,960, so entry
	// sizes reach it. docs/design.md quotes it.
	heapFactor = 1.25
	// exactFactor is the same for values that fill their allocator size class.
	exactFactor = 1.05
	// emptyHeap is a table's 1024 shards. fixedHeap adds what their maps cost once each
	// holds a few entries, which is 250 to 500 bytes whatever the entries weigh.
	emptyHeap = 640_000
	fixedHeap = 1_100_000
	turnovers = 4
)

// heapCase fills one table to MaxBytes, then writes turnovers tables' worth of new
// keys through it.
type heapCase struct {
	name     string
	maxBytes int64
	eviction Eviction
	key      int
	value    int
	factor   float64
	// churnValue is the value size during churn, if that differs from value.
	churnValue int
	// overDeletes makes every write beat a delete of its key.
	overDeletes bool
	// emptied lets every entry expire after the churn.
	emptied bool
}

func (c heapCase) evictionBudget() int64 {
	if c.eviction == TTLOnly {
		return 0
	}
	return max(c.maxBytes/evictionShare, minEvictions*evictionBytes)
}

// bound is the design's limit on live heap. Delete tombstones can pass MaxBytes, so
// it follows the bytes the table charged when that is more.
func (c heapCase) bound(used int64) float64 {
	return c.factor*float64(max(c.maxBytes, used)) + float64(c.evictionBudget()+fixedHeap)
}

type heapResult struct {
	entries, used         int64
	empty, fresh, churned int64
	peak                  int64
}

func (c heapCase) run(t *testing.T) heapResult {
	base := heapInUse()
	s, clock := newStore(t, Config{MaxBytes: c.maxBytes, Eviction: c.eviction})
	r := heapResult{empty: int64(heapInUse() - base)}
	next, value := 0, c.value
	stamp := time.Duration(0)
	write := func() (full bool) {
		key := fmt.Sprintf("%0*d", c.key, next)
		next++
		if c.overDeletes {
			mustApply(t, s, del(key, at(stamp, 1)))
		}
		evicted, err := s.Apply(Entry{Key: key, Value: make([]byte, value), Version: at(stamp+time.Millisecond, 1)})
		if err != nil && !errors.Is(err, ErrFull) {
			t.Fatal(err)
		}
		return err != nil || len(evicted) > 0
	}
	for !write() {
	}
	r.entries = int64(next)
	r.fresh = int64(heapInUse() - base)

	if c.churnValue != 0 {
		value = c.churnValue
	}
	var m runtime.MemStats
	for i := range r.entries * turnovers {
		if full := write(); c.eviction == TTLOnly && full {
			clock.advance(ttl)
			stamp += ttl
			s.Sweep()
		}
		if i%(r.entries/64+1) == 0 {
			runtime.ReadMemStats(&m)
			r.peak = max(r.peak, int64(m.HeapInuse))
		}
	}
	if c.emptied {
		clock.advance(2 * ttl)
		s.Sweep()
	}
	r.churned = int64(heapInUse() - base)
	r.used = s.used.Load()
	runtime.KeepAlive(s)
	return r
}

func heapCases() []heapCase {
	cases := []heapCase{
		{name: "lru-16MiB-64B", maxBytes: 16 * mib, eviction: LRU, key: 20, value: 64, factor: exactFactor},
		{name: "lru-30MB-64B", maxBytes: 30_000_000, eviction: LRU, key: 20, value: 64, factor: exactFactor},
		{name: "lru-4MiB-64B", maxBytes: 4 * mib, eviction: LRU, key: 20, value: 64, factor: exactFactor},
		{name: "lru-16MiB-4KiB", maxBytes: 16 * mib, eviction: LRU, key: 20, value: 4096, factor: exactFactor},
		{name: "lru-256MiB-64B", maxBytes: 256 * mib, eviction: LRU, key: 20, value: 64, factor: exactFactor},
		{name: "ttl-16MiB-64B", maxBytes: 16 * mib, eviction: TTLOnly, key: 20, value: 64, factor: exactFactor},
		{name: "ttl-16MiB-4KiB", maxBytes: 16 * mib, eviction: TTLOnly, key: 20, value: 4096, factor: exactFactor},
		{name: "lru-values-grow-0B-to-4KiB", maxBytes: 16 * mib, eviction: LRU, key: 20, churnValue: 4096, factor: exactFactor},
		{name: "lru-entries-over-deletes", maxBytes: 16 * mib, eviction: LRU, key: 20, value: 64, overDeletes: true, factor: exactFactor},
		{name: "lru-emptied", maxBytes: 16 * mib, eviction: LRU, key: 20, value: 64, emptied: true, factor: 0.05},
	}
	for _, value := range []int{0, 1, 8, 9, 17, 33, 65, 129, 257, 513, 1024, 1025, 2049, 4097, 8193, 16385, 32768, 32769, 40961, 65537, 262145, 1 << 20} {
		cases = append(cases, heapCase{name: fmt.Sprintf("lru-16MiB-%dB", value), maxBytes: 16 * mib, eviction: LRU, key: 20, value: value, factor: heapFactor})
	}
	for _, key := range []int{8, 33, 129} {
		cases = append(cases, heapCase{name: fmt.Sprintf("lru-16MiB-%dB-keys", key), maxBytes: 16 * mib, eviction: LRU, key: key, value: 64, factor: heapFactor})
	}
	// A small table of tiny values fills every shard's map, then large values leave
	// the maps nearly empty and too small to rebuild. These were the worst of 336
	// shapes across table, key, and value sizes.
	for _, maxBytes := range []int64{1 * mib, 2 * mib, 3 * mib, 4 * mib} {
		cases = append(cases, heapCase{name: fmt.Sprintf("lru-%dMiB-values-grow-1B-to-32769B", maxBytes/mib), maxBytes: maxBytes, eviction: LRU, key: 17, value: 1, churnValue: 32769, factor: heapFactor})
	}
	return cases
}

// To rerun what docs/design.md quotes:
//
//	go test ./internal/store -run TestHeapStaysInsideTheDocumentedBound -v
func TestHeapStaysInsideTheDocumentedBound(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates large tables")
	}
	for _, c := range heapCases() {
		t.Run(c.name, func(t *testing.T) {
			r := c.run(t)
			if r.empty > emptyHeap {
				t.Errorf("an empty table holds %d bytes, want at most %d", r.empty, emptyHeap)
			}
			bound := c.bound(r.used)
			over := func(heap int64) float64 {
				return float64(heap-r.empty-c.evictionBudget()) / float64(max(c.maxBytes, r.used))
			}
			t.Logf("%d entries, %.2f MB fresh, %.2f MB after churn, %.2f MB charged, %.2f of bound, %.3f per byte, peak %.2f of live",
				r.entries, float64(r.fresh)/1e6, float64(r.churned)/1e6, float64(r.used)/1e6, float64(r.churned)/bound, over(r.churned), float64(r.peak)/float64(r.churned))
			for name, heap := range map[string]int64{"fresh": r.fresh, "after churn": r.churned} {
				if name == "fresh" && c.emptied {
					continue
				}
				if float64(heap) > bound {
					t.Errorf("%s: %d bytes on the heap, bound %.0f", name, heap, bound)
				}
			}
		})
	}
}
