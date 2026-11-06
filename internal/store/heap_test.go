package store

import (
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"
)

const (
	kib = int64(1) << 10
	mib = int64(1) << 20
)

// heapRun is one table filled to MaxBytes and then turned over.
type heapRun struct {
	maxBytes int64
	value    int
	eviction Eviction
}

func (c heapRun) String() string {
	mode := "lru"
	if c.eviction == TTLOnly {
		mode = "ttl"
	}
	return fmt.Sprintf("%s/%dB-table/%dB-values", mode, c.maxBytes, c.value)
}

// bound is the most live heap the design promises for a table.
func (c heapRun) bound() int64 {
	if c.eviction == TTLOnly {
		return c.maxBytes + fixedHeap
	}
	return c.maxBytes + max(c.maxBytes/evictionShare, minEvictions*evictionBytes) + fixedHeap
}

type heapResult struct {
	entries, used         int64
	empty, fresh, churned int64
	peak                  uint64
}

const (
	churnTurnovers = 4
	fixedHeap      = 1_100_000
)

func heapKey(i int) string { return fmt.Sprintf("worker-tier/k-%07d", i) }

func runHeap(t *testing.T, c heapRun) heapResult {
	base := heapInUse()
	s, clock := newStore(t, Config{MaxBytes: c.maxBytes, Eviction: c.eviction})
	r := heapResult{empty: int64(heapInUse() - base)}
	next := 0
	stamp := time.Duration(0)
	write := func() (full bool) {
		evicted, err := s.Apply(Entry{Key: heapKey(next), Value: make([]byte, c.value), Version: at(stamp, 1)})
		if err != nil && !errors.Is(err, ErrFull) {
			t.Fatal(err)
		}
		if err == nil {
			next++
		}
		return err != nil || len(evicted) > 0
	}
	for !write() {
	}
	r.entries = int64(next)
	r.fresh = int64(heapInUse() - base)

	var m runtime.MemStats
	for i := range r.entries * churnTurnovers {
		if c.eviction == TTLOnly && write() {
			clock.advance(ttl)
			stamp += ttl
			s.Sweep()
		} else if c.eviction == LRU {
			write()
		}
		if i%1024 == 0 {
			runtime.ReadMemStats(&m)
			r.peak = max(r.peak, m.HeapInuse)
		}
	}
	r.churned = int64(heapInUse() - base)
	r.used = s.used.Load()
	runtime.KeepAlive(s)
	return r
}

func TestHeapStaysInsideTheDocumentedBound(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates large tables")
	}
	for _, c := range []heapRun{
		{16 * mib, 64, LRU},
		{30_000_000, 64, LRU},
		{4 * mib, 64, LRU},
		{16 * mib, 4096, LRU},
		{16 * mib, 0, LRU},
		{16 * mib, 1024, LRU},
		{16 * mib, 4097, LRU},
		{256 * mib, 64, LRU},
		{16 * mib, 64, TTLOnly},
		{16 * mib, 4096, TTLOnly},
	} {
		t.Run(c.String(), func(t *testing.T) {
			r := runHeap(t, c)
			bound := float64(c.bound())
			t.Logf("entries %d, empty %.2f MB, fresh %.2f MB (%.2fx), churned %.2f MB (%.2fx), used %.2f MB, heap/used %.2f, peak heap in use %.2f MB",
				r.entries, float64(r.empty)/1e6, float64(r.fresh)/1e6, float64(r.fresh)/bound, float64(r.churned)/1e6, float64(r.churned)/bound,
				float64(r.used)/1e6, float64(r.churned)/float64(r.used), float64(r.peak)/1e6)
			if float64(r.fresh) > bound || float64(r.churned) > bound {
				t.Errorf("heap %d fresh, %d churned, bound %.0f", r.fresh, r.churned, bound)
			}
		})
	}
}
