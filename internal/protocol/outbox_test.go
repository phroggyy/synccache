package protocol

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
)

func keysAway(t *testing.T, f *fixture, r, count int) []string {
	t.Helper()
	var keys []string
	for i := 0; len(keys) < count; i++ {
		key := fmt.Sprintf("away-%d", i)
		if !f.node.place.InWriteSet(partitionOf(key), r, "self") {
			keys = append(keys, key)
		}
		if i > 100*count+1000 {
			t.Fatal("this node is in every write set")
		}
	}
	return keys
}

func keysHere(t *testing.T, f *fixture, r, count int) []string {
	t.Helper()
	var keys []string
	for i := 0; len(keys) < count; i++ {
		key := fmt.Sprintf("here-%d", i)
		if f.node.place.InWriteSet(partitionOf(key), r, "self") {
			keys = append(keys, key)
		}
		if i > 100*count+1000 {
			t.Fatal("this node is in no write set")
		}
	}
	return keys
}

func placeCost(key, value string) int64 { return int64(len(key)+len(value)) + placeOverhead }

func pending(f *fixture, key string) bool {
	return f.node.Pending("t", key, store.Write).Stamp != 0
}

func noDrift(t *testing.T, f *fixture) {
	t.Helper()
	if drift := f.node.OutboxDrift(); drift != 0 {
		t.Fatalf("the outbox's bytes are off by %d", drift)
	}
}

func TestASetNobodyHoldsFailsAtTheCapAndNothingAcceptedIsDropped(t *testing.T) {
	const value = "value"
	f := newCappedFixture(t, store.Config{}, 1, 0, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	keys := keysAway(t, f, 1, 4)
	f.node.cfg.MaxOutboxBytes = 3 * placeCost(keys[0], value)
	for _, key := range keys[:3] {
		if w := f.node.Set("t", key, []byte(value), 0); w.Err() != nil {
			t.Fatalf("Set(%q) with room: %v", key, w.Err())
		}
	}
	refused := f.node.Set("t", keys[3], []byte(value), 0)
	if !errors.Is(refused.Err(), store.ErrFull) {
		t.Fatalf("Set past the cap: %v, want ErrFull", refused.Err())
	}
	if pending(f, keys[3]) {
		t.Fatal("a refused write is in the outbox")
	}
	for _, key := range keys[:3] {
		if !pending(f, key) {
			t.Fatalf("%s left the outbox to make room", key)
		}
	}
	if got := f.node.Stats().OutboxRefused; got != 1 {
		t.Fatalf("OutboxRefused = %d, want 1", got)
	}
	noDrift(t, f)
}

func TestAWriteFitsAgainOnceATargetTakesWhatWasQueued(t *testing.T) {
	const value = "value"
	f := newCappedFixture(t, store.Config{}, 1, 0, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	keys := keysAway(t, f, 1, 2)
	f.node.cfg.MaxOutboxBytes = placeCost(keys[0], value)
	w := f.node.Set("t", keys[0], []byte(value), 0)
	if err := f.node.Set("t", keys[1], []byte(value), 0).Err(); !errors.Is(err, store.ErrFull) {
		t.Fatalf("at the cap: %v", err)
	}
	written(f, "a", keys[0], w.Version, Applied)
	if err := f.node.Set("t", keys[1], []byte(value), 0).Err(); err != nil {
		t.Fatalf("after room came back: %v", err)
	}
	noDrift(t, f)
}

func TestAWriteThisNodeHoldsSkipsAFullOutbox(t *testing.T) {
	const value = "value"
	view := []placement.Member{member("self", phase.Serving), member("a", phase.Serving)}
	full := func(t *testing.T) (*fixture, string) {
		f := newCappedFixture(t, store.Config{}, 2, 0, Broken{}, view...)
		f.serve()
		keys := keysHere(t, f, 2, 2)
		f.node.cfg.MaxOutboxBytes = placeCost(keys[0], value)
		if err := f.node.Set("t", keys[0], []byte(value), 0).Err(); err != nil {
			t.Fatal(err)
		}
		return f, keys[1]
	}
	t.Run("a default Set returns nil and stays local", func(t *testing.T) {
		f, key := full(t)
		if err := f.node.Set("t", key, []byte(value), 0).Err(); err != nil {
			t.Fatalf("held at the cap: %v", err)
		}
		if _, ok := f.store.Get(key); !ok {
			t.Fatal("this node does not hold the write")
		}
		if pending(f, key) {
			t.Fatal("the write took a place past the cap")
		}
		if got := f.node.Stats().OutboxBypassed; got != 1 {
			t.Fatalf("OutboxBypassed = %d, want 1", got)
		}
	})
	t.Run("one ack is this node", func(t *testing.T) {
		f, key := full(t)
		if err := f.node.Set("t", key, []byte(value), 1).Err(); err != nil {
			t.Fatalf("one ack at the cap: %v", err)
		}
	})
	t.Run("two acks cannot be had", func(t *testing.T) {
		f, key := full(t)
		w := f.node.Set("t", key, []byte(value), 2)
		select {
		case <-w.Done():
		default:
			t.Fatal("a write that cannot get its acks is still waiting")
		}
		if !errors.Is(w.Err(), ErrTooFewAcks) {
			t.Fatalf("two acks at the cap: %v", w.Err())
		}
	})
}

func TestAValuePastTheCapStillLeavesAnEmptyOutbox(t *testing.T) {
	f := newCappedFixture(t, store.Config{}, 1, 1024, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	keys := keysAway(t, f, 1, 2)
	big := make([]byte, 1<<20)
	if err := f.node.Set("t", keys[0], big, 0).Err(); err != nil {
		t.Fatalf("a large value at an empty outbox: %v", err)
	}
	if err := f.node.Set("t", keys[1], []byte("v"), 0).Err(); !errors.Is(err, store.ErrFull) {
		t.Fatalf("behind it: %v", err)
	}
}

func TestAFullTargetIsAskedAgainAtItsOwnPace(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	w := f.node.Set("t", key, []byte("v"), 0)
	f.node.Flush()
	f.wire.take()
	written(f, "a", key, w.Version, WriteFull)
	f.wire.take()

	f.now = f.now.Add(f.node.cfg.RetryEvery)
	f.node.Flush()
	if got := f.wire.take(); len(got) != 0 {
		t.Fatalf("resent at the pace of a lost message: %+v", got)
	}
	f.now = f.now.Add(f.node.cfg.FullRetryEvery)
	f.node.Flush()
	only[Writes](t, f.wire)
}

func TestOneHotKeyHoldsOnePlaceAndNoCrowdOfFinishedWrites(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	for i := range 1000 {
		f.node.Set("t", key, make([]byte, i%50), 0)
	}
	if got := f.node.Queued(); got != 1 {
		t.Fatalf("%d places for one key", got)
	}
	for _, queue := range f.node.out.peers {
		for _, q := range queue {
			if len(q.waiters) > 2 {
				t.Fatalf("one place keeps %d finished writes", len(q.waiters))
			}
		}
	}
	noDrift(t, f)
}

func TestAnEvictionTheCapRefusesStaysHomeAndCosts(t *testing.T) {
	const value = "v"
	cfg := store.Config{MaxBytes: 2 * (int64(len("here-000")) + 1 + 160), Eviction: store.LRU}
	f := newCappedFixture(t, cfg, 2, 0, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	keys := keysHere(t, f, 2, 8)
	f.node.cfg.MaxOutboxBytes = 1
	for _, key := range keys {
		if err := f.node.Set("t", key, []byte(value), 0).Err(); err != nil {
			t.Fatalf("Set(%q): %v", key, err)
		}
	}
	stats := f.node.Stats()
	if stats.EvictionsUnsent == 0 {
		t.Fatal("no eviction met the cap, so this test proves nothing")
	}
	if stats.Queued != 1 {
		t.Fatalf("%d places behind a cap of nothing, want the first write's", stats.Queued)
	}
	noDrift(t, f)
}

func TestReplacingAWriteMayPassTheCapAndNeverDropsIt(t *testing.T) {
	const value = "value"
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving))
	f.serve()
	keys := keysAway(t, f, 1, 40)
	for _, key := range keys {
		f.node.Set("t", key, []byte(value), 0)
	}
	f.node.cfg.MaxOutboxBytes = 1
	f.node.SetView([]placement.Member{member("self", phase.Serving), member("a", phase.Draining), member("b", phase.Draining)})
	for _, key := range keys {
		if !pending(f, key) {
			t.Fatalf("%s left the outbox when its target did", key)
		}
	}
	noDrift(t, f)
}

func TestReplacingAWriteThisNodeHoldsAddsNoPlaceForThisNode(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving))
	f.synced()
	var key string
	for _, k := range keysHere(t, f, 2, 200) {
		roles := f.node.place.Roles(partitionOf(k), 2).WriteSet()
		if slices.Contains(roles, "a") {
			key = k
			break
		}
	}
	if err := f.node.Set("t", key, []byte("v"), 0).Err(); err != nil {
		t.Fatal(err)
	}
	f.node.SetView([]placement.Member{member("self", phase.Serving), member("a", phase.Draining), member("b", phase.Serving)})
	if _, here := f.node.out.peers["self"]; here {
		t.Fatal("a write this node holds took a place for this node")
	}
	if !pending(f, key) {
		t.Fatal("the write left the outbox when its target did")
	}
	noDrift(t, f)
}

func TestAWriteStillWaitingWhenTheNodeLeavesGetsAnAnswer(t *testing.T) {
	view := []placement.Member{member("self", phase.Serving), member("a", phase.Serving)}
	answered := func(t *testing.T, w *Write, want error) {
		t.Helper()
		select {
		case <-w.Done():
		default:
			t.Fatal("a caller is still waiting on a node that has left")
		}
		if !errors.Is(w.Err(), want) {
			t.Fatalf("err %v, want %v", w.Err(), want)
		}
	}
	t.Run("nobody holds it", func(t *testing.T) {
		f := newFixture(t, store.Config{}, 1, Broken{}, view...)
		f.synced()
		f.node.Drain(f.now.Add(time.Hour))
		w := f.node.Set("t", keysAway(t, f, 1, 1)[0], []byte("v"), 0)
		f.node.Abandon()
		answered(t, w, ErrNoCarrier)
	})
	t.Run("this node holds it", func(t *testing.T) {
		f := newFixture(t, store.Config{}, 2, Broken{}, view...)
		f.synced()
		w := f.node.Set("t", keysHere(t, f, 2, 1)[0], []byte("v"), 2)
		f.node.Drain(f.now.Add(time.Hour))
		f.node.Abandon()
		answered(t, w, ErrTooFewAcks)
	})
}

func TestForgettingAWriteGivesItsBytesBack(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	f.node.Drain(f.now.Add(time.Minute))
	key := notMine(t, f, 1)
	f.node.Set("t", key, []byte("v"), 0)
	if f.node.Stats().OutboxBytes == 0 {
		t.Fatal("nothing queued")
	}
	f.now = f.now.Add(f.node.cfg.WriteTimeout)
	f.node.Tick()
	if got := f.node.Stats().OutboxBytes; got != 0 {
		t.Fatalf("%d bytes left after a failed write-through", got)
	}
	noDrift(t, f)
}

// The pod size formula adds MaxOutboxBytes, so a full outbox must not hold more heap than it
// charges. The case that charges least against what it holds is one place per write.
func TestOutboxHeapStaysUnderItsCharge(t *testing.T) {
	const writes = 20000
	for _, tt := range []struct {
		name  string
		r     int
		value int
	}{
		{"one place, tiny values", 1, 8},
		{"one place, 1 KiB values", 1, 1024},
		{"two places, tiny values", 2, 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCappedFixture(t, store.Config{}, tt.r, 1<<40, Broken{}, member("a", phase.Serving), member("b", phase.Serving), member("c", phase.Serving))
			f.serve()
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := range writes {
				f.node.Set("t", fmt.Sprintf("key-%09d", i), make([]byte, tt.value), 0)
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			heap := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			charged := f.node.Stats().OutboxBytes
			t.Logf("heap %d, charged %d, %.0f bytes a write", heap, charged, float64(heap)/writes)
			if heap > charged {
				t.Fatalf("%d bytes of heap against a charge of %d", heap, charged)
			}
			runtime.KeepAlive(f)
		})
	}
}

func TestATickFreesExpiredEntriesOfATableWithNoMaxBytes(t *testing.T) {
	f := newFixture(t, store.Config{TTL: time.Minute}, 1, Broken{}, member("self", phase.Serving))
	f.serve()
	keys := keysHere(t, f, 1, 500)
	for _, key := range keys {
		if err := f.node.Set("t", key, []byte("v"), 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if f.store.Bytes() == 0 {
		t.Fatal("nothing stored")
	}
	f.now = f.now.Add(2 * time.Minute)
	for range placement.Partitions / sweepShards {
		f.node.Tick()
	}
	if got := f.store.Bytes(); got != 0 {
		t.Fatalf("%d bytes held past a whole pass of ticks", got)
	}
}

func TestADrainKeepsExpiredEntriesItHasSealed(t *testing.T) {
	f := newFixture(t, store.Config{TTL: time.Minute}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := mine(t, f, 2)
	f.node.Set("t", key, []byte("v"), 0)
	held := f.store.Bytes()
	f.node.Drain(f.now.Add(time.Hour))
	f.now = f.now.Add(2 * time.Minute)
	for range placement.Partitions / sweepShards {
		f.node.Tick()
	}
	if got := f.store.Bytes(); got != held {
		t.Fatalf("a sealed shard changed: %d bytes, was %d", got, held)
	}
}
