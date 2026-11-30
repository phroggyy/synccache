package store

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/placement"
)

func sweepable(t *testing.T, keys int) (*Store, *testClock) {
	t.Helper()
	s, c := newStore(t, Config{TTL: time.Minute})
	for i := range keys {
		mustApply(t, s, set(fmt.Sprintf("key-%d", i), "v", at(0, 1)))
	}
	return s, c
}

func TestSweepNextWalksAPassAShardAtATime(t *testing.T) {
	s, c := sweepable(t, 4000)
	c.advance(2 * time.Minute)
	full := s.Bytes()
	s.SweepNext(placement.Partitions / 4)
	first := s.Bytes()
	if first == full || first == 0 {
		t.Fatalf("a quarter of a pass left %d of %d bytes", first, full)
	}
	s.SweepNext(placement.Partitions / 4)
	if second := s.Bytes(); second == first || second == 0 {
		t.Fatalf("a second quarter left %d, was %d", second, first)
	}
	s.SweepNext(placement.Partitions)
	if got := s.Bytes(); got != 0 {
		t.Fatalf("%d bytes past the end of the pass", got)
	}
}

func TestSweepNextDoesNothingBeforeARecordExpires(t *testing.T) {
	s, _ := sweepable(t, 100)
	if s.SweepNext(placement.Partitions) {
		t.Fatal("a sweep removed a live record")
	}
	if s.cursor != 0 {
		t.Fatalf("a sweep with nothing expired walked to shard %d", s.cursor)
	}
}

func TestAPassResetsTheEarliestExpiryAndRemembersWhatLives(t *testing.T) {
	s, c := newStore(t, Config{TTL: time.Minute})
	mustApply(t, s, set("old", "v", at(0, 1)))
	c.advance(50 * time.Second)
	mustApply(t, s, set("young", "v", at(50*time.Second, 1)))
	c.advance(20 * time.Second)
	s.SweepNext(placement.Partitions)
	if _, ok := s.Get("young"); !ok {
		t.Fatal("a live record was swept")
	}
	want := s.expiresAt(at(50*time.Second, 1))
	if got := s.earliest.Load(); got != want {
		t.Fatalf("earliest expiry %d, want %d", got, want)
	}
	c.advance(10 * time.Second)
	if s.cursor != 0 {
		t.Fatal("the pass did not end")
	}
	if s.SweepNext(1); s.cursor != 0 {
		t.Fatal("a sweep started before anything had expired")
	}
	c.advance(31 * time.Second)
	s.SweepNext(placement.Partitions)
	if got := s.Bytes(); got != 0 {
		t.Fatalf("%d bytes held past the second expiry", got)
	}
}

func TestAWriteDuringAPassIsNotForgotten(t *testing.T) {
	s, c := sweepable(t, 2000)
	c.advance(2 * time.Minute)
	s.SweepNext(1)
	mustApply(t, s, set("late", "v", at(2*time.Minute, 1)))
	s.SweepNext(placement.Partitions)
	want := s.expiresAt(at(2*time.Minute, 1))
	if got := s.earliest.Load(); got != want {
		t.Fatalf("earliest expiry %d, want the late write's %d", got, want)
	}
}

func TestAWholeSweepRestartsAPassInProgress(t *testing.T) {
	s, c := sweepable(t, 2000)
	c.advance(2 * time.Minute)
	s.SweepNext(placement.Partitions / 2)
	mustApply(t, s, set("key-0", "again", at(2*time.Minute, 1)))
	c.advance(2 * time.Minute)
	if !s.Sweep() {
		t.Fatal("removed nothing")
	}
	if got := s.Bytes(); got != 0 {
		t.Fatalf("%d bytes after a whole sweep", got)
	}
}

// README.md quotes these numbers. A delete of an absent key leaves a tombstone no eviction can
// free, so once tombstones and one new entry pass MaxBytes, a new key fails, and until then it
// evicts everything else.
func TestDeletesOfAbsentKeysFillAnLRUTableUntilANewKeyIsRefused(t *testing.T) {
	const room = 1000
	value := strings.Repeat("v", 64)
	live := func(i int) string { return fmt.Sprintf("key-%06d", i) }
	absent := func(i int) string { return fmt.Sprintf("absent-%06d", i) }
	churn := func(t *testing.T, deletes int) (s *Store, evicted int, err error) {
		s, _ = newStore(t, Config{Eviction: LRU, MaxBytes: room * entryCost(live(0), value)})
		for i := range room {
			mustApply(t, s, set(live(i), value, at(0, 1)))
		}
		for i := range deletes {
			mustApply(t, s, del(absent(i), at(time.Second, 1)))
		}
		out, err := s.Apply(set(live(room), value, at(2*time.Second, 1)))
		return s, len(out), err
	}
	t.Run("1351 deletes evict all 1000", func(t *testing.T) {
		s, evicted, err := churn(t, 1351)
		if err != nil || evicted != room {
			t.Fatalf("evicted %d, err %v", evicted, err)
		}
		if _, ok := s.Get(live(room)); !ok {
			t.Fatal("the new key is not there")
		}
	})
	t.Run("1352 deletes refuse the new key and evict nothing", func(t *testing.T) {
		s, evicted, err := churn(t, 1352)
		if !errors.Is(err, ErrFull) || evicted != 0 {
			t.Fatalf("evicted %d, err %v", evicted, err)
		}
		if _, ok := s.Get(live(0)); !ok {
			t.Fatal("a refused write evicted a live key")
		}
	})
}
