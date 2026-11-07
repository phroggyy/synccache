package version

import (
	"sync"
	"testing"
	"time"
)

var epoch = time.UnixMilli(1_800_000_000_000)

func at(t time.Time) func() time.Time { return func() time.Time { return t } }

func skewed(by time.Duration) *Clock { return NewClock(at(epoch.Add(by))) }

func TestStampLayout(t *testing.T) {
	c := NewClock(at(epoch))
	first, second := c.Next(), c.Next()
	if got, want := uint64(first)>>16, uint64(epoch.UnixMilli()); got != want {
		t.Errorf("milliseconds = %d, want %d", got, want)
	}
	if got := uint64(first) & 0xffff; got != 0 {
		t.Errorf("first logical = %d, want 0", got)
	}
	if got := uint64(second) & 0xffff; got != 1 {
		t.Errorf("second logical = %d, want 1", got)
	}
}

func TestADeleteBeatsAWriteOfItsMillisecondThatNeverSawOne(t *testing.T) {
	tests := []struct {
		name                        string
		earlierWrites, earlierTicks int
		ahead                       time.Duration
	}{
		{name: "both clocks fresh"},
		{name: "the writer ticked first", earlierWrites: 5},
		{name: "the deleter ticked first", earlierTicks: 5},
		{name: "the writer ticked further", earlierWrites: 9, earlierTicks: 2},
		{name: "both clocks run ahead of the wall", ahead: 3 * time.Millisecond},
		{name: "both run ahead and the writer ticked", earlierWrites: 5, ahead: 3 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writer, deleter := NewClock(at(epoch)), NewClock(at(epoch))
			if tt.ahead > 0 {
				seen := skewed(tt.ahead).Next()
				writer.Observe(seen)
				deleter.Observe(seen)
			}
			for range tt.earlierWrites {
				writer.Next()
			}
			for range tt.earlierTicks {
				deleter.Next()
			}
			set, del := Version{writer.Next(), 2}, Version{deleter.NextDelete(), 1}
			if set.Stamp.UnixMilli() != del.Stamp.UnixMilli() {
				t.Fatalf("%+v and %+v are not in one millisecond", set, del)
			}
			if !del.After(set) {
				t.Errorf("delete %+v does not beat write %+v", del, set)
			}
		})
	}
}

func TestWhatFollowsADeleteBeatsIt(t *testing.T) {
	c := NewClock(at(epoch))
	first := Version{c.Next(), 1}
	del := Version{c.NextDelete(), 1}
	if !del.After(first) {
		t.Errorf("delete %+v does not beat the write before it %+v", del, first)
	}
	if set := (Version{c.Next(), 1}); !set.After(del) {
		t.Errorf("write %+v on the same clock does not beat delete %+v", set, del)
	}
	if again := (Version{c.NextDelete(), 1}); !again.After(del) {
		t.Errorf("delete %+v on the same clock does not beat delete %+v", again, del)
	}
	follower := NewClock(at(epoch))
	follower.Observe(del.Stamp)
	if set := (Version{follower.Next(), 0}); !set.After(del) {
		t.Errorf("write %+v that observed the delete does not beat %+v", set, del)
	}
}

// Stamps are key-blind, so this is the rule's limit and not a bug in it. Say a node saw a delete
// of k2 and wrote k1, while another saw a delete of k1 and wrote k2, all in one millisecond.
// The rule then needs each delete below the write that saw the other, and no order has that.
func TestAWriteThatSawAnyDeleteOfItsMillisecondRanksAmongTheDeletes(t *testing.T) {
	other, writer, deleter := NewClock(at(epoch)), NewClock(at(epoch)), NewClock(at(epoch))
	writer.Observe(other.NextDelete())
	set, del := Version{writer.Next(), 2}, Version{deleter.NextDelete(), 1}
	if !set.After(del) {
		t.Errorf("write %+v past a delete of its millisecond should stamp past %+v", set, del)
	}
}

func TestDeletesCostAClockNoMilliseconds(t *testing.T) {
	c := NewClock(at(epoch))
	for range 10_000 {
		c.Next()
		c.NextDelete()
	}
	if got, want := c.Next().UnixMilli(), epoch.UnixMilli(); got != want {
		t.Errorf("20,000 stamps in one millisecond moved the clock from %d to %d", want, got)
	}
}

func TestWriteThatFollowsAnotherWinsUnderSkew(t *testing.T) {
	tests := []struct {
		name         string
		writer, peer time.Duration
	}{
		{"same clocks", 0, 0},
		{"follower 3s behind", 3 * time.Second, 0},
		{"follower 3s ahead", 0, 3 * time.Second},
		{"follower 4.999s behind", 4999 * time.Millisecond, 0},
		{"follower exactly at the cap", 5 * time.Second, 0},
		{"follower 1h ahead", 0, time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first := Version{skewed(tt.writer).Next(), 2}
			follower := skewed(tt.peer)
			follower.Next()
			if !follower.Observe(first.Stamp) {
				t.Fatalf("stamp refused")
			}
			second := Version{follower.Next(), 1}
			if !second.After(first) {
				t.Errorf("following write %+v does not beat %+v", second, first)
			}
		})
	}
}

func TestOrderSurvivesAChainOfSkewedClocks(t *testing.T) {
	stamp := skewed(4 * time.Second).Next()
	for _, skew := range []time.Duration{-time.Second, 2 * time.Second, 0, -700 * time.Millisecond} {
		c := skewed(skew)
		c.Next()
		if !c.Observe(stamp) {
			t.Fatalf("clock skewed by %v refused stamp", skew)
		}
		next := c.Next()
		if next <= stamp {
			t.Errorf("clock skewed by %v issued %d, not above %d", skew, next, stamp)
		}
		stamp = next
	}
}

func TestWritesThatNeverMetOrderByWallClock(t *testing.T) {
	tests := []struct {
		name          string
		earlier       time.Duration
		later         time.Duration
		laterWins     bool
		earlierOrigin uint64
		laterOrigin   uint64
	}{
		{"later write wins on equal clocks", 0, time.Millisecond, true, 9, 1},
		{"fast clock wins over a later real write", 2 * time.Second, time.Second, false, 1, 9},
		{"tag breaks an exact tie", 0, 0, true, 1, 9},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := Version{skewed(tt.earlier).Next(), tt.earlierOrigin}
			b := Version{skewed(tt.later).Next(), tt.laterOrigin}
			if got := b.After(a); got != tt.laterWins {
				t.Errorf("later After earlier = %v, want %v", got, tt.laterWins)
			}
			if got := a.After(b); got == tt.laterWins {
				t.Errorf("earlier After later = %v, want %v", got, !tt.laterWins)
			}
		})
	}
}

func TestAfterIsAStrictOrder(t *testing.T) {
	v := Version{Stamp: 7, Origin: 7}
	if v.After(v) {
		t.Errorf("a version is After itself")
	}
}

func TestFutureCap(t *testing.T) {
	tests := []struct {
		name    string
		ahead   time.Duration
		logical uint64
		want    bool
	}{
		{"behind", -time.Hour, 0, true},
		{"now", 0, 0, true},
		{"just under the cap", MaxAhead - time.Millisecond, 0xffff, true},
		{"exactly at the cap", MaxAhead, 0, true},
		{"at the cap with a full logical counter", MaxAhead, 0xffff, true},
		{"one millisecond over", MaxAhead + time.Millisecond, 0, false},
		{"far ahead", 24 * time.Hour, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClock(at(epoch))
			remote := Stamp(uint64(epoch.Add(tt.ahead).UnixMilli())<<16 | tt.logical)
			if got := c.Observe(remote); got != tt.want {
				t.Fatalf("Observe = %v, want %v", got, tt.want)
			}
			next := c.Next()
			if tt.want && tt.ahead >= 0 && next <= remote {
				t.Errorf("accepted stamp %d not folded in, next = %d", remote, next)
			}
			if !tt.want && next >= remote {
				t.Errorf("refused stamp %d moved the clock to %d", remote, next)
			}
		})
	}
}

func TestRefusedStampDoesNotDragTheClock(t *testing.T) {
	c := NewClock(at(epoch))
	c.Observe(Stamp(uint64(epoch.Add(time.Hour).UnixMilli()) << 16))
	if got, want := uint64(c.Next())>>16, uint64(epoch.UnixMilli()); got != want {
		t.Errorf("milliseconds = %d, want %d", got, want)
	}
}

func TestObservingAnOldStampKeepsTheClock(t *testing.T) {
	c := NewClock(at(epoch))
	high := c.Next()
	if !c.Observe(high - 5) {
		t.Fatalf("old stamp refused")
	}
	if next := c.Next(); next != high+1 {
		t.Errorf("next = %d, want %d", next, high+1)
	}
}

func TestStampsRiseWhenTheWallClockStepsBack(t *testing.T) {
	wall := epoch
	c := NewClock(func() time.Time { return wall })
	before := c.Next()
	wall = wall.Add(-time.Minute)
	if after := c.Next(); after <= before {
		t.Errorf("stamp fell from %d to %d", before, after)
	}
}

func TestFullLogicalCounterCarriesIntoMilliseconds(t *testing.T) {
	c := NewClock(at(epoch))
	prev := c.Next()
	for range 1 << 17 {
		next := c.Next()
		if next <= prev {
			t.Fatalf("stamp fell from %d to %d", prev, next)
		}
		prev = next
	}
	if got, want := uint64(prev)>>16, uint64(epoch.UnixMilli())+2; got != want {
		t.Errorf("milliseconds = %d, want %d", got, want)
	}
}

func TestConcurrentCallersGetUniqueStamps(t *testing.T) {
	const workers, each = 8, 2000
	c := NewClock(at(epoch))
	stamps := make([][]Stamp, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				c.Observe(Stamp(uint64(epoch.UnixMilli())<<16 + uint64(i)))
				stamps[w] = append(stamps[w], c.Next())
			}
		})
	}
	wg.Wait()
	seen := make(map[Stamp]bool, workers*each)
	for _, batch := range stamps {
		for i, s := range batch {
			if seen[s] {
				t.Fatalf("stamp %d issued twice", s)
			}
			seen[s] = true
			if i > 0 && s <= batch[i-1] {
				t.Fatalf("stamp fell from %d to %d within one caller", batch[i-1], s)
			}
		}
	}
}
