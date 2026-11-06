package protocol

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
)

var (
	begin = time.UnixMilli(1_800_000_000_000)
	shard = ShardID{Table: "t", Part: 7}
)

func member(id NodeID, p phase.Phase) placement.Member { return placement.Member{ID: id, Phase: p} }

// ranked orders the members so that rank[0] comes first for partition 7, by renaming
// them until the rendezvous agrees. A test can then state the rank it means.
func view(t *testing.T, members ...placement.Member) *placement.Placement {
	t.Helper()
	p := placement.Place(members)
	for part := range placement.Partition(placement.Partitions) {
		if slices.Equal(p.Rank(part), members) {
			shard.Part = part
			return p
		}
	}
	t.Fatalf("no partition ranks %v", members)
	return nil
}

func custody(acks []NodeID, r int) *Custody {
	c := newCustody(shard, r)
	for _, id := range acks {
		c.Acks[id] = struct{}{}
	}
	return c
}

func draining(place *placement.Placement, custody ...*Custody) Input {
	return Input{
		Now:     begin,
		Self:    "self",
		Phase:   phase.Draining,
		Place:   place,
		Custody: custody,
		Drain:   Drain{Started: begin, Deadline: begin.Add(20 * time.Second), Quiesced: true, OutboxEmpty: true, ExitAcks: 2},
	}
}

func kinds(actions []Action) []ActionKind {
	out := make([]ActionKind, len(actions))
	for i, a := range actions {
		out[i] = a.Kind
	}
	return out
}

func handoffs(actions []Action) []NodeID {
	var peers []NodeID
	for _, a := range actions {
		if a.Kind == Handoff {
			peers = append(peers, a.Peers...)
		}
	}
	return peers
}

func TestPlanPullsAShardItEnteredAndServesOnceNoneRemain(t *testing.T) {
	place := view(t, member("self", phase.Joining), member("a", phase.Serving), member("b", phase.Serving))
	in := Input{Now: begin, Self: "self", Phase: phase.Joining, Place: place, Unsynced: []Unsynced{{ID: shard, R: 2}}}

	if got := Plan(in); len(got) != 1 || got[0].Kind != PullFrom || got[0].Peers[0] != "a" {
		t.Fatalf("first pull: %+v", got)
	}
	in.Unsynced[0].Attempt = 1
	if got := Plan(in); got[0].Peers[0] != "b" {
		t.Fatalf("a retry stays on a peer that may be dead: %+v", got)
	}
	in.Unsynced[0].Pulling = true
	if got := Plan(in); len(got) != 0 {
		t.Fatalf("serving while a pull is in flight: %+v", got)
	}
	in.Unsynced = nil
	if got := kinds(Plan(in)); !slices.Equal(got, []ActionKind{Serve}) {
		t.Fatalf("nothing left to sync: %v", got)
	}
}

func TestPlanMarksAShardSyncedWhenNoPeerExists(t *testing.T) {
	place := placement.Place(placement.View{member("self", phase.Joining)})
	in := Input{Now: begin, Self: "self", Phase: phase.Joining, Place: place, Unsynced: []Unsynced{{ID: shard, R: 2}}}
	if got := kinds(Plan(in)); !slices.Equal(got, []ActionKind{MarkSynced}) {
		t.Fatalf("a first node has nobody to pull from: %v", got)
	}
}

func TestPlanReleasesAShardOutsideItsWriteSet(t *testing.T) {
	place := view(t, member("a", phase.Serving), member("b", phase.Serving), member("self", phase.Serving))
	in := Input{Now: begin, Self: "self", Phase: phase.Serving, Place: place, MaxReleases: 4, Held: []Held{{ID: shard, R: 2}}, Drain: Drain{ExitAcks: 2}}

	got := Plan(in)
	if len(got) != 1 || got[0].Kind != Release || !slices.Equal(got[0].Peers, []NodeID{"a", "b"}) {
		t.Fatalf("stray shard: %+v", got)
	}
	in.Held[0].Cooling = true
	if got := Plan(in); len(got) != 0 {
		t.Fatalf("a failed release retried at once: %+v", got)
	}
	in.Held[0].Cooling = false
	in.Held[0].R = 1
	if got := Plan(in); !slices.Equal(got[0].Peers, []NodeID{"a"}) {
		t.Fatalf("R=1 targets: %+v", got)
	}
}

func TestPlanKeepsAShardWhenItsWriteSetCannotEarnNeed(t *testing.T) {
	place := view(t, member("a", phase.Serving), member("b", phase.Draining), member("self", phase.Draining))
	in := Input{Now: begin, Self: "self", Phase: phase.Serving, Place: place, MaxReleases: 4, Held: []Held{{ID: shard, R: 2}}, Drain: Drain{ExitAcks: 2}}
	if got := Plan(in); len(got) != 0 {
		t.Fatalf("one target cannot give two acks: %+v", got)
	}
}

func TestPlanCapsReleasesBecauseEachRefusesWrites(t *testing.T) {
	place := view(t, member("a", phase.Serving), member("self", phase.Serving))
	in := Input{Now: begin, Self: "self", Phase: phase.Serving, Place: place, MaxReleases: 1,
		Custody: []*Custody{custody(nil, 1)}, Held: []Held{{ID: shard, R: 1}}, Drain: Drain{ExitAcks: 2}}
	if got := Plan(in); len(got) != 0 {
		t.Fatalf("past the cap: %+v", got)
	}
}

func TestPlanSyncsOwnersOncePerPeriodAndARejoinedPeerAtOnce(t *testing.T) {
	place := view(t, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving))
	in := Input{Now: begin, LastTick: begin.Add(-time.Millisecond), Self: "self", Phase: phase.Serving, Place: place,
		SyncEvery: 30 * time.Second, Held: []Held{{ID: shard, R: 2}}}

	fired := 0
	for tick := range 300 {
		in.LastTick = begin.Add(time.Duration(tick) * 100 * time.Millisecond)
		in.Now = in.LastTick.Add(100 * time.Millisecond)
		got := Plan(in)
		if len(got) > 0 {
			fired++
			if got[0].Kind != Sync || !slices.Equal(got[0].Peers, []NodeID{"a"}) {
				t.Fatalf("anti-entropy goes to co-owners: %+v", got)
			}
		}
	}
	if fired != 1 {
		t.Fatalf("anti-entropy ran %d times in one period", fired)
	}

	in.Rejoined = []NodeID{"a"}
	in.LastTick = in.Now
	got := Plan(in)
	if len(got) != 1 || got[0].Kind != Sync {
		t.Fatalf("a rejoined co-owner waits for the next pass: %+v", got)
	}
}

func TestPlanHandsOffToTheWriteSetFirstAndNeverToADrainer(t *testing.T) {
	place := view(t,
		member("self", phase.Draining), member("gone-soon", phase.Draining),
		member("a", phase.Serving), member("b", phase.Joining), member("c", phase.Serving), member("d", phase.Serving))

	if got := handoffs(Plan(draining(place, custody(nil, 2)))); !slices.Equal(got, []NodeID{"a", "c"}) {
		t.Fatalf("need of two: %v", got)
	}
	if got := handoffs(Plan(draining(place, custody([]NodeID{"a"}, 2)))); !slices.Equal(got, []NodeID{"c"}) {
		t.Fatalf("one ack in hand: %v", got)
	}
	if got := handoffs(Plan(draining(place, custody([]NodeID{"a", "c"}, 2)))); len(got) != 0 {
		t.Fatalf("need met: %v", got)
	}
}

func TestPlanMovesDownTheRankPastAPeerThatFailed(t *testing.T) {
	place := view(t, member("self", phase.Draining), member("a", phase.Serving), member("b", phase.Serving), member("c", phase.Serving))
	c := custody(nil, 1)
	c.Rested["a"] = begin.Add(time.Second)

	if got := handoffs(Plan(draining(place, c))); !slices.Equal(got, []NodeID{"b"}) {
		t.Fatalf("resting peer: %v", got)
	}
	c.Rested["b"] = begin.Add(time.Second)
	if got := handoffs(Plan(draining(place, c))); !slices.Equal(got, []NodeID{"c"}) {
		t.Fatalf("past the write set: %v", got)
	}
	c.Trying["c"] = struct{}{}
	if got := handoffs(Plan(draining(place, c))); len(got) != 0 {
		t.Fatalf("an open exchange already counts: %v", got)
	}
}

func TestNeedDropsToOneInTheSecondHalfOfTheBudget(t *testing.T) {
	d := Drain{Started: begin, Deadline: begin.Add(20 * time.Second), ExitAcks: 2}
	tests := []struct {
		r    int
		at   time.Duration
		want int
	}{
		{1, 0, 1},
		{2, 0, 2},
		{3, 0, 2},
		{100, 0, 2},
		{3, 10*time.Second - time.Nanosecond, 2},
		{3, 10 * time.Second, 1},
		{3, 19 * time.Second, 1},
		{1, 19 * time.Second, 1},
	}
	for _, tt := range tests {
		if got := Need(tt.r, d, begin.Add(tt.at)); got != tt.want {
			t.Errorf("R=%d at %v: need %d, want %d", tt.r, tt.at, got, tt.want)
		}
	}
}

func TestGate(t *testing.T) {
	place := view(t, member("self", phase.Draining), member("a", phase.Serving), member("b", phase.Serving))
	full := custody([]NodeID{"a", "b"}, 2)
	half := custody([]NodeID{"a"}, 2)
	second := begin.Add(10 * time.Second)
	end := begin.Add(20 * time.Second)

	tests := []struct {
		name string
		edit func(*Input)
		want ActionKind
	}{
		{"every shard at need", func(in *Input) { in.Custody = []*Custody{full} }, Exit},
		{"nothing held", func(in *Input) {}, Exit},
		{"a shard below need", func(in *Input) { in.Custody = []*Custody{full, half} }, 0},
		{"one ack in the second half", func(in *Input) { in.Custody = []*Custody{half}; in.Now = second }, Exit},
		{"no ack in the second half", func(in *Input) { in.Custody = []*Custody{custody(nil, 2)}; in.Now = second }, 0},
		{"outbox not empty", func(in *Input) { in.Drain.OutboxEmpty = false }, 0},
		{"quiesce not returned", func(in *Input) { in.Drain.Quiesced = false }, 0},
		{"ctx ended with a shard below need", func(in *Input) { in.Custody = []*Custody{custody(nil, 2)}; in.Now = end }, Abandon},
		{"ctx ended before quiesce returned", func(in *Input) { in.Drain.Quiesced = false; in.Now = end }, Abandon},
		{"the broken gate ignores acks", func(in *Input) { in.Custody = []*Custody{half}; in.Drain.GateIgnoresAcks = true }, Exit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := draining(place)
			tt.edit(&in)
			var got ActionKind
			for _, a := range Plan(in) {
				if a.Kind == Exit || a.Kind == Abandon {
					got = a.Kind
				}
			}
			if got != tt.want {
				t.Fatalf("gate gave %d, want %d", got, tt.want)
			}
		})
	}
}

func TestGateStaysShutWithNoCarrierInView(t *testing.T) {
	place := placement.Place(placement.View{member("self", phase.Draining), member("a", phase.Draining)})
	in := draining(place, custody(nil, 2))
	for _, at := range []time.Duration{0, 10 * time.Second, 20*time.Second - 1} {
		in.Now = begin.Add(at)
		if got := Plan(in); len(got) != 0 {
			t.Fatalf("at %v with only drainers in view: %+v", at, got)
		}
	}
	in.Now = begin.Add(20 * time.Second)
	if got := kinds(Plan(in)); !slices.Equal(got, []ActionKind{Abandon}) {
		t.Fatalf("at the deadline: %v", got)
	}
}

func TestPlanDependsOnlyOnItsInputAndLeavesItAlone(t *testing.T) {
	place := view(t, member("self", phase.Draining), member("a", phase.Serving), member("b", phase.Serving))
	c := custody([]NodeID{"a"}, 2)
	c.Rested["z"] = begin
	in := draining(place, c)
	first := Plan(in)
	for range 50 {
		if got := Plan(in); !reflect.DeepEqual(first, got) {
			t.Fatalf("two plans of one input differ: %+v and %+v", first, got)
		}
	}
	want := custody([]NodeID{"a"}, 2)
	want.Rested["z"] = begin
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("Plan changed its input: %+v", c)
	}
}

func TestPlanDoesNothingOnceGone(t *testing.T) {
	if got := Plan(Input{Phase: phase.Gone}); got != nil {
		t.Fatalf("a gone node planned %+v", got)
	}
}
