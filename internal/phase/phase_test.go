package phase

import "testing"

var (
	phases = []Phase{Joining, Serving, Draining, Gone}
	events = []Event{Synced, Shutdown, GateOpened, DeadlineEnded}
)

func TestEveryPhasePair(t *testing.T) {
	tests := []struct {
		name  string
		from  Phase
		to    Phase
		legal bool
	}{
		{"joining stays", Joining, Joining, false},
		{"joining syncs", Joining, Serving, true},
		{"joining shuts down during sync", Joining, Draining, true},
		{"joining cannot skip the drain", Joining, Gone, false},
		{"serving cannot rejoin", Serving, Joining, false},
		{"serving stays", Serving, Serving, false},
		{"serving shuts down", Serving, Draining, true},
		{"serving cannot skip the drain", Serving, Gone, false},
		{"draining cannot rejoin", Draining, Joining, false},
		{"draining cannot be revived", Draining, Serving, false},
		{"draining stays", Draining, Draining, false},
		{"draining exits", Draining, Gone, true},
		{"gone cannot rejoin", Gone, Joining, false},
		{"gone cannot be revived", Gone, Serving, false},
		{"gone cannot drain", Gone, Draining, false},
		{"gone stays", Gone, Gone, false},
	}
	if want := len(phases) * len(phases); len(tests) != want {
		t.Fatalf("table has %d pairs, want %d", len(tests), want)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			legal := false
			for _, e := range events {
				if next := tt.from.Next(e); next != tt.from && next == tt.to {
					legal = true
				}
			}
			if legal != tt.legal {
				t.Errorf("move %d to %d: legal = %v, want %v", tt.from, tt.to, legal, tt.legal)
			}
		})
	}
}

func TestLifecycleEdges(t *testing.T) {
	tests := []struct {
		from Phase
		on   Event
		want Phase
	}{
		{Joining, Synced, Serving},
		{Joining, Shutdown, Draining},
		{Serving, Shutdown, Draining},
		{Draining, GateOpened, Gone},
		{Draining, DeadlineEnded, Gone},
	}
	for _, tt := range tests {
		if got := tt.from.Next(tt.on); got != tt.want {
			t.Errorf("phase %d on event %d = %d, want %d", tt.from, tt.on, got, tt.want)
		}
	}
}

func TestEveryEdgeMovesForward(t *testing.T) {
	for e, to := range transitions {
		if to <= e.from {
			t.Errorf("phase %d on event %d goes to %d, which is not forward", e.from, e.on, to)
		}
	}
}

func TestRepeatedEventIsANoOp(t *testing.T) {
	for _, p := range phases {
		for _, e := range events {
			once := p.Next(e)
			if twice := once.Next(e); twice != once {
				t.Errorf("phase %d on event %d twice = %d, want %d", p, e, twice, once)
			}
		}
	}
}

func TestZeroPhaseGrantsNothing(t *testing.T) {
	var zero Phase
	if zero != Unset {
		t.Errorf("zero phase = %d, want Unset", zero)
	}
	if got := zero.Rule(); got != (Rule{}) {
		t.Errorf("zero phase rule = %+v", got)
	}
	for _, e := range events {
		if got := zero.Next(e); got != zero {
			t.Errorf("zero phase on event %d = %d", e, got)
		}
	}
}

func TestRules(t *testing.T) {
	tests := []struct {
		phase Phase
		want  Rule
	}{
		{Joining, Rule{GetsWrites: true, Read: ReadLast, AcksHandoff: true, Ready: false}},
		{Serving, Rule{GetsWrites: true, Read: ReadFirst, AcksHandoff: true, Ready: true}},
		{Draining, Rule{GetsWrites: false, Read: ReadAfterOwners, AcksHandoff: false, Ready: false}},
		{Gone, Rule{GetsWrites: false, Read: ReadNever, AcksHandoff: false, Ready: false}},
	}
	for _, tt := range tests {
		if got := tt.phase.Rule(); got != tt.want {
			t.Errorf("phase %d rule = %+v, want %+v", tt.phase, got, tt.want)
		}
	}
}

func TestOnlyAPhaseWithARuleIsValid(t *testing.T) {
	for p := range 256 {
		want := p >= int(Joining) && p <= int(Gone)
		if got := Phase(p).Valid(); got != want {
			t.Fatalf("Phase(%d).Valid() = %v", p, got)
		}
	}
}
