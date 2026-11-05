// Package phase holds the only list of what a node may do at each point in its
// life, so a new rule is one row and not a new branch.
package phase

type Phase uint8

// The zero Phase is invalid and has no row in either table, so a phase nobody
// set grants nothing.
const (
	Joining Phase = iota + 1
	Serving
	Draining
	Gone
)

type Event uint8

const (
	Synced Event = iota + 1
	Shutdown
	GateOpened
	DeadlineEnded
)

type edge struct {
	from Phase
	on   Event
}

var transitions = map[edge]Phase{
	{Joining, Synced}:         Serving,
	{Joining, Shutdown}:       Draining,
	{Serving, Shutdown}:       Draining,
	{Draining, GateOpened}:    Gone,
	{Draining, DeadlineEnded}: Gone,
}

// Next leaves the phase alone for an event with no row, so a repeated or stale
// event cannot move a node backwards.
func (p Phase) Next(e Event) Phase {
	if to, ok := transitions[edge{p, e}]; ok {
		return to
	}
	return p
}

// ReadTier orders phases for readers. Lower tiers are tried first.
type ReadTier uint8

const (
	ReadNever ReadTier = iota
	ReadFirst
	ReadAfterOwners
	ReadLast
)

type Rule struct {
	GetsWrites  bool
	Read        ReadTier
	AcksHandoff bool
	Ready       bool
}

var rules = [...]Rule{
	Joining:  {GetsWrites: true, Read: ReadLast, AcksHandoff: true},
	Serving:  {GetsWrites: true, Read: ReadFirst, AcksHandoff: true, Ready: true},
	Draining: {Read: ReadAfterOwners},
	Gone:     {},
}

func (p Phase) Rule() Rule { return rules[p] }
