package phase

type Phase uint8

const (
	Unset Phase = iota
	Joining
	Serving
	Draining
	Gone
)

func (p Phase) String() string {
	return [...]string{Unset: "Unset", Joining: "Joining", Serving: "Serving", Draining: "Draining", Gone: "Gone"}[p]
}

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

func (p Phase) Next(e Event) Phase {
	if to, ok := transitions[edge{p, e}]; ok {
		return to
	}
	return p
}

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

// Rule panics on a phase outside the table, so a phase from the wire must pass Valid
// before anything inside the node sees it.
func (p Phase) Rule() Rule { return rules[p] }

// Valid reports whether a member can be in p.
func (p Phase) Valid() bool { return p >= Joining && p <= Gone }
