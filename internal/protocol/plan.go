package protocol

import (
	"hash/fnv"
	"slices"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
)

type ActionKind uint8

const (
	// PullFrom asks Peers[0] to offer Shard here.
	PullFrom ActionKind = iota + 1
	// MarkSynced records a shard with no peer to reconcile with.
	MarkSynced
	// Sync offers Shard to Peers with nothing riding on the answer.
	Sync
	// Release seals Shard, offers it to Peers, and frees it on the acks that seal earns.
	Release
	// Handoff offers a sealed shard of a draining node to Peers.
	Handoff
	Serve
	Exit
	Abandon
)

type Action struct {
	Kind  ActionKind
	Shard ShardID
	Peers []NodeID
}

// Held is a shard with entries in it and no seal on it.
type Held struct {
	ID ShardID
	R  int
	// Cooling means a release of this shard failed a moment ago.
	Cooling bool
}

// Unsynced is a shard this node entered the write set of and has not reconciled.
type Unsynced struct {
	ID ShardID
	R  int
	// Attempt moves a retry to the next peer, past one that has died unnoticed.
	Attempt int
	Pulling bool
}

// Custody is a sealed shard and what this node has earned for it. Acks hold only
// acknowledgements earned during this seal. Sealing makes a new Custody, so no earlier
// ack can reach a Free. A draining node's Acks are the one stored kind, and only its
// exit gate reads them.
type Custody struct {
	Shard ShardID
	R     int
	Acks  map[NodeID]struct{}
	// Trying has the peers with an exchange open for this seal.
	Trying map[NodeID]struct{}
	// Rested has the peers that failed, and when each may be offered this shard again.
	Rested map[NodeID]time.Time
}

// Drain is the exit gate's input.
type Drain struct {
	Started  time.Time
	Deadline time.Time
	Quiesced bool
	// ExitAcks is the most acks a shard ever needs.
	ExitAcks int
	// OutboxEmpty is the gate's condition that the model leaves out.
	OutboxEmpty bool
	// GateIgnoresAcks is the broken variant ExitWithoutAck.
	GateIgnoresAcks bool
}

// Input is everything Plan looks at, so a plan can be replayed from it alone.
type Input struct {
	Now      time.Time
	LastTick time.Time
	Self     NodeID
	Phase    phase.Phase
	Place    *placement.Placement

	Held     []Held
	Unsynced []Unsynced
	// Rejoined has the peers that came back into view while Serving, such as the far
	// side of a healed partition. Nothing else would bring their shards together
	// before the next anti-entropy pass.
	Rejoined []NodeID
	// Custody is sorted by shard.
	Custody []*Custody
	// Drain carries ExitAcks in every phase, and the rest of it while draining.
	Drain Drain

	SyncEvery   time.Duration
	MaxReleases int
}

// Plan decides what this node should do next. It is pure and has no clock of its own.
// The view decides only where to send. Whether data may go is decided by acks that
// arrive after this returns.
func Plan(in Input) []Action {
	switch in.Phase {
	case phase.Joining:
		actions := in.pulls()
		if len(in.Unsynced) == 0 {
			actions = append(actions, Action{Kind: Serve})
		}
		return append(actions, in.releases()...)
	case phase.Serving:
		return slices.Concat(in.pulls(), in.syncs(), in.releases())
	case phase.Draining:
		return append(in.handoffs(), in.gate()...)
	default:
		return nil
	}
}

// Need is how many acks a shard needs at this moment of a drain. The second half of
// the budget drops to one, so that one stalled peer cannot hold the gate shut until
// SIGKILL takes the only copy with it.
func Need(r int, d Drain, now time.Time) int {
	if now.Sub(d.Started) >= d.Deadline.Sub(d.Started)/2 {
		return 1
	}
	return min(r, d.ExitAcks)
}

func (in Input) pulls() []Action {
	var actions []Action
	for _, u := range in.Unsynced {
		if u.Pulling {
			continue
		}
		peers := in.without(in.Place.Roles(u.ID.Part, u.R).ReadOrder())
		if len(peers) == 0 {
			actions = append(actions, Action{Kind: MarkSynced, Shard: u.ID})
			continue
		}
		actions = append(actions, Action{Kind: PullFrom, Shard: u.ID, Peers: peers[u.Attempt%len(peers) : u.Attempt%len(peers)+1]})
	}
	return actions
}

func (in Input) syncs() []Action {
	var actions []Action
	for _, h := range in.Held {
		roles := in.Place.Roles(h.ID.Part, h.R)
		if !slices.Contains(roles.Owners, in.Self) {
			continue
		}
		peers := in.without(roles.WriteSet())
		if !in.syncDue(h.ID) {
			peers = slices.DeleteFunc(peers, func(p NodeID) bool { return !slices.Contains(in.Rejoined, p) })
		}
		if len(peers) > 0 {
			actions = append(actions, Action{Kind: Sync, Shard: h.ID, Peers: peers})
		}
	}
	return actions
}

// syncDue spreads a table's shards over the period by giving each its own offset, so
// that a pass never lists every shard at once and needs no state per shard.
func (in Input) syncDue(id ShardID) bool {
	if in.LastTick.IsZero() {
		return false
	}
	h := fnv.New64a()
	h.Write([]byte(id.Table))
	offset := time.Duration(placement.Mix(h.Sum64()^uint64(id.Part)) % uint64(in.SyncEvery))
	return in.Now.Add(-offset).Truncate(in.SyncEvery) != in.LastTick.Add(-offset).Truncate(in.SyncEvery)
}

func (in Input) releases() []Action {
	var actions []Action
	room := in.MaxReleases - len(in.Custody)
	for _, h := range in.Held {
		if room <= 0 {
			break
		}
		targets := in.Place.Roles(h.ID.Part, h.R).WriteSet()
		if h.Cooling || slices.Contains(targets, in.Self) || len(targets) < min(h.R, in.Drain.ExitAcks) {
			continue
		}
		actions = append(actions, Action{Kind: Release, Shard: h.ID, Peers: targets})
		room--
	}
	return actions
}

func (in Input) handoffs() []Action {
	var actions []Action
	for _, c := range in.Custody {
		missing := Need(c.R, in.Drain, in.Now) - len(c.Acks) - len(c.Trying)
		if missing <= 0 {
			continue
		}
		for _, peer := range in.carriers(c) {
			if missing == 0 {
				break
			}
			if !in.mayOffer(c, peer) {
				continue
			}
			actions = append(actions, Action{Kind: Handoff, Shard: c.Shard, Peers: []NodeID{peer}})
			missing--
		}
	}
	return actions
}

func (in Input) mayOffer(c *Custody, peer NodeID) bool {
	if _, acked := c.Acks[peer]; acked {
		return false
	}
	if _, trying := c.Trying[peer]; trying {
		return false
	}
	return !in.Now.Before(c.Rested[peer])
}

// carriers lists the write set, then the rest of the rank. Any member that can
// acknowledge may take a shard, and it passes the shard to the owners later.
func (in Input) carriers(c *Custody) []NodeID {
	peers := in.without(in.Place.Roles(c.Shard.Part, c.R).WriteSet())
	for _, m := range in.Place.Rank(c.Shard.Part) {
		if m.Phase.Rule().AcksHandoff && m.ID != in.Self && !slices.Contains(peers, m.ID) {
			peers = append(peers, m.ID)
		}
	}
	return peers
}

func (in Input) gate() []Action {
	if !in.Now.Before(in.Drain.Deadline) {
		return []Action{{Kind: Abandon}}
	}
	if !in.Drain.Quiesced || !in.Drain.OutboxEmpty {
		return nil
	}
	if !in.Drain.GateIgnoresAcks {
		for _, c := range in.Custody {
			if len(c.Acks) < Need(c.R, in.Drain, in.Now) {
				return nil
			}
		}
	}
	return []Action{{Kind: Exit}}
}

func (in Input) without(ids []NodeID) []NodeID {
	return slices.DeleteFunc(slices.Clone(ids), func(id NodeID) bool { return id == in.Self })
}
