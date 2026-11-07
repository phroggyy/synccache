package peer

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
)

// forgetAfter is how long a lost member's phase outlives it. memberlist can bring back a
// member it dropped, from a late alive message or a false death, and that member must
// not move back a phase. Gossip retransmits for about a second and memberlist reaps dead
// nodes after 30s, so ten minutes is far past any message that could do it, and at one
// rollout every five minutes it keeps about two pods' worth of names per pod.
const forgetAfter = 10 * time.Minute

type member struct {
	phase phase.Phase
	// addr is the data stream's host and port, and gossip is memberlist's.
	addr   string
	gossip string
	alive  bool
	// lost is when memberlist dropped this member, while alive is false.
	lost time.Time
}

// view is this node's belief about the cluster. memberlist calls in with its node lock
// held, so nothing here may block or call back into memberlist. The view goroutine reads
// a snapshot when changed fires, which folds a burst of updates into one Place.
type view struct {
	mu      sync.Mutex
	members map[protocol.NodeID]*member
	changed chan struct{}
}

func newView() *view {
	return &view{members: make(map[protocol.NodeID]*member), changed: make(chan struct{}, 1)}
}

func (v *view) signal() {
	select {
	case v.changed <- struct{}{}:
	default:
	}
}

// seen merges what gossip says about a member. A phase only moves forward here, whatever
// order the news arrives in, so a stale update cannot revive a draining node.
func (v *view) seen(id protocol.NodeID, addr, gossip string, p phase.Phase) {
	v.mu.Lock()
	defer v.mu.Unlock()
	m := v.members[id]
	if m == nil {
		m = &member{}
		v.members[id] = m
	}
	m.phase = max(m.phase, p)
	m.addr, m.gossip, m.alive = addr, gossip, true
	v.signal()
}

func (v *view) dropped(id protocol.NodeID, now time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if m := v.members[id]; m != nil {
		m.alive, m.lost = false, now
		v.signal()
	}
}

func (v *view) address(id protocol.NodeID) (string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if m := v.members[id]; m != nil && m.alive {
		return m.addr, true
	}
	return "", false
}

// gossipAddrs lists where live members gossip. memberlist's own Members hands out pointers
// into state it changes under its lock, so a reader outside its callbacks needs this copy.
func (v *view) gossipAddrs() map[string]bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	known := make(map[string]bool, len(v.members))
	for _, m := range v.members {
		if m.alive {
			known[m.gossip] = true
		}
	}
	return known
}

// snapshot lists the live members, sorted by ID.
func (v *view) snapshot(now time.Time) placement.View {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make(placement.View, 0, len(v.members))
	for id, m := range v.members {
		switch {
		case m.alive:
			out = append(out, placement.Member{ID: id, Phase: m.phase})
		case now.Sub(m.lost) >= forgetAfter:
			delete(v.members, id)
		}
	}
	slices.SortFunc(out, func(a, b placement.Member) int { return cmp.Compare(a.ID, b.ID) })
	return out
}
