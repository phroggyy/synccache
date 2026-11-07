// Package protocol moves shards between nodes and decides when a node may discard
// data. It does no I/O and starts no goroutines. A driver feeds it messages, views,
// and ticks, and it answers through Cluster, so a simulation can run every schedule of
// its messages from a seed. model/README.md maps the spec to this code.
package protocol

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

var (
	// ErrDrainIncomplete means the deadline ended the drain with a shard below need or
	// a write still queued.
	ErrDrainIncomplete = errors.New("protocol: drain ended with data not handed off")
	// ErrNoCarrier means nobody acknowledged a write.
	ErrNoCarrier = errors.New("protocol: no node acknowledged the write")
	// ErrTooFewAcks means some targets hold a write, but fewer than it asked for.
	ErrTooFewAcks = errors.New("protocol: fewer nodes than asked acknowledged the write")
	ErrNoTable    = errors.New("protocol: no such table")
	// ErrTooLarge means the key and value pass MaxEntryBytes.
	ErrTooLarge = errors.New("protocol: entry is too large to cross the wire")
)

// Cluster is the seam to a transport and a membership layer. Send may lose, delay,
// reorder, or repeat a message, and the exchange and the outbox cope with all of them.
// Publish spreads this node's phase, and Publish(phase.Gone) is the leave. A driver feeds
// the node through Handle, SetView, Tick, and Flush.
//
// Both methods run under the node's lock, so neither may wait on a socket. A message never
// changes after Send, so an implementation may encode it later on another goroutine.
type Cluster interface {
	Send(to NodeID, m Message)
	Publish(p phase.Phase)
}

type Table struct {
	Name  string
	R     int
	Store *store.Store
}

type Config struct {
	ID NodeID
	// Origin tags this node's versions.
	Origin  uint64
	Clock   *version.Clock
	Tables  []Table
	Cluster Cluster
	// Place defaults to placement.Place.
	Place func(placement.View) *placement.Placement

	// StepTimeout ends an exchange whose peer has gone quiet. It must sit far above what a
	// healthy peer takes on a real network, and docs/design.md derives the 2s default.
	StepTimeout time.Duration
	// RestAfter keeps a peer that failed a shard from being offered it again at once.
	RestAfter time.Duration
	// RetryEvery paces the resend of a queued write.
	RetryEvery time.Duration
	// SyncEvery is the anti-entropy period.
	SyncEvery time.Duration
	// WriteTimeout bounds a write that waits for acknowledgements.
	WriteTimeout time.Duration
	// MaxListings caps exchanges past the digest step, so a burst of differing shards
	// cannot queue seconds of listings ahead of the node's other work.
	MaxListings int
	// MaxReleases caps shards sealed for release, because each refuses writes.
	MaxReleases int
	// ChunkEntries caps one chunk of a transfer, which bounds one hold of the receiver's
	// shard lock. 1024 entries hold it for under 0.4ms (measured, BenchmarkReceive).
	ChunkEntries int

	// Observe, if set, sees what the node did. It runs under the node's lock, so it must
	// not wait on anything.
	Observe func(Event)
	Broken  Broken
}

func (c Config) withDefaults() Config {
	if c.Place == nil {
		c.Place = placement.Place
	}
	c.StepTimeout = cmp.Or(c.StepTimeout, 2*time.Second)
	c.RestAfter = cmp.Or(c.RestAfter, 200*time.Millisecond)
	c.RetryEvery = cmp.Or(c.RetryEvery, 100*time.Millisecond)
	c.SyncEvery = cmp.Or(c.SyncEvery, 30*time.Second)
	c.WriteTimeout = cmp.Or(c.WriteTimeout, time.Second)
	c.MaxListings = cmp.Or(c.MaxListings, 16)
	c.MaxReleases = cmp.Or(c.MaxReleases, 64)
	c.ChunkEntries = min(cmp.Or(c.ChunkEntries, 1024), MaxBatch)
	return c
}

type EventKind uint8

const (
	// Evicted names the eviction in Entry, with its victim's own Version.
	Evicted EventKind = iota + 1
	// Released means a shard was freed on acks earned under its seal.
	Released
	// Exited means the drain ended, and Report says how.
	Exited
)

type Event struct {
	Kind   EventKind
	Table  string
	Entry  store.Entry
	Shard  ShardID
	Report *Report
}

// Report is what a drain leaves behind for the operator.
type Report struct {
	Err error
	// Relaxed has shards that left on one ack where the first half of the budget
	// asked for two.
	Relaxed []ShardID
	// Abandoned has shards that left with no ack.
	Abandoned []ShardID
	// WritesAbandoned counts writes still queued at the deadline.
	WritesAbandoned int
}

type Stats struct {
	// Listings counts Refs calls, which dominate a drain's CPU.
	Listings uint64
	// WritesAhead counts writes a peer refused for a stamp too far ahead.
	WritesAhead uint64
	// WritesNever counts writes a peer can never take.
	WritesNever uint64
	// FreedSinceCompare counts exchanges that reached their last step after this node
	// freed the shard they compared. The design refuses each one.
	FreedSinceCompare uint64
}

type table struct {
	Table
	// writable has the partitions this node is in the write set of, in its view.
	writable [placement.Partitions]bool
	// touched has the partitions that may hold entries, so a tick looks at those
	// and not at every shard.
	touched [placement.Partitions]bool
}

// exitAcks is the most acks a drain asks for. Two survive one crash at R=2 (TLC). More
// would cost a third copy of everything and prove nothing the model has checked.
const exitAcks = 2

// Node runs the protocol for one process. Every entry point takes mu, so one call is
// one atomic step, and a simulated step is a real one. Store locks nest inside mu.
type Node struct {
	cfg    Config
	broken Broken
	mu     sync.Mutex

	phase  phase.Phase
	known  map[NodeID]phase.Phase
	place  *placement.Placement
	tables map[string]*table
	order  []*table

	sessions    map[Session]*session
	nextSession Session
	listing     int
	waiting     []Session

	custody     map[ShardID]*Custody
	custodyList []*Custody
	cooling     map[ShardID]time.Time
	receipts    map[ShardID]map[NodeID]store.Digest

	unsynced map[ShardID]*Unsynced
	pulling  map[ShardID]time.Time
	rejoined []NodeID
	lastTick time.Time

	out     outbox
	writers []*Write

	drain  Drain
	report *Report
	stats  Stats
}

// New starts a node as Joining in view, which must come from a membership layer that
// has heard from the cluster. A node with no view would own every key.
func New(cfg Config, view placement.View) *Node {
	cfg = cfg.withDefaults()
	n := &Node{
		cfg:      cfg,
		broken:   cfg.Broken,
		phase:    phase.Joining,
		known:    make(map[NodeID]phase.Phase, len(view)+1),
		tables:   make(map[string]*table, len(cfg.Tables)),
		sessions: make(map[Session]*session),
		custody:  make(map[ShardID]*Custody),
		cooling:  make(map[ShardID]time.Time),
		receipts: make(map[ShardID]map[NodeID]store.Digest),
		unsynced: make(map[ShardID]*Unsynced),
		pulling:  make(map[ShardID]time.Time),
		out:      newOutbox(),
		drain:    Drain{ExitAcks: exitAcks},
	}
	if cfg.Broken.OneExitAck {
		n.drain.ExitAcks = 1
	}
	for _, t := range cfg.Tables {
		tb := &table{Table: t}
		n.tables[t.Name] = tb
		n.order = append(n.order, tb)
	}
	slices.SortFunc(n.order, func(a, b *table) int { return cmp.Compare(a.Name, b.Name) })
	for _, m := range view {
		n.known[m.ID] = m.Phase
	}
	n.adopt()
	cfg.Cluster.Publish(phase.Joining)
	return n
}

func (n *Node) now() time.Time { return n.cfg.Clock.Now() }

func (n *Node) Phase() phase.Phase {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.phase
}

func (n *Node) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats
}

// Report returns the outcome of a drain, or nil before it ends.
func (n *Node) Report() *Report {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.report
}

// SetView replaces this node's belief about the cluster. A wrong view costs an extra
// copy or a stale read. It decides where data goes and never when data may go.
func (n *Node) SetView(v placement.View) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase == phase.Gone {
		return
	}
	known := make(map[NodeID]phase.Phase, len(v))
	for _, m := range v {
		previous, seen := n.known[m.ID]
		known[m.ID] = max(m.Phase, previous)
		if !seen && m.Phase == phase.Serving {
			n.rejoined = append(n.rejoined, m.ID)
		}
	}
	n.known = known
	n.adopt()
}

// learn takes a peer's phase from a reply. Phase only moves forward, so a stale reply
// cannot revive a draining node.
func (n *Node) learn(peer NodeID, p phase.Phase) {
	if held, ok := n.known[peer]; ok && p > held {
		n.known[peer] = p
		n.adopt()
	}
}

func (n *Node) adopt() {
	n.known[n.cfg.ID] = n.phase
	view := make(placement.View, 0, len(n.known))
	for _, id := range slices.Sorted(maps.Keys(n.known)) {
		view = append(view, placement.Member{ID: id, Phase: n.known[id]})
	}
	n.place = n.cfg.Place(view)
	for _, t := range n.order {
		n.retarget(t)
	}
	n.replaceWrites()
}

// retarget finds the shards this node just entered or left the write set of. Entering
// one means pulling it, and that covers join sync and a new owner alike.
func (n *Node) retarget(t *table) {
	for part := range placement.Partition(placement.Partitions) {
		id := ShardID{t.Name, part}
		in := n.place.InWriteSet(part, t.R, n.cfg.ID)
		switch {
		case in && !t.writable[part]:
			n.unsynced[id] = &Unsynced{ID: id, R: t.R}
		case !in && t.writable[part]:
			delete(n.unsynced, id)
			delete(n.pulling, id)
		}
		t.writable[part] = in
	}
}

func (n *Node) setPhase(p phase.Phase) {
	n.phase = p
	n.cfg.Cluster.Publish(p)
	n.adopt()
}

// Tick runs one reconcile pass. A driver calls it about once every 100ms.
func (n *Node) Tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase == phase.Gone {
		return
	}
	now := n.now()
	n.expireSessions(now)
	n.expireWrites(now)
	n.spendReceipts()
	n.reconcile(now)
	n.lastTick = now
	n.rejoined = nil
}

func (n *Node) reconcile(now time.Time) {
	n.execute(Plan(n.input(now)), now)
}

func (n *Node) input(now time.Time) Input {
	in := Input{
		Drain:       n.drain,
		Now:         now,
		LastTick:    n.lastTick,
		Self:        n.cfg.ID,
		Phase:       n.phase,
		Place:       n.place,
		Custody:     n.sealed(),
		SyncEvery:   n.cfg.SyncEvery,
		MaxReleases: n.cfg.MaxReleases,
		Rejoined:    n.rejoined,
	}
	if n.phase == phase.Draining {
		in.Drain.OutboxEmpty = n.out.size() == 0
		return in
	}
	for _, t := range n.order {
		for part := range placement.Partition(placement.Partitions) {
			if !t.touched[part] {
				continue
			}
			if t.Store.Shard(part).Empty() {
				t.touched[part] = false
				continue
			}
			id := ShardID{t.Name, part}
			if _, sealed := n.custody[id]; !sealed {
				in.Held = append(in.Held, Held{ID: id, R: t.R, Cooling: now.Before(n.cooling[id])})
			}
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(n.unsynced), compareShards) {
		u := *n.unsynced[id]
		u.Pulling = now.Before(n.pulling[id])
		in.Unsynced = append(in.Unsynced, u)
	}
	return in
}

func (n *Node) execute(actions []Action, now time.Time) {
	offers := make(map[NodeID][]OfferItem)
	pulls := make(map[NodeID][]ShardID)
	for _, a := range actions {
		switch a.Kind {
		case PullFrom:
			pulls[a.Peers[0]] = append(pulls[a.Peers[0]], a.Shard)
			n.pulling[a.Shard] = now.Add(n.cfg.StepTimeout)
			n.unsynced[a.Shard].Attempt++
		case MarkSynced:
			n.reconciled(a.Shard)
		case Sync, Handoff:
			for _, peer := range a.Peers {
				offers[peer] = append(offers[peer], n.open(a.Shard, peer, now))
			}
		case Release:
			if !n.broken.StrayRelease {
				n.seal(a.Shard)
			}
			for _, peer := range a.Peers {
				offers[peer] = append(offers[peer], n.open(a.Shard, peer, now))
			}
		case Serve:
			n.setPhase(n.phase.Next(phase.Synced))
		case Exit:
			n.exit(phase.GateOpened, nil)
			return
		case Abandon:
			n.exit(phase.DeadlineEnded, ErrDrainIncomplete)
			return
		}
	}
	for _, peer := range slices.Sorted(maps.Keys(pulls)) {
		for shards := range slices.Chunk(pulls[peer], MaxBatch) {
			n.cfg.Cluster.Send(peer, Pull{Shards: shards})
		}
	}
	for _, peer := range slices.Sorted(maps.Keys(offers)) {
		for items := range slices.Chunk(offers[peer], MaxBatch) {
			n.cfg.Cluster.Send(peer, Offer{Items: items})
		}
	}
}

// reconciled ends the wait on a shard. Any finished exchange into this node counts,
// whoever started it, because the node then holds what that peer held.
func (n *Node) reconciled(id ShardID) {
	delete(n.unsynced, id)
	delete(n.pulling, id)
}

func (n *Node) sealed() []*Custody {
	if n.custodyList == nil {
		n.custodyList = slices.SortedFunc(maps.Values(n.custody), func(a, b *Custody) int {
			return compareShards(a.Shard, b.Shard)
		})
	}
	return n.custodyList
}

func newCustody(id ShardID, r int) *Custody {
	return &Custody{
		Shard:  id,
		R:      r,
		Acks:   make(map[NodeID]struct{}),
		Trying: make(map[NodeID]struct{}),
		Rested: make(map[NodeID]time.Time),
	}
}

// seal freezes a shard for release. A new Custody starts with no acks, and ending the
// shard's sessions means no ack from an earlier seal can reach this one.
func (n *Node) seal(id ShardID) {
	t := n.tables[id.Table]
	t.Store.Shard(id.Part).Seal()
	n.endSessions(id)
	n.custody[id] = newCustody(id, t.R)
	n.custodyList = nil
}

func (n *Node) unseal(id ShardID, now time.Time) {
	n.tables[id.Table].Store.Shard(id.Part).Unseal()
	n.endSessions(id)
	delete(n.custody, id)
	n.custodyList = nil
	n.cooling[id] = now.Add(n.cfg.RestAfter)
}

func (n *Node) free(id ShardID) {
	n.tables[id.Table].Store.Shard(id.Part).Free()
	n.endSessions(id)
	delete(n.custody, id)
	n.custodyList = nil
	n.observe(Event{Kind: Released, Shard: id})
}

// Drain moves this node to Draining and seals every shard. Phase changes first, so a
// receive that runs after this line refuses, and one that ran before it is inside the
// seal. The deadline is the end of the ctx budget. The gate stays shut until Quiesced.
func (n *Node) Drain(deadline time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase != phase.Joining && n.phase != phase.Serving {
		return
	}
	now := n.now()
	n.phase = n.phase.Next(phase.Shutdown)
	if !n.broken.AckAcrossSeals {
		clear(n.sessions)
		n.waiting, n.listing = nil, 0
	}
	clear(n.custody)
	n.custodyList = nil
	for _, t := range n.order {
		for part := range placement.Partition(placement.Partitions) {
			sh := t.Store.Shard(part)
			if !n.broken.WriteDuringDrain {
				sh.Seal()
			}
			if !sh.Empty() {
				id := ShardID{t.Name, part}
				n.custody[id] = newCustody(id, t.R)
				n.creditReceipts(id, sh.Digest())
			}
		}
	}
	n.drain.Started, n.drain.Deadline, n.drain.GateIgnoresAcks = now, deadline, n.broken.ExitWithoutAck
	n.setPhase(n.phase)
	n.reconcile(now)
}

// Quiesced tells the gate that the application's stop function returned.
func (n *Node) Quiesced() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.drain.Quiesced = true
	if n.phase == phase.Draining {
		n.reconcile(n.now())
	}
}

func (n *Node) exit(e phase.Event, err error) {
	report := &Report{Err: err, WritesAbandoned: n.out.size()}
	for _, c := range n.sealed() {
		switch {
		case len(c.Acks) == 0:
			report.Abandoned = append(report.Abandoned, c.Shard)
		case len(c.Acks) < min(c.R, n.drain.ExitAcks):
			report.Relaxed = append(report.Relaxed, c.Shard)
		}
	}
	n.report = report
	n.setPhase(n.phase.Next(e))
	n.observe(Event{Kind: Exited, Report: report})
}

func (n *Node) observe(e Event) {
	if n.cfg.Observe != nil {
		n.cfg.Observe(e)
	}
}

// Handle takes one message from a peer.
func (n *Node) Handle(from NodeID, m Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase == phase.Gone {
		return
	}
	switch m := m.(type) {
	case Pull:
		n.onPull(from, m)
	case Offer:
		n.onOffer(from, m)
	case Compared:
		n.onCompared(from, m)
	case Refs:
		n.onRefs(from, m)
	case Want:
		n.onWant(from, m)
	case Entries:
		n.onEntries(from, m)
	case Outcome:
		n.onOutcome(from, m)
	case Writes:
		n.onWrites(from, m)
	case Written:
		n.onWritten(from, m)
	}
	if n.phase == phase.Draining {
		n.reconcile(n.now())
	}
}
