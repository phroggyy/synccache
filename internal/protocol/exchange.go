package protocol

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
)

// maxChunkBytes closes a chunk or a batch of writes, which ends on the entry that passes it.
const maxChunkBytes = 1 << 20

// MaxBatch is the most items any message but a listing carries. A sender splits at this,
// and a decoder refuses past it, so that a short frame cannot make a node do a shard's work
// millions of times: one comparison costs 12 bytes to ask for and 512 to answer.
const MaxBatch = 1 << 14

// maxSessions caps the exchanges a peer's Pull can open, because each one lasts a
// StepTimeout. It is far past what a node needs, which is a few per shard it holds, and a
// Pull past it is one the puller retries.
const maxSessions = 1 << 18

// MaxEntryBytes is the largest key and value a node takes, so that one entry past a full
// chunk still fits the 64 MiB frame limit in internal/peer. A write past it could never
// reach another node, and it would wait in the outbox for good.
const MaxEntryBytes = 62 << 20

// session is the sender's side of one exchange. The receiver keeps nothing.
type session struct {
	id       Session
	shard    ShardID
	peer     NodeID
	deadline time.Time
	digest   store.Digest
	// held is the generation the receiver compared at, echoed back to it.
	held store.Generation
	// theirs holds the receiver's bucket digests while this waits for a listing slot.
	theirs *[store.Buckets]store.Digest
	listed bool
	// pending has the entries the receiver wants and has not been sent.
	pending []store.Entry
	// chunks counts the chunks sent so far.
	chunks int
}

func (n *Node) open(id ShardID, peer NodeID, now time.Time) OfferItem {
	n.nextSession++
	sh := n.tables[id.Table].Store.Shard(id.Part)
	s := &session{id: n.nextSession, shard: id, peer: peer, deadline: now.Add(n.cfg.StepTimeout), digest: sh.Digest()}
	n.sessions[s.id] = s
	if c := n.custody[id]; c != nil {
		c.Trying[peer] = struct{}{}
	}
	return OfferItem{Session: s.id, Shard: id, Digest: s.digest}
}

// endSessions keeps an exchange from outliving a seal, on either side of the change.
// An ack then has no session to land on, and that is what makes an ack from an earlier
// seal worthless. Without this it would be a stored receipt.
func (n *Node) endSessions(id ShardID) {
	if n.broken.AckAcrossSeals {
		return
	}
	for _, sid := range slices.Sorted(maps.Keys(n.sessions)) {
		if s := n.sessions[sid]; s.shard == id {
			n.dropSession(s)
		}
	}
}

func (n *Node) dropSession(s *session) {
	delete(n.sessions, s.id)
	if s.listed {
		n.listing--
		n.nextListing()
	}
	if i := slices.Index(n.waiting, s.id); i >= 0 {
		n.waiting = slices.Delete(n.waiting, i, i+1)
	}
}

// expireSessions treats one silent exchange as news about the peer and ends all of that
// peer's exchanges. Alone, each would wait its turn for a listing slot and then its own
// timeout, and a drain would spend its budget on a peer that is already gone.
func (n *Node) expireSessions(now time.Time) {
	expired := func(sid Session, s *session) bool {
		return !now.Before(s.deadline) && !slices.Contains(n.waiting, sid)
	}
	silent := make(map[NodeID]bool)
	for sid, s := range n.sessions {
		if expired(sid, s) {
			silent[s.peer] = true
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(n.sessions)) {
		s := n.sessions[sid]
		if s != nil && silent[s.peer] && (expired(sid, s) || !n.broken.ExchangesExpireAlone) {
			n.settle(s, Refused)
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(n.pulling), compareShards) {
		if !now.Before(n.pulling[id]) {
			delete(n.pulling, id)
		}
	}
}

// settle ends an exchange and acts on its verdict. Only here does a node credit an ack.
func (n *Node) settle(s *session, v Verdict) {
	n.dropSession(s)
	c := n.custody[s.shard]
	if c == nil {
		if v == Acked {
			n.keepReceipt(s)
		}
		return
	}
	delete(c.Trying, s.peer)
	active := n.phase != phase.Draining
	switch {
	case v == Acked:
		c.Acks[s.peer] = struct{}{}
		if active && len(c.Acks) >= min(c.R, n.drain.ExitAcks) {
			n.free(s.shard)
		}
	case active:
		n.unseal(s.shard, n.now())
	default:
		c.Rested[s.peer] = n.now().Add(n.cfg.RestAfter)
	}
}

// onPull offers shards to a peer that asked. A sealed sender serves this too, and the
// ack then counts, because the peer holds what the seal froze.
func (n *Node) onPull(from NodeID, m Pull) {
	now := n.now()
	var offer Offer
	for _, id := range m.Shards {
		t := n.tables[id.Table]
		switch {
		case t == nil:
		case t.Store.Shard(id.Part).Empty():
			offer.Empty = append(offer.Empty, id)
		case len(n.sessions) < maxSessions:
			offer.Items = append(offer.Items, n.open(id, from, now))
		}
	}
	n.cfg.Cluster.Send(from, offer)
}

func (n *Node) admitHandoff() bool {
	return n.phase.Rule().AcksHandoff || n.broken.AckWhileDraining
}

// throughSeal is how a broken variant reaches a shard the store refuses to change.
func (n *Node) throughSeal(id ShardID, bypass bool) (reseal func()) {
	sh := n.tables[id.Table].Store.Shard(id.Part)
	if !bypass {
		return func() {}
	}
	sh.Unseal()
	return func() { sh.Seal() }
}

func (n *Node) bypassForHandoff(id ShardID) bool {
	if n.phase == phase.Draining {
		return n.broken.AckWhileDraining
	}
	_, sealed := n.custody[id]
	return sealed && n.broken.SealedHolderAcks
}

func (n *Node) ack(v Verdict) Verdict {
	if v == Acked && n.broken.PeersNeverAck {
		return Refused
	}
	return v
}

func (n *Node) onOffer(from NodeID, m Offer) {
	for _, id := range m.Empty {
		n.reconciled(id)
	}
	if len(m.Items) == 0 {
		return
	}
	results := make([]Comparison, 0, len(m.Items))
	for _, it := range m.Items {
		results = append(results, n.compare(from, it))
	}
	n.cfg.Cluster.Send(from, Compared{Phase: n.phase, Items: results})
}

func (n *Node) compare(from NodeID, it OfferItem) Comparison {
	t := n.tables[it.Shard.Table]
	if t == nil {
		return Comparison{Session: it.Session, Verdict: Refused}
	}
	defer n.throughSeal(it.Shard, n.bypassForHandoff(it.Shard))()
	c, err := t.Store.Shard(it.Shard.Part).Compare(n.admitHandoff, it.Digest)
	switch {
	case err != nil:
		return Comparison{Session: it.Session, Verdict: Refused}
	case c.Same:
		n.reconciled(it.Shard)
		n.voidReceipts(from, it.Shard)
		return Comparison{Session: it.Session, Verdict: n.ack(Acked)}
	default:
		return Comparison{Session: it.Session, Verdict: Differs, Held: c.Held, Buckets: &c.Buckets}
	}
}

func (n *Node) onCompared(from NodeID, m Compared) {
	n.learn(from, m.Phase)
	for _, r := range m.Items {
		s := n.sessions[r.Session]
		if s == nil || s.peer != from {
			continue
		}
		if r.Verdict != Differs {
			n.settle(s, r.Verdict)
			continue
		}
		if s.theirs != nil {
			continue
		}
		s.held, s.theirs = r.Held, r.Buckets
		s.deadline = n.now().Add(n.cfg.StepTimeout)
		n.waiting = append(n.waiting, s.id)
	}
	n.nextListing()
}

// nextListing starts waiting exchanges up to the cap. A listing scans the whole shard,
// so this is the budget for a burst of differing shards.
func (n *Node) nextListing() {
	for n.listing < n.cfg.MaxListings && len(n.waiting) > 0 {
		s := n.sessions[n.waiting[0]]
		n.waiting = n.waiting[1:]
		if s == nil {
			continue
		}
		s.listed = true
		n.listing++
		s.deadline = n.now().Add(n.cfg.StepTimeout)
		n.list(s)
	}
}

func (n *Node) list(s *session) {
	sh := n.tables[s.shard.Table].Store.Shard(s.shard.Part)
	mine := sh.BucketDigests()
	var differ []int
	for b := range store.Buckets {
		if mine[b] != s.theirs[b] {
			differ = append(differ, b)
		}
	}
	n.stats.Listings++
	n.cfg.Cluster.Send(s.peer, Refs{Session: s.id, Shard: s.shard, Held: s.held, Refs: sh.Refs(differ...)})
}

// onRefs compares refs, which proves nothing yet: the shard can change before this
// exchange ends. Only finish earns an ack.
func (n *Node) onRefs(from NodeID, m Refs) {
	t := n.tables[m.Shard.Table]
	if t == nil {
		n.cfg.Cluster.Send(from, Outcome{Session: m.Session, Phase: n.phase, Verdict: Refused})
		return
	}
	sh := t.Store.Shard(m.Shard.Part)
	want := sh.Lacks(m.Refs)
	if n.broken.ExactRefs {
		want = notHeldExactly(sh, m.Refs)
	}
	if len(want) == 0 {
		n.finish(from, m.Session, m.Shard, m.Held, 0, nil, true)
		return
	}
	n.cfg.Cluster.Send(from, Want{Session: m.Session, KeyHashes: want})
}

func (n *Node) onWant(from NodeID, m Want) {
	s := n.sessions[m.Session]
	if s == nil || s.peer != from || s.chunks > 0 {
		return
	}
	entries := n.tables[s.shard.Table].Store.Shard(s.shard.Part).Read(m.KeyHashes)
	if n.broken.HandoffDropsDelete {
		entries = dropBuriedDeletes(entries)
	}
	s.pending = entries
	n.sendChunk(s)
}

// dropBuriedDeletes relies on Read's order, which puts a key's delete after its write.
func dropBuriedDeletes(entries []store.Entry) []store.Entry {
	kept := entries[:0:0]
	for i, e := range entries {
		buried := e.Kind == store.Delete && i > 0 && entries[i-1].Key == e.Key
		if !buried {
			kept = append(kept, e)
		}
	}
	return kept
}

func (n *Node) sendChunk(s *session) {
	size, count := 0, 0
	for count < len(s.pending) && count < n.cfg.ChunkEntries && size < maxChunkBytes {
		size += len(s.pending[count].Key) + len(s.pending[count].Value)
		count++
	}
	chunk := s.pending[:count]
	s.pending = s.pending[count:]
	s.chunks++
	s.deadline = n.now().Add(n.cfg.StepTimeout)
	n.cfg.Cluster.Send(s.peer, Entries{Session: s.id, Shard: s.shard, Held: s.held, Chunk: s.chunks, Entries: chunk, Last: len(s.pending) == 0})
}

func (n *Node) onEntries(from NodeID, m Entries) {
	n.finish(from, m.Session, m.Shard, m.Held, m.Chunk, m.Entries, m.Last)
}

// finish is the Transfer of model/Drain.tla: the one place a receiver earns an ack.
// Store.Receive checks phase, seal, and generation and merges under one shard lock, so
// the ack is true at the instant the lock is held.
func (n *Node) finish(from NodeID, session Session, id ShardID, held store.Generation, chunk int, entries []store.Entry, last bool) {
	t := n.tables[id.Table]
	if t == nil {
		n.cfg.Cluster.Send(from, Outcome{Session: session, Phase: n.phase, Verdict: Refused})
		return
	}
	defer n.throughSeal(id, n.bypassForHandoff(id))()
	err := n.receive(t, id.Part, n.admitHandoff, held, entries)
	if errors.Is(err, store.ErrFreed) && n.broken.AckAfterFree {
		err = n.receive(t, id.Part, n.admitHandoff, store.AnyGeneration, entries)
	}
	v := More
	switch {
	case err != nil:
		v = Refused
	case last:
		v = n.ack(Acked)
		n.reconciled(id)
		n.voidReceipts(from, id)
	}
	n.cfg.Cluster.Send(from, Outcome{Session: session, Phase: n.phase, Verdict: v, Chunk: chunk})
}

// receive is every path into a store on this node, so that evictions are replicated
// whatever the error says.
func (n *Node) receive(t *table, part placement.Partition, admit func() bool, held store.Generation, entries []store.Entry) error {
	t.touched[part] = true
	evicted, err := t.Store.Receive(part, admit, held, entries)
	for _, e := range evicted {
		n.replicateEviction(t, e)
	}
	switch {
	case errors.Is(err, store.ErrAhead):
		n.stats.WritesAhead++
	case errors.Is(err, store.ErrFreed):
		n.stats.FreedSinceCompare++
	}
	return err
}

func (n *Node) onOutcome(from NodeID, m Outcome) {
	n.learn(from, m.Phase)
	s := n.sessions[m.Session]
	if s == nil || s.peer != from {
		return
	}
	if m.Verdict == More {
		if m.Chunk == s.chunks || n.broken.RepeatAdvancesChunks {
			n.sendChunk(s)
		}
		return
	}
	n.settle(s, m.Verdict)
}
