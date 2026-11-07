package protocol

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// Write is one Set or Delete in progress. Done closes when it has what it asked for.
type Write struct {
	Version version.Version
	done    chan struct{}
	err     error
	need    int
	holders map[NodeID]struct{}
	// deadline is zero for a write nobody waits on.
	deadline time.Time
	// through marks a write from a draining node. It holds no place in the outbox past
	// its deadline, because its caller has seen the failure and the gate must not wait.
	through bool
}

func (w *Write) Done() <-chan struct{} { return w.done }

// Err is valid once Done has closed.
func (w *Write) Err() error { return w.err }

func (w *Write) finish(err error) {
	select {
	case <-w.done:
	default:
		w.err = err
		close(w.done)
	}
}

func (w *Write) finished() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

func (w *Write) giveUp() {
	if len(w.holders) == 0 {
		w.finish(ErrNoCarrier)
	} else {
		w.finish(ErrTooFewAcks)
	}
}

func (w *Write) heldBy(id NodeID) {
	w.holders[id] = struct{}{}
	if len(w.holders) >= w.need {
		w.finish(nil)
	}
}

// slot is what the outbox coalesces on. Kind is part of it because a delete under a
// later write must still arrive: on a table that evicts, the delete outlasts the write.
// A merge table adds Version, because a later write there does not replace an earlier
// one.
type slot struct {
	table   string
	key     string
	kind    store.Kind
	version version.Version
}

func compareSlots(a, b slot) int {
	return cmp.Or(cmp.Compare(a.table, b.table), cmp.Compare(a.key, b.key), cmp.Compare(a.kind, b.kind),
		cmp.Compare(a.version.Stamp, b.version.Stamp), cmp.Compare(a.version.Origin, b.version.Origin))
}

type queued struct {
	table   string
	entry   store.Entry
	waiters []*Write
	sendAt  time.Time
}

// held reports whether some node has applied this entry. The exchange can then bring it
// to a target that had no room, so that target need not keep a place in the outbox.
func (q *queued) held() bool {
	return slices.ContainsFunc(q.waiters, func(w *Write) bool {
		return w.Version == q.entry.Version && len(w.holders) > 0
	})
}

func (q *queued) holdsHere(self NodeID) bool {
	return slices.ContainsFunc(q.waiters, func(w *Write) bool {
		_, held := w.holders[self]
		return w.Version == q.entry.Version && held
	})
}

// placeOverhead approximates one place in the outbox past its key and value: the queued
// entry, its map slot, and the Write behind it. TestOutboxHeapStaysUnderItsCharge holds
// it to the measured heap.
const placeOverhead = 640

// charge is what one place costs against MaxOutboxBytes. Every place pays for the value,
// though the places of one write share it, so that the heap stays under the sum.
func (q *queued) charge() int64 {
	return int64(len(q.entry.Key)+len(q.entry.Value)) + placeOverhead
}

// outbox keeps a write for each target until that target applies it. unplaced has
// writes with no target in view. Every place goes in through put and out through take
// or uncharge, because bytes must equal the sum of what the places charge.
type outbox struct {
	peers    map[NodeID]map[slot]*queued
	unplaced map[slot]*queued
	bytes    int64
}

func newOutbox() outbox {
	return outbox{peers: make(map[NodeID]map[slot]*queued), unplaced: make(map[slot]*queued)}
}

func (o *outbox) size() int {
	size := len(o.unplaced)
	for _, q := range o.peers {
		size += len(q)
	}
	return size
}

// put coalesces a write into its place. A finished waiter on the entry this replaces has
// nothing left to learn, and keeping it would let one hot key grow the outbox past what its
// one place charges.
func (o *outbox) put(queue map[slot]*queued, s slot, q *queued) {
	held := queue[s]
	if held == nil {
		queue[s] = &queued{table: q.table, entry: q.entry, waiters: slices.Clone(q.waiters), sendAt: q.sendAt}
		o.bytes += q.charge()
		return
	}
	if q.entry.Version.After(held.entry.Version) {
		o.bytes += q.charge() - held.charge()
		held.entry, held.sendAt = q.entry, q.sendAt
		held.waiters = slices.DeleteFunc(held.waiters, (*Write).finished)
	}
	held.waiters = append(held.waiters, q.waiters...)
}

func (o *outbox) add(peer NodeID, s slot, q *queued) {
	if o.peers[peer] == nil {
		o.peers[peer] = make(map[slot]*queued)
	}
	o.put(o.peers[peer], s, q)
}

func (o *outbox) take(queue map[slot]*queued, s slot) {
	o.bytes -= queue[s].charge()
	delete(queue, s)
}

func (o *outbox) remove(peer NodeID, s slot) {
	o.take(o.peers[peer], s)
	if len(o.peers[peer]) == 0 {
		delete(o.peers, peer)
	}
}

func (o *outbox) uncharge(queue map[slot]*queued) {
	for _, q := range queue {
		o.bytes -= q.charge()
	}
}

// admits is the cap, and it applies only to what is new. Nothing in the outbox is ever
// dropped to make room, so re-placing a write can pass it. An empty outbox takes anything,
// so that a value larger than the cap can still leave.
func (n *Node) admits(cost int64) bool {
	return n.out.bytes == 0 || n.out.bytes+cost <= n.cfg.MaxOutboxBytes
}

func (n *Node) slotOf(t *table, e store.Entry) slot {
	s := slot{table: t.Name, key: e.Key, kind: e.Kind}
	if n.broken.CoalesceAcrossKinds {
		s.kind = store.Write
	}
	if t.Store.Merges() {
		s.version = e.Version
	}
	return s
}

func partitionOf(key string) placement.Partition {
	return placement.PartitionOf(placement.KeyHash(key))
}

func (n *Node) writeSet(t *table, part placement.Partition) []NodeID {
	return n.place.Roles(part, t.R).WriteSet()
}

// Set writes a value. acks is how many nodes must hold it before Done closes, and zero
// returns once the write is queued. A draining node writes through to the write set
// and fails with ErrNoCarrier if nobody takes the write. The store, the outbox, and a
// link's queue all keep value as it is, so the caller must never change it afterwards.
func (n *Node) Set(table, key string, value []byte, acks int) *Write {
	return n.write(table, store.Entry{Key: key, Value: value, Kind: store.Write}, acks)
}

func (n *Node) Delete(table, key string, acks int) *Write {
	return n.write(table, store.Entry{Key: key, Kind: store.Delete}, acks)
}

func (n *Node) write(table string, e store.Entry, acks int) *Write {
	n.mu.Lock()
	defer n.mu.Unlock()
	stamp := n.cfg.Clock.Next
	if e.Kind == store.Delete && !n.broken.DeleteStampedAsAWrite {
		stamp = n.cfg.Clock.NextDelete
	}
	e.Version = version.Version{Stamp: stamp(), Origin: n.cfg.Origin}
	w := &Write{Version: e.Version, done: make(chan struct{}), need: acks, holders: make(map[NodeID]struct{})}
	t := n.tables[table]
	switch {
	case t == nil:
		w.finish(ErrNoTable)
		return w
	case n.phase == phase.Gone:
		w.finish(ErrNoCarrier)
		return w
	case e.Kind == store.Delete && t.Store.Merges():
		w.finish(store.ErrMergeTombstone)
		return w
	case !t.Store.Fits(e):
		w.finish(store.ErrFull)
		return w
	case len(e.Key)+len(e.Value) > MaxEntryBytes:
		w.finish(ErrTooLarge)
		return w
	}
	now := n.now()
	if n.phase == phase.Draining && !n.broken.WriteDuringDrain {
		w.need, w.through = max(acks, 1), true
	}
	if w.need > 0 {
		w.deadline = now.Add(n.cfg.WriteTimeout)
		n.writers = append(n.writers, w)
	}
	s := n.slotOf(t, e)
	q := &queued{table: table, entry: e, waiters: []*Write{w}}
	part := partitionOf(e.Key)
	var room [8]NodeID
	targets := n.place.AppendWriteSet(room[:0], part, t.R)
	if n.broken.WriteDuringDrain && n.phase == phase.Draining {
		targets = []NodeID{n.cfg.ID}
	}
	places := len(targets)
	held, sealed := false, false
	if slices.Contains(targets, n.cfg.ID) {
		places--
		switch err := n.applyLocally(t, part, e); {
		case err == nil:
			held = true
		case errors.Is(err, store.ErrSealed):
			sealed = true
			places++
		default:
			w.finish(err)
			return w
		}
	}
	if len(targets) == 0 {
		places++
	}
	if places > 0 && !n.admits(int64(places)*q.charge()) {
		n.refuseAtCap(w, held)
		return w
	}
	for _, peer := range targets {
		if peer != n.cfg.ID {
			n.out.add(peer, s, q)
		}
	}
	switch {
	case held:
		w.heldBy(n.cfg.ID)
	case sealed:
		n.out.add(n.cfg.ID, s, q)
	case len(targets) == 0:
		n.out.put(n.out.unplaced, s, q)
	}
	if w.need == 0 {
		w.finish(nil)
	}
	return w
}

// refuseAtCap ends a write the outbox has no room for. One this node holds still has a
// copy, and the exchange carries it to the other targets, so only its acks are lost. One
// nobody holds has no copy at all, which is the operator's rule for a full table: without
// an eviction to make room, the writer gets the error.
func (n *Node) refuseAtCap(w *Write, held bool) {
	switch {
	case !held:
		n.stats.OutboxRefused++
		w.finish(store.ErrFull)
	case w.need > 1:
		n.stats.OutboxBypassed++
		w.holders[n.cfg.ID] = struct{}{}
		w.finish(ErrTooFewAcks)
	default:
		n.stats.OutboxBypassed++
		w.heldBy(n.cfg.ID)
	}
}

func (n *Node) admitWrite() bool {
	return n.phase.Rule().GetsWrites || n.broken.WriteDuringDrain
}

func (n *Node) applyLocally(t *table, part placement.Partition, e store.Entry) error {
	id := ShardID{t.Name, part}
	_, sealed := n.custody[id]
	defer n.throughSeal(id, sealed && n.broken.SealedHolderWrites)()
	return n.receive(t, part, n.admitWrite, store.AnyGeneration, []store.Entry{e})
}

// replicateEviction sends an eviction down the write path. It carries its victim's own
// Version, so it cannot delete a write the evicting node never saw.
//
// A replica that misses an eviction keeps its copy until that expires, so the cap may
// refuse one, and only a write's own copy has to fit.
func (n *Node) replicateEviction(t *table, e store.Entry) {
	n.observe(Event{Kind: Evicted, Table: t.Name, Entry: e})
	if n.broken.EvictionStampedNow {
		e.Version = version.Version{Stamp: n.cfg.Clock.Next(), Origin: n.cfg.Origin}
	}
	q := &queued{table: t.Name, entry: e}
	if !n.admits(q.charge()) {
		n.stats.EvictionsUnsent++
		return
	}
	n.queueForWriteSet(q, n.slotOf(t, e), true)
}

// queueForWriteSet queues a write for its write set as this node sees it now.
func (n *Node) queueForWriteSet(q *queued, s slot, skipSelf bool) {
	t := n.tables[q.table]
	targets := n.writeSet(t, partitionOf(q.entry.Key))
	placed := false
	for _, peer := range targets {
		if peer == n.cfg.ID && (skipSelf || q.holdsHere(peer)) {
			continue
		}
		n.out.add(peer, s, q)
		placed = true
	}
	if !placed && !slices.Contains(targets, n.cfg.ID) {
		n.out.put(n.out.unplaced, s, q)
	}
}

// replaceWrites moves writes off peers that can no longer take them. A refusal or a
// view change both end here, so a lagging writer needs no special case during a drain.
func (n *Node) replaceWrites() {
	for _, peer := range slices.Sorted(maps.Keys(n.out.peers)) {
		if p, ok := n.known[peer]; ok && p.Rule().GetsWrites {
			continue
		}
		queue := n.out.peers[peer]
		delete(n.out.peers, peer)
		n.out.uncharge(queue)
		for _, s := range slices.SortedFunc(maps.Keys(queue), compareSlots) {
			n.queueForWriteSet(queue[s], s, false)
		}
	}
	unplaced := n.out.unplaced
	n.out.unplaced = make(map[slot]*queued)
	n.out.uncharge(unplaced)
	for _, s := range slices.SortedFunc(maps.Keys(unplaced), compareSlots) {
		n.queueForWriteSet(unplaced[s], s, false)
	}
}

// Flush sends queued writes that are due. A driver calls it about every 5ms while
// Queued is above zero.
func (n *Node) Flush() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase == phase.Gone {
		return
	}
	now := n.now()
	for _, peer := range slices.Sorted(maps.Keys(n.out.peers)) {
		var items []WriteItem
		size := 0
		queue := n.out.peers[peer]
		for _, s := range n.due(queue, now) {
			q := queue[s]
			q.sendAt = now.Add(n.cfg.RetryEvery)
			if peer == n.cfg.ID {
				n.flushLocally(s, q)
				continue
			}
			items = append(items, WriteItem{Table: q.table, Entry: q.entry})
			size += len(q.entry.Key) + len(q.entry.Value)
			if size >= maxChunkBytes || len(items) >= MaxBatch {
				n.cfg.Cluster.Send(peer, Writes{Items: items})
				items, size = nil, 0
			}
		}
		if len(items) > 0 {
			n.cfg.Cluster.Send(peer, Writes{Items: items})
		}
	}
}

// due lists the places ready to send, in an order a seeded run can repeat. A place waiting
// out its retry costs nothing here but the scan, so a long queue to a dead peer does not
// turn every flush into a sort.
func (n *Node) due(queue map[slot]*queued, now time.Time) []slot {
	var ready []slot
	for s, q := range queue {
		if !now.Before(q.sendAt) {
			ready = append(ready, s)
		}
	}
	slices.SortFunc(ready, compareSlots)
	return ready
}

func (n *Node) flushLocally(s slot, q *queued) {
	t := n.tables[q.table]
	part := partitionOf(q.entry.Key)
	switch err := n.applyLocally(t, part, q.entry); {
	case err == nil:
		n.out.remove(n.cfg.ID, s)
		for _, w := range q.waiters {
			w.heldBy(n.cfg.ID)
		}
	case errors.Is(err, store.ErrSealed):
		if !slices.Contains(n.writeSet(t, part), n.cfg.ID) {
			n.out.remove(n.cfg.ID, s)
			n.queueForWriteSet(q, s, false)
		}
	case errors.Is(err, store.ErrFull):
	default:
		n.out.remove(n.cfg.ID, s)
		for _, w := range q.waiters {
			w.finish(err)
		}
	}
}

// Queued counts writes waiting for a target.
func (n *Node) Queued() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.out.size()
}

func (n *Node) OutboxDrift() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	var sum int64
	for _, queue := range n.out.peers {
		for _, q := range queue {
			sum += q.charge()
		}
	}
	for _, q := range n.out.unplaced {
		sum += q.charge()
	}
	return n.out.bytes - sum
}

// Pending reports the newest version of a key and kind in this node's outbox.
func (n *Node) Pending(table, key string, kind store.Kind) (newest version.Version) {
	n.mu.Lock()
	defer n.mu.Unlock()
	note := func(q *queued) {
		if q.table == table && q.entry.Key == key && q.entry.Kind == kind && q.entry.Version.After(newest) {
			newest = q.entry.Version
		}
	}
	for _, queue := range n.out.peers {
		for _, q := range queue {
			note(q)
		}
	}
	for _, q := range n.out.unplaced {
		note(q)
	}
	return newest
}

func (n *Node) onWrites(from NodeID, m Writes) {
	results := make([]WriteResult, 0, len(m.Items))
	for _, it := range m.Items {
		r := WriteResult{Table: it.Table, Key: it.Entry.Key, Kind: it.Entry.Kind, Version: it.Entry.Version}
		t := n.tables[it.Table]
		if t == nil {
			r.Outcome = WriteNever
			results = append(results, r)
			continue
		}
		switch err := n.applyLocally(t, partitionOf(it.Entry.Key), it.Entry); {
		case err == nil:
			r.Outcome = Applied
		case errors.Is(err, store.ErrFull):
			r.Outcome = WriteFull
		case errors.Is(err, store.ErrAhead):
			r.Outcome = WriteAhead
		case errors.Is(err, store.ErrMergeTombstone):
			r.Outcome = WriteNever
		default:
			r.Outcome = WriteRefused
		}
		results = append(results, r)
	}
	n.cfg.Cluster.Send(from, Written{Phase: n.phase, Items: results})
}

func (n *Node) onWritten(from NodeID, m Written) {
	n.learn(from, m.Phase)
	for _, r := range m.Items {
		t := n.tables[r.Table]
		if t == nil {
			continue
		}
		s := n.slotOf(t, store.Entry{Key: r.Key, Kind: r.Kind, Version: r.Version})
		q := n.out.peers[from][s]
		if q == nil || q.entry.Version.After(r.Version) {
			continue
		}
		switch r.Outcome {
		case Applied:
			n.out.remove(from, s)
			for _, w := range q.waiters {
				w.heldBy(from)
			}
		case WriteAhead:
			n.out.remove(from, s)
			n.stats.WritesAhead++
			for _, w := range q.waiters {
				w.finish(store.ErrAhead)
			}
		case WriteNever:
			n.out.remove(from, s)
			n.stats.WritesNever++
		case WriteFull:
			if q.held() {
				n.out.remove(from, s)
				n.stats.FullTargets++
			} else {
				q.sendAt = n.now().Add(n.cfg.FullRetryEvery)
			}
		case WriteRefused:
			if !slices.Contains(n.writeSet(t, partitionOf(r.Key)), from) {
				n.out.remove(from, s)
				n.queueForWriteSet(q, s, false)
			}
		}
	}
}

func (n *Node) expireWrites(now time.Time) {
	kept := n.writers[:0]
	for _, w := range n.writers {
		if w.finished() {
			continue
		}
		if now.Before(w.deadline) {
			kept = append(kept, w)
			continue
		}
		if w.through {
			n.forget(w)
		}
		w.giveUp()
	}
	n.writers = kept
}

// giveUpOnWrites ends what is still waiting when the node leaves. Nothing ticks or answers
// after that, so a caller with no deadline of its own would otherwise wait forever.
func (n *Node) giveUpOnWrites() {
	for _, w := range n.writers {
		w.giveUp()
	}
	n.writers = nil
}

// forget takes a failed write out of the outbox, unless a later write shares its slot.
func (n *Node) forget(w *Write) {
	drop := func(queue map[slot]*queued) {
		for _, s := range slices.SortedFunc(maps.Keys(queue), compareSlots) {
			q := queue[s]
			q.waiters = slices.DeleteFunc(q.waiters, func(other *Write) bool { return other == w })
			if len(q.waiters) == 0 && q.entry.Version == w.Version {
				n.out.take(queue, s)
			}
		}
	}
	for _, peer := range slices.Sorted(maps.Keys(n.out.peers)) {
		drop(n.out.peers[peer])
		if len(n.out.peers[peer]) == 0 {
			delete(n.out.peers, peer)
		}
	}
	drop(n.out.unplaced)
}
