package protocol

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
)

// reading is everything a Get touches. A read cannot lose data, so it needs none of the
// node's guarantees, and Shard.Lacks is safe beside it because Store.Lookup changes only LRU
// order. place and phase repeat the node's own, for a reader that holds no lock.
type reading struct {
	place atomic.Pointer[placement.Placement]
	phase atomic.Uint32
	ahead atomic.Uint64

	mu   sync.Mutex
	next uint64
	open map[uint64]*Read
}

// Read is a Get this node could not answer alone. A driver asks Peers in order, reads
// Answers, and ends it with EndRead. It decides when to ask, because hedging needs a clock
// and this package has no goroutines.
type Read struct {
	id    uint64
	table string
	key   string
	Peers []NodeID
	// Answers has room for one answer from each peer, so that no answer ever waits.
	Answers chan Found
}

// Get answers from this node's own shard when it owns that shard, has reconciled it, and holds
// an entry for the key. A delete ends the read there as a miss, as a value ends it as a hit.
// Holding nothing proves little. A node that enters a write set pulls once, and a writer whose
// view lags can still send past it, so an owner can lack a key the other owners hold until the
// next anti-entropy pass. Every other case gets back a Read to ask the read order with.
func (n *Node) Get(table, key string) (value []byte, hit bool, remote *Read, err error) {
	t := n.tables[table]
	switch {
	case t == nil:
		return nil, false, nil, ErrNoTable
	case n.Phase() == phase.Gone:
		return nil, false, nil, ErrClosed
	}
	part := partitionOf(key)
	settled := t.settled[part].Load()
	if settled {
		if e, held := t.Store.Lookup(key); held {
			return e.Value, e.Kind != store.Delete, nil, nil
		}
	}
	peers := n.reading.place.Load().Roles(part, t.R).ReadOrder()
	if settled {
		peers = slices.DeleteFunc(peers, func(id NodeID) bool { return id == n.cfg.ID })
	}
	if len(peers) == 0 {
		return nil, false, nil, nil
	}
	r := &Read{table: table, key: key, Peers: peers, Answers: make(chan Found, len(peers))}
	n.reading.mu.Lock()
	n.reading.next++
	r.id = n.reading.next
	n.reading.open[r.id] = r
	n.reading.mu.Unlock()
	return nil, false, r, nil
}

func (n *Node) Ask(r *Read, peer NodeID) {
	if peer != n.cfg.ID {
		n.cfg.Cluster.Send(peer, Lookup{Read: r.id, Table: r.table, Key: r.key})
		return
	}
	r.answer(n.tables[r.table].found(r.id, r.key))
}

func (t *table) found(read uint64, key string) Found {
	e, held := t.Store.Lookup(key)
	if !held {
		return Found{Read: read}
	}
	deleted := e.Kind == store.Delete
	return Found{Read: read, Hit: !deleted, Tombstone: deleted, Version: e.Version, Value: e.Value}
}

// EndRead forgets a Read. An answer that arrives later finds nothing and goes nowhere.
func (n *Node) EndRead(r *Read) {
	n.reading.mu.Lock()
	defer n.reading.mu.Unlock()
	delete(n.reading.open, r.id)
}

func (r *Read) answer(f Found) {
	select {
	case r.Answers <- f:
	default:
	}
}

// onLookup holds no node lock, and it answers in every phase but Gone. A Joining node's
// partly filled shard comes last in the read order, and a sealed shard still serves reads.
func (n *Node) onLookup(from NodeID, m Lookup) {
	if n.Phase() == phase.Gone {
		return
	}
	found := Found{Read: m.Read}
	if t := n.tables[m.Table]; t != nil {
		found = t.found(m.Read, m.Key)
	}
	n.cfg.Cluster.Send(from, found)
}

// onFound takes an answer only from a node the read asks. A stamp past what Store.Apply would
// take counts as a miss, so a peer's bad clock cannot hide a value behind a delete.
func (n *Node) onFound(from NodeID, m Found) {
	n.reading.mu.Lock()
	r := n.reading.open[m.Read]
	n.reading.mu.Unlock()
	if r == nil || !slices.Contains(r.Peers, from) {
		return
	}
	if !n.cfg.Clock.Observe(m.Version.Stamp) {
		n.reading.ahead.Add(1)
		m = Found{Read: m.Read}
	}
	r.answer(m)
}
