package protocol

import (
	"maps"
	"slices"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
)

// keepReceipt and the rest of this file exist only for the StrayRelease variants. The
// design has no receipts: TLC proved that storing one across time loses data with no
// crash, and these rebuild that mistake so a test can watch it happen.
func (n *Node) keepReceipt(s *session) {
	if !n.broken.StrayRelease {
		return
	}
	if n.broken.UpwardOnly && !n.ranksAbove(s.peer, s.shard.Part) {
		return
	}
	if n.receipts[s.shard] == nil {
		n.receipts[s.shard] = make(map[NodeID]store.Digest)
	}
	n.receipts[s.shard][s.peer] = s.digest
}

// creditReceipts is the model's stored ack reaching a drainer's gate.
func (n *Node) creditReceipts(id ShardID, sealed store.Digest) {
	for peer, held := range n.receipts[id] {
		if held == sealed {
			n.custody[id].Acks[peer] = struct{}{}
		}
	}
}

func (n *Node) ranksAbove(peer NodeID, part placement.Partition) bool {
	for _, m := range n.place.Rank(part) {
		switch m.ID {
		case peer:
			return true
		case n.cfg.ID:
			return false
		}
	}
	return false
}

func (n *Node) voidReceipts(from NodeID, id ShardID) {
	if n.broken.VoidReceipts && n.known[from] == phase.Draining {
		delete(n.receipts, id)
	}
}

// spendReceipts frees a shard this node believes it no longer belongs on, on receipts
// from earlier exchanges that still name its digest.
func (n *Node) spendReceipts() {
	if !n.broken.StrayRelease || n.phase == phase.Draining {
		return
	}
	for _, id := range slices.SortedFunc(maps.Keys(n.receipts), compareShards) {
		t := n.tables[id.Table]
		if slices.Contains(n.place.Roles(id.Part, t.R).WriteSet(), n.cfg.ID) {
			continue
		}
		sh := t.Store.Shard(id.Part)
		current := sh.Digest()
		matching := 0
		for _, held := range n.receipts[id] {
			if held == current {
				matching++
			}
		}
		if matching >= min(t.R, n.drain.ExitAcks) {
			sh.Seal()
			sh.Free()
			delete(n.receipts, id)
			n.observe(Event{Kind: Released, Shard: id})
		}
	}
}
