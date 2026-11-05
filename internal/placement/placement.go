// Package placement derives every role from a membership view with no messages,
// so no node is special and a rollout cannot remove anything the cluster needs.
package placement

import (
	"cmp"
	"hash/fnv"
	"slices"

	"github.com/phroggyy/synccache/internal/phase"
)

const Partitions = 1024

type (
	NodeID    string
	Partition uint16
)

type Member struct {
	ID    NodeID
	Phase phase.Phase
}

type View []Member

// Placement is immutable, so callers can share it behind an atomic pointer.
type Placement struct {
	members []Member
	rank    []uint32 // one row of member indices per partition, best first
}

// Place is pure. Rendezvous scores do not depend on the rest of the view, so
// every node with the same view gets the same ranks, and tables with different
// R share them because top-2 is a prefix of top-3.
func Place(v View) *Placement {
	members := slices.DeleteFunc(slices.Clone(v), func(m Member) bool {
		return m.Phase.Rule().Read == phase.ReadNever
	})
	slices.SortFunc(members, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })

	tags := make([]uint64, len(members))
	for i, m := range members {
		tags[i] = tag(m.ID)
	}

	type scored struct {
		score  uint64
		member uint32
	}
	row := make([]scored, len(members))
	rank := make([]uint32, 0, Partitions*len(members))
	for part := range uint64(Partitions) {
		seed := mix(part)
		for i, t := range tags {
			row[i] = scored{mix(t ^ seed), uint32(i)}
		}
		slices.SortFunc(row, func(a, b scored) int {
			if c := cmp.Compare(b.score, a.score); c != 0 {
				return c
			}
			return cmp.Compare(a.member, b.member)
		})
		for _, s := range row {
			rank = append(rank, s.member)
		}
	}
	return &Placement{members: members, rank: rank}
}

func (p *Placement) row(part Partition) []uint32 {
	n := len(p.members)
	return p.rank[int(part)*n : (int(part)+1)*n]
}

func (p *Placement) Rank(part Partition) []Member {
	row := p.row(part)
	ranked := make([]Member, len(row))
	for i, m := range row {
		ranked[i] = p.members[m]
	}
	return ranked
}

// Roles are in rank order.
type Roles struct {
	Owners   []NodeID
	Incoming []NodeID
	Outgoing []NodeID
}

func (r Roles) WriteSet() []NodeID { return slices.Concat(r.Owners, r.Incoming) }

func (r Roles) ReadOrder() []NodeID { return slices.Concat(r.Owners, r.Outgoing, r.Incoming) }

// Roles cuts the rank row at r, so AllNodes is any r at or past the member count.
func (p *Placement) Roles(part Partition, r int) Roles {
	var roles Roles
	for _, i := range p.row(part) {
		if len(roles.Owners) >= r {
			break
		}
		m := p.members[i]
		switch m.Phase.Rule().Read {
		case phase.ReadFirst:
			roles.Owners = append(roles.Owners, m.ID)
		case phase.ReadAfterOwners:
			if len(roles.Owners)+len(roles.Outgoing) < r {
				roles.Outgoing = append(roles.Outgoing, m.ID)
			}
		case phase.ReadLast:
			if len(roles.Owners)+len(roles.Incoming) < r {
				roles.Incoming = append(roles.Incoming, m.ID)
			}
		}
	}
	return roles
}

// tag must not use a per-process seed, because every node has to compute the
// same ranks.
func tag(id NodeID) uint64 {
	h := fnv.New64a()
	h.Write([]byte(id))
	return mix(h.Sum64())
}

// mix is the splitmix64 finalizer. Pod names differ in a few bytes, and FNV alone
// leaves those differences out of the high bits that decide a rank.
func mix(x uint64) uint64 {
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}
