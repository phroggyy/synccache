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

type Placement struct {
	members []Member
	rows    []uint32
}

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
	rows := make([]uint32, 0, Partitions*len(members))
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
			rows = append(rows, s.member)
		}
	}
	return &Placement{members: members, rows: rows}
}

func (p *Placement) row(part Partition) []uint32 {
	n := len(p.members)
	return p.rows[int(part)*n : (int(part)+1)*n]
}

func (p *Placement) Rank(part Partition) []Member {
	row := p.row(part)
	ranked := make([]Member, len(row))
	for i, m := range row {
		ranked[i] = p.members[m]
	}
	return ranked
}

type Roles struct {
	Owners   []NodeID
	Incoming []NodeID
	Outgoing []NodeID
}

func (r Roles) WriteSet() []NodeID { return slices.Concat(r.Owners, r.Incoming) }

func (r Roles) ReadOrder() []NodeID { return slices.Concat(r.Owners, r.Outgoing, r.Incoming) }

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
