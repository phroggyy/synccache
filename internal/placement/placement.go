package placement

import (
	"cmp"
	"hash/fnv"
	"slices"

	"github.com/phroggyy/synccache/internal/phase"
)

const (
	PartitionBits = 10
	Partitions    = 1 << PartitionBits
)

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
		tags[i] = KeyHash(string(m.ID))
	}

	type scored struct {
		score  uint64
		member uint32
	}
	row := make([]scored, len(members))
	rows := make([]uint32, 0, Partitions*len(members))
	for part := range uint64(Partitions) {
		seed := Mix(part)
		for i, t := range tags {
			row[i] = scored{Mix(t ^ seed), uint32(i)}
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
	p.eachRole(part, r, func(tier phase.ReadTier, id NodeID) bool {
		switch tier {
		case phase.ReadFirst:
			roles.Owners = append(roles.Owners, id)
		case phase.ReadAfterOwners:
			roles.Outgoing = append(roles.Outgoing, id)
		case phase.ReadLast:
			roles.Incoming = append(roles.Incoming, id)
		}
		return true
	})
	return roles
}

// InWriteSet asks what Roles(part, r).WriteSet() would answer, for a caller that scans
// every partition on a view change and has no use for the slices.
func (p *Placement) InWriteSet(part Partition, r int, id NodeID) bool {
	found := false
	p.eachRole(part, r, func(tier phase.ReadTier, member NodeID) bool {
		found = member == id && tier != phase.ReadAfterOwners
		return !found
	})
	return found
}

// AppendWriteSet appends Roles(part, r).WriteSet() to dst, for a write that must not allocate.
func (p *Placement) AppendWriteSet(dst []NodeID, part Partition, r int) []NodeID {
	for _, wanted := range [...]phase.ReadTier{phase.ReadFirst, phase.ReadLast} {
		p.eachRole(part, r, func(tier phase.ReadTier, id NodeID) bool {
			if tier == wanted {
				dst = append(dst, id)
			}
			return true
		})
	}
	return dst
}

func (p *Placement) Owns(part Partition, r int, id NodeID) bool {
	found := false
	p.eachRole(part, r, func(tier phase.ReadTier, member NodeID) bool {
		found = member == id && tier == phase.ReadFirst
		return !found
	})
	return found
}

// eachRole visits the members that hold a role, in rank order, until visit says stop.
func (p *Placement) eachRole(part Partition, r int, visit func(phase.ReadTier, NodeID) bool) {
	var owners, incoming, outgoing int
	for _, i := range p.row(part) {
		if owners >= r {
			return
		}
		m := p.members[i]
		tier := m.Phase.Rule().Read
		switch {
		case tier == phase.ReadFirst:
			owners++
		case tier == phase.ReadAfterOwners && owners+outgoing < r:
			outgoing++
		case tier == phase.ReadLast && owners+incoming < r:
			incoming++
		default:
			continue
		}
		if !visit(tier, m.ID) {
			return
		}
	}
}

// KeyHash is wire format, because every node must route a key the same way. The
// top bits pick the partition, and the store cuts its digest bucket from the bits
// below them, so the keys of one shard spread over every bucket.
func KeyHash(key string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return Mix(h.Sum64())
}

func PartitionOf(keyHash uint64) Partition { return Partition(keyHash >> (64 - PartitionBits)) }

// Mix is the splitmix64 finalizer. Pod names differ in a few bytes, and FNV alone
// leaves those differences out of the high bits that decide a rank.
func Mix(x uint64) uint64 {
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}
