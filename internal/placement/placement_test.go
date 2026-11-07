package placement

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/phroggyy/synccache/internal/phase"
)

func serving(id NodeID) Member  { return Member{id, phase.Serving} }
func joining(id NodeID) Member  { return Member{id, phase.Joining} }
func draining(id NodeID) Member { return Member{id, phase.Draining} }
func gone(id NodeID) Member     { return Member{id, phase.Gone} }

func ids(members []Member) []NodeID {
	out := make([]NodeID, len(members))
	for i, m := range members {
		out[i] = m.ID
	}
	return out
}

func partitionRanked(t *testing.T, p *Placement, order []Member) Partition {
	t.Helper()
	for part := range Partition(Partitions) {
		if slices.Equal(p.Rank(part), order) {
			return part
		}
	}
	t.Fatalf("no partition ranks %v", order)
	return 0
}

func TestRoles(t *testing.T) {
	tests := []struct {
		name     string
		ranked   []Member
		r        int
		owners   []NodeID
		incoming []NodeID
		outgoing []NodeID
		writes   []NodeID
		reads    []NodeID
	}{
		{
			name:     "worked R=2 example midway through a rollout",
			ranked:   []Member{draining("pod-c"), serving("pod-a"), joining("pod-f"), serving("pod-b"), serving("pod-e")},
			r:        2,
			owners:   []NodeID{"pod-a", "pod-b"},
			incoming: []NodeID{"pod-f"},
			outgoing: []NodeID{"pod-c"},
			writes:   []NodeID{"pod-a", "pod-b", "pod-f"},
			reads:    []NodeID{"pod-a", "pod-b", "pod-c", "pod-f"},
		},
		{
			name:   "steady state has only owners",
			ranked: []Member{serving("pod-b"), serving("pod-e"), serving("pod-a")},
			r:      2,
			owners: []NodeID{"pod-b", "pod-e"},
			writes: []NodeID{"pod-b", "pod-e"},
			reads:  []NodeID{"pod-b", "pod-e"},
		},
		{
			name:   "joiner past the first R of serving and joining has no role",
			ranked: []Member{serving("pod-a"), serving("pod-b"), joining("pod-c")},
			r:      2,
			owners: []NodeID{"pod-a", "pod-b"},
			writes: []NodeID{"pod-a", "pod-b"},
			reads:  []NodeID{"pod-a", "pod-b"},
		},
		{
			name:     "only the joiners inside the first R are incoming",
			ranked:   []Member{joining("pod-a"), joining("pod-b"), serving("pod-c")},
			r:        2,
			owners:   []NodeID{"pod-c"},
			incoming: []NodeID{"pod-a", "pod-b"},
			writes:   []NodeID{"pod-c", "pod-a", "pod-b"},
			reads:    []NodeID{"pod-c", "pod-a", "pod-b"},
		},
		{
			name:   "drainer past the first R of serving and draining has no role",
			ranked: []Member{serving("pod-a"), serving("pod-b"), draining("pod-c")},
			r:      2,
			owners: []NodeID{"pod-a", "pod-b"},
			writes: []NodeID{"pod-a", "pod-b"},
			reads:  []NodeID{"pod-a", "pod-b"},
		},
		{
			name:     "joiners do not push a drainer out of the first R",
			ranked:   []Member{joining("pod-a"), joining("pod-b"), draining("pod-c"), serving("pod-e")},
			r:        1,
			owners:   []NodeID{"pod-e"},
			incoming: []NodeID{"pod-a"},
			outgoing: []NodeID{"pod-c"},
			writes:   []NodeID{"pod-e", "pod-a"},
			reads:    []NodeID{"pod-e", "pod-c", "pod-a"},
		},
		{
			name:     "drainers do not push a joiner out of the first R",
			ranked:   []Member{draining("pod-a"), draining("pod-b"), joining("pod-c"), serving("pod-e")},
			r:        1,
			owners:   []NodeID{"pod-e"},
			incoming: []NodeID{"pod-c"},
			outgoing: []NodeID{"pod-a"},
			writes:   []NodeID{"pod-e", "pod-c"},
			reads:    []NodeID{"pod-e", "pod-a", "pod-c"},
		},
		{
			name:     "only joiners leaves no owners",
			ranked:   []Member{joining("pod-a"), joining("pod-b"), joining("pod-c")},
			r:        2,
			incoming: []NodeID{"pod-a", "pod-b"},
			writes:   []NodeID{"pod-a", "pod-b"},
			reads:    []NodeID{"pod-a", "pod-b"},
		},
		{
			name:     "only drainers leaves an empty write set",
			ranked:   []Member{draining("pod-a"), draining("pod-b"), draining("pod-c")},
			r:        2,
			outgoing: []NodeID{"pod-a", "pod-b"},
			reads:    []NodeID{"pod-a", "pod-b"},
		},
		{
			name:     "R past the member count takes every member",
			ranked:   []Member{draining("pod-a"), serving("pod-b"), joining("pod-c"), serving("pod-e")},
			r:        4,
			owners:   []NodeID{"pod-b", "pod-e"},
			incoming: []NodeID{"pod-c"},
			outgoing: []NodeID{"pod-a"},
			writes:   []NodeID{"pod-b", "pod-e", "pod-c"},
			reads:    []NodeID{"pod-b", "pod-e", "pod-a", "pod-c"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Place(View(tt.ranked))
			got := p.Roles(partitionRanked(t, p, tt.ranked), tt.r)
			for _, c := range []struct {
				role      string
				got, want []NodeID
			}{
				{"owners", got.Owners, tt.owners},
				{"incoming", got.Incoming, tt.incoming},
				{"outgoing", got.Outgoing, tt.outgoing},
				{"write set", got.WriteSet(), tt.writes},
				{"read order", got.ReadOrder(), tt.reads},
			} {
				if !slices.Equal(c.got, c.want) {
					t.Errorf("%s = %v, want %v", c.role, c.got, c.want)
				}
			}
		})
	}
}

func TestGoneMembersHaveNoRankAndNoRole(t *testing.T) {
	p := Place(View{gone("pod-a"), serving("pod-b"), gone("pod-c"), serving("pod-e")})
	for part := range Partition(Partitions) {
		if got := p.Rank(part); len(got) != 2 {
			t.Fatalf("partition %d rank = %v", part, got)
		}
		roles := p.Roles(part, 3)
		if got := roles.ReadOrder(); len(got) != 2 || slices.Contains(got, "pod-a") || slices.Contains(got, "pod-c") {
			t.Fatalf("partition %d read order = %v", part, got)
		}
	}
}

func TestEmptyViewHasNoRoles(t *testing.T) {
	p := Place(nil)
	for part := range Partition(Partitions) {
		if got := p.Roles(part, 3); !reflect.DeepEqual(got, Roles{}) {
			t.Fatalf("partition %d roles = %+v", part, got)
		}
	}
}

func TestRanksMatchAnIndependentImplementation(t *testing.T) {
	p := Place(View{serving("pod-a"), serving("pod-b"), serving("pod-c"), serving("pod-e"), serving("pod-f")})
	tests := []struct {
		part Partition
		want []NodeID
	}{
		{0, []NodeID{"pod-f", "pod-a", "pod-b", "pod-c", "pod-e"}},
		{1, []NodeID{"pod-e", "pod-a", "pod-b", "pod-c", "pod-f"}},
		{511, []NodeID{"pod-b", "pod-f", "pod-e", "pod-a", "pod-c"}},
		{1023, []NodeID{"pod-c", "pod-b", "pod-e", "pod-f", "pod-a"}},
	}
	for _, tt := range tests {
		if got := ids(p.Rank(tt.part)); !slices.Equal(got, tt.want) {
			t.Errorf("partition %d rank = %v, want %v", tt.part, got, tt.want)
		}
	}
}

func TestKeyHashMatchesAnIndependentImplementation(t *testing.T) {
	tests := []struct {
		key  string
		hash uint64
		part Partition
	}{
		{"", 0xf52a15e9a9b5e89b, 980},
		{"a", 0x02c0bdbf481420f8, 11},
		{"ab", 0x9ffe50a657e4a147, 639},
		{"upstream-limits/acct-42", 0xb334527140db3590, 716},
		{"hits/2026-11-05T22:41", 0x3a0790d6635b34f5, 232},
		{"clé-ñ-日本語", 0xdb9194d9c8ead903, 878},
		{strings.Repeat("k", 300), 0xce3a758a5f779032, 824},
	}
	for _, tt := range tests {
		h := KeyHash(tt.key)
		if h != tt.hash {
			t.Errorf("KeyHash(%.20q) = %#x, want %#x", tt.key, h, tt.hash)
		}
		if got := PartitionOf(h); got != tt.part {
			t.Errorf("PartitionOf(KeyHash(%.20q)) = %d, want %d", tt.key, got, tt.part)
		}
	}
}

func TestKeysSpreadOverEveryPartition(t *testing.T) {
	const perPartition = 200
	counts := make([]int, Partitions)
	for i := range Partitions * perPartition {
		counts[PartitionOf(KeyHash(fmt.Sprintf("acct-%d", i)))]++
	}
	for part, got := range counts {
		if got < perPartition/2 || got > perPartition*3/2 {
			t.Errorf("partition %d holds %d keys, want about %d", part, got, perPartition)
		}
	}
}

func randomView(rng *rand.Rand, n int) View {
	phases := []phase.Phase{phase.Joining, phase.Serving, phase.Serving, phase.Serving, phase.Draining, phase.Gone}
	v := make(View, n)
	for i := range v {
		v[i] = Member{NodeID(fmt.Sprintf("worker-%d/%016x", i, rng.Uint64())), phases[rng.IntN(len(phases))]}
	}
	return v
}

func firstR(members []Member, r int, keep ...phase.Phase) []Member {
	kept := slices.DeleteFunc(slices.Clone(members), func(m Member) bool {
		return !slices.Contains(keep, m.Phase)
	})
	return kept[:min(r, len(kept))]
}

func only(members []Member, p phase.Phase) []NodeID {
	return ids(slices.DeleteFunc(slices.Clone(members), func(m Member) bool { return m.Phase != p }))
}

func TestRolesMatchTheirDefinitionsOnRandomViews(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		p := Place(randomView(rng, rng.IntN(12)))
		r := 1 + rng.IntN(5)
		for part := range Partition(Partitions) {
			rank := p.Rank(part)
			roles := p.Roles(part, r)
			owners := ids(firstR(rank, r, phase.Serving))
			incoming := only(firstR(rank, r, phase.Serving, phase.Joining), phase.Joining)
			outgoing := only(firstR(rank, r, phase.Serving, phase.Draining), phase.Draining)
			if !slices.Equal(roles.Owners, owners) || !slices.Equal(roles.Incoming, incoming) || !slices.Equal(roles.Outgoing, outgoing) {
				t.Fatalf("rank %v at R=%d: got %+v, want owners %v incoming %v outgoing %v", rank, r, roles, owners, incoming, outgoing)
			}
		}
	}
}

func TestRolesAgreeWithThePhaseRules(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 50 {
		v := randomView(rng, 10)
		phaseOf := make(map[NodeID]phase.Phase, len(v))
		for _, m := range v {
			phaseOf[m.ID] = m.Phase
		}
		p := Place(v)
		for part := range Partition(Partitions) {
			roles := p.Roles(part, 3)
			for _, id := range roles.WriteSet() {
				if !phaseOf[id].Rule().GetsWrites {
					t.Fatalf("write set holds %s in phase %d", id, phaseOf[id])
				}
			}
			tier := phase.ReadNever
			for _, id := range roles.ReadOrder() {
				next := phaseOf[id].Rule().Read
				if next == phase.ReadNever || next < tier {
					t.Fatalf("read order %v breaks tier order at %s", roles.ReadOrder(), id)
				}
				tier = next
			}
		}
	}
}

func TestPlacementDoesNotDependOnViewOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	v := randomView(rng, 20)
	shuffled := slices.Clone(v)
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	if a, b := Place(v), Place(shuffled); !reflect.DeepEqual(a, b) {
		t.Errorf("two orders of one view gave different placements")
	}
}

func TestPlaceLeavesItsInputAlone(t *testing.T) {
	v := View{serving("pod-c"), gone("pod-b"), joining("pod-a")}
	before := slices.Clone(v)
	Place(v)
	if !slices.Equal(v, before) {
		t.Errorf("view changed to %v", v)
	}
}

func TestAddingAMemberMovesOnlyPartitionsItRanksIn(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	for range 100 {
		n := 3 + rng.IntN(20)
		v := randomView(rng, n)
		for _, addedPhase := range []phase.Phase{phase.Serving, phase.Joining} {
			added := Member{NodeID(fmt.Sprintf("added/%016x", rng.Uint64())), addedPhase}
			before, after := Place(v), Place(append(slices.Clone(v), added))
			for _, r := range []int{1, 2, 3, n + 1} {
				moved := 0
				for part := range Partition(Partitions) {
					old, now := before.Roles(part, r), after.Roles(part, r)
					if !slices.Contains(now.ReadOrder(), added.ID) {
						if !reflect.DeepEqual(old, now) {
							t.Fatalf("R=%d partition %d moved without the added member: %+v to %+v", r, part, old, now)
						}
						continue
					}
					moved++
					rest := slices.DeleteFunc(slices.Clone(now.Owners), func(id NodeID) bool { return id == added.ID })
					if !slices.Equal(rest, old.Owners[:len(rest)]) {
						t.Fatalf("R=%d partition %d owners went from %v to %v", r, part, old.Owners, now.Owners)
					}
					if addedPhase == phase.Joining && !slices.Equal(now.Owners, old.Owners) {
						t.Fatalf("R=%d partition %d: a joiner changed owners from %v to %v", r, part, old.Owners, now.Owners)
					}
				}
				if moved == 0 {
					t.Fatalf("R=%d: added %d member took no partitions", r, addedPhase)
				}
				if addedPhase == phase.Serving {
					servingCount := len(only(after.Rank(0), phase.Serving))
					if want := Partitions * min(r, servingCount) / servingCount; moved < want/2 || moved > want*2 {
						t.Fatalf("R=%d with %d serving: added member took %d partitions, want about %d", r, servingCount, moved, want)
					}
				}
			}
		}
	}
}

func TestAddingAMemberKeepsTheOrderOfTheOthers(t *testing.T) {
	v := randomView(rand.New(rand.NewPCG(9, 10)), 20)
	added := serving("added/0")
	before, after := Place(v), Place(append(slices.Clone(v), added))
	for part := range Partition(Partitions) {
		rest := slices.DeleteFunc(after.Rank(part), func(m Member) bool { return m == added })
		if !slices.Equal(rest, before.Rank(part)) {
			t.Fatalf("partition %d order changed", part)
		}
	}
}

func TestOwnershipSpreadsEvenly(t *testing.T) {
	v := make(View, 20)
	for i := range v {
		v[i] = serving(NodeID(fmt.Sprintf("worker-%d", i)))
	}
	p := Place(v)
	owned := make(map[NodeID]int, len(v))
	for part := range Partition(Partitions) {
		for _, id := range p.Roles(part, 3).Owners {
			owned[id]++
		}
	}
	mean := Partitions * 3 / len(v)
	for _, m := range v {
		if got := owned[m.ID]; got < mean*3/4 || got > mean*5/4 {
			t.Errorf("%s owns %d partitions, want about %d", m.ID, got, mean)
		}
	}
}

func rolloutView(n int) View {
	rng := rand.New(rand.NewPCG(11, 12))
	v := make(View, n)
	for i := range v {
		v[i] = serving(NodeID(fmt.Sprintf("worker-7f9c6d5b4-%05x/%016x", rng.IntN(1<<20), rng.Uint64())))
	}
	v[0].Phase, v[1].Phase = phase.Draining, phase.Joining
	return v
}

func TestInWriteSetAgreesWithRoles(t *testing.T) {
	members := []Member{serving("a"), joining("b"), draining("c"), serving("d"), joining("e"), serving("f")}
	p := Place(members)
	for part := range Partition(Partitions) {
		for r := 1; r <= len(members)+1; r++ {
			writes := p.Roles(part, r).WriteSet()
			for _, m := range members {
				if p.InWriteSet(part, r, m.ID) != slices.Contains(writes, m.ID) {
					t.Fatalf("partition %d R=%d: %s against write set %v", part, r, m.ID, writes)
				}
			}
		}
	}
}

var (
	placementSink *Placement
	rolesSink     Roles
)

func BenchmarkPlace(b *testing.B) {
	for _, n := range []int{20, 100} {
		v := rolloutView(n)
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			for b.Loop() {
				placementSink = Place(v)
			}
		})
	}
}

func TestAppendWriteSetAgreesWithRolesAndDoesNotAllocate(t *testing.T) {
	view := View{
		{"a", phase.Serving}, {"b", phase.Draining}, {"c", phase.Joining}, {"d", phase.Serving},
		{"e", phase.Joining}, {"f", phase.Serving}, {"g", phase.Draining},
	}
	p := Place(view)
	var buf [8]NodeID
	for part := range Partition(Partitions) {
		for r := 1; r <= 4; r++ {
			want := p.Roles(part, r).WriteSet()
			if got := p.AppendWriteSet(buf[:0], part, r); !slices.Equal(got, want) {
				t.Fatalf("part %d r %d: got %v, want %v", part, r, got, want)
			}
		}
	}
	if allocs := testing.AllocsPerRun(100, func() { p.AppendWriteSet(buf[:0], 7, 3) }); allocs != 0 {
		t.Fatalf("%v allocations a call", allocs)
	}
}

func BenchmarkRoles(b *testing.B) {
	for _, n := range []int{20, 100} {
		p := Place(rolloutView(n))
		for _, r := range []int{3, n} {
			b.Run(fmt.Sprintf("members=%d/R=%d", n, r), func(b *testing.B) {
				var part Partition
				for b.Loop() {
					rolesSink = p.Roles(part%Partitions, r)
					part++
				}
			})
		}
	}
}
