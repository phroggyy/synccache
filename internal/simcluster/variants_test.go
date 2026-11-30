package simcluster

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
)

// searchBudget bounds how many seeds a variant may take to show its loss. Each row
// below finds one well inside it, so a rule the suite cannot break fails here.
const searchBudget = 600

// firstLoss runs seeds in order, a batch at a time, until one loses data.
func firstLoss(t *testing.T, shape func(*Schedule)) (uint64, Result) {
	t.Helper()
	batch := uint64(runtime.GOMAXPROCS(0))
	for from := uint64(1); from <= searchBudget; from += batch {
		results := make([]Result, batch)
		var wg sync.WaitGroup
		for i := range batch {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s := Draw(from + i)
				shape(&s)
				results[i] = s.Run()
			}()
		}
		wg.Wait()
		for i, r := range results {
			if r.Loss != nil {
				return from + uint64(i), r
			}
		}
	}
	return 0, Result{}
}

func oneReplica(s *Schedule) {
	s.Pods, s.R, s.SyncFast, s.SlowGossip, s.Surge, s.Reorder = 4, 1, true, true, 2, 0.2
}

func withCrash(s *Schedule) { s.R, s.Crashes = 2, 1 }

func evicting(s *Schedule) { s.LRU = true }

func repeating(s *Schedule) { s.TinyExchange, s.Duplicate, s.R, s.Pods = true, 0.3, 1, 4 }

// TestEveryBrokenVariantLosesData removes one rule at a time, under the name of the row
// in model/scenarios.tsv that removes it there, and must see the loss TLC saw. The seed
// it logs replays that loss.
func TestEveryBrokenVariantLosesData(t *testing.T) {
	heavy(t)
	tests := []struct {
		row    string
		broken protocol.Broken
		shape  func(*Schedule)
	}{
		{row: "broken-exit-without-ack", broken: protocol.Broken{ExitWithoutAck: true}},
		{row: "broken-draining-peers-ack", broken: protocol.Broken{AckWhileDraining: true}},
		{row: "broken-writes-after-snapshot", broken: protocol.Broken{WriteDuringDrain: true}},
		{row: "stray-any-direction-one-ack", broken: protocol.Broken{StrayRelease: true}, shape: oneReplica},
		{row: "broken-sealed-holder-acks", broken: protocol.Broken{SealedHolderAcks: true}, shape: oneReplica},
		{row: "broken-sealed-holder-writes", broken: protocol.Broken{SealedHolderWrites: true}},
		{row: "broken-eviction-stamped-now", broken: protocol.Broken{EvictionStampedNow: true}, shape: evicting},
		{row: "broken-handoff-drops-delete", broken: protocol.Broken{HandoffDropsDelete: true}, shape: evicting},
		{row: "crash-two-write-acks-one-exit-ack", broken: protocol.Broken{OneExitAck: true}, shape: withCrash},
		{row: "design-crash-one-ack", broken: protocol.Broken{OneExitAck: true}, shape: withCrash},
		{row: "crash-one-write-ack", broken: protocol.Broken{OneExitAck: true}, shape: func(s *Schedule) { withCrash(s); s.WriteAcks = 1 }},
		{row: "design-crash-two-acks-default-writes", shape: func(s *Schedule) { withCrash(s); s.WriteAcks = 1 }},
		// These two rules are the code's own. TLC cannot see them, because its transfer
		// is one atomic step and it has no outbox.
		{row: "code: an ack from an earlier seal", broken: protocol.Broken{AckAcrossSeals: true}, shape: oneReplica},
		{row: "code: the outbox folds a delete into a write", broken: protocol.Broken{CoalesceAcrossKinds: true}, shape: evicting},
		{row: "code: a repeated More advances the sender", broken: protocol.Broken{RepeatAdvancesChunks: true}, shape: repeating},
	}
	for _, tt := range tests {
		t.Run(tt.row, func(t *testing.T) {
			seed, r := firstLoss(t, func(s *Schedule) {
				s.Broken = tt.broken
				if tt.shape != nil {
					tt.shape(s)
				}
			})
			if seed == 0 {
				t.Fatalf("no loss in %d seeds, so the suite cannot see this rule go", searchBudget)
			}
			t.Logf("seed %d: %v", seed, r.Loss)
		})
	}
}

func TestPeersThatNeverAckStallTheDrainUntilItsDeadline(t *testing.T) {
	s := Draw(1)
	s.Pods, s.R, s.Broken = 3, 2, protocol.Broken{PeersNeverAck: true}
	r := s.Run()
	if r.Loss != nil {
		t.Fatalf("a stalled drain lost data: %v", r.Loss)
	}
	if r.Stuck == nil {
		t.Fatal("broken-peers-never-ack: the drain finished with no acks")
	}
	t.Log(r.Stuck)
	report := r.Replaced[0].Node.Report()
	if report == nil || !errors.Is(report.Err, protocol.ErrDrainIncomplete) {
		t.Fatalf("report %+v", report)
	}
}

// keyIn finds a key that lands in a partition.
func keyIn(part placement.Partition) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("trace-%d", i)
		if placement.PartitionOf(placement.KeyHash(key)) == part {
			return key
		}
	}
}

// ranked finds a partition whose rank starts with the first group, in any order, and
// then has the second group in exactly that order.
func ranked(t *testing.T, top []string, rest []string) placement.Partition {
	t.Helper()
	var v placement.View
	for _, name := range slices.Concat(top, rest) {
		v = append(v, placement.Member{ID: NodeID(name), Phase: phase.Serving})
	}
	p := placement.Place(v)
	for part := range placement.Partition(placement.Partitions) {
		rank := p.Rank(part)
		ok := true
		for i, m := range rank {
			if i < len(top) {
				ok = ok && slices.Contains(top, string(m.ID))
			} else {
				ok = ok && string(m.ID) == rest[i-len(top)]
			}
		}
		if ok {
			return part
		}
	}
	t.Fatalf("no partition ranks %v above %v", top, rest)
	return 0
}

// byHand is a cluster with no ticks and no gossip, for replaying a TLC trace step by step.
func byHand(r int, broken protocol.Broken, names ...string) (*Cluster, map[string]*Pod) {
	opts := Defaults(1)
	opts.Tick, opts.FrozenViews, opts.SlowChance = 0, true, 0
	opts.Tables[0].R = r
	opts.Protocol.Broken = broken
	c := New(opts)
	pods := make(map[string]*Pod)
	for _, name := range names {
		pods[name] = c.StartIsolated(name)
		c.Tick(pods[name])
		c.Tick(pods[name])
	}
	c.Settle()
	return c, pods
}

// Each trace below follows TLC's counterexample for its row, step by step. The search
// above cannot find them: a run at R=1 reaches a loss through receipts these knobs allow
// anyway, and a run at R=2 would need a 13-step order. So the table replays each one,
// and its controls show that a knob changes what a trace can do.
type trace func(broken protocol.Broken) *Cluster

// staleReceipt is broken-stale-receipt, the six steps in docs/design.md.
func staleReceipt(t *testing.T) trace {
	part := ranked(t, nil, []string{"n1", "n2", "n3"})
	return func(broken protocol.Broken) *Cluster {
		c, p := byHand(1, broken, "n1", "n2", "n3")
		n1, n2, n3 := p["n1"], p["n2"], p["n3"]
		c.Set(n2, "t", keyIn(part), []byte("v"), 1)
		c.View(n2, n1, n2, n3)
		c.View(n1, n1, n2, n3)
		c.Tick(n2)
		c.Settle()
		c.Drain(n1, drainBudget, 0)
		c.Settle()
		c.Tick(n2)
		c.Settle()
		return c
	}
}

// voidedReceipt is broken-voided-receipts. n2 never acks the drainer, so voiding never
// reaches its receipt, and that receipt outlives the node that gave it.
func voidedReceipt(t *testing.T) trace {
	part := ranked(t, nil, []string{"n1", "n2", "n3"})
	return func(broken protocol.Broken) *Cluster {
		c, p := byHand(1, broken, "n1", "n2", "n3")
		n1, n2, n3 := p["n1"], p["n2"], p["n3"]
		c.Set(n2, "t", keyIn(part), []byte("v"), 1)
		c.View(n2, n1, n2, n3)
		c.View(n1, n1, n3)
		c.Tick(n2)
		c.Settle()
		c.Drain(n1, drainBudget, 0)
		c.View(n3, n1, n3)
		c.Settle()
		c.View(n3, n2, n3)
		c.Tick(n3)
		c.Settle()
		c.Tick(n2)
		c.Settle()
		c.Tick(n3)
		c.Settle()
		return c
	}
}

// staleReceiptSeenDraining is broken-stale-receipt for a node that does hear of the
// drain, and that a pod above it still makes a stray. Here voiding has a receipt to
// void, so this trace shows the knob working.
func staleReceiptSeenDraining(t *testing.T) trace {
	part := ranked(t, nil, []string{"x", "n1", "n2", "n3"})
	return func(broken protocol.Broken) *Cluster {
		c, p := byHand(1, broken, "x", "n1", "n2", "n3")
		x, n1, n2, n3 := p["x"], p["n1"], p["n2"], p["n3"]
		c.Set(n2, "t", keyIn(part), []byte("v"), 1)
		c.View(n2, n1, n2, n3)
		c.View(n1, n1, n2, n3)
		c.Tick(n2)
		c.Settle()
		c.Drain(n1, drainBudget, 0)
		c.View(n2, x, n1, n2, n3)
		c.Settle()
		c.Tick(n2)
		c.Settle()
		return c
	}
}

// staleReceiptTwoAcks is broken-stale-receipt-two-acks. Two receipts narrow the race and
// do not close it.
func staleReceiptTwoAcks(t *testing.T) trace {
	part := ranked(t, nil, []string{"n1", "n2", "n3", "n4"})
	return func(broken protocol.Broken) *Cluster {
		c, p := byHand(2, broken, "n1", "n2", "n3", "n4")
		n1, n2, n3, n4 := p["n1"], p["n2"], p["n3"], p["n4"]
		c.Set(n3, "t", keyIn(part), []byte("v"), 1)
		c.View(n3, n1, n2, n3)
		c.View(n1, n1, n2, n3, n4)
		c.Tick(n3)
		c.Settle()
		c.View(n2, n2)
		c.View(n2, n1, n2, n3, n4)
		c.Tick(n2)
		c.Settle()
		c.Drain(n1, drainBudget, 0)
		c.Settle()
		c.View(n2, n2, n3, n4)
		c.Drain(n2, drainBudget, 0)
		c.Settle()
		c.Tick(n3)
		c.Settle()
		return c
	}
}

// strayTwoAcks is stray-any-direction-two-acks. Three owners hold receipts from each
// other, and a view with three pods above them makes each believe it may leave.
func strayTwoAcks(t *testing.T) trace {
	part := ranked(t, []string{"x", "y", "z"}, []string{"n1", "n2", "n3"})
	return func(broken protocol.Broken) *Cluster {
		c, p := byHand(3, broken, "x", "y", "z", "n1", "n2", "n3")
		x, y, z, n1, n2, n3 := p["x"], p["y"], p["z"], p["n1"], p["n2"], p["n3"]
		c.Set(n1, "t", keyIn(part), []byte("v"), 1)
		for _, n := range []*Pod{n1, n2, n3} {
			c.View(n, n)
			c.View(n, n1, n2, n3)
			c.Tick(n)
			c.Settle()
		}
		for _, n := range []*Pod{x, y, z} {
			c.View(n, x, y, z)
		}
		for _, n := range []*Pod{n1, n2, n3} {
			c.View(n, x, y, z, n1, n2, n3)
			c.Tick(n)
			c.Settle()
		}
		return c
	}
}

func TestStoredReceiptTraces(t *testing.T) {
	stray := protocol.Broken{StrayRelease: true}
	upward := protocol.Broken{StrayRelease: true, UpwardOnly: true}
	voided := protocol.Broken{StrayRelease: true, UpwardOnly: true, VoidReceipts: true}
	tests := []struct {
		name   string
		trace  func(*testing.T) trace
		broken protocol.Broken
		loses  bool
	}{
		{"broken-stale-receipt", staleReceipt, upward, true},
		{"broken-stale-receipt-two-acks", staleReceiptTwoAcks, upward, true},
		{"broken-voided-receipts", voidedReceipt, voided, true},
		{"stray-any-direction-two-acks", strayTwoAcks, stray, true},
		{"a stale receipt outlives a drain its holder saw", staleReceiptSeenDraining, upward, true},
		{"voiding stops that one, so the knob works", staleReceiptSeenDraining, voided, false},
		{"upward-only stops the receipts that go down, so the knob works", strayTwoAcks, upward, false},
		{"the design survives broken-stale-receipt", staleReceipt, protocol.Broken{}, false},
		{"the design survives broken-stale-receipt-two-acks", staleReceiptTwoAcks, protocol.Broken{}, false},
		{"the design survives broken-voided-receipts", voidedReceipt, protocol.Broken{}, false},
		{"the design survives stray-any-direction-two-acks", strayTwoAcks, protocol.Broken{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.trace(t)(tt.broken)
			if lost := c.Broken() != nil; lost != tt.loses {
				t.Fatalf("lost data: %v, want %v: %v", lost, tt.loses, c.Broken())
			}
			t.Log(c.Broken())
		})
	}
}

// keysIn finds n keys in one partition.
func keysIn(part placement.Partition, n int) []string {
	keys := make([]string, 0, n)
	for i := 0; len(keys) < n; i++ {
		key := fmt.Sprintf("big-%d", i)
		if placement.PartitionOf(placement.KeyHash(key)) == part {
			keys = append(keys, key)
		}
	}
	return keys
}

// A shard past one chunk is the only case where Last has chunks to overtake. Duplicates
// here repeat the receiver's request for more, and a sender that takes both runs ahead.
func TestAShardLargerThanOneChunkArrivesWholeBeforeItsAck(t *testing.T) {
	heavy(t)
	const seeds = 3
	broke := 0
	for seed := uint64(1); seed <= seeds; seed++ {
		if err := largeShardDrain(t, seed, protocol.Broken{}); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if err := largeShardDrain(t, seed, protocol.Broken{RepeatAdvancesChunks: true}); err != nil {
			t.Logf("seed %d with the rule removed: %v", seed, err)
			broke++
		}
	}
	if broke == 0 {
		t.Fatal("no seed lost data with the rule removed, so this test proves nothing")
	}
}

func largeShardDrain(t *testing.T, seed uint64, broken protocol.Broken) error {
	const entries = 3500
	opts := Defaults(seed)
	opts.Duplicate, opts.SlowChance, opts.SlowBy = 0.5, 0.3, 40
	opts.Tables[0].R = 1
	opts.Protocol.Broken = broken
	c := New(opts)
	pods := up(t, c, 2)
	var part placement.Partition
	for ownersOf(c, "t", keyIn(part))[0] != pods[0] {
		part++
	}
	keys := keysIn(part, entries)
	for _, key := range keys {
		if w := c.Set(pods[0], "t", key, []byte("v"), 1); w.Err() != nil {
			t.Fatal(w.Err())
		}
	}
	c.Drain(pods[0], drainBudget, 0)
	c.RunUntil(drainBudget, func() bool { return !pods[0].Live() })
	if c.Broken() != nil {
		return c.Broken()
	}
	if pods[0].Live() {
		return fmt.Errorf("the drain did not finish")
	}
	return nil
}
