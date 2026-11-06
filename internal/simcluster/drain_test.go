package simcluster

import (
	"flag"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// drainMB is the size of the draining node. The plan's metric is 30, which needs about
// 500 MB of heap, so the default stays small enough for -race in CI:
//
//	go test ./internal/simcluster -run TestDrainMoves -drainmb=30 -v
var drainMB = flag.Int("drainmb", 3, "data on the draining node, in MB")

const (
	entryBytes = 200
	// usableBandwidth is the design's guess.
	usableBandwidth = 50e6
	// listingCost is BenchmarkRefs at 1024 entries a shard, on the differing shards.
	listingCost = 130 * time.Microsecond
)

type drainResult struct {
	held, listings uint64
	sent           Sent
	took           time.Duration
	// repaired is data the rest of the cluster moved after the exit, to get back to R
	// copies. A drain does not wait for it, and the drainer sends none of it.
	repaired uint64
}

func drainOnce(t *testing.T, seed uint64, r int) drainResult {
	t.Helper()
	const pods = 5
	opts := Defaults(seed)
	opts.Tables[0].R = r
	opts.SlowChance = 0
	opts.Bandwidth = usableBandwidth
	c := New(opts)
	cluster := up(t, c, pods)

	place := placement.Place(c.truth())
	keys := *drainMB << 20 / entryBytes * pods / r
	value := make([]byte, entryBytes-16)
	writer := cluster[0].Clock
	for i := range keys {
		key := fmt.Sprintf("%016d", i)
		e := store.Entry{Key: key, Value: value, Version: version.Version{Stamp: writer.Next(), Origin: 1}}
		for _, id := range place.Roles(placement.PartitionOf(placement.KeyHash(key)), r).Owners {
			if _, err := c.pods[id].Stores["t"].Apply(e); err != nil {
				t.Fatal(err)
			}
		}
	}

	victim := cluster[0]
	held := uint64(held(victim)) * entryBytes
	listingsBefore := victim.Node.Stats().Listings
	before := victim.Sent
	began := c.Now()
	c.Drain(victim, drainBudget, 0)
	if !c.RunUntil(drainBudget, func() bool { return !victim.Live() }) {
		t.Fatalf("R=%d: the drain did not finish", r)
	}
	if report := victim.Node.Report(); report.Err != nil || len(report.Relaxed) > 0 {
		t.Fatalf("R=%d: %+v", r, *report)
	}
	noLoss(t, c)
	sent := victim.Sent
	sent.Bytes -= before.Bytes
	sent.Data -= before.Data
	sent.Entries -= before.Entries
	sent.Messages -= before.Messages
	took := c.Now().Sub(began)
	dataBefore := c.Metrics.DataBytes
	c.Run(5 * time.Second)
	return drainResult{held, victim.Node.Stats().Listings - listingsBefore, sent, took, c.Metrics.DataBytes - dataBefore}
}

// TestDrainMoves is the plan's perf metric. A drain at R=1 must push everything it holds,
// and one at R=3 moves mostly digests and refs. So the estimate for each is the data it
// must move at the design's guessed 50 MB/s, plus the three round trips a differing shard
// takes, 16 shards at a time. A figure past twice the estimate fails here. Time and
// traffic are simulated, and listing cost is the measured figure times listings.
func TestDrainMoves(t *testing.T) {
	heavy(t)
	tests := []struct {
		r int
		// dataShare is the design's estimate of data moved, as a share of what is held.
		dataShare float64
	}{
		{1, 1},
		{2, 1},
		{3, 0},
	}
	const perListingWave = 3 * 2 * 5 * time.Millisecond
	for _, tt := range tests {
		t.Run(fmt.Sprintf("R=%d", tt.r), func(t *testing.T) {
			var took []time.Duration
			var last drainResult
			for seed := uint64(1); seed <= 3; seed++ {
				last = drainOnce(t, seed, tt.r)
				took = append(took, last.took)
				if limit := 2 * tt.dataShare * float64(last.held); float64(last.sent.Data) > limit {
					t.Fatalf("held %d bytes and moved %d", last.held, last.sent.Data)
				}
			}
			slices.Sort(took)
			t.Logf("held %.1f MB, sent %.1f MB of data in %d entries, %.2f MB on the wire in %d messages, %d listings (%v of CPU, derived), drain took %v (range %v to %v, 3 seeds), the cluster then repaired %.1f MB",
				float64(last.held)/1e6, float64(last.sent.Data)/1e6, last.sent.Entries, float64(last.sent.Bytes)/1e6, last.sent.Messages,
				last.listings, time.Duration(last.listings)*listingCost, took[1].Round(time.Millisecond), took[0].Round(time.Millisecond), took[2].Round(time.Millisecond), float64(last.repaired)/1e6)
			waves := time.Duration(last.listings/16 + 1)
			estimate := waves*perListingWave + time.Duration(tt.dataShare*float64(last.held)/usableBandwidth*float64(time.Second))
			if took[2] > 2*estimate {
				t.Fatalf("a drain took %v against an estimate of %v", took[2], estimate)
			}
		})
	}
}
