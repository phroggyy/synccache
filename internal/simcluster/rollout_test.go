package simcluster

import (
	"flag"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/phroggyy/synccache/internal/protocol"
)

// Pass -schedules for a longer run, -seedbase for seeds nobody has run, and -seed to
// replay one schedule with its steps printed:
//
//	go test ./internal/simcluster -run TestRollout -schedules=100000 -timeout=4h
//	go test ./internal/simcluster -run TestRollout/graceful -seed=4242 -v
var (
	schedules = flag.Uint64("schedules", defaultSchedules, "seeded rollouts per test")
	seedBase  = flag.Uint64("seedbase", 0, "start the seeds after this one")
	onlySeed  = flag.Uint64("seed", 0, "replay this one seed with its steps printed")
)

type sweep struct {
	Schedules, Steps, Releases, Evictions, GateExits, Entries uint64
	Witnesses
}

// run plays schedules on every core. Each schedule is a world of its own, so seeds give
// the same result whatever runs beside them.
func run(t *testing.T, shape func(*Schedule)) sweep {
	t.Helper()
	if *onlySeed != 0 {
		var log strings.Builder
		s := Draw(*onlySeed)
		shape(&s)
		s.Log = &log
		r := s.Run()
		s.Log = nil
		t.Logf("%+v\n%s", s, log.String())
		if r.Loss != nil || r.Stuck != nil {
			t.Fatalf("loss %v, stuck %v", r.Loss, r.Stuck)
		}
		return sweep{}
	}
	var next atomic.Uint64
	var mu sync.Mutex
	var total sweep
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > *schedules {
					return
				}
				seed := *seedBase + i
				s := Draw(seed)
				shape(&s)
				r := s.Run()
				mu.Lock()
				total.Schedules++
				total.Steps += r.Steps
				total.Releases += r.Metrics.Releases
				total.Evictions += r.Metrics.Evictions
				total.GateExits += r.Metrics.GateExits
				total.Entries += r.Metrics.Entries
				total.WritesAboveEviction += r.WritesAboveEviction
				total.BuriedDeletes += r.BuriedDeletes
				total.FreedSinceCompare += r.FreedSinceCompare
				total.OutboxRefused += r.OutboxRefused
				total.OutboxBypassed += r.OutboxBypassed
				total.Expired += r.Expired
				total.WritesCoveredInTheirMillisecond += r.WritesCoveredInTheirMillisecond
				mu.Unlock()
				if r.Loss != nil {
					t.Errorf("seed %d: %v", seed, r.Loss)
				}
				if r.Stuck != nil {
					t.Errorf("seed %d: %v", seed, r.Stuck)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%+v", total)
	return total
}

// TestRollout is the design's main promise. Every run replaces every pod while clients
// write, and the oracle checks NoLoss and NoDeleteLoss after each step. The witnesses
// are the model's: a pass means little unless data really moved and really left.
func TestRollout(t *testing.T) {
	t.Run("graceful", func(t *testing.T) {
		total := run(t, func(*Schedule) {})
		witness(t, total)
	})
	t.Run("one crash at R=2 with two-ack writes", func(t *testing.T) {
		total := run(t, func(s *Schedule) { s.R, s.Crashes = 2, 1 })
		witness(t, total)
	})
	t.Run("faster than sync", func(t *testing.T) {
		total := run(t, func(s *Schedule) { s.Sloppy = true })
		witness(t, total)
	})
	// model/README.md argues that an ack from a receiver that freed the shard after
	// comparing it is false and still loses nothing. Tiny chunks put the most steps
	// between the compare and the ack, so this is where a loss would show.
	t.Run("a false ack after a free", func(t *testing.T) {
		total := run(t, func(s *Schedule) {
			s.R, s.Crashes, s.TinyExchange, s.Broken = 2, 1, true, protocol.Broken{AckAfterFree: true}
		})
		witness(t, total)
	})
}

// heavy skips a test that only repeats single-goroutine schedules. See race_on_test.go.
func heavy(t *testing.T) {
	t.Helper()
	if underRace {
		t.Skip("the simulate job runs this without the race detector")
	}
}

func witness(t *testing.T, total sweep) {
	t.Helper()
	if *onlySeed != 0 || underRace {
		return
	}
	if total.GateExits == 0 || total.Releases == 0 || total.Evictions == 0 || total.Entries == 0 ||
		total.WritesAboveEviction == 0 || total.BuriedDeletes == 0 || total.FreedSinceCompare == 0 ||
		total.OutboxRefused == 0 || total.OutboxBypassed == 0 || total.Expired == 0 ||
		total.WritesCoveredInTheirMillisecond == 0 {
		t.Fatalf("a state the model calls a witness never came up, so these passes prove little: %+v", total)
	}
}

// These three fresh seeds found a receiver that kept asking a stale sealed shard for all
// of it, one lost message from starting over, until half the budget had gone and the
// drain left on one ack.
func TestADrainOfAStaleShardEarnsItsSecondAck(t *testing.T) {
	for _, seed := range []uint64{1019918, 1022912, 1027305} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			if r := staleShard(seed).Run(); r.Loss != nil || r.Stuck != nil {
				t.Fatalf("loss %v, stuck %v", r.Loss, r.Stuck)
			}
			s := staleShard(seed)
			s.Broken = protocol.Broken{ExactRefs: true}
			r := s.Run()
			if r.Loss != nil {
				t.Fatal(r.Loss)
			}
			if r.Stuck == nil {
				t.Fatal("with the rule removed this drain should leave on one ack, so this test proves nothing")
			}
		})
	}
}

// staleShard keeps a pinned seed to what it drew when it found this.
func staleShard(seed uint64) Schedule {
	s := Draw(seed)
	s.ShortTTL, s.TinyOutbox = false, false
	return s
}

func TestOneSeedReplaysExactly(t *testing.T) {
	for _, seed := range []uint64{1, 7, 26, 800} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := Draw(seed)
			first, second := s.Run(), s.Run()
			if first.Trace != second.Trace || first.Steps != second.Steps {
				t.Fatalf("two runs differ: %x after %d steps, %x after %d", first.Trace, first.Steps, second.Trace, second.Steps)
			}
			if first.Steps == 0 {
				t.Fatal("the schedule did nothing")
			}
		})
	}
}

func TestDifferentSeedsTakeDifferentPaths(t *testing.T) {
	seen := make(map[uint64]bool)
	for seed := uint64(1); seed <= 20; seed++ {
		s := Draw(seed)
		s.Pods, s.R, s.Surge = 3, 2, 1
		seen[s.Run().Trace] = true
	}
	if len(seen) < 20 {
		t.Fatalf("20 seeds took %d paths", len(seen))
	}
}
