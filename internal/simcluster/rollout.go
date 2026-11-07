package simcluster

import (
	"cmp"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
)

const (
	hotPartitions = 3
	keysPerShard  = 24
	// deletableKeys leaves the rest of a shard to eviction. A table full of deletes has
	// nothing it may evict, which stalls a sync and proves nothing about a rollout.
	deletableKeys = 8
	table         = "t"
	otherTable    = "u"
)

// hotKeys land in a few partitions. Spread over all 1024, two writes would rarely meet
// in one shard, and the seals, releases, and handoffs would never collide.
var hotKeys = sync.OnceValue(func() [][]string {
	keys := make([][]string, hotPartitions)
	for i := 0; ; i++ {
		key := fmt.Sprintf("key-%d", i)
		part := int(placement.PartitionOf(placement.KeyHash(key)))
		if part < hotPartitions && len(keys[part]) < keysPerShard {
			keys[part] = append(keys[part], key)
		}
		full := true
		for _, k := range keys {
			full = full && len(k) == keysPerShard
		}
		if full {
			return keys
		}
	}
})

// Schedule is one seeded rollout. Everything but the fields a test pins is drawn from
// Seed, and the same Seed gives the same steps.
type Schedule struct {
	Seed   uint64
	Broken protocol.Broken

	Pods  int
	R     int
	Surge int
	LRU   bool
	// Crashes kills that many pods during the rollout.
	Crashes int
	// WriteAcks is what every write asks for when Crashes is set. Zero means two.
	WriteAcks int
	// Sloppy starts each wave without waiting for readiness.
	Sloppy bool

	Drop      float64
	Duplicate float64
	// Reorder is the chance a message arrives far later than those sent after it.
	Reorder  float64
	Hotter   bool
	SyncFast bool
	// SlowGossip lets views lag by seconds, so nodes act on old news for longer.
	SlowGossip bool
	// Skew is the most a pod's clock is off by, either way.
	Skew time.Duration
	// Stalls pauses pods at random, as a CPU throttle or a long GC would.
	Stalls int
	// Flaps makes the cluster falsely declare pods dead for a moment.
	Flaps int
	// Partitions splits the live pods in two for a moment.
	Partitions int
	// SecondTable adds a table with another R, so one gate covers both.
	SecondTable bool
	// TinyExchange shrinks chunks and listing slots to a few entries and one or two
	// exchanges. A hot shard here holds 24 keys, so without this no transfer would ever
	// take a second chunk, and no listing would ever wait for a slot.
	TinyExchange bool
	// ShortTTL expires writes during the rollout, so the timer sweep frees entries in the
	// shards that releases seal and that handoffs list.
	ShortTTL bool
	// TinyOutbox caps the outbox at a few writes, so a write can meet the cap in every phase.
	TinyOutbox bool
	// Log, if set, gets one line per step.
	Log io.Writer
}

// Draw fills in a schedule from its seed.
func Draw(seed uint64) Schedule {
	rng := rand.New(rand.NewPCG(seed, 0xfeed))
	s := Schedule{Seed: seed}
	s.Pods = 2 + rng.IntN(4)
	s.R = 1 + rng.IntN(3)
	s.Surge = 1 + rng.IntN(2)
	s.LRU = rng.IntN(3) == 0
	s.Hotter = rng.IntN(2) == 0
	s.SyncFast = rng.IntN(2) == 0
	s.SlowGossip = rng.IntN(3) == 0
	s.SecondTable = rng.IntN(3) == 0
	if rng.IntN(3) == 0 {
		s.Drop = 0.05
	}
	if rng.IntN(3) == 0 {
		s.Duplicate = 0.05
	}
	if rng.IntN(3) == 0 {
		s.Skew = time.Second
	}
	s.Stalls = rng.IntN(3)
	s.Flaps = rng.IntN(2)
	s.Partitions = rng.IntN(4) / 3
	s.TinyExchange = rng.IntN(3) == 0
	s.ShortTTL = rng.IntN(4) == 0
	s.TinyOutbox = rng.IntN(4) == 0
	return s
}

// Result is what a rollout shows. Loss is a broken promise. Stuck is a rollout that
// lost nothing and failed to finish as the design says it should.
type Result struct {
	Loss    error
	Stuck   error
	Steps   uint64
	Trace   uint64
	Metrics Metrics
	// Replaced has the original pods.
	Replaced []*Pod
	Witnesses
}

// Witnesses are the model's: states a pass must reach before it means anything.
type Witnesses struct {
	// WritesAboveEviction counts keys with an acknowledged write newer than an eviction,
	// which is NoNewerWriteAfterEviction.
	WritesAboveEviction uint64
	// BuriedDeletes counts deletes held under a live entry after the last original pod
	// left, which is NoDeleteUnderEntryAfterRollout.
	BuriedDeletes uint64
	// FreedSinceCompare counts exchanges that reached their last step at a stale
	// generation. The model has no such state, and this shows a run reached it.
	FreedSinceCompare             uint64
	OutboxRefused, OutboxBypassed uint64
	// Expired counts promises that ended with their TTL, which the timer sweep can reach.
	Expired uint64
	// WritesCoveredInTheirMillisecond counts acknowledged writes under a delete of their own
	// millisecond. The model's versions have no milliseconds, and this shows a run reached it.
	WritesCoveredInTheirMillisecond uint64
}

const (
	drainBudget = 25 * time.Second
	rollLimit   = 60 * time.Second
	// shortTTL is about one wave of a rollout, and tinyOutbox a handful of writes.
	shortTTL   = 800 * time.Millisecond
	tinyOutbox = 4 << 10
)

// Run performs a full rollout: every original pod is replaced, in waves of Surge, with
// clients writing all the way through. The oracle runs after every step.
func (s Schedule) Run() Result {
	opts := Defaults(s.Seed)
	opts.Drop = s.Drop
	opts.Duplicate = s.Duplicate
	opts.SlowChance = cmp.Or(s.Reorder, opts.SlowChance)
	if s.SlowGossip {
		opts.ViewLag = Span{100 * time.Millisecond, 3 * time.Second}
	}
	opts.Protocol.Broken = s.Broken
	opts.Protocol.StepTimeout = 300 * time.Millisecond
	opts.Protocol.RestAfter = 50 * time.Millisecond
	opts.Protocol.RetryEvery = 50 * time.Millisecond
	opts.Protocol.WriteTimeout = 500 * time.Millisecond
	opts.Protocol.SyncEvery = 5 * time.Second
	if s.TinyExchange {
		tiny := rand.New(rand.NewPCG(s.Seed, 0x7171))
		opts.Protocol.ChunkEntries = 2 + tiny.IntN(7)
		opts.Protocol.MaxListings = 1 + tiny.IntN(2)
	}
	if s.SyncFast {
		opts.Protocol.SyncEvery = 300 * time.Millisecond
	}
	if s.TinyOutbox {
		opts.Protocol.MaxOutboxBytes = tinyOutbox
	}
	if s.Crashes > 0 {
		opts.Durable = cmp.Or(s.WriteAcks, 2)
	}
	opts.Log = s.Log
	ttl := time.Hour
	if s.ShortTTL {
		ttl = shortTTL
	}
	spec := TableSpec{Name: table, R: s.R, Config: store.Config{TTL: ttl}}
	if s.LRU {
		spec.Config.Eviction = store.LRU
		spec.Config.MaxBytes = 40 * 200
	}
	opts.Tables = []TableSpec{spec}
	if s.SecondTable {
		opts.Tables = append(opts.Tables, TableSpec{Name: otherTable, R: s.R%3 + 1, Config: store.Config{TTL: ttl}})
	}

	c := New(opts)
	rng := rand.New(rand.NewPCG(s.Seed, 0xc0ffee))
	var old []*Pod
	for i := range s.Pods {
		p := c.Start(fmt.Sprintf("old-%d-%d", s.Seed, i))
		s.skew(c, p, rng)
		old = append(old, p)
	}
	if !c.RunUntil(rollLimit, func() bool { return allServing(old) }) {
		return s.finish(c, old, fmt.Errorf("the first pods never served"))
	}

	load := s.startLoad(c, rng)
	s.startFaults(c, rng)
	c.Run(200 * time.Millisecond)
	crashes := s.Crashes
	var replaced, fresh []*Pod
	for i := 0; len(old) > 0; i++ {
		wave := min(s.Surge, len(old))
		var joined []*Pod
		for j := range wave {
			p := c.Start(fmt.Sprintf("new-%d-%d-%d", s.Seed, i, j))
			s.skew(c, p, rng)
			joined = append(joined, p)
		}
		fresh = append(fresh, joined...)
		if !s.Sloppy && !c.RunUntil(rollLimit, func() bool { return allServing(joined) || c.Broken() != nil }) {
			return s.finish(c, replaced, fmt.Errorf("a new pod never served"))
		}
		for _, p := range old[:wave] {
			c.Drain(p, drainBudget, time.Duration(rng.Int64N(int64(50*time.Millisecond))))
		}
		replaced = append(replaced, old[:wave]...)
		old = old[wave:]
		if crashes > 0 && rng.IntN(2) == 0 {
			crashes--
			s.crashOne(c, rng)
		}
		c.Run(time.Duration(rng.Int64N(int64(400 * time.Millisecond))))
		if c.Broken() != nil {
			break
		}
	}
	if crashes > 0 {
		s.crashOne(c, rng)
	}
	c.RunUntil(drainBudget+time.Second, func() bool { return allGone(replaced) })
	load.stop = true
	c.Run(2 * time.Second)
	return s.finish(c, replaced, nil)
}

func (s Schedule) skew(c *Cluster, p *Pod, rng *rand.Rand) {
	if s.Skew > 0 {
		c.Skew(p, time.Duration(rng.Int64N(int64(2*s.Skew)))-s.Skew)
	}
}

func (s Schedule) startFaults(c *Cluster, rng *rand.Rand) {
	pick := func() *Pod {
		live := c.Pods()
		return live[rng.IntN(len(live))]
	}
	during := func() time.Duration { return time.Duration(rng.Int64N(int64(3 * time.Second))) }
	for range s.Stalls {
		c.at(during(), func() {
			if p := pick(); p.Live() {
				c.Stall(p, time.Duration(rng.Int64N(int64(time.Second))))
			}
		})
	}
	for range s.Flaps {
		c.at(during(), func() {
			if p := pick(); p.Live() {
				c.Flap(p, time.Duration(rng.Int64N(int64(2*time.Second))))
			}
		})
	}
	for range s.Partitions {
		c.at(during(), func() { s.split(c, rng) })
	}
}

// split cuts the live pods in two, and heals before a drain could run out of budget.
func (s Schedule) split(c *Cluster, rng *rand.Rand) {
	var left, right []*Pod
	for _, p := range c.Pods() {
		switch {
		case !p.Live():
		case rng.IntN(2) == 0:
			left = append(left, p)
		default:
			right = append(right, p)
		}
	}
	if len(left) > 0 && len(right) > 0 {
		c.Partition(left, right)
		c.at(time.Duration(rng.Int64N(int64(3*time.Second))), c.Heal)
	}
}

func (s Schedule) crashOne(c *Cluster, rng *rand.Rand) {
	var live []*Pod
	for _, p := range c.Pods() {
		if p.Live() {
			live = append(live, p)
		}
	}
	if len(live) > 1 {
		c.Crash(live[rng.IntN(len(live))])
	}
}

func (s Schedule) finish(c *Cluster, replaced []*Pod, err error) Result {
	r := Result{Loss: c.Broken(), Stuck: err, Steps: c.Steps(), Trace: c.Trace(), Metrics: c.Metrics, Replaced: replaced, Witnesses: c.witnesses()}
	if r.Loss != nil || r.Stuck != nil {
		return r
	}
	for _, p := range replaced {
		report := p.Node.Report()
		if report == nil {
			if p.Live() {
				r.Stuck = fmt.Errorf("%s still draining at the end", p.ID)
			}
			continue
		}
		if s.Crashes == 0 && (report.Err != nil || len(report.Relaxed) > 0) {
			r.Stuck = fmt.Errorf("%s left with %+v", p.ID, *report)
		}
	}
	return r
}

func allServing(pods []*Pod) bool {
	for _, p := range pods {
		if p.Live() && p.truth != phase.Serving {
			return false
		}
	}
	return true
}

func allGone(pods []*Pod) bool {
	for _, p := range pods {
		if p.Live() {
			return false
		}
	}
	return true
}

type load struct{ stop bool }

// startLoad writes from any live pod, whatever its phase, until stopped.
func (s Schedule) startLoad(c *Cluster, rng *rand.Rand) *load {
	l := &load{}
	gap := 40 * time.Millisecond
	if s.Hotter {
		gap = 8 * time.Millisecond
	}
	var tick func()
	seq := 0
	tick = func() {
		if l.stop {
			return
		}
		var live []*Pod
		for _, p := range c.Pods() {
			if p.Live() && !p.quiesced {
				live = append(live, p)
			}
		}
		if len(live) > 0 {
			p := live[rng.IntN(len(live))]
			keys := hotKeys()[rng.IntN(hotPartitions)]
			if !s.LRU {
				keys = keys[:deletableKeys]
			}
			key := keys[rng.IntN(len(keys))]
			acks := rng.IntN(3)
			if s.Crashes > 0 {
				acks = cmp.Or(s.WriteAcks, 2)
			}
			seq++
			name := table
			if s.SecondTable && rng.IntN(3) == 0 {
				name, key = otherTable, keys[rng.IntN(deletableKeys)]
			}
			if rng.IntN(5) == 0 {
				c.Delete(p, name, keys[rng.IntN(deletableKeys)], acks)
			} else {
				c.Set(p, name, key, fmt.Appendf(nil, "%d", seq), acks)
			}
		}
		c.at(time.Duration(rng.Int64N(int64(2*gap))), tick)
	}
	c.at(0, tick)
	return l
}
