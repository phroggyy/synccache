package simcluster

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// Each test here replays one row of the failure table in docs/design.md. The row "Rollout
// faster than sync" is a subtest of TestRollout. The row "Seeds list peers and none
// answer" is about Open, which arrives with the public API, so it has no test yet.

// expectsLoss makes no write a promise, for a row whose outcome is that data goes. The
// test then counts what went. Otherwise the oracle would stop the run at the first loss.
const expectsLoss = 1 << 30

func newCluster(seed uint64, r, durable int) *Cluster {
	opts := Defaults(seed)
	opts.Tables[0].R = r
	opts.Durable = durable
	return New(opts)
}

func noLoss(t *testing.T, c *Cluster) {
	t.Helper()
	if err := c.Broken(); err != nil {
		t.Fatal(err)
	}
}

func up(t *testing.T, c *Cluster, n int) []*Pod {
	t.Helper()
	pods := make([]*Pod, n)
	for i := range pods {
		pods[i] = c.Start(fmt.Sprintf("pod-%d", i))
	}
	if !c.RunUntil(time.Minute, func() bool { return allServing(pods) }) {
		t.Fatal("the cluster never formed")
	}
	c.Run(time.Second)
	return pods
}

// writeMany spreads keys over many shards from one writer, and waits for acks.
func writeMany(t *testing.T, c *Cluster, from *Pod, prefix string, n, acks int) []string {
	t.Helper()
	keys := make([]string, n)
	writes := make([]*protocol.Write, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
		writes[i] = c.Set(from, "t", keys[i], []byte(keys[i]), acks)
	}
	c.RunUntil(10*time.Second, func() bool {
		for _, w := range writes {
			select {
			case <-w.Done():
			default:
				return false
			}
		}
		return true
	})
	for i, w := range writes {
		select {
		case <-w.Done():
			if w.Err() != nil {
				t.Fatalf("%s: %v", keys[i], w.Err())
			}
		default:
			t.Fatalf("%s: no ack", keys[i])
		}
	}
	return keys
}

func holders(c *Cluster, key string) int {
	count := 0
	for _, p := range c.Pods() {
		if newest, _ := p.Stores["t"].Held(key); p.Live() && newest != (version.Version{}) {
			count++
		}
	}
	return count
}

func missing(c *Cluster, keys []string) []string {
	var lost []string
	for _, key := range keys {
		if holders(c, key) == 0 {
			lost = append(lost, key)
		}
	}
	return lost
}

func held(p *Pod) int {
	count := 0
	for part := range placement.Partition(placement.Partitions) {
		count += len(p.Stores["t"].Shard(part).Refs(allBuckets...))
	}
	return count
}

var allBuckets = func() []int {
	b := make([]int, store.Buckets)
	for i := range b {
		b[i] = i
	}
	return b
}()

func TestFailureCrashAtTwoReplicasLosesOnlyUnflushedWrites(t *testing.T) {
	c := newCluster(1, 2, 2)
	pods := up(t, c, 4)
	keys := writeMany(t, c, pods[1], "acked", 300, 2)

	unowned := ""
	for i := 0; unowned == ""; i++ {
		candidate := fmt.Sprintf("unflushed-%d", i)
		if !slices.Contains(ownersOf(c, "t", candidate), pods[0]) {
			unowned = candidate
		}
	}
	c.Set(pods[0], "t", unowned, []byte("v"), 0)
	c.Crash(pods[0])
	c.Run(15 * time.Second)

	noLoss(t, c)
	for _, key := range keys {
		if n := holders(c, key); n < 2 {
			t.Fatalf("%s has %d holders after the repair window", key, n)
		}
	}
	if holders(c, unowned) != 0 {
		t.Fatal("a write still in the crashed node's outbox survived, so this proves nothing")
	}
}

func TestFailureCrashAtOneReplicaLosesThatNodesShards(t *testing.T) {
	c := newCluster(2, 1, expectsLoss)
	pods := up(t, c, 3)
	keys := writeMany(t, c, pods[1], "acked", 300, 1)
	before := held(pods[0])
	c.Crash(pods[0])
	c.Run(10 * time.Second)
	if lost := missing(c, keys); len(lost) != before || before == 0 {
		t.Fatalf("lost %d keys, and the crashed node held %d", len(lost), before)
	}
}

func TestFailureSIGKILLMidDrainLosesNothingAtTwoReplicas(t *testing.T) {
	c := newCluster(3, 2, 2)
	pods := up(t, c, 4)
	writeMany(t, c, pods[1], "acked", 300, 2)
	c.Drain(pods[0], drainBudget, 0)
	c.Run(3 * time.Millisecond)
	c.Crash(pods[0])
	c.Run(15 * time.Second)
	noLoss(t, c)
}

func TestFailureSIGKILLOfEveryDrainingOwnerLosesTheShard(t *testing.T) {
	c := newCluster(4, 2, expectsLoss)
	pods := up(t, c, 3)
	for _, p := range pods[2:] {
		c.Block(pods[0], p)
		c.Block(pods[1], p)
	}
	keys := writeMany(t, c, pods[0], "acked", 50, 0)
	c.Run(time.Second)
	c.Drain(pods[0], drainBudget, 0)
	c.Drain(pods[1], drainBudget, 0)
	c.Run(50 * time.Millisecond)
	c.Crash(pods[0])
	c.Crash(pods[1])
	c.Run(time.Second)
	if lost := missing(c, keys); len(lost) == 0 {
		t.Fatal("every owner died mid-drain and the data survived, so this test proves nothing")
	}
}

func TestFailureSIGKILLMidDrainAtOneReplicaLosesUnackedShards(t *testing.T) {
	c := newCluster(5, 1, expectsLoss)
	pods := up(t, c, 3)
	keys := writeMany(t, c, pods[0], "acked", 200, 1)
	before := held(pods[0])
	c.Block(pods[0], pods[1])
	c.Block(pods[0], pods[2])
	c.Drain(pods[0], drainBudget, 0)
	c.Run(50 * time.Millisecond)
	c.Crash(pods[0])
	c.Run(time.Second)
	if lost := missing(c, keys); len(lost) != before || before == 0 {
		t.Fatalf("lost %d of the %d keys no peer had acked", len(lost), before)
	}
}

func TestFailureDrainRelaxesToOneAckThenThatPeerCrashes(t *testing.T) {
	c := newCluster(6, 3, expectsLoss)
	pods := up(t, c, 2)
	keys := writeMany(t, c, pods[0], "acked", 100, 2)
	c.Drain(pods[0], 2*time.Second, 0)
	c.Run(900 * time.Millisecond)
	if pods[0].Node.Phase() != phase.Draining {
		t.Fatal("left with one ack in the first half of the budget, where need is two")
	}
	c.Run(500 * time.Millisecond)
	report := pods[0].Node.Report()
	if report == nil || report.Err != nil || len(report.Relaxed) == 0 {
		t.Fatalf("the second half should exit on one ack and name each shard: %+v", report)
	}
	c.Crash(pods[1])
	c.Run(time.Second)
	if lost := missing(c, keys); len(lost) != len(keys) {
		t.Fatalf("at R=3 the last custodian took %d of %d keys with it", len(lost), len(keys))
	}
}

func TestFailurePartitionKeepsBothSidesAndMergesWithinASecondOfRejoining(t *testing.T) {
	merge := func(a, b []byte) []byte {
		parts := bytes.Split(bytes.Join([][]byte{a, b}, []byte(",")), []byte(","))
		slices.SortFunc(parts, bytes.Compare)
		return bytes.Join(slices.CompactFunc(parts, bytes.Equal), []byte(","))
	}
	opts := Defaults(7)
	opts.Tables = []TableSpec{
		{Name: "t", R: 2, Config: store.Config{TTL: time.Hour}},
		{Name: "m", R: 2, Config: store.Config{TTL: time.Hour, Merge: merge}},
	}
	c := New(opts)
	pods := up(t, c, 4)
	left, right := pods[:2], pods[2:]
	c.Partition(left, right)
	c.Run(10 * time.Second)

	leftKeys := writeMany(t, c, left[0], "left", 50, 1)
	rightKeys := writeMany(t, c, right[0], "right", 50, 1)
	c.Set(left[0], "t", "conflict", []byte("left"), 1)
	c.Run(50 * time.Millisecond)
	c.Set(right[0], "t", "conflict", []byte("right"), 1)
	c.Set(left[0], "m", "tally", []byte("left"), 1)
	c.Set(right[0], "m", "tally", []byte("right"), 1)
	c.Run(time.Second)

	c.Heal()
	c.Run(opts.Rejoin.Max + time.Second)
	noLoss(t, c)
	for _, key := range slices.Concat(leftKeys, rightKeys, []string{"conflict"}) {
		owners := ownersOf(c, "t", key)
		for _, p := range owners {
			if newest, _ := p.Stores["t"].Held(key); newest == (version.Version{}) {
				t.Fatalf("%s is missing on owner %s a second after the sides rejoined", key, p.ID)
			}
		}
	}
	for _, p := range ownersOf(c, "t", "conflict") {
		if v, ok := p.Stores["t"].Get("conflict"); !ok || string(v) != "right" {
			t.Fatalf("last writer should win on %s, got %q", p.ID, v)
		}
	}
	for _, p := range ownersOf(c, "m", "tally") {
		if v, ok := p.Stores["m"].Get("tally"); !ok || string(v) != "left,right" {
			t.Fatalf("a merge table keeps both sides, %s has %q", p.ID, v)
		}
	}
}

func ownersOf(c *Cluster, table, key string) []*Pod {
	view := c.truth()
	r := 0
	for _, spec := range c.opts.Tables {
		if spec.Name == table {
			r = spec.R
		}
	}
	var pods []*Pod
	for _, id := range placement.Place(view).Roles(placement.PartitionOf(placement.KeyHash(key)), r).Owners {
		pods = append(pods, c.pods[id])
	}
	return pods
}

func TestFailureMinoritySideReplicatesAmongFewerNodesAndHitsItsLimit(t *testing.T) {
	c := newCluster(8, 2, 0)
	pods := up(t, c, 5)
	writeMany(t, c, pods[0], "acked", 500, 2)
	c.Run(time.Second)
	minority, majority := pods[:2], pods[2:]
	before := held(minority[0]) + held(minority[1])

	c.Partition(minority, majority)
	c.Run(15 * time.Second)

	noLoss(t, c)
	after := held(minority[0]) + held(minority[1])
	if after <= before {
		t.Fatalf("the minority held %d keys before and %d after", before, after)
	}
	t.Logf("two of five nodes grew from %d to %d keys", before, after)
}

func TestFailureMinoritySideAtMaxBytesRefusesOrEvictsNewKeys(t *testing.T) {
	limit := int64(40 * 200)
	for _, tt := range []struct {
		name     string
		eviction store.Eviction
		want     error
	}{
		{"ttl only", store.TTLOnly, store.ErrFull},
		{"lru", store.LRU, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opts := Defaults(9)
			opts.Tables[0].Config.MaxBytes = limit
			opts.Tables[0].Config.Eviction = tt.eviction
			opts.Tables[0].R = 1
			c := New(opts)
			p := up(t, c, 1)[0]
			var err error
			for i := range 200 {
				w := c.Set(p, "t", fmt.Sprintf("key-%d", i), []byte("v"), 1)
				c.Run(10 * time.Millisecond)
				if w.Err() != nil {
					err = w.Err()
				}
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("a full table gave %v, want %v", err, tt.want)
			}
			if tt.eviction == store.LRU && c.Metrics.Evictions == 0 {
				t.Fatal("a full LRU table took new keys and evicted nothing")
			}
		})
	}
}

func TestFailureEveryPodReplacedWithNoOverlapWaitsOutItsDeadlineAndReports(t *testing.T) {
	c := newCluster(10, 2, expectsLoss)
	pods := up(t, c, 3)
	keys := writeMany(t, c, pods[0], "acked", 100, 2)
	for _, p := range pods {
		c.Drain(p, 5*time.Second, 0)
	}
	c.Run(4900 * time.Millisecond)
	for _, p := range pods {
		if p.Node.Phase() != phase.Draining {
			t.Fatalf("%s left with no carrier in view", p.ID)
		}
	}
	c.Run(time.Second)
	for _, p := range pods {
		report := p.Node.Report()
		if report == nil || !errors.Is(report.Err, protocol.ErrDrainIncomplete) || len(report.Abandoned) == 0 {
			t.Fatalf("%s: %+v", p.ID, report)
		}
	}
	if lost := missing(c, keys); len(lost) != len(keys) {
		t.Fatalf("%d of %d keys survived a cluster with nobody left", len(keys)-len(lost), len(keys))
	}
}

func TestFailureIsolatedStartServesEmptyAndMergesOnRejoin(t *testing.T) {
	c := newCluster(11, 2, 0)
	pods := up(t, c, 3)
	keys := writeMany(t, c, pods[0], "cluster", 50, 2)

	isolated := c.StartIsolated("isolated")
	c.Partition([]*Pod{isolated}, pods)
	if !c.RunUntil(5*time.Second, func() bool { return isolated.truth == phase.Serving }) {
		t.Fatal("an isolated first node should go Serving")
	}
	if held(isolated) != 0 {
		t.Fatal("an isolated node should start empty")
	}
	mine := writeMany(t, c, isolated, "isolated", 50, 1)
	for _, key := range mine {
		if holders(c, key) != 1 {
			t.Fatalf("%s reached the cluster before the merge", key)
		}
	}

	c.Heal()
	c.Run(8 * time.Second)
	noLoss(t, c)
	for _, key := range slices.Concat(keys, mine) {
		for _, p := range ownersOf(c, "t", key) {
			if newest, _ := p.Stores["t"].Held(key); newest == (version.Version{}) {
				t.Fatalf("%s is missing on owner %s after the merge", key, p.ID)
			}
		}
	}
	if c.Metrics.Releases == 0 {
		t.Fatal("the isolated node kept keys it does not own")
	}
}

func TestFailureFalseDeadFlapMovesItsShareOutAndBackWithNoLoss(t *testing.T) {
	c := newCluster(12, 2, 0)
	pods := up(t, c, 4)
	keys := writeMany(t, c, pods[1], "acked", 400, 2)
	c.Run(time.Second)
	share := held(pods[0])
	moved := c.Metrics.Entries

	c.Flap(pods[0], 3*time.Second)
	c.Run(15 * time.Second)

	noLoss(t, c)
	if lost := missing(c, keys); len(lost) != 0 {
		t.Fatalf("lost %v", lost)
	}
	got := c.Metrics.Entries - moved
	if got == 0 || got > uint64(3*share) {
		t.Fatalf("a flap of a node with %d keys moved %d entries", share, got)
	}
	t.Logf("a flap of a node with %d keys moved %d entries", share, got)
}

func keyOwnedBy(c *Cluster, owned bool, p *Pod) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("key-%d", i)
		if slices.Contains(ownersOf(c, "t", key), p) == owned {
			return key
		}
	}
}

func TestADeadPodsClockEndsNoPromise(t *testing.T) {
	c := newCluster(14, 2, 0)
	pods := up(t, c, 3)
	c.Set(pods[1], "t", "k", []byte("v"), 2)
	c.Run(time.Second)
	promised := c.oracle.list[0]
	c.Skew(pods[0], 2*c.ttl("t"))
	if !c.oracle.expired(promised) {
		t.Fatal("a live pod past the TTL may drop the entry, so the promise is over")
	}
	c.Crash(pods[0])
	if c.oracle.expired(promised) {
		t.Fatal("a dead pod's clock ended a promise")
	}
}

func TestFailureSlowClockPastFiveSecondsMissesAndRefusesFreshKeys(t *testing.T) {
	c := newCluster(26, 2, expectsLoss)
	pods := up(t, c, 3)
	slow := pods[0]
	c.Skew(slow, -6*time.Second)
	key := keyOwnedBy(c, true, slow)
	writer := pods[1]
	if owners := ownersOf(c, "t", key); !slices.Contains(owners, writer) {
		writer = pods[2]
	}
	w := c.Set(writer, "t", key, []byte("fresh"), 2)
	c.Run(100 * time.Millisecond)
	if !errors.Is(w.Err(), store.ErrAhead) {
		t.Fatalf("a write a slow owner refused: %v", w.Err())
	}
	if writer.Node.Stats().WritesAhead == 0 {
		t.Fatal("the writer did not count the refusal")
	}
	if newest, _ := slow.Stores["t"].Held(key); newest != (version.Version{}) {
		t.Fatalf("a node 6s behind took a fresh stamp: %+v", newest)
	}
	if holders(c, key) != 1 {
		t.Fatalf("%d nodes hold the key", holders(c, key))
	}
	if value, _ := writer.Stores["t"].Get(key); string(value) != "fresh" {
		t.Fatalf("the writer holds %q", value)
	}
	if got := readThrough(t, c, slow, key); got != nil {
		t.Fatalf("a node 6s behind read %q", got)
	}
	if slow.Node.Stats().AnswersAhead == 0 {
		t.Fatal("the read's refusal was not counted")
	}
	c.Run(time.Second)
	if got := readThrough(t, c, slow, key); string(got) != "fresh" {
		t.Fatalf("a stamp over 1s old is inside the limit of a node 6s behind, and it read %q", got)
	}
	if !c.RunUntil(time.Minute, func() bool { return holders(c, key) == 2 }) {
		t.Fatal("anti-entropy never brought the key to the slow owner")
	}
}

func TestFailureBadClockPastFiveSecondsHasItsWritesRefusedAndCounted(t *testing.T) {
	c := newCluster(13, 2, expectsLoss)
	pods := up(t, c, 3)
	bad := pods[0]
	c.Skew(bad, 6*time.Second)
	key := keyOwnedBy(c, true, bad)
	w := c.Set(bad, "t", key, []byte("bad"), 2)
	c.Run(2 * time.Second)
	if !errors.Is(w.Err(), store.ErrAhead) {
		t.Fatalf("a write past the cap: %v", w.Err())
	}
	if bad.Node.Stats().WritesAhead == 0 {
		t.Fatal("the refusal was not counted")
	}
	if holders(c, key) != 1 {
		t.Fatalf("%d nodes took a stamp 6s ahead", holders(c, key))
	}
}

func TestFailureBadClockDrainLosesOnlyThatPodsWrites(t *testing.T) {
	c := newCluster(15, 2, expectsLoss)
	pods := up(t, c, 3)
	bad := pods[0]
	key := keyOwnedBy(c, true, bad)
	neighbours := writeMany(t, c, pods[1], "sound", 200, 2)
	c.Skew(bad, 20*time.Second)
	c.Set(bad, "t", key, []byte("bad"), 0)
	c.Run(time.Second)
	c.Drain(bad, 4*time.Second, 0)
	c.Run(5 * time.Second)
	if lost := missing(c, neighbours); len(lost) != 0 {
		t.Fatalf("a bad clock took sound writes with it: %v", lost)
	}
	if bad.Live() {
		t.Fatal("a stamp nobody will take should not hold a drain past its deadline")
	}
	if report := bad.Node.Report(); !errors.Is(report.Err, protocol.ErrDrainIncomplete) {
		t.Fatalf("the report hides a write nobody took: %+v", report)
	}
}

func TestFailureBadClockUnderFiveSecondsWinsMoreConflicts(t *testing.T) {
	c := newCluster(14, 2, 0)
	pods := up(t, c, 3)
	fast := pods[0]
	bystander := pods[1]
	key := ""
	for i := 0; key == ""; i++ {
		candidate := fmt.Sprintf("key-%d", i)
		owners := ownersOf(c, "t", candidate)
		if slices.Contains(owners, fast) && !slices.Contains(owners, bystander) {
			key = candidate
		}
	}
	c.Skew(fast, 3*time.Second)
	c.Set(fast, "t", key, []byte("fast"), 2)
	c.Run(time.Second)
	c.Set(bystander, "t", key, []byte("later"), 2)
	c.Run(time.Second)
	for _, p := range ownersOf(c, "t", key) {
		if v, _ := p.Stores["t"].Get(key); string(v) != "fast" {
			t.Fatalf("a writer that never saw the fast stamp should lose, %s holds %q", p.ID, v)
		}
	}
	follower := ownersOf(c, "t", key)[1]
	if follower == fast {
		follower = ownersOf(c, "t", key)[0]
	}
	c.Set(follower, "t", key, []byte("follows"), 2)
	c.Run(time.Second)
	for _, p := range ownersOf(c, "t", key) {
		if v, _ := p.Stores["t"].Get(key); string(v) != "follows" {
			t.Fatalf("a write that follows through replication must win, %s holds %q", p.ID, v)
		}
	}
}

// A dead peer answers nothing, so every exchange queued for it would wait its turn for
// a listing slot and then its own timeout. A drain would then spend the first half of
// its budget there and leave on one ack, which may be the ack of the dead peer.
func TestFailureCrashOfADrainTargetCostsOneTimeoutAndNotOnePerShard(t *testing.T) {
	drain := func(broken protocol.Broken) (*protocol.Report, error) {
		opts := Defaults(16)
		opts.Protocol.MaxListings = 4
		opts.Protocol.Broken = broken
		opts.Tables[0].R = 2
		opts.Durable = 2
		opts.Latency = Span{10 * time.Millisecond, 10 * time.Millisecond}
		opts.SlowChance = 0
		c := New(opts)
		pods := up(t, c, 4)
		victim := pods[0]
		writeMany(t, c, pods[1], "acked", 2000, 2)
		c.Run(time.Second)

		// The target answers the digests and then goes quiet, leaving a long queue.
		c.Drain(victim, 20*time.Second, 0)
		c.Run(25 * time.Millisecond)
		c.Crash(pods[2])
		c.RunUntil(20*time.Second, func() bool { return !victim.Live() })
		return victim.Node.Report(), c.Broken()
	}
	report, lost := drain(protocol.Broken{})
	if lost != nil || report == nil || report.Err != nil || len(report.Relaxed) > 0 {
		t.Fatalf("one crash cost the design its second ack: %+v, %v", report, lost)
	}
	if _, lost := drain(protocol.Broken{ExchangesExpireAlone: true}); lost == nil {
		t.Fatal("no loss with the rule removed, so this proves nothing")
	} else {
		t.Log(lost)
	}
}

// fill takes a pod to MaxBytes with keys only it holds, so that a table can be full on
// one replica and have room on the others.
func fill(p *Pod) {
	for i := 0; ; i++ {
		e := store.Entry{Key: fmt.Sprintf("fill-%d", i), Value: []byte("v"), Version: version.Version{Stamp: p.Clock.Next(), Origin: 1}}
		if _, err := p.Stores["t"].Apply(e); err != nil {
			return
		}
	}
}

func TestFailureFullTargetDoesNotHoldADrainWhoseWriteAnotherNodeHolds(t *testing.T) {
	opts := Defaults(11)
	opts.Tables[0].Config.MaxBytes = 4000
	c := New(opts)
	pods := up(t, c, 4)
	writer, full := pods[0], pods[1]
	fill(full)
	key := ""
	for i := 0; key == ""; i++ {
		candidate := fmt.Sprintf("new-%d", i)
		if owners := ownersOf(c, "t", candidate); slices.Contains(owners, writer) && slices.Contains(owners, full) {
			key = candidate
		}
	}
	c.Set(writer, "t", key, []byte("v"), 1)
	c.Run(time.Second)
	if got := writer.Node.Queued(); got != 0 {
		t.Fatalf("%d writes queued for a full target, and this node holds them", got)
	}

	c.Drain(writer, drainBudget, 0)
	if !c.RunUntil(drainBudget, func() bool { return !writer.Live() }) {
		t.Fatal("the drain did not finish")
	}
	if r := writer.Node.Report(); r.Err != nil || len(r.Relaxed) != 0 || r.WritesAbandoned != 0 {
		t.Fatalf("report %+v", *r)
	}
	noLoss(t, c)
}

// Nothing bounds this queue but the TTL, which is why docs/design.md leaves the outbox out
// of a pod's size.
func TestFailureFullOwnerKeepsAWriteNothingElseHoldsUntilItExpires(t *testing.T) {
	const ttl = 5 * time.Second
	opts := Defaults(12)
	opts.Tables[0].R = 1
	opts.Tables[0].Config = store.Config{TTL: ttl, MaxBytes: 4000}
	c := New(opts)
	pods := up(t, c, 2)
	writer, owner := pods[0], pods[1]
	fill(owner)
	writes := 0
	for i := 0; writes < 100; i++ {
		if key := fmt.Sprintf("new-%d", i); ownersOf(c, "t", key)[0] == owner {
			c.Set(writer, "t", key, []byte("v"), 0)
			writes++
		}
	}
	c.Run(ttl / 2)
	if got := writer.Node.Queued(); got != writes {
		t.Fatalf("%d writes queued, want all %d", got, writes)
	}
	c.Run(ttl)
	if got := writer.Node.Queued(); got != 0 {
		t.Fatalf("%d writes outlived their TTL in the outbox", got)
	}
}
