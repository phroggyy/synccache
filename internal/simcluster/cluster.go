// Package simcluster is a deterministic in-memory cluster. One event queue and one
// seeded generator decide every delay, drop, and interleaving, and nothing runs on a
// goroutine, so a seed replays a failure exactly. It fakes membership, peers, and the
// clock around real protocol.Node and store.Store values.
package simcluster

import (
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

type NodeID = placement.NodeID

// Span is a range a duration is drawn from.
type Span struct{ Min, Max time.Duration }

func (s Span) draw(rng *rand.Rand) time.Duration {
	if s.Max <= s.Min {
		return s.Min
	}
	return s.Min + time.Duration(rng.Int64N(int64(s.Max-s.Min)))
}

type TableSpec struct {
	Name   string
	R      int
	Config store.Config
}

type Options struct {
	Seed   uint64
	Tables []TableSpec
	// Latency is one way, for a message on a healthy link.
	Latency Span
	// SlowChance sends a message at SlowBy times its latency, which reorders it past
	// most of what follows.
	SlowChance float64
	SlowBy     int64
	Drop       float64
	Duplicate  float64
	// Bandwidth is bytes a second out of one node, or zero for no limit.
	Bandwidth float64
	// ViewLag is how long a phase change takes to reach one observer.
	ViewLag Span
	// Detect is how long a crash takes to reach one observer.
	Detect Span
	// Rejoin is how long the far side of a healed partition takes to reappear.
	Rejoin Span
	// Tick is the reconcile period. Zero means a test calls Tick by hand.
	Tick  time.Duration
	Flush time.Duration
	// FrozenViews stops gossip, so views change only through View.
	FrozenViews bool
	// Protocol is the template for each node. Its ID, Clock, Tables, Cluster, Place, and
	// Observe are filled in here.
	Protocol protocol.Config
	// Durable is for schedules with crashes. A write is a promise only with this many
	// acks, and an outbox holds nothing, because a crash takes it. Zero means no crash
	// is planned, and every acknowledged write is a promise. See oracle.go.
	Durable int
	// Log, if set, gets one line per step.
	Log io.Writer
}

func Defaults(seed uint64) Options {
	return Options{
		Seed:       seed,
		Latency:    Span{time.Millisecond, 5 * time.Millisecond},
		SlowChance: 0.02,
		SlowBy:     50,
		ViewLag:    Span{50 * time.Millisecond, 600 * time.Millisecond},
		Detect:     Span{2 * time.Second, 7 * time.Second},
		Rejoin:     Span{time.Second, 5 * time.Second},
		Tick:       100 * time.Millisecond,
		Flush:      5 * time.Millisecond,
		Tables: []TableSpec{{Name: "t", R: 2, Config: store.Config{
			TTL: time.Hour,
		}}},
		// Seeds are pinned to this, whatever a real network's default becomes.
		Protocol: protocol.Config{StepTimeout: time.Second},
	}
}

// Pod is one process. A restart is a new Pod, with a new NodeID.
type Pod struct {
	ID     NodeID
	Node   *protocol.Node
	Stores map[string]*store.Store
	Clock  *version.Clock

	c       *Cluster
	tag     uint64
	skew    time.Duration
	crashed bool
	// truth is what this pod has published.
	truth phase.Phase
	// view is this pod's belief. A member lost to a crash is simply missing from it.
	view map[NodeID]phase.Phase
	// buried has the members this pod has seen leave. Gossip orders updates per member,
	// so a phase change still in flight cannot bring one of them back.
	buried     map[NodeID]bool
	flushArmed bool
	busyUntil  time.Time
	stallUntil time.Time
	// quiesced means the application's stop function returned, so its handlers no
	// longer call Set.
	quiesced bool
	// Sent counts what this pod alone put on the wire.
	Sent Sent
}

// Sent is one pod's traffic. Data counts keys and values inside exchange entries.
type Sent struct{ Bytes, Data, Entries, Messages uint64 }

// Live is the model's Live(n): the process runs and has not exited.
func (p *Pod) Live() bool { return !p.crashed && p.truth != phase.Gone }

type event struct {
	at  time.Time
	seq uint64
	run func()
}

type Metrics struct {
	Messages  uint64
	Dropped   uint64
	Bytes     uint64
	DataBytes uint64
	Entries   uint64
	Releases  uint64
	Evictions uint64
	// GateExits counts drains that left through the gate holding data.
	GateExits uint64
	Exits     uint64
}

// Cluster is the whole simulated world. It is not safe for concurrent use.
type Cluster struct {
	opts   Options
	rng    *rand.Rand
	now    time.Time
	events []event
	seq    uint64
	steps  uint64
	trace  uint64

	pods  map[NodeID]*Pod
	order []*Pod
	// cut has the ordered pairs of pods a partition keeps apart.
	cut map[[2]NodeID]bool
	// blocked has the links a test has cut in one direction only.
	blocked   map[[2]NodeID]bool
	placement map[string]*placement.Placement
	drains    map[NodeID]time.Time

	Metrics Metrics
	oracle  oracle
}

var start = time.UnixMilli(1_800_000_000_000)

func New(opts Options) *Cluster {
	c := &Cluster{
		opts:      opts,
		rng:       rand.New(rand.NewPCG(opts.Seed, 0x5ca1ab1e)),
		now:       start,
		pods:      make(map[NodeID]*Pod),
		cut:       make(map[[2]NodeID]bool),
		blocked:   make(map[[2]NodeID]bool),
		placement: make(map[string]*placement.Placement),
		drains:    make(map[NodeID]time.Time),
	}
	c.oracle.init(c)
	return c
}

// Now is the simulation's true time. A pod's own clock adds its skew.
func (c *Cluster) Now() time.Time { return c.now }

func (c *Cluster) Steps() uint64 { return c.steps }

// Trace is a hash of every step so far. Two runs of one seed must end with the same one.
func (c *Cluster) Trace() uint64 { return c.trace }

func (c *Cluster) Pods() []*Pod { return c.order }

// at runs f after d. The sequence number breaks ties in the order they were scheduled.
func (c *Cluster) at(d time.Duration, f func()) {
	c.seq++
	c.events = append(c.events, event{c.now.Add(d), c.seq, f})
	i := len(c.events) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if !c.before(i, parent) {
			break
		}
		c.events[i], c.events[parent] = c.events[parent], c.events[i]
		i = parent
	}
}

func (c *Cluster) before(i, j int) bool {
	a, b := &c.events[i], &c.events[j]
	if !a.at.Equal(b.at) {
		return a.at.Before(b.at)
	}
	return a.seq < b.seq
}

func (c *Cluster) pop() event {
	e := c.events[0]
	last := len(c.events) - 1
	c.events[0] = c.events[last]
	c.events[last] = event{}
	c.events = c.events[:last]
	i := 0
	for {
		left, right, least := 2*i+1, 2*i+2, i
		if left < last && c.before(left, least) {
			least = left
		}
		if right < last && c.before(right, least) {
			least = right
		}
		if least == i {
			return e
		}
		c.events[i], c.events[least] = c.events[least], c.events[i]
		i = least
	}
}

// Step runs one event and checks the oracle. It reports false when nothing is queued or
// a promise has broken.
func (c *Cluster) Step() bool {
	if len(c.events) == 0 || c.oracle.broken != nil {
		return false
	}
	e := c.pop()
	c.now = e.at
	c.steps++
	e.run()
	c.oracle.check()
	return c.oracle.broken == nil
}

// Run advances simulated time by d, unless a promise breaks first.
func (c *Cluster) Run(d time.Duration) {
	until := c.now.Add(d)
	for len(c.events) > 0 && !c.events[0].at.After(until) {
		if !c.Step() {
			return
		}
	}
	if c.oracle.broken == nil {
		c.now = until
	}
}

// RunUntil steps until done holds, the limit of simulated time passes, or a promise
// breaks. It reports whether done held.
func (c *Cluster) RunUntil(limit time.Duration, done func() bool) bool {
	until := c.now.Add(limit)
	for !done() {
		if len(c.events) == 0 || c.events[0].at.After(until) || !c.Step() {
			return done()
		}
	}
	return true
}

func (c *Cluster) log(format string, args ...any) {
	if c.opts.Log != nil {
		fmt.Fprintf(c.opts.Log, "%8.3f %s\n", c.now.Sub(start).Seconds(), fmt.Sprintf(format, args...))
	}
}

func (c *Cluster) mark(parts ...uint64) {
	for _, x := range parts {
		c.trace = placement.Mix(c.trace ^ x + 0x9e3779b97f4a7c15)
	}
}

// Start boots a pod that knows the current members, as a join through seeds would.
func (c *Cluster) Start(name string) *Pod {
	p := c.boot(name, c.truth())
	return p
}

// StartIsolated boots a pod whose seeds listed nobody, so it believes it is alone.
func (c *Cluster) StartIsolated(name string) *Pod {
	return c.boot(name, nil)
}

func (c *Cluster) truth() placement.View {
	var v placement.View
	for _, p := range c.order {
		if p.Live() {
			v = append(v, placement.Member{ID: p.ID, Phase: p.truth})
		}
	}
	return v
}

func (c *Cluster) boot(name string, view placement.View) *Pod {
	id := NodeID(name)
	p := &Pod{ID: id, c: c, tag: placement.KeyHash(name), view: make(map[NodeID]phase.Phase), buried: make(map[NodeID]bool), Stores: make(map[string]*store.Store)}
	p.Clock = version.NewClock(func() time.Time { return c.now.Add(p.skew) })
	cfg := c.opts.Protocol
	cfg.ID, cfg.Origin, cfg.Clock, cfg.Cluster = id, p.tag, p.Clock, (*podCluster)(p)
	cfg.Place = c.place
	cfg.Observe = func(e protocol.Event) { c.observed(p, e) }
	for _, spec := range c.opts.Tables {
		s, err := store.New(spec.Config, p.Clock)
		if err != nil {
			panic(err)
		}
		p.Stores[spec.Name] = s
		cfg.Tables = append(cfg.Tables, protocol.Table{Name: spec.Name, R: spec.R, Store: s})
	}
	c.pods[id] = p
	c.order = append(c.order, p)
	for _, m := range view {
		p.view[m.ID] = m.Phase
	}
	p.Node = protocol.New(cfg, view)
	c.log("%s boots", id)
	if c.opts.Tick > 0 {
		c.at(c.jitter(), p.tick)
	}
	return p
}

// Tick runs one reconcile pass on a pod now, for a test that drives ticks by hand.
func (c *Cluster) Tick(p *Pod) {
	c.mark(1, p.tag)
	p.Node.Tick()
	p.armFlush()
	c.oracle.check()
}

// Settle runs until no event is left, which needs a run with no automatic ticks.
func (c *Cluster) Settle() {
	for c.Step() {
	}
}

// View sets what a pod believes, with each member at its true phase.
func (c *Cluster) View(p *Pod, members ...*Pod) {
	clear(p.view)
	for _, m := range members {
		p.view[m.ID] = m.truth
	}
	p.adopt()
}

func (c *Cluster) jitter() time.Duration {
	return time.Duration(c.rng.Int64N(int64(c.opts.Tick)))
}

// place memoizes by view, because every pod reaches the same few views.
func (c *Cluster) place(v placement.View) *placement.Placement {
	var key strings.Builder
	for _, m := range v {
		key.WriteString(string(m.ID))
		key.WriteByte(byte(m.Phase))
	}
	if p := c.placement[key.String()]; p != nil {
		return p
	}
	p := placement.Place(v)
	c.placement[key.String()] = p
	return p
}

func (p *Pod) tick() {
	c := p.c
	if !p.Live() {
		return
	}
	if c.now.Before(p.stallUntil) {
		c.at(p.stallUntil.Sub(c.now), p.tick)
		return
	}
	c.mark(1, p.tag)
	p.Node.Tick()
	p.armFlush()
	c.at(c.opts.Tick-c.opts.Tick/8+c.jitter()/4, p.tick)
}

func (p *Pod) armFlush() {
	if p.flushArmed || !p.Live() || p.Node.Queued() == 0 {
		return
	}
	p.flushArmed = true
	p.c.at(p.c.opts.Flush, func() {
		p.flushArmed = false
		if p.Live() {
			p.c.mark(2, p.tag)
			p.Node.Flush()
			p.armFlush()
		}
	})
}

// podCluster is the protocol's view of the world from one pod.
type podCluster Pod

func (pc *podCluster) Send(to NodeID, m protocol.Message) { (*Pod)(pc).send(to, m) }

func (pc *podCluster) Publish(ph phase.Phase) { (*Pod)(pc).publish(ph) }

func (p *Pod) send(to NodeID, m protocol.Message) {
	c := p.c
	size := wireSize(m)
	c.Metrics.Messages++
	c.Metrics.Bytes += uint64(size)
	p.Sent.Messages++
	p.Sent.Bytes += uint64(size)
	if e, ok := m.(protocol.Entries); ok {
		for _, entry := range e.Entries {
			c.Metrics.Entries++
			c.Metrics.DataBytes += uint64(len(entry.Key) + len(entry.Value))
			p.Sent.Entries++
			p.Sent.Data += uint64(len(entry.Key) + len(entry.Value))
		}
	}
	dst := c.pods[to]
	if dst == nil || c.cut[[2]NodeID{p.ID, to}] || c.blocked[[2]NodeID{p.ID, to}] || c.rng.Float64() < c.opts.Drop {
		c.Metrics.Dropped++
		return
	}
	delay := c.latency()
	if c.opts.Bandwidth > 0 {
		begin := p.busyUntil
		if begin.Before(c.now) {
			begin = c.now
		}
		p.busyUntil = begin.Add(time.Duration(float64(size) / c.opts.Bandwidth * float64(time.Second)))
		delay += p.busyUntil.Sub(c.now)
	}
	deliver := func() { c.deliver(p, dst, m) }
	c.at(delay, deliver)
	if c.rng.Float64() < c.opts.Duplicate {
		c.at(c.latency()+delay, deliver)
	}
}

func (c *Cluster) latency() time.Duration {
	d := c.opts.Latency.draw(c.rng)
	if c.rng.Float64() < c.opts.SlowChance {
		d *= time.Duration(c.opts.SlowBy)
	}
	return d
}

func (c *Cluster) deliver(from, to *Pod, m protocol.Message) {
	if !to.Live() {
		return
	}
	if c.cut[[2]NodeID{from.ID, to.ID}] {
		c.Metrics.Dropped++
		return
	}
	if c.now.Before(to.stallUntil) {
		c.at(to.stallUntil.Sub(c.now), func() { c.deliver(from, to, m) })
		return
	}
	c.mark(3, from.tag, to.tag, messageTag(m))
	if c.opts.Log != nil {
		c.log("%s -> %s %s", from.ID, to.ID, describe(m))
	}
	to.Node.Handle(from.ID, m)
	to.armFlush()
}

func (p *Pod) publish(ph phase.Phase) {
	c := p.c
	p.truth = ph
	p.view[p.ID] = ph
	c.log("%s publishes %v", p.ID, phaseName(ph))
	if c.opts.FrozenViews {
		return
	}
	for _, o := range c.order {
		if o != p && o.Live() {
			c.spread(o, p, ph)
		}
	}
}

// spread tells one observer about one member. A partition holds this back until it
// heals, and Heal then brings the observer up to date.
func (c *Cluster) spread(observer, member *Pod, ph phase.Phase) {
	c.at(c.opts.ViewLag.draw(c.rng), func() {
		if !observer.Live() || c.cut[[2]NodeID{member.ID, observer.ID}] {
			return
		}
		observer.see(member.ID, ph)
	})
}

func (p *Pod) see(member NodeID, ph phase.Phase) {
	c := p.c
	if p.buried[member] {
		return
	}
	if ph == phase.Gone {
		p.buried[member] = true
		delete(p.view, member)
	} else if held, ok := p.view[member]; !ok || ph > held {
		p.view[member] = ph
	}
	c.mark(4, p.tag, placement.KeyHash(string(member)), uint64(ph))
	p.adopt()
}

func (p *Pod) forget(member NodeID) {
	p.buried[member] = true
	delete(p.view, member)
	p.c.mark(5, p.tag, placement.KeyHash(string(member)))
	p.adopt()
}

// revive is a false death ending: the member is alive and gossip finds it again.
func (p *Pod) revive(member *Pod) {
	delete(p.buried, member.ID)
	p.see(member.ID, member.truth)
}

func (p *Pod) adopt() {
	view := make(placement.View, 0, len(p.view))
	for _, id := range slices.Sorted(maps.Keys(p.view)) {
		view = append(view, placement.Member{ID: id, Phase: p.view[id]})
	}
	p.Node.SetView(view)
	p.armFlush()
}

// Drain sends SIGTERM. budget is the ctx deadline that Shutdown would get, and the
// application's quiesce returns after quiesce.
func (c *Cluster) Drain(p *Pod, budget, quiesce time.Duration) {
	c.log("%s drains", p.ID)
	c.mark(6, p.tag)
	p.Node.Drain(p.Clock.Now().Add(budget))
	c.at(quiesce, func() {
		if p.Live() {
			p.quiesced = true
			p.Node.Quiesced()
		}
	})
}

// Crash kills a pod with no warning. Others learn of it only after Detect.
func (c *Cluster) Crash(p *Pod) {
	c.log("%s crashes", p.ID)
	c.mark(7, p.tag)
	p.crashed = true
	for _, o := range c.order {
		if o != p && o.Live() {
			c.at(c.opts.Detect.draw(c.rng), func() {
				if o.Live() {
					o.forget(p.ID)
				}
			})
		}
	}
}

// Partition cuts every link between the two groups, and each side declares the other
// dead after Detect.
func (c *Cluster) Partition(a, b []*Pod) {
	c.log("partition %v | %v", names(a), names(b))
	c.mark(8)
	for _, x := range a {
		for _, y := range b {
			c.cut[[2]NodeID{x.ID, y.ID}] = true
			c.cut[[2]NodeID{y.ID, x.ID}] = true
			c.at(c.opts.Detect.draw(c.rng), func() { x.declareDead(y) })
			c.at(c.opts.Detect.draw(c.rng), func() { y.declareDead(x) })
		}
	}
}

func (p *Pod) declareDead(q *Pod) {
	if p.Live() && p.c.cut[[2]NodeID{p.ID, q.ID}] {
		p.forget(q.ID)
	}
}

// Heal reconnects everything, and each side finds the other within Rejoin.
func (c *Cluster) Heal() {
	c.log("heal")
	c.mark(9)
	cut := slices.SortedFunc(maps.Keys(c.cut), func(a, b [2]NodeID) int {
		return strings.Compare(string(a[0])+"|"+string(a[1]), string(b[0])+"|"+string(b[1]))
	})
	clear(c.cut)
	for _, pair := range cut {
		observer, member := c.pods[pair[0]], c.pods[pair[1]]
		c.at(c.opts.Rejoin.draw(c.rng), func() {
			switch {
			case !observer.Live():
			case member.Live():
				observer.revive(member)
			default:
				observer.forget(member.ID)
			}
		})
	}
}

// Flap makes observers declare a pod dead though it runs, and see it return after gap.
func (c *Cluster) Flap(p *Pod, gap time.Duration) {
	c.log("%s flaps", p.ID)
	c.mark(10, p.tag)
	for _, o := range c.order {
		if o != p && o.Live() {
			o.forget(p.ID)
			c.at(gap, func() {
				if o.Live() && p.Live() {
					o.revive(p)
				}
			})
		}
	}
}

// Stall pauses a pod, as a CPU throttle or a long GC would.
func (c *Cluster) Stall(p *Pod, d time.Duration) {
	c.log("%s stalls for %v", p.ID, d)
	p.stallUntil = c.now.Add(d)
}

// Skew moves a pod's clock.
func (c *Cluster) Skew(p *Pod, d time.Duration) { p.skew = d }

// Block drops everything sent on one link from now on, with no view change.
func (c *Cluster) Block(from, to *Pod) { c.blocked[[2]NodeID{from.ID, to.ID}] = true }

func names(pods []*Pod) []NodeID {
	ids := make([]NodeID, len(pods))
	for i, p := range pods {
		ids[i] = p.ID
	}
	return ids
}

func phaseName(p phase.Phase) string {
	return [...]string{"unset", "joining", "serving", "draining", "gone"}[p]
}

// wireSize approximates a frame, to charge bandwidth and to count what a drain moves.
func wireSize(m protocol.Message) int {
	const header = 16
	switch m := m.(type) {
	case protocol.Pull:
		return header + 16*len(m.Shards)
	case protocol.Offer:
		return header + 32*len(m.Items) + 16*len(m.Empty)
	case protocol.Compared:
		size := header
		for _, it := range m.Items {
			size += 16
			if it.Verdict == protocol.Differs {
				size += 8 * store.Buckets
			}
		}
		return size
	case protocol.Refs:
		size := header
		for _, r := range m.Refs {
			size += 33 + len(r.Key)
		}
		return size
	case protocol.Want:
		return header + 8*len(m.KeyHashes)
	case protocol.Entries:
		size := header
		for _, e := range m.Entries {
			size += 24 + len(e.Key) + len(e.Value)
		}
		return size
	case protocol.Outcome:
		return header
	case protocol.Writes:
		size := header
		for _, it := range m.Items {
			size += 24 + len(it.Entry.Key) + len(it.Entry.Value)
		}
		return size
	case protocol.Written:
		size := header
		for _, it := range m.Items {
			size += 24 + len(it.Key)
		}
		return size
	}
	return header
}

func messageTag(m protocol.Message) uint64 {
	switch m := m.(type) {
	case protocol.Pull:
		return 1 + uint64(len(m.Shards))<<8
	case protocol.Offer:
		return 2 + uint64(len(m.Items))<<8 + uint64(len(m.Empty))<<32
	case protocol.Compared:
		return 3 + uint64(len(m.Items))<<8
	case protocol.Refs:
		return 4 + uint64(m.Session)<<8
	case protocol.Want:
		return 5 + uint64(m.Session)<<8
	case protocol.Entries:
		return 6 + uint64(m.Session)<<8
	case protocol.Outcome:
		return 7 + uint64(m.Verdict)<<8
	case protocol.Writes:
		return 8 + uint64(len(m.Items))<<8
	case protocol.Written:
		return 9 + uint64(len(m.Items))<<8
	}
	return 0
}

func describe(m protocol.Message) string {
	switch m := m.(type) {
	case protocol.Pull:
		return "Pull " + strconv.Itoa(len(m.Shards))
	case protocol.Offer:
		return fmt.Sprintf("Offer %d, %d empty", len(m.Items), len(m.Empty))
	case protocol.Compared:
		return fmt.Sprintf("Compared %v %+v", phaseName(m.Phase), summarize(m.Items))
	case protocol.Refs:
		return fmt.Sprintf("Refs #%d %v %d refs", m.Session, m.Shard, len(m.Refs))
	case protocol.Want:
		return fmt.Sprintf("Want #%d %d keys", m.Session, len(m.KeyHashes))
	case protocol.Entries:
		return fmt.Sprintf("Entries #%d %v %d entries last=%v", m.Session, m.Shard, len(m.Entries), m.Last)
	case protocol.Outcome:
		return fmt.Sprintf("Outcome #%d %d %v", m.Session, m.Verdict, phaseName(m.Phase))
	case protocol.Writes:
		return "Writes " + strconv.Itoa(len(m.Items))
	case protocol.Written:
		return fmt.Sprintf("Written %v %d", phaseName(m.Phase), len(m.Items))
	}
	return fmt.Sprintf("%T", m)
}

func summarize(items []protocol.Comparison) string {
	var b strings.Builder
	for _, it := range items {
		fmt.Fprintf(&b, "#%d=%d ", it.Session, it.Verdict)
	}
	return b.String()
}
