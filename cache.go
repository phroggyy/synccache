package synccache

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phroggyy/synccache/internal/peer"
	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

const (
	hedgeAfter = 5 * time.Millisecond
	// readTimeout bounds a read nobody answers. A node gossip has not yet declared dead costs
	// one hedge and not this, because the read has moved on to the next node.
	readTimeout = time.Second
	// defaultDrain is the budget of a Shutdown whose ctx has no deadline. It is the design's
	// 25s, which suits terminationGracePeriodSeconds of 30.
	defaultDrain = 25 * time.Second
	// leaveBudget covers the leave and the last frames after the gate opens, which ctx may no
	// longer have time for.
	leaveBudget = 3 * time.Second
)

// Definition is a table to Open. Define returns one, for a value of any type.
type Definition interface {
	spec(c *Cache, clock *version.Clock) (protocol.Table, error)
	bind(c *Cache) error
	unbind(c *Cache)
}

// Cache is this process's membership in a cluster. Use it from any goroutine.
type Cache struct {
	node         *protocol.Node
	peer         *peer.Peer
	stores       map[string]*store.Store
	opened       time.Time
	readyTimeout time.Duration

	exited   chan struct{}
	stopping sync.Once
	report   Report
	err      error

	hits, misses, decodeFailures, evictions, remoteGets atomic.Uint64
}

// Open joins the cluster and returns once this node knows it, which can be before it has
// synced. It blocks until a peer answers, or until seeds have listed nobody else for 3s, which
// makes this the first node of a new cluster. If seeds list peers and none answer, it keeps
// trying until ctx ends, then returns ErrNoPeers and no Cache. Set works as soon as this
// returns, and Ready says when sync is done.
func Open(ctx context.Context, cfg Config, tables ...Definition) (*Cache, error) {
	if len(tables) == 0 {
		return nil, errors.New("synccache: Open needs at least one table")
	}
	if cfg.MaxOutboxBytes < 0 {
		return nil, errors.New("synccache: MaxOutboxBytes cannot be negative")
	}
	c := &Cache{
		exited:       make(chan struct{}),
		stores:       make(map[string]*store.Store, len(tables)),
		readyTimeout: cmp.Or(cfg.ReadyTimeout, DefaultReadyTimeout),
	}
	clock := version.NewClock(time.Now)
	specs := make([]protocol.Table, len(tables))
	for i, t := range tables {
		spec, err := t.spec(c, clock)
		if err != nil {
			return nil, err
		}
		if c.stores[spec.Name] != nil {
			return nil, fmt.Errorf("synccache: two tables named %q", spec.Name)
		}
		c.stores[spec.Name] = spec.Store
		specs[i] = spec
	}
	p, err := peer.Start(cfg.peer())
	if err != nil {
		return nil, err
	}
	c.peer = p
	if err := p.Await(ctx); err != nil {
		c.closePeer()
		return nil, err
	}
	c.node = protocol.New(protocol.Config{
		ID:             p.ID(),
		Origin:         p.Origin(),
		Clock:          clock,
		Tables:         specs,
		Cluster:        p,
		MaxOutboxBytes: cfg.MaxOutboxBytes,
		Observe:        c.observe,
	}, p.View())
	for i, t := range tables {
		if err := t.bind(c); err != nil {
			for _, bound := range tables[:i] {
				bound.unbind(c)
			}
			c.closePeer()
			return nil, err
		}
	}
	c.opened = time.Now()
	p.Attach(c.node)
	return c, nil
}

// observe runs under the node's lock, so it only counts and closes a channel.
func (c *Cache) observe(e protocol.Event) {
	switch e.Kind {
	case protocol.Evicted:
		c.evictions.Add(1)
	case protocol.Exited:
		close(c.exited)
	}
}

func (c *Cache) closed() bool {
	select {
	case <-c.exited:
		return true
	default:
		return false
	}
}

func (c *Cache) closePeer() {
	ctx, cancel := context.WithTimeout(context.Background(), leaveBudget)
	defer cancel()
	c.peer.Close(ctx)
}

// leave holds Shutdown to leaveBudget. Closing can outlast it, waiting for a pass over the seeds
// to finish, and by then the data has gone and nothing here is worth a SIGKILL.
func (c *Cache) leave() {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		c.closePeer()
	}()
	select {
	case <-closed:
	case <-time.After(leaveBudget):
	}
}

// ID names this process, for a merge table that gives each worker a slot of its own.
func (c *Cache) ID() NodeID { return NodeID(c.peer.ID()) }

// Ready is your readiness probe. It returns nil once this node has synced, and it returns
// ErrNotReady before that, ErrDraining once Shutdown has started, and ErrClosed after it. A
// sync that passes ReadyTimeout returns nil anyway.
func (c *Cache) Ready() error {
	switch c.node.Phase() {
	case phase.Serving:
		return nil
	case phase.Joining:
		if c.readyTimeout > 0 && time.Since(c.opened) >= c.readyTimeout {
			return nil
		}
		return ErrNotReady
	case phase.Draining:
		return ErrDraining
	default:
		return ErrClosed
	}
}

// Shard is one partition of one table, the unit a drain hands off.
type Shard struct {
	Table     string
	Partition int
}

// Report is what a drain leaves behind. It is empty after a clean exit.
type Report struct {
	// ShardsRelaxed left on one ack where the first half of the budget asked for two. One
	// copy of each remains, so one crash can lose it.
	ShardsRelaxed []Shard
	// ShardsAbandoned left with no ack. A node that holds nothing else loses these.
	ShardsAbandoned []Shard
	// WritesAbandoned were still queued when the drain ended.
	WritesAbandoned int
}

func shards(ids []protocol.ShardID) []Shard {
	out := make([]Shard, len(ids))
	for i, id := range ids {
		out[i] = Shard{Table: id.Table, Partition: int(id.Part)}
	}
	return out
}

// Shutdown drains this node and leaves the cluster. It starts draining, calls quiesce with ctx
// alongside the handoff, and leaves only after both finish, so your application cannot stop
// in the wrong order. Pass your server's Shutdown as quiesce, or nil if there is nothing to
// stop. The first half of ctx's budget asks for min(R, 2) acks per shard, and the second half
// asks for one, so one stalled peer cannot cost the whole budget. A ctx with no deadline gets
// 25s.
//
// It returns ErrDrainIncomplete if ctx ends first, joined with any error quiesce returned, and
// the Report says what was left behind. A second call returns the first call's result.
func (c *Cache) Shutdown(ctx context.Context, quiesce func(context.Context) error) (Report, error) {
	c.stopping.Do(func() { c.report, c.err = c.shutdown(ctx, quiesce) })
	return c.report, c.err
}

func (c *Cache) shutdown(ctx context.Context, quiesce func(context.Context) error) (Report, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(defaultDrain)
	}
	c.node.Drain(deadline)
	stopped := make(chan error, 1)
	go func() {
		var err error
		if quiesce != nil {
			err = quiesce(ctx)
		}
		stopped <- err
		c.node.Quiesced()
	}()
	select {
	case <-c.exited:
	case <-ctx.Done():
		c.node.Abandon()
		<-c.exited
	}
	c.leave()
	r := c.node.Report()
	report := Report{ShardsRelaxed: shards(r.Relaxed), ShardsAbandoned: shards(r.Abandoned), WritesAbandoned: r.WritesAbandoned}
	var quiesceErr error
	select {
	case quiesceErr = <-stopped:
	default:
	}
	return report, errors.Join(r.Err, quiesceErr)
}

func (c *Cache) read(ctx context.Context, table, key string) ([]byte, bool, error) {
	value, hit, remote, err := c.node.Get(table, key)
	if remote == nil {
		return value, hit, err
	}
	defer c.node.EndRead(remote)
	c.remoteGets.Add(1)
	return hedge(ctx, remote.Peers, remote.Answers, func(id protocol.NodeID) { c.node.Ask(remote, id) })
}

// hedge asks peers in order, moving on at each miss or after hedgeAfter. A hit ends it at once
// unless a newer delete came first, so a stale replica asked first can still return a deleted
// value. A delete counts as a miss, because a peer not yet heard from may hold a later Set.
// With everyone asked and one miss in, a silent peer counts as a miss after one more hedgeAfter.
// That peer may be dead and not yet declared so, and it must not cost every miss a readTimeout,
// so a slow replica can lose to a miss. Only silence from everyone is an error.
func hedge(ctx context.Context, peers []protocol.NodeID, answers <-chan protocol.Found, ask func(protocol.NodeID)) ([]byte, bool, error) {
	ask(peers[0])
	asked, misses, patient := 1, 0, true
	var newest protocol.Found
	next := time.NewTimer(hedgeAfter)
	defer next.Stop()
	limit := time.NewTimer(readTimeout)
	defer limit.Stop()
	askNext := func() {
		if asked < len(peers) {
			ask(peers[asked])
			asked++
			next.Reset(hedgeAfter)
		}
	}
	for {
		select {
		case f := <-answers:
			if f.Version.After(newest.Version) {
				newest = f
			}
			if newest.Hit {
				return newest.Value, true, nil
			}
			misses++
			if misses == len(peers) || !patient {
				return nil, false, nil
			}
			askNext()
		case <-next.C:
			if asked == len(peers) {
				if misses > 0 {
					return nil, false, nil
				}
				patient = false
				continue
			}
			askNext()
		case <-limit.C:
			return nil, false, ErrNoAnswer
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
}

// Stats counts what this node saw since Open. It is one node's view, so sum nodes to see a
// cluster. The counts only rise, except where a field says otherwise.
type Stats struct {
	// Phase is Joining, Serving, Draining, or Gone.
	Phase string
	// Members counts the nodes this node believes in, itself included. It can fall.
	Members int

	// Hits and Misses count Gets. A value that does not decode is a miss, and it counts as a
	// DecodeFailure too. So does a merge that met one.
	Hits, Misses, DecodeFailures uint64
	// RemoteGets counts Gets that asked another node.
	RemoteGets uint64
	// Evictions counts entries this node evicted to make room.
	Evictions uint64
	// TableBytes is what each table charges on this node, the number MaxBytes caps. It can
	// fall.
	TableBytes map[string]int64

	// Queued counts writes waiting for a target, once per target, and OutboxBytes is what they
	// charge against MaxOutboxBytes. Both can fall.
	Queued      int
	OutboxBytes int64
	// OutboxRefused counts writes nobody held that failed with ErrFull at the cap.
	OutboxRefused uint64
	// OutboxBypassed counts writes this node held that skipped the outbox at the cap. They
	// reach the other targets through anti-entropy, within 30s.
	OutboxBypassed uint64
	// EvictionsUnsent counts evictions the cap kept from the other replicas. Those replicas
	// keep their copy until it expires.
	EvictionsUnsent uint64
	// FullTargets counts writes a target at MaxBytes gave up on after another node held them.
	// Each such write has fewer than R copies until that target has room.
	FullTargets uint64
	// StampsRefused counts writes refused for a stamp over 5s ahead, on either side, and read
	// answers refused for the same reason. A rising count means a clock too far ahead here or
	// behind on a peer. A write every target refused is lost, and those answers read as misses.
	StampsRefused uint64
	// WritesNever counts writes a target can never take, which happens only while a rollout
	// changes a table's configuration.
	WritesNever uint64

	// FramesSent and FramesReceived count frames on the data stream.
	FramesSent, FramesReceived uint64
	// FramesDropped counts messages lost to a full queue or a failed link. The protocol copes
	// with any lost message, so a slow rise is normal during a rollout.
	FramesDropped uint64
	// Oversize counts messages past the 64 MiB frame limit, which never left this node.
	Oversize uint64
	// DialFailures counts connections to a peer that never opened, and HandshakeFailures those
	// that opened and failed TLS or the key proof. A steady rise of either means a peer is
	// unreachable or misconfigured, and LastDialError says why.
	DialFailures, HandshakeFailures uint64
	LastDialError                   string
	// BadFrames, BadHandshakes, and BadMeta count what was refused at the boundary. Any rise
	// means a broken or hostile peer on your network.
	BadFrames, BadHandshakes, BadMeta uint64
}

// Stats reports this node's counters.
func (c *Cache) Stats() Stats {
	n, w := c.node.Stats(), c.peer.Stats()
	bytes := make(map[string]int64, len(c.stores))
	for name, s := range c.stores {
		bytes[name] = s.Bytes()
	}
	return Stats{
		Phase:             c.node.Phase().String(),
		Members:           len(c.peer.View()),
		Hits:              c.hits.Load(),
		Misses:            c.misses.Load(),
		DecodeFailures:    c.decodeFailures.Load(),
		RemoteGets:        c.remoteGets.Load(),
		Evictions:         c.evictions.Load(),
		TableBytes:        bytes,
		Queued:            n.Queued,
		OutboxBytes:       n.OutboxBytes,
		OutboxRefused:     n.OutboxRefused,
		OutboxBypassed:    n.OutboxBypassed,
		EvictionsUnsent:   n.EvictionsUnsent,
		FullTargets:       n.FullTargets,
		StampsRefused:     n.WritesAhead + n.AnswersAhead,
		WritesNever:       n.WritesNever,
		FramesSent:        w.Sent,
		FramesReceived:    w.Received,
		FramesDropped:     w.Dropped,
		Oversize:          w.Oversize,
		DialFailures:      w.DialFailures,
		HandshakeFailures: w.HandshakeFailures,
		LastDialError:     w.LastDialError,
		BadFrames:         w.BadFrames,
		BadHandshakes:     w.BadHandshakes,
		BadMeta:           w.BadMeta,
	}
}
