package peer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// quick shortens memberlist's timers so a real cluster runs in a test's time.
func quick(c *memberlist.Config) {
	c.GossipInterval = 20 * time.Millisecond
	c.ProbeInterval = 200 * time.Millisecond
	c.ProbeTimeout = 100 * time.Millisecond
	c.SuspicionMult = 3
	c.PushPullInterval = 0
	c.GossipToTheDeadTime = 0
	c.TCPTimeout = time.Second
}

func start(t *testing.T, seeds []string, adjust func(*Config)) *Peer {
	t.Helper()
	cfg := Config{
		Name:        "node",
		BindAddr:    "127.0.0.1",
		RejoinEvery: 50 * time.Millisecond,
		Seeds:       func() []string { return seeds },
		Tune:        quick,
	}
	if adjust != nil {
		adjust(&cfg)
	}
	p, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeNow(p) })
	return p
}

func closeNow(p *Peer) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	p.Close(ctx)
}

// crash stops a Peer the way a SIGKILL would, with no leave.
func crash(p *Peer) {
	p.closing.Do(func() {
		close(p.done)
		p.list.Shutdown()
		p.loops.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p.wire.close(ctx, p.listener)
	})
}

// phaseOf returns what p believes about id.
func phaseOf(p *Peer, id protocol.NodeID) (phase.Phase, bool) {
	for _, m := range p.View() {
		if m.ID == id {
			return m.Phase, true
		}
	}
	return phase.Unset, false
}

func sees(p *Peer, want ...protocol.NodeID) bool {
	v := p.View()
	if len(v) != len(want) {
		return false
	}
	for _, id := range want {
		if _, ok := phaseOf(p, id); !ok {
			return false
		}
	}
	return true
}

func TestNodesConvergeOnOneView(t *testing.T) {
	first := start(t, nil, nil)
	seeds := []string{first.GossipAddr()}
	second, third := start(t, seeds, nil), start(t, seeds, nil)
	ids := []protocol.NodeID{first.ID(), second.ID(), third.ID()}
	for _, p := range []*Peer{first, second, third} {
		eventually(t, "one view", func() bool { return sees(p, ids...) })
	}
	if !slices.IsSortedFunc(first.View(), func(a, b placement.Member) int { return bytes.Compare([]byte(a.ID), []byte(b.ID)) }) {
		t.Fatalf("view not sorted: %+v", first.View())
	}
}

func TestACrashedNodeIsDeclaredDead(t *testing.T) {
	first := start(t, nil, nil)
	second := start(t, []string{first.GossipAddr()}, nil)
	third := start(t, []string{first.GossipAddr()}, nil)
	eventually(t, "one view", func() bool { return sees(first, first.ID(), second.ID(), third.ID()) })
	crash(third)
	eventually(t, "the death", func() bool { return sees(first, first.ID(), second.ID()) && sees(second, first.ID(), second.ID()) })
}

func TestALeaveDropsTheMemberAtOnce(t *testing.T) {
	first := start(t, nil, nil)
	second := start(t, []string{first.GossipAddr()}, nil)
	eventually(t, "one view", func() bool { return sees(first, first.ID(), second.ID()) })
	closeNow(second)
	eventually(t, "the leave", func() bool { return sees(first, first.ID()) })
}

func TestARestartIsANewMember(t *testing.T) {
	first := start(t, nil, nil)
	before := start(t, []string{first.GossipAddr()}, nil)
	after := start(t, []string{first.GossipAddr()}, nil)
	if before.ID() == after.ID() || before.Origin() == after.Origin() {
		t.Fatalf("two lifetimes share an identity: %s and %s", before.ID(), after.ID())
	}
	eventually(t, "both", func() bool { return sees(first, first.ID(), before.ID(), after.ID()) })
}

func TestAPhaseReachesPeersAndCannotMoveBack(t *testing.T) {
	first := start(t, nil, nil)
	second := start(t, []string{first.GossipAddr()}, nil)
	eventually(t, "one view", func() bool { return sees(first, first.ID(), second.ID()) })
	if got, _ := phaseOf(first, second.ID()); got != phase.Joining {
		t.Fatalf("a new member is %d", got)
	}
	reaches := func(p phase.Phase) {
		t.Helper()
		second.Publish(p)
		eventually(t, "the phase", func() bool { got, _ := phaseOf(first, second.ID()); return got == p })
	}
	reaches(phase.Serving)
	reaches(phase.Draining)
	second.Publish(phase.Serving)
	time.Sleep(100 * time.Millisecond)
	if got, _ := phaseOf(first, second.ID()); got != phase.Draining {
		t.Fatalf("the phase moved back to %d", got)
	}
}

func TestAViewMergesPhasesForward(t *testing.T) {
	now := time.Now()
	v := newView()
	v.seen("a", "addr", "gossip", phase.Draining)
	v.seen("a", "addr", "gossip", phase.Serving)
	if got := v.snapshot(now); len(got) != 1 || got[0].Phase != phase.Draining {
		t.Fatalf("a stale update moved a member back: %+v", got)
	}
	v.dropped("a", now)
	if got := v.snapshot(now); len(got) != 0 {
		t.Fatalf("a lost member stayed: %+v", got)
	}
	if _, ok := v.address("a"); ok {
		t.Fatal("a lost member kept its address")
	}
	v.seen("a", "addr", "gossip", phase.Joining)
	if got := v.snapshot(now); len(got) != 1 || got[0].Phase != phase.Draining {
		t.Fatalf("a false death reset a member's phase: %+v", got)
	}
	v.dropped("a", now)
	v.snapshot(now.Add(forgetAfter))
	v.seen("a", "addr", "gossip", phase.Joining)
	if got := v.snapshot(now.Add(forgetAfter)); got[0].Phase != phase.Joining {
		t.Fatalf("a member outlived forgetAfter: %+v", got)
	}
}

// rogue is a memberlist member that says what it likes in its meta.
type rogue struct{ meta atomic.Value }

func (r *rogue) NodeMeta(int) []byte               { return r.meta.Load().([]byte) }
func (*rogue) NotifyMsg([]byte)                    {}
func (*rogue) GetBroadcasts(int, int) [][]byte     { return nil }
func (*rogue) LocalState(bool) []byte              { return nil }
func (*rogue) MergeRemoteState(buf []byte, _ bool) {}

func TestAPhaseWithNoRuleNeverReachesAView(t *testing.T) {
	honest := start(t, nil, nil)
	attachNode(t, honest, 1)

	r := &rogue{}
	r.meta.Store([]byte{metaVersion, 9, 1, 2})
	conf := memberlist.DefaultLANConfig()
	quick(conf)
	conf.Name, conf.BindAddr, conf.BindPort, conf.AdvertisePort = "rogue", "127.0.0.1", 0, 0
	conf.Delegate = r
	conf.LogOutput = &bytes.Buffer{}
	list, err := memberlist.Create(conf)
	if err != nil {
		t.Fatal(err)
	}
	defer list.Shutdown()
	if _, err := list.Join([]string{honest.GossipAddr()}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the refusal", func() bool { return honest.Stats().BadMeta >= 1 })
	if _, ok := phaseOf(honest, "rogue"); ok {
		t.Fatalf("a rogue with phase 9 is in the view: %+v", honest.View())
	}

	r.meta.Store(meta{phase: phase.Serving, dataPort: 1}.encode())
	list.UpdateNode(time.Second)
	eventually(t, "a member that turned honest", func() bool { _, ok := phaseOf(honest, "rogue"); return ok })
	r.meta.Store([]byte{metaVersion, 9, 1, 2})
	list.UpdateNode(time.Second)
	eventually(t, "the second refusal", func() bool { return honest.Stats().BadMeta >= 2 })
	if got, _ := phaseOf(honest, "rogue"); got != phase.Serving {
		t.Fatalf("phase %d", got)
	}
}

func attachNode(t *testing.T, p *Peer, r int) (*protocol.Node, *store.Store) {
	t.Helper()
	clock := version.NewClock(time.Now)
	s, err := store.New(store.Config{TTL: time.Hour}, clock)
	if err != nil {
		t.Fatal(err)
	}
	n := protocol.New(protocol.Config{
		ID:      p.ID(),
		Origin:  p.Origin(),
		Clock:   clock,
		Tables:  []protocol.Table{{Name: "t", R: r, Store: s}},
		Cluster: p,
		// A shared CI runner can stall for longer than the default, and a write that fails
		// here says nothing about the socket under test.
		WriteTimeout: patience,
	}, p.View())
	p.Attach(n)
	return n, s
}

// Each of these would panic inside a Node if it got that far, and a panic takes the whole
// process. Everything here goes through a real socket into a real Node.
func TestNothingOnTheWireCanPanicANode(t *testing.T) {
	frames := map[string]protocol.Message{
		"a phase with no rule in Compared": protocol.Compared{Phase: 9},
		"a phase with no rule in Outcome":  protocol.Outcome{Session: 1, Phase: 9, Verdict: protocol.Refused},
		"a phase with no rule in Written":  protocol.Written{Phase: 9},
		"a partition past the last":        protocol.Pull{Shards: []protocol.ShardID{{Table: "t", Part: placement.Partitions}}},
		"a difference with no buckets":     protocol.Compared{Phase: phase.Serving, Items: []protocol.Comparison{{Session: 1, Verdict: protocol.Differs, Held: 1}}},
	}
	for name, m := range frames {
		t.Run(name, func(t *testing.T) {
			p := start(t, nil, nil)
			n, _ := attachNode(t, p, 1)
			raw, err := net.Dial("tcp", p.listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			dialer := newWire("rogue", nil, nil, nil, nil)
			st, err := dialer.greet(context.Background(), raw, p.ID())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.writeFrame(appendMessage(nil, m)); err != nil {
				t.Fatal(err)
			}
			if err := st.w.Flush(); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the refusal", func() bool { return p.Stats().BadFrames == 1 })
			n.Tick()
		})
	}
}

// An ack over the wire for a generation of AnyGeneration would skip the check that the
// receiver has not freed the shard. decode has to stop it before it gets to Store.Receive.
func TestAPeerCannotNameTheGenerationThatSkipsTheCheck(t *testing.T) {
	p := start(t, nil, nil)
	_, s := attachNode(t, p, 1)
	key := keyIn(7, 0)
	raw, err := net.Dial("tcp", p.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	dialer := newWire("rogue", nil, nil, nil, nil)
	st, err := dialer.greet(context.Background(), raw, p.ID())
	if err != nil {
		t.Fatal(err)
	}
	stamp := version.NewClock(time.Now).Next()
	frame := appendMessage(nil, protocol.Entries{Session: 1, Shard: shard7, Held: store.AnyGeneration, Chunk: 1, Last: true,
		Entries: []store.Entry{{Key: key, Value: []byte("forged"), Version: version.Version{Stamp: stamp, Origin: 1}}}})
	if err := st.writeFrame(frame); err != nil {
		t.Fatal(err)
	}
	if err := st.w.Flush(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the refusal", func() bool { return p.Stats().BadFrames == 1 })
	if got, _ := s.Held(key); got != (version.Version{}) {
		t.Fatalf("the store took %+v", got)
	}
}

func TestSeedsMergeTwoClustersThatNeverMet(t *testing.T) {
	var seed atomic.Value
	seed.Store([]string(nil))
	left := start(t, nil, func(c *Config) { c.Seeds = func() []string { return seed.Load().([]string) } })
	right := start(t, nil, nil)
	time.Sleep(200 * time.Millisecond)
	if !sees(left, left.ID()) || !sees(right, right.ID()) {
		t.Fatal("two isolated nodes met with no seeds")
	}
	seed.Store([]string{right.GossipAddr()})
	eventually(t, "the merge", func() bool { return sees(left, left.ID(), right.ID()) && sees(right, left.ID(), right.ID()) })
}

// fence drops everything between two memberlist transports while it is up, and it is real
// sockets on both sides of it. It hides NodeAwareTransport so every send passes through here.
type fence struct {
	memberlist.Transport
	cut *atomic.Bool
}

var errFenced = errors.New("partitioned")

func (f fence) WriteTo(b []byte, addr string) (time.Time, error) {
	if f.cut.Load() {
		return time.Now(), nil
	}
	return f.Transport.WriteTo(b, addr)
}

func (f fence) DialTimeout(addr string, timeout time.Duration) (net.Conn, error) {
	if f.cut.Load() {
		return nil, errFenced
	}
	return f.Transport.DialTimeout(addr, timeout)
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func fenced(t *testing.T, cut *atomic.Bool, port int, seeds []string) *Peer {
	t.Helper()
	return start(t, nil, func(c *Config) {
		c.Seeds = func() []string { return seeds }
		c.GossipPort = port
		c.Tune = func(m *memberlist.Config) {
			quick(m)
			real, err := memberlist.NewNetTransport(&memberlist.NetTransportConfig{
				BindAddrs: []string{"127.0.0.1"},
				BindPort:  port,
				Logger:    log.New(io.Discard, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			m.Transport = fence{real, cut}
		}
	})
}

func addrOf(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

func TestRejoinHealsAPartition(t *testing.T) {
	tests := []struct {
		name  string
		seeds bool
		heals bool
	}{
		{name: "with seeds", seeds: true, heals: true},
		{name: "memberlist alone stays split", seeds: false, heals: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var cut atomic.Bool
			leftPort, rightPort := freePort(t), freePort(t)
			var leftSeeds, rightSeeds []string
			if tt.seeds {
				leftSeeds, rightSeeds = []string{addrOf(rightPort)}, []string{addrOf(leftPort)}
			}
			left := fenced(t, &cut, leftPort, leftSeeds)
			right := fenced(t, &cut, rightPort, rightSeeds)
			if !tt.seeds {
				if _, err := left.list.Join([]string{addrOf(rightPort)}); err != nil {
					t.Fatal(err)
				}
			}
			both := []protocol.NodeID{left.ID(), right.ID()}
			eventually(t, "one view", func() bool { return sees(left, both...) && sees(right, both...) })

			cut.Store(true)
			eventually(t, "each side to lose the other", func() bool { return sees(left, left.ID()) && sees(right, right.ID()) })
			cut.Store(false)
			if tt.heals {
				eventually(t, "the heal", func() bool { return sees(left, both...) && sees(right, both...) })
				return
			}
			time.Sleep(time.Second)
			if !sees(left, left.ID()) || !sees(right, right.ID()) {
				t.Fatal("the sides met with no seeds, so the test above proves nothing about rejoin")
			}
		})
	}
}

func TestAWrongKeyCannotJoinGossip(t *testing.T) {
	key, other := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	keyed := func(k []byte) func(*Config) { return func(c *Config) { c.SecretKey = k } }
	first := start(t, nil, keyed(key))
	seeds := []string{first.GossipAddr()}
	wrong := start(t, seeds, keyed(other))
	none := start(t, seeds, nil)
	right := start(t, seeds, keyed(key))
	eventually(t, "the right key to join", func() bool { return sees(first, first.ID(), right.ID()) })
	time.Sleep(200 * time.Millisecond)
	if !sees(first, first.ID(), right.ID()) {
		t.Fatalf("a stranger joined: %+v", first.View())
	}
	if !sees(wrong, wrong.ID()) || !sees(none, none.ID()) {
		t.Fatalf("a stranger heard from the cluster: %+v %+v", wrong.View(), none.View())
	}
}

// memberlist can wait for seconds on a broadcast, and Publish runs under Node.mu. This Peer
// has no memberlist at all, so a Publish that touched it on the caller's goroutine would panic.
func TestPublishLeavesGossipToItsOwnGoroutine(t *testing.T) {
	p := &Peer{published: make(chan struct{}, 1)}
	p.phase.Store(uint32(phase.Joining))
	for _, next := range []phase.Phase{phase.Serving, phase.Draining, phase.Gone, phase.Serving} {
		p.Publish(next)
	}
	if got := phase.Phase(p.phase.Load()); got != phase.Gone {
		t.Fatalf("phase %d", got)
	}
}

type cluster struct {
	peers  []*Peer
	nodes  []*protocol.Node
	stores []*store.Store
}

func newCluster(t *testing.T, size int, r int, adjust func(*Config)) *cluster {
	t.Helper()
	c := &cluster{}
	var seeds []string
	for range size {
		p := start(t, seeds, adjust)
		seeds = []string{c.first(p).GossipAddr()}
		c.peers = append(c.peers, p)
	}
	ids := make([]protocol.NodeID, size)
	for i, p := range c.peers {
		ids[i] = p.ID()
	}
	for _, p := range c.peers {
		eventually(t, "one view", func() bool { return sees(p, ids...) })
	}
	for _, p := range c.peers {
		n, s := attachNode(t, p, r)
		c.nodes = append(c.nodes, n)
		c.stores = append(c.stores, s)
	}
	for _, n := range c.nodes {
		eventually(t, "every node to serve", func() bool { return n.Phase() == phase.Serving })
	}
	return c
}

func (c *cluster) first(p *Peer) *Peer {
	if len(c.peers) > 0 {
		return c.peers[0]
	}
	return p
}

// The whole data path on real sockets: replicate with acks, drain with a closed gate until
// every shard has its acks, and find every key on the nodes that stay.
func TestADrainHandsOffOverRealSockets(t *testing.T) {
	key := bytes.Repeat([]byte{3}, 32)
	server, client := testTLS(t)
	shared := server.Clone()
	shared.RootCAs, shared.ServerName = client.RootCAs, client.ServerName
	for name, adjust := range map[string]func(*Config){
		"plain":              nil,
		"secret key":         func(c *Config) { c.SecretKey = key },
		"secret key and tls": func(c *Config) { c.SecretKey, c.TLS = key, shared },
	} {
		t.Run(name, func(t *testing.T) {
			c := newCluster(t, 3, 2, adjust)
			const keys = 300
			writes := make([]*protocol.Write, keys)
			for i := range writes {
				writes[i] = c.nodes[0].Set("t", "key-"+strconv.Itoa(i), []byte("value-"+strconv.Itoa(i)), 2)
			}
			for i, w := range writes {
				select {
				case <-w.Done():
					if w.Err() != nil {
						t.Fatalf("write %d: %v", i, w.Err())
					}
				case <-time.After(patience):
					t.Fatalf("write %d never finished", i)
				}
			}
			leaver := c.nodes[2]
			leaver.Drain(time.Now().Add(patience))
			leaver.Quiesced()
			eventually(t, "the drain to end", func() bool { return leaver.Report() != nil })
			report := leaver.Report()
			if report.Err != nil || len(report.Relaxed) != 0 || len(report.Abandoned) != 0 {
				t.Fatalf("report %+v", report)
			}
			eventually(t, "the leave", func() bool { return sees(c.peers[0], c.peers[0].ID(), c.peers[1].ID()) })
			eventually(t, "two copies of every key", func() bool {
				for i := range keys {
					for _, s := range c.stores[:2] {
						if got, _ := s.Held("key-" + strconv.Itoa(i)); got == (version.Version{}) {
							return false
						}
					}
				}
				return true
			})
			for _, p := range c.peers[:2] {
				if s := p.Stats(); s.BadFrames+s.BadHandshakes+s.BadMeta != 0 {
					t.Fatalf("honest traffic was refused: %+v", s)
				}
			}
		})
	}
}

// A real crash mid-rollout leaves an exchange talking to nobody. The drain has to spend one
// StepTimeout on it and finish with the peer that is left.
func TestADrainSurvivesAPeerThatDiesUnderIt(t *testing.T) {
	c := newCluster(t, 4, 2, nil)
	const keys = 200
	for i := range keys {
		w := c.nodes[0].Set("t", "key-"+strconv.Itoa(i), []byte("v"), 2)
		select {
		case <-w.Done():
			if w.Err() != nil {
				t.Fatal(w.Err())
			}
		case <-time.After(patience):
			t.Fatal("a write never finished")
		}
	}
	crash(c.peers[3])
	leaver := c.nodes[2]
	leaver.Drain(time.Now().Add(patience))
	leaver.Quiesced()
	eventually(t, "the drain to end", func() bool { return leaver.Report() != nil })
	if report := leaver.Report(); report.Err != nil || len(report.Abandoned) != 0 {
		t.Fatalf("report %+v", report)
	}
	eventually(t, "every key on a survivor", func() bool {
		for i := range keys {
			held := false
			for _, s := range c.stores[:2] {
				if got, _ := s.Held("key-" + strconv.Itoa(i)); got != (version.Version{}) {
					held = true
				}
			}
			if !held {
				return false
			}
		}
		return true
	})
}

// A Peer with no Node reads one frame and then waits for ever, so it is a peer that has
// stopped reading. Set takes the real node lock, and so does the driver's Flush that fills the
// stalled socket, so a send that blocked would show here as a Set that blocked.
func TestAStalledPeerNeverHoldsUpTheNodeLock(t *testing.T) {
	stalled := start(t, nil, nil)
	p := start(t, []string{stalled.GossipAddr()}, nil)
	eventually(t, "one view", func() bool { return sees(p, stalled.ID(), p.ID()) })
	n, _ := attachNode(t, p, 1)
	value := make([]byte, 64<<10)
	var slowest time.Duration
	for i := 0; p.Stats().Dropped == 0; i++ {
		if i == 20000 {
			t.Fatalf("the queue never filled: %+v", p.Stats())
		}
		began := time.Now()
		n.Set("t", "key-"+strconv.Itoa(i), value, 0)
		slowest = max(slowest, time.Since(began))
		time.Sleep(100 * time.Microsecond)
	}
	if slowest > 500*time.Millisecond {
		t.Fatalf("a Set took %s behind a stalled peer", slowest)
	}
}

func TestAFrameThatArrivesBeforeAttachWaitsForTheNode(t *testing.T) {
	first := start(t, nil, nil)
	second := start(t, []string{first.GossipAddr()}, nil)
	eventually(t, "one view", func() bool { return sees(second, first.ID(), second.ID()) })
	stamp := version.NewClock(time.Now).Next()
	second.Send(first.ID(), protocol.Writes{Items: []protocol.WriteItem{
		{Table: "t", Entry: store.Entry{Key: "early", Value: []byte("v"), Version: version.Version{Stamp: stamp, Origin: 1}}},
	}})
	eventually(t, "the frame to arrive", func() bool { return first.Stats().Received == 1 })
	_, s := attachNode(t, first, 1)
	eventually(t, "the node to take it", func() bool { got, _ := s.Held("early"); return got != (version.Version{}) })
}

func BenchmarkRoundTrip(b *testing.B) {
	for _, size := range []int{64, 64 << 10, 1 << 20} {
		for _, keyed := range []bool{false, true} {
			b.Run(fmt.Sprintf("bytes=%d/keyed=%v", size, keyed), func(b *testing.B) {
				var key []byte
				if keyed {
					key = bytes.Repeat([]byte{1}, 32)
				}
				sec, _ := newSecret(key)
				var book book
				replies := make(chan struct{}, 1)
				var to *wire
				from := newWire("a", sec, nil, book.address, func(protocol.NodeID, protocol.Message) { replies <- struct{}{} })
				to = newWire("c", sec, nil, book.address, func(id protocol.NodeID, _ protocol.Message) {
					to.send(id, protocol.Outcome{Phase: phase.Serving, Verdict: protocol.Acked})
				})
				for _, w := range []struct {
					id   protocol.NodeID
					wire *wire
				}{{"a", from}, {"c", to}} {
					ln, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						b.Fatal(err)
					}
					w.wire.serve(ln)
					book.set(w.id, ln.Addr().String())
					defer func() {
						ctx, cancel := context.WithTimeout(context.Background(), time.Second)
						defer cancel()
						w.wire.close(ctx, ln)
					}()
				}
				chunk := bigEntries(size)
				b.SetBytes(int64(size))
				var worst time.Duration
				for b.Loop() {
					began := time.Now()
					from.send("c", chunk)
					<-replies
					worst = max(worst, time.Since(began))
				}
				b.ReportMetric(float64(worst.Microseconds()), "worst-µs")
			})
		}
	}
}
