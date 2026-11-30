// Package peer connects a protocol.Node to real machines: memberlist for who is in the
// cluster and what phase each member is in, and a TCP stream per peer for data. It is the
// one place bytes from the network become typed values, and everything past it trusts them.
package peer

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
)

const (
	// tickEvery and flushEvery are the paces protocol.Node asks of its driver.
	tickEvery  = 100 * time.Millisecond
	flushEvery = 5 * time.Millisecond

	// joinTimeout replaces memberlist's 10s TCP timeout. A push/pull takes milliseconds on a
	// LAN, and a black-holed seed must not hold a rejoin pass past its 5s period.
	joinTimeout = 2 * time.Second
	// retransmitMult is twice memberlist's default. docs/design.md has the measurements: at 4,
	// about one phase change in 150 misses a peer at N=20, and that peer then waits about 15s
	// for a push/pull. A phase change is rare and small, so sending it twice as often is free.
	retransmitMult = 8
	// leaveWait covers the leave's broadcast, which takes about three gossip rounds.
	leaveWait = 2 * time.Second
	// rejoinFanout is how many unknown seeds one pass tries. Any one of them merges two
	// sides, so a pass needs few, and a seed list full of dead addresses stays cheap.
	rejoinFanout = 3
	// firstNodeAfter is how long seeds must list nobody else before a node takes itself for
	// the first of a new cluster. A headless Service takes a moment to list a new pod's peers.
	firstNodeAfter = 3 * time.Second
	awaitEvery     = 200 * time.Millisecond

	maxNameBytes = 253
)

var ErrNoPeers = errors.New("synccache: no peer answered before ctx ended")

// Config says how this process reaches the cluster.
type Config struct {
	// Name tells an operator which process this is, such as the pod name. Empty means the
	// hostname. The boot nonce makes the NodeID unique, so two processes may share a Name.
	Name string
	// BindAddr is the address both ports bind. Empty means every interface.
	BindAddr string
	// AdvertiseAddr is the address peers use. Empty means memberlist picks a private one.
	AdvertiseAddr string
	// GossipPort and DataPort are both TCP, and GossipPort is UDP too. Zero takes a free port.
	GossipPort int
	DataPort   int
	// Seeds lists gossip addresses as host:port. The rejoin goroutine calls it, so it may
	// block on DNS.
	Seeds func() []string
	// RejoinEvery is how often seeds are retried. It defaults to 5s.
	RejoinEvery time.Duration
	// SecretKey is 16, 24, or 32 random bytes. It encrypts gossip, and on the data stream it
	// proves both ends hold it and seals every frame. docs/design.md has the trust model.
	SecretKey []byte
	// TLS wraps the data stream in TLS 1.3 with a certificate all nodes share. It needs
	// ServerName and RootCAs pinned to that certificate, because peers are dialed by IP, and
	// validate proves the three agree. It proves nothing about a dialer.
	TLS *tls.Config
	// Log gets memberlist's log lines.
	Log io.Writer
	// OnView sees each view after the node has adopted it, on the view goroutine.
	OnView func(placement.View)
	// Tune changes memberlist's LAN defaults, for tests and for the gossip experiments.
	Tune func(*memberlist.Config)
}

func (c Config) validate() error {
	if len(c.Name) > maxNameBytes {
		return fmt.Errorf("peer: name of %d bytes", len(c.Name))
	}
	if len(c.SecretKey) > 0 {
		if err := memberlist.ValidateKey(c.SecretKey); err != nil {
			return fmt.Errorf("peer: SecretKey: %w", err)
		}
	}
	if t := c.TLS; t != nil {
		if len(t.Certificates) == 0 && t.GetCertificate == nil {
			return errors.New("peer: TLS needs a certificate")
		}
		if t.InsecureSkipVerify {
			return errors.New("synccache: TLS refuses InsecureSkipVerify, which proves nothing about the listener: set ServerName and RootCAs")
		}
		if t.ServerName == "" || t.RootCAs == nil {
			return errors.New("synccache: TLS needs ServerName and RootCAs pinned to the shared certificate, because peers are dialed by IP")
		}
		if err := checkOwnCertificate(t); err != nil {
			return err
		}
	}
	return nil
}

// checkOwnCertificate fails here what would otherwise fail every dial. All nodes share one
// certificate, so a node can ask whether it would trust itself. A GetCertificate callback
// has nothing to check until a peer connects.
func checkOwnCertificate(t *tls.Config) error {
	if len(t.Certificates) == 0 {
		return nil
	}
	chain := t.Certificates[0].Certificate
	if len(chain) == 0 {
		return errors.New("synccache: TLS certificate is empty")
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return fmt.Errorf("synccache: TLS certificate: %w", err)
	}
	intermediates := x509.NewCertPool()
	for _, der := range chain[1:] {
		if c, err := x509.ParseCertificate(der); err == nil {
			intermediates.AddCert(c)
		}
	}
	opts := x509.VerifyOptions{DNSName: t.ServerName, Roots: t.RootCAs, Intermediates: intermediates}
	if _, err := leaf.Verify(opts); err != nil {
		return fmt.Errorf("synccache: TLS would fail every dial: %w", err)
	}
	return nil
}

// Stats counts what crossed this node's boundary.
type Stats struct {
	// Sent and Received count frames.
	Sent, Received uint64
	// Dropped counts messages lost to a full queue or a failed link.
	Dropped uint64
	// Oversize counts messages past MaxFrame, which never left this node. An exchange that
	// loses its listing this way cannot finish, so a drain ends with ErrDrainIncomplete.
	Oversize uint64
	// BadFrames counts frames refused at the boundary. Each ended its stream.
	BadFrames uint64
	// BadHandshakes counts connections refused before their first frame.
	BadHandshakes uint64
	// BadMeta counts gossip updates refused at the boundary.
	BadMeta uint64
	// DialFailures counts connections to a peer that never opened, and HandshakeFailures
	// those that opened and failed TLS or the key proof. Each also counts as Dropped.
	DialFailures, HandshakeFailures uint64
	LastDialError                   string
}

// Peer is one process's membership and data stream. It is the protocol.Cluster of a Node.
type Peer struct {
	cfg      Config
	id       protocol.NodeID
	origin   uint64
	dataPort uint16
	listener net.Listener
	gossip   string
	list     *memberlist.Memberlist
	view     *view
	wire     *wire

	// phase is what gossip says about this node. It only rises.
	phase     atomic.Uint32
	published chan struct{}
	left      chan struct{}

	node     *protocol.Node
	attached chan struct{}
	done     chan struct{}
	loops    sync.WaitGroup
	closing  sync.Once
	badMeta  atomic.Uint64
	// joining keeps passes over the seeds apart, so a Join that has returned has merged.
	joining sync.Mutex
	joined  atomic.Bool
}

// newIdentity draws the boot nonce. A restart gets a new one and is a new member, because
// memberlist would otherwise take a pod that reused a name for the one before it.
func newIdentity(name string) (protocol.NodeID, uint64) {
	var nonce [8]byte
	rand.Read(nonce[:])
	origin := binary.BigEndian.Uint64(nonce[:])
	return protocol.NodeID(fmt.Sprintf("%s.%016x", name, origin)), origin
}

// Start joins gossip as Joining and starts the rejoin goroutine. It returns before any peer
// has answered. Build the Node from View once that says enough, and pass it to Attach.
func Start(cfg Config) (*Peer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Name == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, err
		}
		cfg.Name = hostname
	}
	cfg.RejoinEvery = cmp.Or(cfg.RejoinEvery, 5*time.Second)
	cfg.Log = cmp.Or[io.Writer](cfg.Log, io.Discard)
	if cfg.TLS != nil {
		cfg.TLS = cfg.TLS.Clone()
		cfg.TLS.MinVersion = max(cfg.TLS.MinVersion, tls.VersionTLS13)
	}
	sec, err := newSecret(cfg.SecretKey)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(cfg.BindAddr, strconv.Itoa(cfg.DataPort)))
	if err != nil {
		return nil, err
	}
	id, origin := newIdentity(cfg.Name)
	p := &Peer{
		cfg:       cfg,
		id:        id,
		origin:    origin,
		dataPort:  uint16(ln.Addr().(*net.TCPAddr).Port),
		listener:  ln,
		view:      newView(),
		published: make(chan struct{}, 1),
		left:      make(chan struct{}),
		attached:  make(chan struct{}),
		done:      make(chan struct{}),
	}
	p.phase.Store(uint32(phase.Joining))
	p.wire = newWire(id, sec, cfg.TLS, p.view.address, p.handle)

	gossip := memberlist.DefaultLANConfig()
	gossip.Name = string(id)
	gossip.BindPort = cfg.GossipPort
	gossip.AdvertisePort = cfg.GossipPort
	gossip.AdvertiseAddr = cfg.AdvertiseAddr
	if cfg.BindAddr != "" {
		gossip.BindAddr = cfg.BindAddr
	}
	gossip.TCPTimeout = joinTimeout
	gossip.RetransmitMult = retransmitMult
	if len(cfg.SecretKey) > 0 {
		gossip.SecretKey = cfg.SecretKey
	}
	gossip.Delegate = delegate{p}
	gossip.Events = delegate{p}
	gossip.LogOutput = cfg.Log
	if cfg.Tune != nil {
		cfg.Tune(gossip)
	}
	if p.list, err = memberlist.Create(gossip); err != nil {
		ln.Close()
		return nil, err
	}
	local := p.list.LocalNode()
	p.gossip = local.Address()
	p.wire.listen = net.JoinHostPort(local.Addr.String(), strconv.Itoa(int(p.dataPort)))
	p.wire.serve(ln)
	p.loops.Add(2)
	go p.publishLoop()
	go p.rejoinLoop()
	return p, nil
}

func (p *Peer) ID() protocol.NodeID { return p.id }

// Origin tags this process's versions.
func (p *Peer) Origin() uint64 { return p.origin }

// GossipAddr is what a peer lists as a seed for this node.
func (p *Peer) GossipAddr() string { return p.gossip }

// View is this node's belief about the cluster, itself included.
func (p *Peer) View() placement.View { return p.view.snapshot(time.Now()) }

func (p *Peer) Stats() Stats {
	s := &p.wire.stats
	stats := Stats{
		Sent:              s.sent.Load(),
		Received:          s.received.Load(),
		Dropped:           s.dropped.Load(),
		Oversize:          s.oversize.Load(),
		BadFrames:         s.badFrames.Load(),
		BadHandshakes:     s.badHandshakes.Load(),
		BadMeta:           p.badMeta.Load(),
		DialFailures:      s.dialFailures.Load(),
		HandshakeFailures: s.handshakeFailures.Load(),
	}
	if reason := s.lastDialError.Load(); reason != nil {
		stats.LastDialError = *reason
	}
	return stats
}

// Send hands m to a peer's queue and never waits, because Node calls it under its lock. A
// message must not change after this, because a link encodes it later on its own goroutine.
func (p *Peer) Send(to protocol.NodeID, m protocol.Message) { p.wire.send(to, m) }

// Publish spreads this node's phase, and Publish(phase.Gone) is the leave. Node calls it under
// its lock, and memberlist can wait seconds on a broadcast, so a goroutine does the work. It
// reads the newest phase when it runs, so a phase passed over quickly is simply skipped.
func (p *Peer) Publish(next phase.Phase) {
	for {
		current := p.phase.Load()
		if uint32(next) <= current {
			return
		}
		if p.phase.CompareAndSwap(current, uint32(next)) {
			break
		}
	}
	select {
	case p.published <- struct{}{}:
	default:
	}
}

func (p *Peer) publishLoop() {
	defer p.loops.Done()
	for {
		select {
		case <-p.published:
		case <-p.done:
			return
		}
		if phase.Phase(p.phase.Load()) == phase.Gone {
			p.list.Leave(leaveWait)
			close(p.left)
			return
		}
		// UpdateNode queues the broadcast before it waits, and the wait only tells us the
		// broadcast finished. A later phase must not sit behind that, so its error means nothing.
		p.list.UpdateNode(time.Millisecond)
	}
}

// rejoinLoop retries seeds for as long as the process runs. memberlist forgets dead nodes,
// so after a partition neither side would otherwise ever call the other.
func (p *Peer) rejoinLoop() {
	defer p.loops.Done()
	tick := time.NewTicker(p.cfg.RejoinEvery)
	defer tick.Stop()
	for {
		p.rejoin()
		select {
		case <-tick.C:
		case <-p.done:
			return
		}
	}
}

func (p *Peer) rejoin() (sawUnknown bool) {
	if p.cfg.Seeds == nil || phase.Phase(p.phase.Load()) == phase.Gone {
		return false
	}
	p.joining.Lock()
	defer p.joining.Unlock()
	known := p.view.gossipAddrs()
	unknown := slices.DeleteFunc(slices.Clone(p.cfg.Seeds()), func(addr string) bool { return known[addr] })
	mathrand.Shuffle(len(unknown), func(i, j int) { unknown[i], unknown[j] = unknown[j], unknown[i] })
	var joins sync.WaitGroup
	for _, addr := range unknown[:min(rejoinFanout, len(unknown))] {
		joins.Go(func() {
			if n, _ := p.list.Join([]string{addr}); n > 0 {
				p.joined.Store(true)
			}
		})
	}
	joins.Wait()
	return len(unknown) > 0
}

// Await blocks until this node knows the cluster, so that a Node never starts from a view
// of itself alone while a cluster exists. A Join returns once memberlist has merged the whole
// member list, so a node that returns here has that list. With no Seeds there is nobody to
// wait for. It returns ErrNoPeers if ctx ends first.
func (p *Peer) Await(ctx context.Context) error {
	if p.cfg.Seeds == nil {
		return nil
	}
	alone := time.Now()
	for {
		if p.rejoin() {
			alone = time.Now()
		}
		switch {
		case p.joined.Load() || len(p.view.gossipAddrs()) > 1:
			return nil
		case time.Since(alone) >= firstNodeAfter:
			return nil
		}
		select {
		case <-time.After(awaitEvery):
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrNoPeers, ctx.Err())
		}
	}
}

// Attach starts feeding n. Frames that arrived before this have waited for it.
func (p *Peer) Attach(n *protocol.Node) {
	p.node = n
	close(p.attached)
	p.view.signal()
	p.loops.Add(2)
	go p.viewLoop()
	go p.driveLoop()
}

func (p *Peer) handle(from protocol.NodeID, m protocol.Message) {
	select {
	case <-p.attached:
		p.node.Handle(from, m)
	case <-p.done:
	}
}

// viewLoop is the view's single writer into the node. memberlist's callbacks only record
// news, because Place takes milliseconds and they run under memberlist's node lock.
func (p *Peer) viewLoop() {
	defer p.loops.Done()
	for {
		select {
		case <-p.view.changed:
			v := p.view.snapshot(time.Now())
			p.node.SetView(v)
			if p.cfg.OnView != nil {
				p.cfg.OnView(v)
			}
		case <-p.done:
			return
		}
	}
}

func (p *Peer) driveLoop() {
	defer p.loops.Done()
	tick := time.NewTicker(tickEvery)
	defer tick.Stop()
	flush := time.NewTicker(flushEvery)
	defer flush.Stop()
	for {
		select {
		case <-tick.C:
			p.node.Tick()
		case <-flush.C:
			p.node.Flush()
		case <-p.done:
			return
		}
	}
}

// Close leaves the cluster if the node has not already, lets queued frames go until ctx ends,
// and stops everything. A node with data must drain first: this hands nothing off.
func (p *Peer) Close(ctx context.Context) {
	p.closing.Do(func() {
		p.Publish(phase.Gone)
		select {
		case <-p.left:
		case <-ctx.Done():
		}
		close(p.done)
		p.loops.Wait()
		p.wire.close(ctx, p.listener)
		p.list.Shutdown()
	})
}

// delegate keeps memberlist's interfaces off Peer. Cache data never rides gossip, so
// everything past NodeMeta is empty.
type delegate struct{ p *Peer }

func (d delegate) NodeMeta(limit int) []byte {
	return meta{phase: phase.Phase(d.p.phase.Load()), dataPort: d.p.dataPort}.encode()
}

func (delegate) NotifyMsg([]byte)                           {}
func (delegate) GetBroadcasts(overhead, limit int) [][]byte { return nil }
func (delegate) LocalState(join bool) []byte                { return nil }
func (delegate) MergeRemoteState(buf []byte, join bool)     {}

func (d delegate) NotifyJoin(n *memberlist.Node)   { d.update(n) }
func (d delegate) NotifyUpdate(n *memberlist.Node) { d.update(n) }

// NotifyLeave cannot tell a leave from a death: memberlist records that on a field of its
// own, and the Node it passes here keeps its zero State.
func (d delegate) NotifyLeave(n *memberlist.Node) {
	id := protocol.NodeID(n.Name)
	d.p.view.dropped(id, time.Now())
	d.p.wire.forget(id)
}

func (d delegate) update(n *memberlist.Node) {
	m, err := parseMeta(n.Meta)
	if err != nil {
		d.p.badMeta.Add(1)
		return
	}
	addr := net.JoinHostPort(n.Addr.String(), strconv.Itoa(int(m.dataPort)))
	d.p.view.seen(protocol.NodeID(n.Name), addr, n.Address(), m.phase)
}
