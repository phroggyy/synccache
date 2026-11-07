package peer

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phroggyy/synccache/internal/protocol"
)

const (
	// dialTimeout outlasts one lost SYN, which Linux resends after 1s.
	dialTimeout = 2 * time.Second
	// handshakeTimeout is what a stranger can hold a connection for without proving anything.
	handshakeTimeout = 2 * time.Second
	// frameTimeout bounds one frame on the socket. At a guessed 50 MB/s a full frame takes
	// 1.3s, so a peer has to fall below about a quarter of that rate to lose its stream.
	frameTimeout = 5 * time.Second

	minBackoff = 50 * time.Millisecond
	maxBackoff = 2 * time.Second

	// queueBytes bounds one peer's backlog. MaxListings exchanges can each have a chunk in
	// flight to the same peer, and a chunk of 1024 entries weighs about 1.1 MB, so 16 of them
	// pass 16 MiB, and a healthy drain would lose messages. At a
	// guessed 50 MB/s it drains in 670ms, which is inside StepTimeout, so a message that
	// leaves a full queue still reaches an exchange that is alive.
	queueBytes = 32 << 20

	// maxInbound caps connections, proven or not, at far more than any cluster's peers.
	maxInbound = 1024
)

type counters struct {
	sent, received, dropped, oversize, badFrames, badHandshakes atomic.Uint64
	dialFailures, handshakeFailures                             atomic.Uint64
	lastDialError                                               atomic.Pointer[string]
}

type caller struct {
	addr    string
	streams int
}

// wire is the data stream, one TCP connection per peer and direction. A node dials a peer to
// send and reads what peers dial in with, so no connection has two owners and two nodes
// that dial each other at once have nothing to settle.
type wire struct {
	self protocol.NodeID
	// listen is where peers reach this wire, which a dialer says in its hello.
	listen  string
	secret  *secret
	tls     *tls.Config
	address func(protocol.NodeID) (string, bool)
	handle  func(protocol.NodeID, protocol.Message)

	frameLimit int
	queueLimit int
	inbound    *budget
	slots      chan struct{}

	// ctx ends every dial and handshake when the wire stops.
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	links  map[protocol.NodeID]*link
	conns  map[net.Conn]struct{}
	// callers has where each proven dialer listens, for as long as one of its streams lasts.
	// A joiner's first request usually beats gossip to a peer, and with no address the answer
	// would be lost and cost the joiner a whole StepTimeout.
	callers map[protocol.NodeID]*caller
	writer  sync.WaitGroup
	reader  sync.WaitGroup

	stats counters
}

func newWire(self protocol.NodeID, s *secret, t *tls.Config, address func(protocol.NodeID) (string, bool), handle func(protocol.NodeID, protocol.Message)) *wire {
	ctx, cancel := context.WithCancel(context.Background())
	return &wire{
		self:       self,
		secret:     s,
		tls:        t,
		address:    address,
		handle:     handle,
		frameLimit: MaxFrame,
		queueLimit: queueBytes,
		inbound:    newBudget(MaxFrame),
		slots:      make(chan struct{}, maxInbound),
		ctx:        ctx,
		cancel:     cancel,
		links:      make(map[protocol.NodeID]*link),
		conns:      make(map[net.Conn]struct{}),
		callers:    make(map[protocol.NodeID]*caller),
	}
}

// send runs under Node.mu on nearly every path, so it must never wait on a socket. It takes
// two short locks, and it drops the message if the peer's queue is full. Cluster allows
// that: the exchange and the outbox already cope with any lost message, so a slow peer costs
// its own exchanges a timeout and costs nobody else anything.
func (w *wire) send(to protocol.NodeID, m protocol.Message) {
	l := w.link(to)
	if l == nil || !l.push(m, weigh(m)) {
		w.stats.dropped.Add(1)
	}
}

func (w *wire) link(to protocol.NodeID) *link {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	l := w.links[to]
	if l != nil {
		return l
	}
	if _, ok := w.address(to); !ok && w.callers[to] == nil {
		return nil
	}
	l = &link{id: to, limit: w.queueLimit, wake: make(chan struct{}, 1)}
	w.links[to] = l
	w.writer.Add(1)
	go w.run(l)
	return l
}

// forget ends the link to a member gossip has lost. memberlist calls this with its node lock
// held, so it only marks the link and leaves the socket to the link's goroutine.
func (w *wire) forget(id protocol.NodeID) {
	w.mu.Lock()
	l := w.links[id]
	delete(w.links, id)
	w.mu.Unlock()
	if l != nil {
		l.stop()
	}
}

type outgoing struct {
	m      protocol.Message
	weight int
}

// link is the queue to one peer. Messages sit here as they are, and they alias nothing a
// node changes, so the copying into a frame happens on the link's goroutine.
type link struct {
	id    protocol.NodeID
	limit int
	wake  chan struct{}

	mu      sync.Mutex
	queue   []outgoing
	bytes   int
	stopped bool
}

func (l *link) signal() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// push queues a message. An empty queue takes anything, so a frame larger than the queue
// limit can still go out.
func (l *link) push(m protocol.Message, weight int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || (l.bytes > 0 && l.bytes+weight > l.limit) {
		return false
	}
	l.queue = append(l.queue, outgoing{m, weight})
	l.bytes += weight
	l.signal()
	return true
}

// next waits for a message and reports whether more follow it. Once the link has stopped it
// keeps returning what is queued, so a leaving node's last answers still go out.
func (l *link) next() (out outgoing, more, ok bool) {
	for {
		l.mu.Lock()
		if len(l.queue) > 0 {
			out = l.queue[0]
			l.queue[0] = outgoing{}
			l.queue = l.queue[1:]
			more = len(l.queue) > 0
			l.mu.Unlock()
			return out, more, true
		}
		stopped := l.stopped
		l.mu.Unlock()
		if stopped {
			return outgoing{}, false, false
		}
		<-l.wake
	}
}

// done gives back a message's share of the queue once the socket has taken it.
func (l *link) done(weight int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.bytes -= weight
}

// clear drops the backlog of a peer that cannot be reached. It would be stale by the time
// a retry reached anyone, and it would only pin memory until then.
func (l *link) clear() (dropped int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	dropped = len(l.queue)
	for _, out := range l.queue {
		l.bytes -= out.weight
	}
	l.queue = nil
	return dropped
}

func (l *link) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopped = true
	l.signal()
}

// run owns the link's connection. It is the only goroutine that ever blocks on it.
func (w *wire) run(l *link) {
	defer w.writer.Done()
	var (
		s       *stream
		encoded []byte
		backoff = minBackoff
	)
	hangUp := func() {
		if s != nil {
			w.release(s.raw)
			s = nil
		}
	}
	defer hangUp()
	for {
		out, more, ok := l.next()
		if !ok {
			return
		}
		if s == nil {
			var err error
			if s, err = w.dial(l.id); err != nil {
				l.done(out.weight)
				w.stats.dropped.Add(uint64(1 + l.clear()))
				select {
				case <-time.After(backoff):
				case <-w.ctx.Done():
					return
				}
				backoff = min(2*backoff, maxBackoff)
				continue
			}
			backoff = minBackoff
		}
		encoded = appendMessage(encoded[:0], out.m)
		err := w.write(s, encoded, !more)
		l.done(out.weight)
		if err != nil {
			w.stats.dropped.Add(1)
			hangUp()
		}
		if cap(encoded) > bufferBytes {
			encoded = nil
		}
	}
}

// write sends a frame. One past the limit is the peer's to refuse, so it never leaves here.
// It costs that message and not the stream, and its exchange ends as a lost message would.
func (w *wire) write(s *stream, frame []byte, flush bool) error {
	s.conn.SetWriteDeadline(time.Now().Add(frameTimeout))
	err := s.writeFrame(frame)
	switch {
	case errors.Is(err, errFrameSize):
		w.stats.oversize.Add(1)
		err = nil
	case err == nil:
		w.stats.sent.Add(1)
	}
	if err == nil && flush {
		err = s.w.Flush()
	}
	return err
}

func (w *wire) track(c net.Conn) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed && w.ctx.Err() != nil {
		return false
	}
	w.conns[c] = struct{}{}
	return true
}

func (w *wire) release(c net.Conn) {
	w.mu.Lock()
	delete(w.conns, c)
	w.mu.Unlock()
	c.Close()
}

func (w *wire) dial(to protocol.NodeID) (*stream, error) {
	addr, ok := w.address(to)
	if !ok {
		w.mu.Lock()
		if c := w.callers[to]; c != nil {
			addr = c.addr
		}
		w.mu.Unlock()
	}
	if addr == "" {
		return nil, w.dialFailed(&w.stats.dialFailures, fmt.Errorf("peer: no address for %s", to))
	}
	ctx, cancel := context.WithTimeout(w.ctx, dialTimeout)
	defer cancel()
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, w.dialFailed(&w.stats.dialFailures, err)
	}
	s, err := w.greet(ctx, raw, to)
	if err != nil {
		raw.Close()
		return nil, w.dialFailed(&w.stats.handshakeFailures, err)
	}
	return s, nil
}

// dialFailed stores the reason first, so a reader that sees the count rise also sees why.
func (w *wire) dialFailed(count *atomic.Uint64, err error) error {
	reason := err.Error()
	w.stats.lastDialError.Store(&reason)
	count.Add(1)
	return err
}

// greet is the dialer's half of the handshake.
func (w *wire) greet(ctx context.Context, raw net.Conn, to protocol.NodeID) (*stream, error) {
	raw.SetDeadline(time.Now().Add(handshakeTimeout))
	conn := raw
	if w.tls != nil {
		secured := tls.Client(raw, w.tls)
		if err := secured.HandshakeContext(ctx); err != nil {
			return nil, err
		}
		conn = secured
	}
	s := newStream(raw, conn, maxHello)
	h := newHello(w.self, to, w.listen, w.secret != nil).encode()
	if err := s.writeFrame(h); err != nil {
		return nil, err
	}
	if err := s.w.Flush(); err != nil {
		return nil, err
	}
	reply, err := s.readFrame()
	if err != nil {
		return nil, err
	}
	if w.secret != nil {
		if len(reply) != nonceBytes+proofBytes {
			return nil, errHandshake
		}
		serverNonce, proof := reply[:nonceBytes], reply[nonceBytes:]
		if !hmac.Equal(proof, w.secret.proof(serverLabel, h, serverNonce)) {
			return nil, errHandshake
		}
		if err := s.writeFrame(w.secret.proof(clientLabel, h, serverNonce)); err != nil {
			return nil, err
		}
		if err := s.w.Flush(); err != nil {
			return nil, err
		}
		if s.aead, err = w.secret.sealer(h, serverNonce); err != nil {
			return nil, err
		}
	}
	s.limit = w.frameLimit
	s.r = nil
	raw.SetDeadline(time.Time{})
	if !w.track(raw) {
		return nil, net.ErrClosed
	}
	return s, nil
}

// serve accepts connections until the listener closes. The slot is taken before anything
// is read, so strangers cannot hold more goroutines than maxInbound.
func (w *wire) serve(ln net.Listener) {
	w.reader.Add(1)
	go func() {
		defer w.reader.Done()
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case w.slots <- struct{}{}:
				w.reader.Add(1)
				go w.answer(raw)
			default:
				w.stats.badHandshakes.Add(1)
				raw.Close()
			}
		}
	}()
}

func (w *wire) answer(raw net.Conn) {
	defer w.reader.Done()
	defer func() { <-w.slots }()
	if !w.track(raw) {
		raw.Close()
		return
	}
	defer w.release(raw)
	s, greeting, err := w.accept(raw)
	if err != nil {
		w.stats.badHandshakes.Add(1)
		return
	}
	w.called(greeting)
	w.receive(s, greeting.from)
	// Gossip ends the link to a member it knew. Nothing else would end one to a caller it
	// never named, such as a joiner that died before anyone heard of it.
	if w.hungUp(greeting.from) {
		if _, ok := w.address(greeting.from); !ok {
			w.forget(greeting.from)
		}
	}
}

func (w *wire) called(h hello) {
	w.mu.Lock()
	defer w.mu.Unlock()
	c := w.callers[h.from]
	if c == nil {
		c = &caller{}
		w.callers[h.from] = c
	}
	c.addr = h.addr
	c.streams++
}

// hungUp ends one stream of a caller, and reports whether that was its last. A dialer that
// redials has two streams for a moment, and the old one ending must not cost the new one
// its address or its link.
func (w *wire) hungUp(id protocol.NodeID) (last bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	c := w.callers[id]
	c.streams--
	if c.streams > 0 {
		return false
	}
	delete(w.callers, id)
	return true
}

// accept is the listener's half of the handshake. A dialer's first frame names who it wants,
// so a pod reusing a dead pod's address cannot take messages meant for the dead one.
func (w *wire) accept(raw net.Conn) (*stream, hello, error) {
	raw.SetDeadline(time.Now().Add(handshakeTimeout))
	conn := raw
	if w.tls != nil {
		secured := tls.Server(raw, w.tls)
		if err := secured.HandshakeContext(w.ctx); err != nil {
			return nil, hello{}, err
		}
		conn = secured
	}
	s := newStream(raw, conn, maxHello)
	frame, err := s.readFrame()
	if err != nil {
		return nil, hello{}, err
	}
	h := append([]byte{}, frame...)
	greeting, err := parseHello(h)
	if err != nil {
		return nil, hello{}, err
	}
	if greeting.to != w.self || greeting.keyed != (w.secret != nil) {
		return nil, hello{}, errHandshake
	}
	var nonce [nonceBytes]byte
	rand.Read(nonce[:])
	reply := nonce[:]
	if w.secret != nil {
		reply = append(reply[:nonceBytes:nonceBytes], w.secret.proof(serverLabel, h, nonce[:])...)
	}
	if err := s.writeFrame(reply); err != nil {
		return nil, hello{}, err
	}
	if err := s.w.Flush(); err != nil {
		return nil, hello{}, err
	}
	if w.secret != nil {
		proof, err := s.readFrame()
		if err != nil {
			return nil, hello{}, err
		}
		if !hmac.Equal(proof, w.secret.proof(clientLabel, h, nonce[:])) {
			return nil, hello{}, errHandshake
		}
		if s.aead, err = w.secret.sealer(h, nonce[:]); err != nil {
			return nil, hello{}, err
		}
	}
	s.limit = w.frameLimit
	s.w = nil
	raw.SetDeadline(time.Time{})
	return s, greeting, nil
}

// receive reads frames until the stream ends. Handle may wait for the node's lock, and that
// holds up only this peer's stream. A frame that does not decode ends the stream, because
// the sender is broken or lying, and whatever it meant to say is a lost message.
func (w *wire) receive(s *stream, from protocol.NodeID) {
	for {
		s.conn.SetReadDeadline(time.Time{})
		size, err := s.readSize()
		if err != nil {
			if errors.Is(err, errFrameSize) {
				w.stats.badFrames.Add(1)
			}
			return
		}
		if !w.inbound.take(size) {
			return
		}
		err = w.deliver(s, from, size)
		w.inbound.give(size)
		if err != nil {
			return
		}
	}
}

func (w *wire) deliver(s *stream, from protocol.NodeID, size int) error {
	s.conn.SetReadDeadline(time.Now().Add(frameTimeout))
	frame, err := s.readBody(size)
	var m protocol.Message
	if err == nil {
		m, err = decode(frame)
	}
	if errors.Is(err, errMalformed) {
		w.stats.badFrames.Add(1)
	}
	if err != nil {
		return err
	}
	w.stats.received.Add(1)
	w.handle(from, m)
	return nil
}

// close lets queued frames go until ctx ends, then cuts everything.
func (w *wire) close(ctx context.Context, ln net.Listener) {
	w.mu.Lock()
	w.closed = true
	links := slices.Collect(maps.Values(w.links))
	w.mu.Unlock()
	for _, l := range links {
		l.stop()
	}
	flushed := make(chan struct{})
	go func() {
		w.writer.Wait()
		close(flushed)
	}()
	select {
	case <-flushed:
	case <-ctx.Done():
	}
	ln.Close()
	w.cancel()
	w.inbound.close()
	w.mu.Lock()
	conns := slices.Collect(maps.Keys(w.conns))
	w.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	<-flushed
	w.reader.Wait()
}
