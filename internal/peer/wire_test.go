package peer

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
)

const patience = 20 * time.Second

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(patience)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type delivered struct {
	from protocol.NodeID
	m    protocol.Message
}

// end is one wire on a real loopback socket. got receives what reached it.
type end struct {
	wire *wire
	ln   net.Listener
	got  chan delivered
	// gate, if not nil, holds up delivery until it closes.
	gate chan struct{}
}

type settings struct {
	key   []byte
	tls   *tls.Config
	limit int
	queue int
	gate  chan struct{}
}

// book maps names to addresses, as a view would.
type book struct {
	mu    sync.Mutex
	addrs map[protocol.NodeID]string
}

func (b *book) set(id protocol.NodeID, addr string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.addrs == nil {
		b.addrs = make(map[protocol.NodeID]string)
	}
	b.addrs[id] = addr
}

func (b *book) address(id protocol.NodeID) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	addr, ok := b.addrs[id]
	return addr, ok
}

func newEnd(t *testing.T, id protocol.NodeID, b *book, s settings) *end {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sec, err := newSecret(s.key)
	if err != nil {
		t.Fatal(err)
	}
	e := &end{ln: ln, got: make(chan delivered, 1<<16), gate: s.gate}
	e.wire = newWire(id, sec, s.tls, b.address, func(from protocol.NodeID, m protocol.Message) {
		if e.gate != nil {
			<-e.gate
		}
		e.got <- delivered{from, m}
	})
	if s.limit != 0 {
		e.wire.frameLimit = s.limit
		e.wire.inbound = newBudget(s.limit)
	}
	if s.queue != 0 {
		e.wire.queueLimit = s.queue
	}
	e.wire.listen = ln.Addr().String()
	e.wire.serve(ln)
	b.set(id, ln.Addr().String())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if e.gate != nil {
			select {
			case <-e.gate:
			default:
				close(e.gate)
			}
		}
		e.wire.close(ctx, ln)
	})
	return e
}

func (e *end) receive(t *testing.T) delivered {
	t.Helper()
	select {
	case d := <-e.got:
		return d
	case <-time.After(patience):
		t.Fatal("nothing arrived")
		return delivered{}
	}
}

func (e *end) silent(t *testing.T, wait time.Duration) {
	t.Helper()
	select {
	case d := <-e.got:
		t.Fatalf("%+v arrived", d)
	case <-time.After(wait):
	}
}

func TestFramesArriveInOrderFromTheirSender(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	const frames = 20000
	go func() {
		for i := range frames {
			a.wire.send("c", protocol.Want{Session: protocol.Session(i)})
		}
	}()
	for i := range frames {
		d := c.receive(t)
		if d.from != "a" {
			t.Fatalf("from %s", d.from)
		}
		if got := d.m.(protocol.Want).Session; got != protocol.Session(i) {
			t.Fatalf("frame %d came as %d", i, got)
		}
	}
}

func TestEveryMessageCrossesARealSocket(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	for _, m := range everyMessage() {
		a.wire.send("c", m)
		if d := c.receive(t); !equal(d.m, m) {
			t.Fatalf("got %+v want %+v", d.m, m)
		}
	}
}

func equal(a, b protocol.Message) bool {
	return bytes.Equal(appendMessage(nil, a), appendMessage(nil, b))
}

func bigEntries(size int) protocol.Entries {
	key := keyIn(7, 0)
	return protocol.Entries{Session: 1, Shard: shard7, Held: 1, Chunk: 1, Last: true, Entries: []store.Entry{
		{Key: key, Value: make([]byte, size), Version: v1},
	}}
}

func TestAFrameAtTheLimitPassesAndOnePastItStaysHome(t *testing.T) {
	const limit = 1 << 20
	var b book
	a, c := newEnd(t, "a", &b, settings{limit: limit}), newEnd(t, "c", &b, settings{limit: limit})
	overhead := len(appendMessage(nil, bigEntries(0))) + 3
	fits := bigEntries(limit - overhead)
	if size := len(appendMessage(nil, fits)); size > limit || size < limit-2 {
		t.Fatalf("the test's frame is %d bytes", size)
	}
	a.wire.send("c", fits)
	if d := c.receive(t); !equal(d.m, fits) {
		t.Fatal("the frame at the limit changed on the way")
	}
	a.wire.send("c", bigEntries(limit))
	a.wire.send("c", protocol.Want{Session: 2})
	if d := c.receive(t); d.m.(protocol.Want).Session != 2 {
		t.Fatalf("got %+v", d.m)
	}
	if got := a.wire.stats.oversize.Load(); got != 1 {
		t.Fatalf("oversize %d", got)
	}
	if got := c.wire.stats.badFrames.Load(); got != 0 {
		t.Fatalf("the receiver refused %d frames", got)
	}
}

// proven dials a wire by hand and completes the handshake, so a test can write what no
// honest wire would.
func proven(t *testing.T, target *end, s settings) *stream {
	t.Helper()
	dialer := newEnd(t, "rogue-"+protocol.NodeID(t.Name()), &book{}, s)
	raw, err := net.Dial("tcp", target.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	st, err := dialer.wire.greet(context.Background(), raw, target.wire.self)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func closed(t *testing.T, conn net.Conn) bool {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(patience))
	var one [1]byte
	_, err := conn.Read(one[:])
	return err != nil
}

func TestALengthPastTheLimitEndsTheStreamBeforeAnyAllocation(t *testing.T) {
	var b book
	c := newEnd(t, "c", &b, settings{})
	st := proven(t, c, settings{})
	var head [headerBytes]byte
	binary.BigEndian.PutUint32(head[:], 0xffffffff)
	if _, err := st.conn.Write(head[:]); err != nil {
		t.Fatal(err)
	}
	if !closed(t, st.conn) {
		t.Fatal("the stream survived")
	}
	eventually(t, "the count", func() bool { return c.wire.stats.badFrames.Load() == 1 })
}

// The handshake's limit is what a stranger gets. It is far smaller than MaxFrame, and it
// holds before the stranger has proved anything.
func TestAStrangerCannotAnnounceMoreThanAHello(t *testing.T) {
	var b book
	c := newEnd(t, "c", &b, settings{})
	conn, err := net.Dial("tcp", c.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var head [headerBytes]byte
	binary.BigEndian.PutUint32(head[:], maxHello+1)
	if _, err := conn.Write(head[:]); err != nil {
		t.Fatal(err)
	}
	if !closed(t, conn) {
		t.Fatal("the stranger kept its connection")
	}
	eventually(t, "the count", func() bool { return c.wire.stats.badHandshakes.Load() == 1 })
}

func TestAStrangerThatSaysNothingIsCutOff(t *testing.T) {
	var b book
	c := newEnd(t, "c", &b, settings{})
	conn, err := net.Dial("tcp", c.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	began := time.Now()
	if !closed(t, conn) {
		t.Fatal("the stranger kept its connection")
	}
	if took := time.Since(began); took < handshakeTimeout/2 || took > 3*handshakeTimeout {
		t.Fatalf("cut off after %s", took)
	}
}

func TestAFrameThatDoesNotDecodeEndsTheStreamAndNothingElse(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	st := proven(t, c, settings{})
	if err := st.writeFrame(appendMessage(nil, protocol.Compared{Phase: 9})); err != nil {
		t.Fatal(err)
	}
	if err := st.w.Flush(); err != nil {
		t.Fatal(err)
	}
	if !closed(t, st.conn) {
		t.Fatal("the stream survived")
	}
	if got := c.wire.stats.badFrames.Load(); got != 1 {
		t.Fatalf("bad frames %d", got)
	}
	c.silent(t, 50*time.Millisecond)
	a.wire.send("c", protocol.Want{Session: 2})
	if d := c.receive(t); d.m.(protocol.Want).Session != 2 {
		t.Fatalf("got %+v", d.m)
	}
}

func TestInboundFramesShareOneBudget(t *testing.T) {
	const limit = 1 << 20
	gate := make(chan struct{})
	var b book
	c := newEnd(t, "c", &b, settings{limit: limit, gate: gate})
	a, d := newEnd(t, "a", &b, settings{limit: limit}), newEnd(t, "d", &b, settings{limit: limit})
	a.wire.send("c", bigEntries(limit*3/4))
	eventually(t, "the first frame to hold its share", func() bool { return c.wire.stats.received.Load() == 1 })

	d.wire.send("c", bigEntries(limit*3/4))
	time.Sleep(100 * time.Millisecond)
	if got := c.wire.stats.received.Load(); got != 1 {
		t.Fatalf("%d frames held at once, and the budget has room for one", got)
	}
	close(gate)
	c.receive(t)
	c.receive(t)
}

func TestABudgetNeverGoesPastItsSize(t *testing.T) {
	const size = 1000
	b := newBudget(size)
	var held, peak atomic.Int64
	var workers sync.WaitGroup
	for i := range 32 {
		workers.Go(func() {
			n := 100 + 100*(i%9)
			for range 200 {
				if !b.take(n) {
					t.Error("the budget closed")
					return
				}
				now := held.Add(int64(n))
				for {
					was := peak.Load()
					if now <= was || peak.CompareAndSwap(was, now) {
						break
					}
				}
				held.Add(-int64(n))
				b.give(n)
			}
		})
	}
	workers.Wait()
	if got := peak.Load(); got > size {
		t.Fatalf("held %d of %d", got, size)
	}
	b.take(size)
	waiting := make(chan bool)
	go func() { waiting <- b.take(1) }()
	time.Sleep(10 * time.Millisecond)
	b.close()
	if <-waiting {
		t.Fatal("a closed budget gave out bytes")
	}
}

// The whole point of the queue. Send runs under Node.mu, so a stalled peer must cost the
// caller nothing, and it must not hold up a healthy peer.
func TestAPeerThatStopsReadingNeverStallsASend(t *testing.T) {
	gate := make(chan struct{})
	var b book
	stalled := newEnd(t, "stalled", &b, settings{gate: gate})
	healthy := newEnd(t, "healthy", &b, settings{})
	a := newEnd(t, "a", &b, settings{queue: 8 << 20})

	chunk := bigEntries(1 << 20)
	var slowest time.Duration
	var nodeLock sync.Mutex
	for range 200 {
		nodeLock.Lock()
		began := time.Now()
		a.wire.send("stalled", chunk)
		slowest = max(slowest, time.Since(began))
		nodeLock.Unlock()
	}
	if slowest > 200*time.Millisecond {
		t.Fatalf("a send took %s", slowest)
	}
	if a.wire.stats.dropped.Load() == 0 {
		t.Fatal("200 MiB fit in an 8 MiB queue and a stalled socket")
	}
	a.wire.mu.Lock()
	l := a.wire.links["stalled"]
	a.wire.mu.Unlock()
	l.mu.Lock()
	backlog := l.bytes
	l.mu.Unlock()
	if backlog > 8<<20+2<<20 {
		t.Fatalf("the backlog reached %d bytes", backlog)
	}
	a.wire.send("healthy", protocol.Want{Session: 7})
	if d := healthy.receive(t); d.m.(protocol.Want).Session != 7 {
		t.Fatalf("got %+v", d.m)
	}
	close(gate)
	eventually(t, "the stalled peer to catch up", func() bool { return stalled.wire.stats.received.Load() > 0 })
}

func TestALinkComesBackAfterItsPeerDoes(t *testing.T) {
	var b book
	a := newEnd(t, "a", &b, settings{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	b.set("c", addr)
	a.wire.send("c", protocol.Want{Session: 1})
	eventually(t, "the drop", func() bool { return a.wire.stats.dropped.Load() >= 1 })

	back, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the port went elsewhere: %v", err)
	}
	got := make(chan delivered, 16)
	c := newWire("c", nil, nil, b.address, func(from protocol.NodeID, m protocol.Message) { got <- delivered{from, m} })
	c.serve(back)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c.close(ctx, back)
	})
	eventually(t, "a frame to get through", func() bool {
		a.wire.send("c", protocol.Want{Session: 2})
		select {
		case <-got:
			return true
		case <-time.After(20 * time.Millisecond):
			return false
		}
	})
}

func TestAStreamThatBreaksIsDialedAgain(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)
	c.wire.mu.Lock()
	for conn := range c.wire.conns {
		conn.Close()
	}
	c.wire.mu.Unlock()
	eventually(t, "a frame on a new stream", func() bool {
		a.wire.send("c", protocol.Want{Session: 2})
		select {
		case <-c.got:
			return true
		case <-time.After(20 * time.Millisecond):
			return false
		}
	})
}

func TestAPodOnADeadPodsAddressRefusesItsMail(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	b.set("dead", c.ln.Addr().String())
	a.wire.send("dead", protocol.Want{Session: 1})
	eventually(t, "the refusal", func() bool { return c.wire.stats.badHandshakes.Load() >= 1 })
	c.silent(t, 50*time.Millisecond)
}

// A joiner's first request reaches peers before gossip does. If the answer had nowhere to go,
// every new pod would wait out a StepTimeout before it could serve.
func TestAPeerAnswersADialerGossipHasNotNamed(t *testing.T) {
	var known, strangers book
	c := newEnd(t, "c", &strangers, settings{})
	a := newEnd(t, "a", &known, settings{})
	known.set("c", c.ln.Addr().String())
	strangers.mu.Lock()
	delete(strangers.addrs, "a")
	strangers.mu.Unlock()

	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)
	c.wire.send("a", protocol.Want{Session: 2})
	if d := a.receive(t); d.m.(protocol.Want).Session != 2 {
		t.Fatalf("got %+v", d.m)
	}

	a.wire.forget("c")
	eventually(t, "the dialer's address and link to go with its stream", func() bool {
		c.wire.mu.Lock()
		defer c.wire.mu.Unlock()
		return len(c.wire.callers) == 0 && len(c.wire.links) == 0
	})
}

// A dialer that redials has two streams for a moment. The first to end must not cost the
// other its address, or a peer gossip has not named could no longer be answered.
func TestAStreamThatEndsLeavesTheCallersOtherStreamItsAddress(t *testing.T) {
	var known, strangers book
	c := newEnd(t, "c", &strangers, settings{})
	known.set("c", c.ln.Addr().String())
	old := newEnd(t, "a", &known, settings{})
	fresh := newEnd(t, "a", &known, settings{})

	old.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)
	fresh.wire.send("c", protocol.Want{Session: 2})
	c.receive(t)
	streams := func() int {
		c.wire.mu.Lock()
		defer c.wire.mu.Unlock()
		if held := c.wire.callers["a"]; held != nil {
			return held.streams
		}
		return 0
	}
	eventually(t, "both streams", func() bool { return streams() == 2 })

	old.wire.forget("c")
	eventually(t, "the old stream to end", func() bool { return streams() == 1 })
	c.wire.send("a", protocol.Want{Session: 3})
	if d := fresh.receive(t); d.m.(protocol.Want).Session != 3 {
		t.Fatalf("got %+v", d.m)
	}

	fresh.wire.forget("c")
	eventually(t, "the last stream to take the address with it", func() bool { return streams() == 0 })
}

func TestADialThatFailsSaysWhy(t *testing.T) {
	var b book
	a := newEnd(t, "a", &b, settings{})
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b.set("gone", dead.Addr().String())
	dead.Close()
	a.wire.send("gone", protocol.Want{Session: 1})
	eventually(t, "the failure to be counted", func() bool { return a.wire.stats.dialFailures.Load() >= 1 })
	if reason := a.wire.stats.lastDialError.Load(); reason == nil || !strings.Contains(*reason, "connect") {
		t.Fatalf("reason %v", reason)
	}
	if got := a.wire.stats.handshakeFailures.Load(); got != 0 {
		t.Fatalf("a refused connection counted as %d failed handshakes", got)
	}
}

func TestAHandshakeThatFailsSaysWhy(t *testing.T) {
	serverTLS, _ := testTLS(t)
	_, strangerTLS := testTLS(t)
	var b book
	newEnd(t, "c", &b, settings{tls: serverTLS})
	a := newEnd(t, "a", &b, settings{tls: strangerTLS})
	a.wire.send("c", protocol.Want{Session: 1})
	eventually(t, "the failure to be counted", func() bool { return a.wire.stats.handshakeFailures.Load() >= 1 })
	if reason := a.wire.stats.lastDialError.Load(); reason == nil || !strings.Contains(*reason, "certificate") {
		t.Fatalf("reason %v", reason)
	}
}

// Sixteen listing slots can each have a chunk in flight, and a chunk of 1024 entries of tiny
// values weighs more than its bytes. The queue must take all of them and still have room.
func TestAQueueHoldsAChunkFromEveryListingSlotWithRoomToSpare(t *testing.T) {
	const listingSlots, chunkEntries = 16, 1024
	entries := make([]store.Entry, chunkEntries)
	for i := range entries {
		entries[i] = store.Entry{Key: strconv.Itoa(i), Value: make([]byte, (1<<20)/chunkEntries)}
	}
	chunk := weigh(protocol.Entries{Entries: entries})
	if chunk <= 1<<20 {
		t.Fatalf("a chunk weighs %d, under what it carries", chunk)
	}
	if total := listingSlots * chunk; total > queueBytes*3/4 {
		t.Fatalf("16 chunks weigh %d of a %d queue", total, queueBytes)
	}
}

func TestForgettingAMemberStopsItsLink(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)
	a.wire.forget("c")
	b.mu.Lock()
	delete(b.addrs, "c")
	b.mu.Unlock()
	before := a.wire.stats.dropped.Load()
	a.wire.send("c", protocol.Want{Session: 2})
	if got := a.wire.stats.dropped.Load(); got != before+1 {
		t.Fatalf("dropped %d, was %d", got, before)
	}
	c.silent(t, 50*time.Millisecond)
}

func TestCloseSendsWhatIsQueuedAndStopsOnTime(t *testing.T) {
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	const frames = 500
	for i := range frames {
		a.wire.send("c", protocol.Want{Session: protocol.Session(i)})
	}
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	a.wire.close(ctx, a.ln)
	for range frames {
		c.receive(t)
	}
	before := a.wire.stats.dropped.Load()
	a.wire.send("c", protocol.Want{})
	if got := a.wire.stats.dropped.Load(); got != before+1 {
		t.Fatalf("a closed wire took a frame: dropped %d, was %d", got, before)
	}
}

// A listing is the one message that cannot be split, so this is the number the frame limit
// has to beat. 262,144 entries is the largest shard the store's own tests rebuild.
func TestAFullShardListingFitsAFrame(t *testing.T) {
	const entries = 262144
	key := string(bytes.Repeat([]byte("k"), 64))
	refs := make([]store.Ref, entries)
	for i := range refs {
		refs[i] = store.Ref{KeyHash: uint64(i), EntryHash: uint64(i), Key: key, Version: v1}
	}
	size := len(appendMessage(nil, protocol.Refs{Session: 1, Shard: shard7, Held: 1, Refs: refs}))
	t.Logf("a listing of %d entries with 64-byte keys is %d bytes, %.1f%% of a frame", entries, size, 100*float64(size)/MaxFrame)
	if size >= MaxFrame {
		t.Fatalf("a listing of %d bytes does not fit", size)
	}
	if perRef := size / entries; perRef > 64+minRef+4 {
		t.Fatalf("a ref costs %d bytes", perRef)
	}
}

// keysIn finds n keys of one partition, which takes about 1024 hashes each.
func keysIn(part placement.Partition, n int) []string {
	keys := make([]string, 0, n)
	for i := 0; len(keys) < n; i++ {
		key := "listing-key-" + strconv.Itoa(i)
		if placement.PartitionOf(placement.KeyHash(key)) == part {
			keys = append(keys, key)
		}
	}
	return keys
}

func TestARealListingCrossesARealSocketWhole(t *testing.T) {
	const entries = 5000
	refs := make([]store.Ref, entries)
	for i, key := range keysIn(7, entries) {
		refs[i] = refOf(key)
	}
	var b book
	a, c := newEnd(t, "a", &b, settings{}), newEnd(t, "c", &b, settings{})
	listing := protocol.Refs{Session: 1, Shard: shard7, Held: 1, Refs: refs}
	a.wire.send("c", listing)
	if d := c.receive(t); !equal(d.m, listing) {
		t.Fatal("the listing changed on the way")
	}
}

// proxy sits on the path between two wires, so a test can read or change what crosses it.
type proxy struct {
	ln net.Listener

	mu   sync.Mutex
	seen bytes.Buffer
	// mangle sees each read of the dialer's bytes after the first frames settle.
	mangle func(b []byte, total int) []byte
	total  int
}

func newProxy(t *testing.T, target string, mangle func([]byte, int) []byte) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{ln: ln, mangle: mangle}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			go func() {
				defer out.Close()
				buf := make([]byte, 1<<16)
				for {
					n, err := in.Read(buf)
					if n > 0 {
						p.mu.Lock()
						p.seen.Write(buf[:n])
						chunk := append([]byte{}, buf[:n]...)
						if p.mangle != nil {
							chunk = p.mangle(chunk, p.total)
						}
						p.total += n
						p.mu.Unlock()
						if _, err := out.Write(chunk); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
			go func() {
				defer in.Close()
				io.Copy(in, out)
			}()
		}
	}()
	return p
}

func (p *proxy) saw(needle []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Contains(p.seen.Bytes(), needle)
}

var marker = []byte("this-value-must-not-be-readable-on-the-wire")

func markedWrite() protocol.Writes {
	return protocol.Writes{Items: []protocol.WriteItem{{Table: "t", Entry: store.Entry{Key: "k", Value: marker, Version: v1}}}}
}

func TestPlaintextIsReadableUnlessTheClusterSecuresIt(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	serverTLS, clientTLS := testTLS(t)
	tests := []struct {
		name         string
		dial, listen settings
		readable     bool
	}{
		{name: "neither", readable: true},
		{name: "secret key", dial: settings{key: key}, listen: settings{key: key}},
		{name: "tls", dial: settings{tls: clientTLS}, listen: settings{tls: serverTLS}},
		{name: "both", dial: settings{key: key, tls: clientTLS}, listen: settings{key: key, tls: serverTLS}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b book
			a, c := newEnd(t, "a", &b, tt.dial), newEnd(t, "c", &b, tt.listen)
			wiretap := newProxy(t, c.ln.Addr().String(), nil)
			b.set("c", wiretap.ln.Addr().String())
			a.wire.send("c", markedWrite())
			if d := c.receive(t); !equal(d.m, markedWrite()) {
				t.Fatalf("got %+v", d.m)
			}
			if got := wiretap.saw(marker); got != tt.readable {
				t.Fatalf("readable on the wire: %v", got)
			}
		})
	}
}

// testTLS returns a shared certificate, as a cluster secret, and a client that trusts it.
func testTLS(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	cert, pool := selfSigned(t, "cluster.synccache.test")
	return &tls.Config{Certificates: []tls.Certificate{cert}}, &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, ServerName: "cluster.synccache.test"}
}

func selfSigned(t *testing.T, name string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		DNSNames:              []string{name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, pool
}

func TestAConnectionThatCannotProveItselfDeliversNothing(t *testing.T) {
	key, other := bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 32)
	serverTLS, clientTLS := testTLS(t)
	_, strangerTLS := testTLS(t)
	tests := []struct {
		name         string
		dial, listen settings
	}{
		{"a wrong key", settings{key: other}, settings{key: key}},
		{"no key at a listener with one", settings{}, settings{key: key}},
		{"a key at a listener with none", settings{key: key}, settings{}},
		{"plaintext at a TLS listener", settings{}, settings{tls: serverTLS}},
		{"TLS at a plaintext listener", settings{tls: clientTLS}, settings{}},
		{"a client that trusts another certificate", settings{tls: strangerTLS}, settings{tls: serverTLS}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b book
			a, c := newEnd(t, "a", &b, tt.dial), newEnd(t, "c", &b, tt.listen)
			a.wire.send("c", protocol.Want{Session: 1})
			eventually(t, "the listener to refuse", func() bool { return c.wire.stats.badHandshakes.Load() >= 1 })
			eventually(t, "the sender to give up", func() bool { return a.wire.stats.dropped.Load() >= 1 })
			c.silent(t, 50*time.Millisecond)
			if got := c.wire.stats.received.Load(); got != 0 {
				t.Fatalf("%d frames got through", got)
			}
		})
	}
}

func TestAChangedFrameEndsTheStream(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	var b book
	a, c := newEnd(t, "a", &b, settings{key: key}), newEnd(t, "c", &b, settings{key: key})
	var armed atomic.Bool
	tamper := newProxy(t, c.ln.Addr().String(), func(chunk []byte, _ int) []byte {
		if armed.Load() {
			chunk[len(chunk)-1] ^= 1
		}
		return chunk
	})
	b.set("c", tamper.ln.Addr().String())
	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)

	armed.Store(true)
	a.wire.send("c", protocol.Want{Session: 2})
	eventually(t, "the refusal", func() bool { return c.wire.stats.badFrames.Load() == 1 })
	c.silent(t, 50*time.Millisecond)
}

func TestARepeatedFrameEndsTheStream(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	var b book
	a, c := newEnd(t, "a", &b, settings{key: key}), newEnd(t, "c", &b, settings{key: key})
	var armed atomic.Bool
	replay := newProxy(t, c.ln.Addr().String(), func(chunk []byte, _ int) []byte {
		if armed.Load() {
			return append(chunk, chunk...)
		}
		return chunk
	})
	b.set("c", replay.ln.Addr().String())
	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)

	armed.Store(true)
	a.wire.send("c", protocol.Want{Session: 2})
	if got := c.receive(t).m.(protocol.Want).Session; got != 2 {
		t.Fatalf("session %d", got)
	}
	eventually(t, "the refusal", func() bool { return c.wire.stats.badFrames.Load() == 1 })
	c.silent(t, 50*time.Millisecond)
}

// Someone who recorded a whole session cannot play it to the listener later, because the
// listener's nonce is new, and the old proof does not cover it.
func TestARecordedSessionCannotBeReplayed(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	var b book
	a, c := newEnd(t, "a", &b, settings{key: key}), newEnd(t, "c", &b, settings{key: key})
	recorder := newProxy(t, c.ln.Addr().String(), nil)
	b.set("c", recorder.ln.Addr().String())
	a.wire.send("c", protocol.Want{Session: 1})
	c.receive(t)
	recorder.mu.Lock()
	recording := append([]byte{}, recorder.seen.Bytes()...)
	recorder.mu.Unlock()

	conn, err := net.Dial("tcp", c.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write(recording)
	eventually(t, "the refusal", func() bool { return c.wire.stats.badHandshakes.Load() >= 1 })
	c.silent(t, 100*time.Millisecond)
}

func TestConfigRefusesWhatCouldNeverWork(t *testing.T) {
	cert, pool := selfSigned(t, "x")
	_, strangers := selfSigned(t, "x")
	for name, cfg := range map[string]Config{
		"a key of the wrong size":                    {SecretKey: []byte("short")},
		"TLS with no certificate":                    {TLS: &tls.Config{ServerName: "x"}},
		"TLS with no way to check it":                {TLS: &tls.Config{Certificates: []tls.Certificate{cert}}},
		"TLS that proves nothing":                    {TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "x", RootCAs: pool, InsecureSkipVerify: true}},
		"ServerName without RootCAs":                 {TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "x"}},
		"RootCAs without ServerName":                 {TLS: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool}},
		"RootCAs that do not trust the certificate":  {TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "x", RootCAs: strangers}},
		"a ServerName the certificate does not name": {TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "y", RootCAs: pool}},
		"a name past the limit":                      {Name: string(make([]byte, maxNameBytes+1))},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Start(cfg); err == nil {
				t.Fatal("started")
			}
		})
	}
}

// The system roots can trust a certificate too, so the self-check alone would pass one. RootCAs
// must be set whatever those roots say, so that only the shared certificate proves a listener.
func TestConfigAsksForRootCAsBeforeItChecksTheCertificate(t *testing.T) {
	cert, _ := selfSigned(t, "x")
	cfg := Config{TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "x"}}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "RootCAs") {
		t.Fatalf("validate: %v", err)
	}
}

func TestConfigTakesASharedCertificateThatTrustsItself(t *testing.T) {
	cert, pool := selfSigned(t, "x")
	cfg := Config{TLS: &tls.Config{Certificates: []tls.Certificate{cert}, ServerName: "x", RootCAs: pool}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
}

// A secured stream still has to carry the protocol's own largest message.
func TestASealedFrameCanCarryAFullChunk(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 16)
	var b book
	a, c := newEnd(t, "a", &b, settings{key: key}), newEnd(t, "c", &b, settings{key: key})
	chunk := bigEntries(4 << 20)
	a.wire.send("c", chunk)
	if d := c.receive(t); !equal(d.m, chunk) {
		t.Fatal("the chunk changed on the way")
	}
	a.wire.send("c", protocol.Outcome{Session: 1, Phase: phase.Serving, Verdict: protocol.Acked})
	c.receive(t)
}
