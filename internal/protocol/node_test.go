package protocol

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// wire records what a node sends, so a test can play the peer by hand.
type wire struct {
	mu        sync.Mutex
	sent      []sent
	published []phase.Phase
}

type sent struct {
	to NodeID
	m  Message
}

func (w *wire) Send(to NodeID, m Message) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sent = append(w.sent, sent{to, m})
}

func (w *wire) Publish(p phase.Phase) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.published = append(w.published, p)
}

func (w *wire) take() []sent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.sent
	w.sent = nil
	return out
}

func only[M Message](t *testing.T, w *wire) M {
	t.Helper()
	for _, s := range w.take() {
		if m, ok := s.m.(M); ok {
			return m
		}
	}
	var zero M
	t.Fatalf("no %T was sent", zero)
	return zero
}

type fixture struct {
	node  *Node
	wire  *wire
	store *store.Store
	now   time.Time
}

func newFixture(t *testing.T, cfg store.Config, r int, broken Broken, view ...placement.Member) *fixture {
	t.Helper()
	return newCappedFixture(t, cfg, r, 0, broken, view...)
}

func newCappedFixture(t *testing.T, cfg store.Config, r int, outboxCap int64, broken Broken, view ...placement.Member) *fixture {
	t.Helper()
	f := &fixture{wire: &wire{}, now: begin}
	clock := version.NewClock(func() time.Time { return f.now })
	if cfg.TTL == 0 {
		cfg.TTL = time.Hour
	}
	s, err := store.New(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	f.store = s
	f.node = New(Config{ID: "self", Origin: 1, Clock: clock, Tables: []Table{{Name: "t", R: r, Store: s}}, Cluster: f.wire, StepTimeout: time.Second, MaxOutboxBytes: outboxCap, Broken: broken}, view)
	return f
}

func (f *fixture) serve() {
	for range 2 {
		f.node.Tick()
		f.now = f.now.Add(100 * time.Millisecond)
	}
	f.wire.take()
}

func entry(key, value string, stamp version.Stamp) store.Entry {
	return store.Entry{Key: key, Value: []byte(value), Version: version.Version{Stamp: stamp, Origin: 9}}
}

func keyInPart(part placement.Partition) string {
	for i := 0; ; i++ {
		key := "key-" + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676%26))
		if partitionOf(key) == part {
			return key
		}
	}
}

func stamp(f *fixture) version.Stamp { return version.Stamp(f.now.UnixMilli()) << 16 }

func TestReceiverActsOnlyWhileItsPhaseAndSealAllowAnAck(t *testing.T) {
	const offered store.Digest = 0
	tests := []struct {
		name string
		edit func(*fixture, ShardID)
		want Verdict
	}{
		{"an equal digest on a live shard is an ack", func(*fixture, ShardID) {}, Acked},
		{"a seal refuses", func(f *fixture, id ShardID) { f.store.Shard(id.Part).Seal() }, Refused},
		{"a drain refuses, even for an equal digest", func(f *fixture, _ ShardID) { f.node.Drain(f.now.Add(time.Minute)) }, Refused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, store.Config{}, 2, Broken{}, member("a", phase.Serving))
			f.serve()
			id := ShardID{"t", 3}
			tt.edit(f, id)
			f.wire.take()
			f.node.Handle("a", Offer{Items: []OfferItem{{Session: 1, Shard: id, Digest: offered}}})
			if got := only[Compared](t, f.wire).Items[0].Verdict; got != tt.want {
				t.Fatalf("verdict %d, want %d", got, tt.want)
			}
		})
	}
}

func TestDrainingNodeRefusesInboundDataAndKeepsItOut(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("a", phase.Serving))
	f.serve()
	key := keyInPart(3)
	f.node.Drain(f.now.Add(time.Minute))
	f.wire.take()

	f.node.Handle("a", Entries{Session: 1, Shard: ShardID{"t", 3}, Held: store.AnyGeneration, Entries: []store.Entry{entry(key, "v", stamp(f))}, Last: true})
	if got := only[Outcome](t, f.wire); got.Verdict != Refused || got.Phase != phase.Draining {
		t.Fatalf("outcome %+v", got)
	}
	if _, ok := f.store.Get(key); ok {
		t.Fatal("a draining node took data")
	}
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: entry(key, "v", stamp(f))}}})
	if got := only[Written](t, f.wire); got.Phase != phase.Draining || got.Items[0].Outcome != WriteRefused {
		t.Fatalf("written %+v", got)
	}
}

// freedAfterCompare answers an offer, then frees the shard the way a release does, and
// returns what the exchange's last step is told.
func freedAfterCompare(t *testing.T, broken Broken) Verdict {
	f := newFixture(t, store.Config{}, 1, broken, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 1, "self") {
			break
		}
	}
	id := ShardID{"t", part}
	held := entry(keyInPart(part), "held", stamp(f))
	if _, err := f.store.Apply(held); err != nil {
		t.Fatal(err)
	}
	f.node.mu.Lock()
	f.node.tables["t"].touched[part] = true
	f.node.mu.Unlock()

	f.node.Handle("a", Offer{Items: []OfferItem{{Session: 1, Shard: id, Digest: 99}}})
	compared := only[Compared](t, f.wire).Items[0]
	if compared.Verdict != Differs {
		t.Fatalf("offer: %+v", compared)
	}

	f.node.Tick()
	offer := only[Offer](t, f.wire)
	f.node.Handle("a", Compared{Phase: phase.Serving, Items: []Comparison{{Session: offer.Items[0].Session, Verdict: Acked}}})
	if !f.store.Shard(part).Empty() {
		t.Fatal("the release did not free the shard")
	}
	f.wire.take()

	f.node.Handle("a", Refs{Session: 1, Shard: id, Held: compared.Held})
	return only[Outcome](t, f.wire).Verdict
}

// The ack must be true when given. A receiver that held an entry when it compared and
// has since freed it holds nothing, whatever it said earlier.
func TestReceiverRefusesToAckAShardItFreedAfterComparing(t *testing.T) {
	if got := freedAfterCompare(t, Broken{}); got != Refused {
		t.Fatalf("a receiver acked what it no longer holds: verdict %d", got)
	}
	if got := freedAfterCompare(t, Broken{AckAfterFree: true}); got != Acked {
		t.Fatalf("with the rule removed the ack should be false: verdict %d", got)
	}
}

func TestReceiverAcksWhatItHoldsNewerWithoutAskingForIt(t *testing.T) {
	f := newFixture(t, store.Config{MaxBytes: 1 << 20, Eviction: store.LRU}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	part := placement.Partition(5)
	key := keyInPart(part)
	older, newer := entry(key, "old", stamp(f)), entry(key, "new", stamp(f)+1)
	if _, err := f.store.Apply(newer); err != nil {
		t.Fatal(err)
	}
	sender, _ := store.New(store.Config{TTL: time.Hour}, version.NewClock(func() time.Time { return f.now }))
	if _, err := sender.Apply(older); err != nil {
		t.Fatal(err)
	}
	var every []int
	for b := range store.Buckets {
		every = append(every, b)
	}
	refs := sender.Shard(part).Refs(every...)

	offered := Refs{Session: 1, Shard: ShardID{"t", part}, Held: store.AnyGeneration, Refs: refs}
	f.node.Handle("a", offered)
	if got := only[Outcome](t, f.wire); got.Verdict != Acked {
		t.Fatalf("outcome %+v", got)
	}
}

// A sealed shard that holds the Set offers it to a receiver that holds the delete. A receiver
// that wants what it has already beaten takes the entry again on every attempt, and one lost
// message restarts the exchange.
func TestAReceiverHoldingADeleteAcksTheSetItBeatInTheSameMillisecond(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.synced()
	key := keysHere(t, f, 2, 1)[0]
	f.now = f.now.Add(time.Millisecond)
	f.node.Delete("t", key, 0)
	f.wire.take()
	set := store.Entry{Key: key, Value: []byte("v"), Version: version.Version{Stamp: stamp(f), Origin: math.MaxUint64}}
	id := ShardID{"t", partitionOf(key)}

	held := compared(t, f, id)
	f.node.Handle("a", Refs{Session: 1, Shard: id, Held: held, Refs: listing(t, f, set)})
	if got := only[Outcome](t, f.wire); got.Verdict != Acked {
		t.Fatalf("outcome %+v", got)
	}
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: set}}})
	if value, hit, remote, err := f.node.Get("t", key); err != nil || remote != nil || hit {
		t.Fatalf("the Set came back: %q %v %v %v", value, hit, remote, err)
	}
}

// listing is what a peer holding entries would offer, as refs.
func listing(t *testing.T, f *fixture, entries ...store.Entry) []store.Ref {
	t.Helper()
	sender, err := store.New(store.Config{TTL: time.Hour}, version.NewClock(func() time.Time { return f.now }))
	if err != nil {
		t.Fatal(err)
	}
	var every []int
	for b := range store.Buckets {
		every = append(every, b)
	}
	var refs []store.Ref
	for _, e := range entries {
		if _, err := sender.Apply(e); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, sender.Shard(partitionOf(e.Key)).Refs(every...)...)
	}
	return refs
}

// compared opens an exchange of a shard as a peer would, and returns the generation the
// receiver handed out. Only a generation from here can earn an ack over the wire.
func compared(t *testing.T, f *fixture, id ShardID) store.Generation {
	t.Helper()
	f.node.Handle("a", Offer{Items: []OfferItem{{Session: 1, Shard: id, Digest: 99}}})
	c := only[Compared](t, f.wire).Items[0]
	if c.Verdict != Differs || c.Held == store.AnyGeneration {
		t.Fatalf("comparison %+v", c)
	}
	return c.Held
}

// An ack here would claim an entry the receiver never took, and a sealed sender would free
// the only copy on it.
func TestReceiverAsksForWhatItLacksAndDoesNotAck(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	part := placement.Partition(5)
	id := ShardID{"t", part}
	key := keyInPart(part)
	held := compared(t, f, id)
	refs := listing(t, f, entry(key, "v", stamp(f)))

	f.node.Handle("a", Refs{Session: 1, Shard: id, Held: held, Refs: refs})
	sent := f.wire.take()
	if len(sent) != 1 {
		t.Fatalf("sent %+v", sent)
	}
	want, ok := sent[0].m.(Want)
	if !ok {
		t.Fatalf("a receiver that lacks an entry answered %+v", sent[0].m)
	}
	if !slices.Equal(want.KeyHashes, []uint64{placement.KeyHash(key)}) {
		t.Fatalf("asked for %v", want.KeyHashes)
	}
}

func TestReceiverAcksWhatItHoldsNewerAtTheGenerationItCompared(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	part := placement.Partition(5)
	id := ShardID{"t", part}
	key := keyInPart(part)
	if _, err := f.store.Apply(entry(key, "new", stamp(f)+1)); err != nil {
		t.Fatal(err)
	}
	held := compared(t, f, id)
	refs := listing(t, f, entry(key, "old", stamp(f)))

	f.node.Handle("a", Refs{Session: 1, Shard: id, Held: held, Refs: refs})
	if got := only[Outcome](t, f.wire); got.Verdict != Acked {
		t.Fatalf("outcome %+v", got)
	}
}

// Lacks says the receiver holds the entry, and it does, in a shard it refilled after a free.
// That free dropped whatever else the comparison saw, so the generation has to refuse what
// Lacks cannot see.
func TestAFreeBetweenCompareAndRefsRefusesWhatLacksWouldAck(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	part := placement.Partition(5)
	id := ShardID{"t", part}
	key := keyInPart(part)
	held := compared(t, f, id)
	refs := listing(t, f, entry(key, "old", stamp(f)))
	f.store.Shard(part).Seal()
	f.store.Shard(part).Free()
	if _, err := f.store.Apply(entry(key, "new", stamp(f)+1)); err != nil {
		t.Fatal(err)
	}
	if lacked := f.store.Shard(part).Lacks(refs); len(lacked) != 0 {
		t.Fatalf("this test needs a receiver that holds the entry: lacks %v", lacked)
	}

	f.node.Handle("a", Refs{Session: 1, Shard: id, Held: held, Refs: refs})
	if got := only[Outcome](t, f.wire); got.Verdict != Refused {
		t.Fatalf("outcome %+v", got)
	}
	if got := f.node.Stats().FreedSinceCompare; got != 1 {
		t.Fatalf("counted %d", got)
	}
}

func TestSealingFreesOnlyOnAcksEarnedUnderThatSeal(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 1, "self") {
			break
		}
	}
	if _, err := f.store.Apply(entry(keyInPart(part), "v", stamp(f))); err != nil {
		t.Fatal(err)
	}
	f.node.mu.Lock()
	f.node.tables["t"].touched[part] = true
	f.node.mu.Unlock()

	f.node.Tick()
	first := only[Offer](t, f.wire).Items[0].Session
	f.node.Handle("a", Compared{Phase: phase.Serving, Items: []Comparison{{Session: first, Verdict: Refused}}})
	if f.store.Shard(part).Empty() {
		t.Fatal("a refusal freed data")
	}

	f.now = f.now.Add(time.Second)
	f.node.Tick()
	second := only[Offer](t, f.wire).Items[0].Session
	if second == first {
		t.Fatal("two seals share a session")
	}
	f.node.Handle("a", Compared{Phase: phase.Serving, Items: []Comparison{{Session: first, Verdict: Acked}}})
	if f.store.Shard(part).Empty() {
		t.Fatal("a late ack from an earlier seal freed the shard")
	}
	f.node.Handle("a", Compared{Phase: phase.Serving, Items: []Comparison{{Session: second, Verdict: Acked}}})
	if !f.store.Shard(part).Empty() {
		t.Fatal("an ack earned under this seal did not free the shard")
	}
}

func lateAckAfterSeal(t *testing.T, broken Broken) (freed bool) {
	t.Helper()
	f := newFixture(t, store.Config{}, 1, broken, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 1, "self") {
			break
		}
	}
	id := ShardID{"t", part}
	first := entry(keyInPart(part), "first", stamp(f))
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: first}}})
	f.wire.take()

	f.node.Handle("a", Pull{Shards: []ShardID{id}})
	pulled := only[Offer](t, f.wire).Items[0].Session
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: entry(first.Key, "second", stamp(f)+1)}}})
	f.wire.take()

	f.now = f.now.Add(100 * time.Millisecond)
	f.node.Tick()
	if _, sealed := f.node.custody[id]; !sealed {
		t.Fatal("no release sealed the shard")
	}
	f.node.Handle("a", Compared{Phase: phase.Serving, Items: []Comparison{{Session: pulled, Verdict: Acked}}})
	return f.store.Shard(part).Empty()
}

func TestSealEndsExchangesOpenedBeforeIt(t *testing.T) {
	if lateAckAfterSeal(t, Broken{}) {
		t.Fatal("an ack earned before the seal freed what the seal holds")
	}
	if !lateAckAfterSeal(t, Broken{AckAcrossSeals: true}) {
		t.Fatal("with the rule removed the late ack should free the shard, so this test proves nothing")
	}
}

func TestRefusalWithAPhaseMovesAWriteToTheNewWriteSet(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving), member("b", phase.Serving))
	f.serve()
	key := ""
	for i := range placement.Partition(placement.Partitions) {
		roles := f.node.place.Roles(i, 1)
		if roles.Owners[0] != "self" {
			key = keyInPart(i)
			break
		}
	}
	owner := f.node.place.Roles(partitionOf(key), 1).Owners[0]
	w := f.node.Set("t", key, []byte("v"), 1)
	f.node.Flush()
	writes := only[Writes](t, f.wire)
	f.node.Handle(owner, Written{Phase: phase.Draining, Items: []WriteResult{{
		Table: "t", Key: key, Version: writes.Items[0].Entry.Version, Outcome: WriteRefused,
	}}})
	f.now = f.now.Add(time.Second)
	f.node.Flush()
	sent := f.wire.take()
	if len(sent) != 1 {
		t.Fatalf("sent %+v", sent)
	}
	if target := f.node.place.Roles(partitionOf(key), 1).Owners[0]; sent[0].to != target || target == owner {
		t.Fatalf("the write went to %s, the new owner is %s, and %s refused", sent[0].to, target, owner)
	}
	f.node.Handle(sent[0].to, Written{Phase: phase.Serving, Items: []WriteResult{{
		Table: "t", Key: key, Version: writes.Items[0].Entry.Version, Outcome: Applied,
	}}})
	select {
	case <-w.Done():
		if w.Err() != nil {
			t.Fatal(w.Err())
		}
	default:
		t.Fatal("the write never finished")
	}
}

// A sealed target refuses for a moment and takes the write on a later try. Dropping it as
// WriteNever drops one would leave the target missing a write the gate thinks has landed.
func TestARefusalFromATargetStillInTheWriteSetKeepsTheWriteQueued(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	w := f.node.Set("t", key, []byte("v"), 1)
	f.node.Flush()
	only[Writes](t, f.wire)

	written(f, "a", key, w.Version, WriteRefused)
	if got := f.node.Queued(); got != 1 {
		t.Fatalf("%d queued after a refusal", got)
	}
	if got := f.node.Stats().WritesNever; got != 0 {
		t.Fatalf("a refusal counted as a write no target can take: %d", got)
	}
	f.now = f.now.Add(200 * time.Millisecond)
	f.node.Flush()
	sent := f.wire.take()
	if len(sent) != 1 || sent[0].to != "a" {
		t.Fatalf("the retry went %+v", sent)
	}

	written(f, "a", key, w.Version, Applied)
	select {
	case <-w.Done():
		if w.Err() != nil {
			t.Fatal(w.Err())
		}
	default:
		t.Fatal("the write never finished")
	}
}

func TestStalePeerPhaseCannotReviveADrainingNode(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	f.node.Handle("a", Written{Phase: phase.Draining})
	f.node.SetView(placement.View{member("self", phase.Serving), member("a", phase.Serving)})
	if got := f.node.known["a"]; got != phase.Draining {
		t.Fatalf("a stale view moved a peer back to phase %d", got)
	}
}

func TestDrainWritesThroughAndFailsWithNoCarrier(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	f.node.Drain(f.now.Add(time.Minute))
	f.wire.take()

	acked := f.node.Set("t", "acked", []byte("v"), 0)
	select {
	case <-acked.Done():
		t.Fatal("a draining Set returned before anyone held it")
	default:
	}
	f.node.Flush()
	writes := only[Writes](t, f.wire)
	if writes.Items[0].Entry.Key != "acked" {
		t.Fatalf("writes %+v", writes)
	}
	f.node.Handle("a", Written{Phase: phase.Serving, Items: []WriteResult{{Table: "t", Key: "acked", Version: acked.Version, Outcome: Applied}}})
	if acked.Err() != nil {
		t.Fatal(acked.Err())
	}

	lost := f.node.Set("t", "lost", []byte("v"), 0)
	f.now = f.now.Add(2 * time.Second)
	f.node.Tick()
	select {
	case <-lost.Done():
		if !errors.Is(lost.Err(), ErrNoCarrier) {
			t.Fatalf("err %v", lost.Err())
		}
	default:
		t.Fatal("a Set nobody took did not fail")
	}
	if f.node.Queued() != 0 {
		t.Fatal("a failed write-through still holds the gate shut")
	}
}

func TestSetAfterTheNodeHasLeftFailsAndDoesNotVanish(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	f.node.Drain(f.now.Add(time.Minute))
	f.node.Quiesced()
	if f.node.Phase() != phase.Gone {
		t.Fatal("an empty node should leave at once")
	}
	if err := f.node.Set("t", "late", []byte("v"), 0).Err(); !errors.Is(err, ErrNoCarrier) {
		t.Fatalf("a Set after exit: %v", err)
	}
}

func TestOutboxKeepsADeleteUnderALaterWrite(t *testing.T) {
	f := newFixture(t, store.Config{MaxBytes: 1 << 20, Eviction: store.LRU}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 1, "self") {
			break
		}
	}
	key := keyInPart(part)
	f.node.Delete("t", key, 0)
	f.node.Set("t", key, []byte("v"), 0)
	f.node.Set("t", key, []byte("w"), 0)
	f.node.Flush()
	writes := only[Writes](t, f.wire)
	var kinds []store.Kind
	for _, it := range writes.Items {
		kinds = append(kinds, it.Entry.Kind)
	}
	slices.Sort(kinds)
	if !slices.Equal(kinds, []store.Kind{store.Write, store.Delete}) {
		t.Fatalf("the outbox sent %v", writes.Items)
	}
}

func TestOutboxKeepsEveryWriteOfAMergeTable(t *testing.T) {
	merge := func(a, b []byte) []byte { return append(slices.Clone(a), b...) }
	f := newFixture(t, store.Config{Merge: merge}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 1, "self") {
			break
		}
	}
	key := keyInPart(part)
	f.node.Set("t", key, []byte("1"), 0)
	f.node.Set("t", key, []byte("2"), 0)
	f.node.Flush()
	if got := only[Writes](t, f.wire); len(got.Items) != 2 {
		t.Fatalf("a merge table's writes do not replace each other: %+v", got.Items)
	}
}

func TestEvictionsThatComeBackWithAnErrorAreStillReplicated(t *testing.T) {
	f := newFixture(t, store.Config{MaxBytes: 2 * 1300, Eviction: store.LRU}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	var mine []placement.Partition
	for part := range placement.Partition(placement.Partitions) {
		if f.node.place.InWriteSet(part, 1, "self") {
			mine = append(mine, part)
		}
	}
	pad := string(make([]byte, 1024))
	victim := keyInPart(mine[0])
	if _, err := f.store.Apply(entry(victim, pad, stamp(f))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Apply(entry(keyInPart(mine[1]), pad, stamp(f)+1)); err != nil {
		t.Fatal(err)
	}

	// The first look passes and the store evicts to make room. The retry finds a seal,
	// as it would if a drain began between the two.
	looks := 0
	admit := func() bool { looks++; return looks == 1 }
	f.node.mu.Lock()
	err := f.node.receive(f.node.tables["t"], mine[2], admit, store.AnyGeneration, []store.Entry{entry(keyInPart(mine[2]), pad, stamp(f)+2)})
	f.node.mu.Unlock()
	if !errors.Is(err, store.ErrSealed) {
		t.Fatalf("receive: %v", err)
	}
	if f.node.Pending("t", victim, store.Evict) == (version.Version{}) {
		t.Fatal("an eviction that came back with an error was not replicated")
	}
}

func notMine(t *testing.T, f *fixture, r int) string {
	t.Helper()
	for part := range placement.Partition(placement.Partitions) {
		if !f.node.place.InWriteSet(part, r, "self") {
			return keyInPart(part)
		}
	}
	t.Fatal("this node is in every write set")
	return ""
}

func mine(t *testing.T, f *fixture, r int) string {
	t.Helper()
	for part := range placement.Partition(placement.Partitions) {
		if f.node.place.InWriteSet(part, r, "self") {
			return keyInPart(part)
		}
	}
	t.Fatal("this node is in no write set")
	return ""
}

func first(a, _ []byte) []byte { return a }

func TestAWriteNoNodeCouldEverTakeIsRefusedAtTheCall(t *testing.T) {
	tests := []struct {
		name  string
		cfg   store.Config
		write func(n *Node, key string) *Write
		want  error
	}{
		{
			name:  "a delete on a merge table",
			cfg:   store.Config{Merge: first},
			write: func(n *Node, key string) *Write { return n.Delete("t", key, 0) },
			want:  store.ErrMergeTombstone,
		},
		{
			name:  "an entry larger than the whole table",
			cfg:   store.Config{MaxBytes: 1000},
			write: func(n *Node, key string) *Write { return n.Set("t", key, make([]byte, 1000), 0) },
			want:  store.ErrFull,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, tt.cfg, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
			f.serve()
			for _, key := range []string{mine(t, f, 1), notMine(t, f, 1)} {
				if err := tt.write(f.node, key).Err(); !errors.Is(err, tt.want) {
					t.Fatalf("%s: err %v, want %v", key, err, tt.want)
				}
			}
			if got := f.node.Queued(); got != 0 {
				t.Fatalf("%d refused writes stayed queued", got)
			}
		})
	}
}

func TestAnEntryTooLargeForAFrameFailsAtTheCall(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	w := f.node.Set("t", key, make([]byte, MaxEntryBytes), 0)
	<-w.Done()
	if !errors.Is(w.Err(), ErrTooLarge) {
		t.Fatalf("err %v", w.Err())
	}
	if got := f.node.Queued(); got != 0 {
		t.Fatalf("%d queued for a write that can never leave", got)
	}
	if w := f.node.Set("t", key, make([]byte, MaxEntryBytes-len(key)), 0); w.Err() != nil {
		t.Fatalf("the largest entry was refused: %v", w.Err())
	}
}

// A frame has a limit and a backlog does not, so a flush must not put a whole backlog into
// one message. The peer would refuse the frame, and the queue would never empty.
func TestAFlushSendsABacklogInBatches(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	value := make([]byte, 64<<10)
	const writes = 80
	keys := make(map[string]bool)
	for i := 0; len(keys) < writes; i++ {
		key := "backlog-" + strconv.Itoa(i)
		if !f.node.place.InWriteSet(partitionOf(key), 1, "self") {
			f.node.Set("t", key, value, 0)
			keys[key] = true
		}
	}
	f.node.Flush()
	sent := f.wire.take()
	if len(sent) < 2 {
		t.Fatalf("%d batches for 5 MiB of writes", len(sent))
	}
	for _, s := range sent {
		size := 0
		for _, it := range s.m.(Writes).Items {
			size += len(it.Entry.Key) + len(it.Entry.Value)
			delete(keys, it.Entry.Key)
		}
		if size >= maxChunkBytes+len(value)+64 {
			t.Fatalf("a batch of %d bytes", size)
		}
	}
	if len(keys) != 0 {
		t.Fatalf("%d writes never left", len(keys))
	}
}

func TestAFlushOfManyTinyWritesStaysInsideABatch(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	queued := 0
	for i := 0; queued < MaxBatch+10; i++ {
		key := strconv.Itoa(i)
		if !f.node.place.InWriteSet(partitionOf(key), 1, "self") {
			f.node.Set("t", key, nil, 0)
			queued++
		}
	}
	f.node.Flush()
	sent, total := f.wire.take(), 0
	for _, s := range sent {
		items := len(s.m.(Writes).Items)
		if items > MaxBatch {
			t.Fatalf("a batch of %d", items)
		}
		total += items
	}
	if total != queued {
		t.Fatalf("%d of %d writes left", total, queued)
	}
}

// A Pull costs a peer four bytes a shard, and a session outlives it by a StepTimeout.
func TestAFloodOfPullsCannotOpenSessionsWithoutEnd(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	part := placement.Partition(5)
	if _, err := f.store.Apply(entry(keyInPart(part), "v", stamp(f))); err != nil {
		t.Fatal(err)
	}
	f.node.mu.Lock()
	for i := range maxSessions {
		f.node.sessions[Session(1<<32+i)] = &session{}
	}
	f.node.mu.Unlock()
	f.node.Handle("a", Pull{Shards: []ShardID{{"t", part}}})
	if got := only[Offer](t, f.wire); len(got.Items) != 0 {
		t.Fatalf("offer %+v", got)
	}
	f.node.mu.Lock()
	clear(f.node.sessions)
	f.node.mu.Unlock()
	f.node.Handle("a", Pull{Shards: []ShardID{{"t", part}}})
	if got := only[Offer](t, f.wire); len(got.Items) != 1 {
		t.Fatalf("a Pull got nothing with room to spare: %+v", got)
	}
}

func TestATargetSaysWhenItCanNeverTakeAWrite(t *testing.T) {
	tests := []struct {
		name string
		cfg  store.Config
		item func(key string, s version.Stamp) WriteItem
	}{
		{
			name: "a table it does not have",
			item: func(key string, s version.Stamp) WriteItem {
				return WriteItem{Table: "other", Entry: entry(key, "v", s)}
			},
		},
		{
			name: "a delete on a table it merges",
			cfg:  store.Config{Merge: first},
			item: func(key string, s version.Stamp) WriteItem {
				e := entry(key, "", s)
				e.Kind = store.Delete
				return WriteItem{Table: "t", Entry: e}
			},
		},
		{
			name: "an eviction on a table it merges",
			cfg:  store.Config{Merge: first},
			item: func(key string, s version.Stamp) WriteItem {
				e := entry(key, "", s)
				e.Kind = store.Evict
				return WriteItem{Table: "t", Entry: e}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, tt.cfg, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
			f.serve()
			f.node.Handle("a", Writes{Items: []WriteItem{tt.item(mine(t, f, 1), stamp(f))}})
			if got := only[Written](t, f.wire).Items[0].Outcome; got != WriteNever {
				t.Fatalf("outcome %d", got)
			}
		})
	}
}

func TestAWriteATargetCanNeverTakeLeavesTheGateOpen(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	w := f.node.Set("t", key, []byte("v"), 0)
	f.node.Drain(f.now.Add(time.Minute))
	f.node.Quiesced()
	f.node.Flush()
	only[Writes](t, f.wire)
	if f.node.Phase() == phase.Gone {
		t.Fatal("the gate opened with a write still queued")
	}
	f.node.Handle("a", Written{Phase: phase.Serving, Items: []WriteResult{{Table: "t", Key: key, Version: w.Version, Outcome: WriteNever}}})
	if f.node.Phase() != phase.Gone {
		t.Fatalf("a write no target can take held the gate shut: %d queued", f.node.Queued())
	}
	if got := f.node.Stats().WritesNever; got != 1 {
		t.Fatalf("counted %d", got)
	}
}

func written(f *fixture, peer NodeID, key string, v version.Version, o WriteOutcome) {
	f.node.Handle(peer, Written{Phase: phase.Serving, Items: []WriteResult{{Table: "t", Key: key, Version: v, Outcome: o}}})
}

func TestAFullTargetFallsOutOfTheOutboxOnceSomeNodeHoldsTheWrite(t *testing.T) {
	t.Run("this node holds it", func(t *testing.T) {
		f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
		f.serve()
		key := mine(t, f, 2)
		w := f.node.Set("t", key, []byte("v"), 0)
		written(f, "a", key, w.Version, WriteFull)
		if got := f.node.Queued(); got != 0 {
			t.Fatalf("%d writes queued for a full target, and this node holds them", got)
		}
	})
	t.Run("another target holds it", func(t *testing.T) {
		f := newFixture(t, store.Config{}, 2, Broken{}, member("a", phase.Serving), member("b", phase.Serving))
		f.serve()
		key := keyInPart(0)
		w := f.node.Set("t", key, []byte("v"), 0)
		written(f, "a", key, w.Version, WriteFull)
		if got := f.node.Queued(); got != 2 {
			t.Fatalf("%d queued while nobody holds the write, want both targets", got)
		}
		written(f, "b", key, w.Version, Applied)
		written(f, "a", key, w.Version, WriteFull)
		if got := f.node.Queued(); got != 0 {
			t.Fatalf("%d queued for a full target, and b holds the write", got)
		}
	})
	t.Run("a holder of an older write proves nothing", func(t *testing.T) {
		f := newFixture(t, store.Config{}, 2, Broken{}, member("a", phase.Serving), member("b", phase.Serving))
		f.serve()
		key := keyInPart(0)
		older := f.node.Set("t", key, []byte("old"), 0)
		written(f, "b", key, older.Version, Applied)
		newer := f.node.Set("t", key, []byte("new"), 0)
		written(f, "a", key, newer.Version, WriteFull)
		if got := f.node.Queued(); got != 2 {
			t.Fatalf("%d queued, and nobody holds the newer write", got)
		}
	})
}

func TestAFullTargetKeepsAWriteNothingElseHolds(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := notMine(t, f, 1)
	w := f.node.Set("t", key, []byte("v"), 0)
	written(f, "a", key, w.Version, WriteFull)
	if got := f.node.Queued(); got != 1 {
		t.Fatalf("the only copy of a write left the outbox: %d queued", got)
	}
}

// The simulator runs on one goroutine, so these run on many. Every Node entry point
// takes one lock, and readers reach the store past it.
func TestEntryPointsAreSafeTogether(t *testing.T) {
	f := newFixture(t, store.Config{MaxBytes: 1 << 16, Eviction: store.LRU}, 2, Broken{}, member("a", phase.Serving), member("b", phase.Serving))
	f.serve()
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 2000 {
			key := strconv.Itoa(i % 64)
			if _, _, remote, err := f.node.Get("t", key); err == nil && remote != nil {
				f.node.Ask(remote, remote.Peers[0])
				f.node.EndRead(remote)
			}
			f.node.Handle("a", Lookup{Read: uint64(i), Table: "t", Key: key})
			f.node.Handle("a", Found{Read: uint64(i), Hit: true})
		}
	})
	do := func(n int, step func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range n {
				step(i)
			}
		}()
	}
	do(2000, func(i int) { f.node.Set("t", keyInPart(placement.Partition(i%32)), []byte("v"), i%3) })
	do(2000, func(i int) { f.store.Get(keyInPart(placement.Partition(i % 32))) })
	do(200, func(int) { f.node.Tick() })
	do(200, func(int) { f.node.Flush() })
	do(500, func(i int) {
		id := ShardID{"t", placement.Partition(i % 32)}
		f.node.Handle("a", Offer{Items: []OfferItem{{Session: Session(i), Shard: id, Digest: 1}}})
	})
	do(1, func(int) { f.node.Drain(begin.Add(time.Minute)) })
	wg.Wait()
	if f.node.Phase() != phase.Draining {
		t.Fatalf("phase %d", f.node.Phase())
	}
}

func TestDrainRacesInboundDataWithoutAFalseAck(t *testing.T) {
	for range 300 {
		f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
		f.serve()
		id := ShardID{"t", 5}
		key := keyInPart(id.Part)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			f.node.Handle("a", Entries{Session: 1, Shard: id, Held: store.AnyGeneration, Entries: []store.Entry{entry(key, "v", stamp(f))}, Last: true})
		}()
		go func() {
			defer wg.Done()
			f.node.Drain(f.now.Add(time.Minute))
		}()
		wg.Wait()
		var outcome Outcome
		for _, s := range f.wire.take() {
			if m, ok := s.m.(Outcome); ok {
				outcome = m
			}
		}
		_, held := f.store.Get(key)
		if outcome.Verdict == Acked && !held {
			t.Fatal("an ack went out for an entry the sealed shard does not hold")
		}
		if outcome.Verdict == Refused && held {
			t.Fatal("a refusal left the entry inside the seal")
		}
	}
}

func openTransfer(t *testing.T, f *fixture, id ShardID) Session {
	t.Helper()
	f.node.Handle("a", Pull{Shards: []ShardID{id}})
	session := only[Offer](t, f.wire).Items[0].Session
	theirs := [store.Buckets]store.Digest{}
	reply := Compared{Phase: phase.Serving, Items: []Comparison{{Session: session, Verdict: Differs, Held: 1, Buckets: &theirs}}}
	f.node.Handle("a", reply)
	f.node.Handle("a", reply)
	return session
}

func TestRepeatedMessagesCannotAdvanceAnExchange(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	id := ShardID{"t", 5}
	var keys []uint64
	for i := 0; len(keys) < 2500; i++ {
		key := "chunk-" + strconv.Itoa(i)
		if partitionOf(key) != id.Part {
			continue
		}
		if _, err := f.store.Apply(entry(key, "v", stamp(f))); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, placement.KeyHash(key))
	}

	session := openTransfer(t, f, id)
	if got := len(f.wire.take()); got != 1 {
		t.Fatalf("a repeated Compared listed the shard twice: %d sends", got)
	}
	f.node.Handle("a", Want{Session: session, KeyHashes: keys})
	f.node.Handle("a", Want{Session: session, KeyHashes: keys})
	if sends := f.wire.take(); len(sends) != 1 {
		t.Fatalf("a repeated Want restarted the chunks: %d sends", len(sends))
	}
	f.node.Handle("a", Outcome{Session: session, Verdict: More, Chunk: 1})
	f.node.Handle("a", Outcome{Session: session, Verdict: More, Chunk: 1})
	sends := f.wire.take()
	if len(sends) != 1 || sends[0].m.(Entries).Chunk != 2 || sends[0].m.(Entries).Last {
		t.Fatalf("a repeated More advanced the sender: %d sends", len(sends))
	}
}

func strayFixture(t *testing.T) (*fixture, placement.Partition) {
	t.Helper()
	f := newFixture(t, store.Config{}, 2, Broken{}, member("a", phase.Serving), member("b", phase.Serving), member("c", phase.Serving))
	f.serve()
	var part placement.Partition
	for part = range placement.Partitions {
		if !f.node.place.InWriteSet(part, 2, "self") {
			break
		}
	}
	if _, err := f.store.Apply(entry(keyInPart(part), "v", stamp(f))); err != nil {
		t.Fatal(err)
	}
	f.node.mu.Lock()
	f.node.tables["t"].touched[part] = true
	f.node.mu.Unlock()
	return f, part
}

func offers(t *testing.T, w *wire) map[NodeID]Session {
	t.Helper()
	sessions := make(map[NodeID]Session)
	for _, s := range w.take() {
		if m, ok := s.m.(Offer); ok {
			sessions[s.to] = m.Items[0].Session
		}
	}
	return sessions
}

func TestReleaseFreesOnlyWhenBothAcksAreInHand(t *testing.T) {
	f, part := strayFixture(t)
	f.node.Tick()
	sessions := offers(t, f.wire)
	if len(sessions) != 2 {
		t.Fatalf("offered to %v, want the write set of two", sessions)
	}
	var peers []NodeID
	for peer := range sessions {
		peers = append(peers, peer)
	}
	slices.Sort(peers)
	f.node.Handle(peers[0], Compared{Phase: phase.Serving, Items: []Comparison{{Session: sessions[peers[0]], Verdict: Acked}}})
	if f.store.Shard(part).Empty() {
		t.Fatal("one ack freed a shard that needs two")
	}
	f.node.Handle(peers[1], Compared{Phase: phase.Serving, Items: []Comparison{{Session: sessions[peers[1]], Verdict: Acked}}})
	if !f.store.Shard(part).Empty() {
		t.Fatal("two acks did not free the shard")
	}
}

func TestReleaseUnsealsOnATimeoutAndTakesWritesAgain(t *testing.T) {
	f, part := strayFixture(t)
	f.node.Tick()
	if len(offers(t, f.wire)) != 2 {
		t.Fatal("no release began")
	}
	key := keyInPart(part)
	refused := []store.Entry{entry(key, "w", stamp(f)+1)}
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: refused[0]}}})
	if got := only[Written](t, f.wire); got.Items[0].Outcome != WriteRefused {
		t.Fatalf("a sealed shard took a write: %+v", got)
	}
	f.now = f.now.Add(2 * time.Second)
	f.node.Tick()
	if f.store.Shard(part).Empty() {
		t.Fatal("a timeout freed data")
	}
	f.wire.take()
	f.node.Handle("a", Writes{Items: []WriteItem{{Table: "t", Entry: refused[0]}}})
	if got := only[Written](t, f.wire); got.Items[0].Outcome != Applied {
		t.Fatalf("the shard stayed sealed after the release gave up: %+v", got)
	}
}

func TestDrainStartsAShardAReleaseSealedWithNoAcks(t *testing.T) {
	f, part := strayFixture(t)
	f.node.Tick()
	sessions := offers(t, f.wire)
	var peer NodeID
	for p := range sessions {
		peer = max(peer, p)
	}
	f.node.Handle(peer, Compared{Phase: phase.Serving, Items: []Comparison{{Session: sessions[peer], Verdict: Acked}}})
	f.node.Drain(f.now.Add(time.Minute))
	got := f.node.custody[ShardID{"t", part}]
	if got == nil || len(got.Acks) != 0 {
		t.Fatalf("a drain kept an ack from before it: %+v", got)
	}
}
