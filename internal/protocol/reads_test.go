package protocol

import (
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

func TestAnOwnerThatHasReconciledAnswersAHitLocallyAndAsksOthersOnAMiss(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.synced()
	key := keysHere(t, f, 1, 1)[0]
	if err := f.node.Set("t", key, []byte("v"), 0).Err(); err != nil {
		t.Fatal(err)
	}
	value, hit, remote, err := f.node.Get("t", key)
	if err != nil || remote != nil || !hit || string(value) != "v" {
		t.Fatalf("hit: %q %v %v %v", value, hit, remote, err)
	}
}

func TestADeleteEndsAReadOnAnOwnerThatHasReconciled(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.synced()
	key := keysHere(t, f, 2, 1)[0]
	f.node.Set("t", key, []byte("v"), 0)
	f.node.Delete("t", key, 0)
	value, hit, remote, err := f.node.Get("t", key)
	if err != nil || remote != nil || hit || value != nil {
		t.Fatalf("a delete no peer has heard of: %q %v %v %v", value, hit, remote, err)
	}
	if got := f.wire.take(); len(got) != 0 {
		t.Fatalf("the read sent %+v", got)
	}
	f.node.Set("t", key, []byte("again"), 0)
	if value, hit, remote, _ := f.node.Get("t", key); !hit || remote != nil || string(value) != "again" {
		t.Fatalf("a Set after the delete: %q %v %v", value, hit, remote)
	}
}

func TestAnOwnersMissAsksTheOtherOwnersAndNotItself(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.synced()
	_, hit, remote, err := f.node.Get("t", keysHere(t, f, 2, 1)[0])
	if err != nil || hit || remote == nil {
		t.Fatalf("%v %v %v", hit, remote, err)
	}
	defer f.node.EndRead(remote)
	if !slices.Equal(remote.Peers, []NodeID{"a"}) {
		t.Fatalf("a miss asks %v", remote.Peers)
	}
}

func TestAMissWithNobodyElseToAskEndsThere(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving))
	f.synced()
	_, hit, remote, err := f.node.Get("t", "absent")
	if err != nil || hit || remote != nil {
		t.Fatalf("%v %v %v", hit, remote, err)
	}
}

func (f *fixture) synced() {
	f.node.mu.Lock()
	for id := range f.node.unsynced {
		f.node.reconciled(id)
	}
	f.node.mu.Unlock()
	f.node.Tick()
	f.wire.take()
}

// WriteAcks of 1 does not give this node its own write back. The node's own copy is the ack, its
// Get asks the read order first, and the Lookup leaves before the Writes do.
func TestANodeStillPullingAcksItsOwnWriteAndReadsPastIt(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving), member("c", phase.Serving))
	f.synced()
	f.node.SetView([]placement.Member{member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving)})
	f.wire.take()
	var inherited placement.Partition
	found := false
	for id := range f.node.unsynced {
		if owners := f.node.place.Roles(id.Part, 2).Owners; len(owners) == 2 && owners[0] != "self" {
			inherited, found = id.Part, true
			break
		}
	}
	if !found {
		t.Fatal("no inherited shard where another owner ranks first")
	}
	key := keyInPart(inherited)
	w := f.node.Set("t", key, []byte("v"), 1)
	select {
	case <-w.Done():
	default:
		t.Fatal("the node's own copy did not ack the write")
	}
	if err := w.Err(); err != nil {
		t.Fatal(err)
	}
	_, hit, remote, err := f.node.Get("t", key)
	if err != nil || hit || remote == nil {
		t.Fatalf("a node still pulling answered alone: %v %v %v", hit, remote, err)
	}
	defer f.node.EndRead(remote)
	f.node.Ask(remote, remote.Peers[0])
	asked := only[Lookup](t, f.wire)
	if asked.Key != key {
		t.Fatalf("asked %+v", asked)
	}
	f.node.Flush()
	if got := only[Writes](t, f.wire); len(got.Items) != 1 {
		t.Fatalf("the write left as %+v", got)
	}
}

func TestAnOwnerStillPullingAsksTheReadOrderEvenForAKeyItHolds(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving))
	f.synced()
	if f.node.Phase() != phase.Serving {
		t.Fatalf("phase %v", f.node.Phase())
	}
	stayed := keysHere(t, f, 1, 1)[0]
	f.node.Set("t", stayed, []byte("v"), 0)
	if _, _, remote, _ := f.node.Get("t", stayed); remote != nil {
		t.Fatal("a hit on a reconciled shard asked the network")
	}

	f.node.SetView([]placement.Member{member("self", phase.Serving), member("a", phase.Draining), member("b", phase.Draining)})
	if len(f.node.unsynced) == 0 {
		t.Fatal("this node inherited nothing, so this proves nothing")
	}
	var inherited ShardID
	for id := range f.node.unsynced {
		inherited = id
		break
	}
	key := keyInPart(inherited.Part)
	if _, err := f.store.Apply(entry(key, "partial", stamp(f))); err != nil {
		t.Fatal(err)
	}
	_, hit, remote, err := f.node.Get("t", key)
	if err != nil || hit || remote == nil {
		t.Fatalf("an owner still pulling answered alone: %v %v %v", hit, remote, err)
	}
	f.node.EndRead(remote)

	f.synced()
	if _, hit, remote, _ := f.node.Get("t", key); !hit || remote != nil {
		t.Fatalf("a reconciled shard asked the network for a key it holds: %v %v", hit, remote)
	}
}

// A shard still pulling may be behind a later Set, so its delete proves no more than its value.
func TestADeleteOnAShardStillPullingLeavesTheReadToTheReadOrder(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving), member("b", phase.Serving))
	f.synced()
	f.node.SetView([]placement.Member{member("self", phase.Serving), member("a", phase.Draining), member("b", phase.Draining)})
	var inherited ShardID
	for id := range f.node.unsynced {
		inherited = id
		break
	}
	key := keyInPart(inherited.Part)
	f.node.Delete("t", key, 0)
	_, hit, remote, err := f.node.Get("t", key)
	if err != nil || hit || remote == nil {
		t.Fatalf("%v %v %v", hit, remote, err)
	}
	defer f.node.EndRead(remote)
	f.node.Ask(remote, "self")
	if got := <-remote.Answers; !got.Tombstone || got.Hit {
		t.Fatalf("this node answered itself %+v", got)
	}
}

func TestAJoiningNodeAsksOwnersBeforeItsOwnPartlyFilledShard(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	key := keyInPart(3)
	_, _, remote, err := f.node.Get("t", key)
	if err != nil || remote == nil {
		t.Fatalf("Get: %v %v", remote, err)
	}
	defer f.node.EndRead(remote)
	if remote.Peers[0] != "a" {
		t.Fatalf("read order %v asks a Joining node first", remote.Peers)
	}
}

func TestADrainingNodeStillReadsItsSealedStoreAfterTheOwners(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := keysHere(t, f, 1, 1)[0]
	f.node.Set("t", key, []byte("v"), 0)
	f.node.Drain(f.now.Add(time.Minute))
	_, _, remote, err := f.node.Get("t", key)
	if err != nil || remote == nil {
		t.Fatalf("Get while draining: %v %v", remote, err)
	}
	defer f.node.EndRead(remote)
	if !slices.Contains(remote.Peers, "self") || remote.Peers[0] == "self" {
		t.Fatalf("read order %v", remote.Peers)
	}
	f.node.Ask(remote, "self")
	if got := <-remote.Answers; !got.Hit || string(got.Value) != "v" {
		t.Fatalf("the sealed store answered %+v", got)
	}
}

func TestAPeerAnswersALookupInEveryPhaseButGone(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := keysHere(t, f, 1, 1)[0]
	f.node.Set("t", key, []byte("v"), 0)
	f.wire.take()

	f.node.Handle("a", Lookup{Read: 7, Table: "t", Key: key})
	if got := only[Found](t, f.wire); got.Read != 7 || !got.Hit || string(got.Value) != "v" {
		t.Fatalf("hit: %+v", got)
	}
	f.node.Handle("a", Lookup{Read: 8, Table: "t", Key: "absent"})
	if got := only[Found](t, f.wire); got.Read != 8 || got.Hit {
		t.Fatalf("miss: %+v", got)
	}
	f.node.Handle("a", Lookup{Read: 9, Table: "no such table", Key: key})
	if got := only[Found](t, f.wire); got.Read != 9 || got.Hit {
		t.Fatalf("no table: %+v", got)
	}

	f.node.Drain(f.now.Add(time.Minute))
	f.node.Quiesced()
	f.wire.take()
	f.node.Handle("a", Lookup{Read: 10, Table: "t", Key: key})
	if got := only[Found](t, f.wire); !got.Hit {
		t.Fatalf("a drain keeps serving reads: %+v", got)
	}

	f.now = f.now.Add(time.Hour)
	f.node.Tick()
	f.wire.take()
	f.node.Handle("a", Lookup{Read: 11, Table: "t", Key: key})
	if got := f.wire.take(); len(got) != 0 {
		t.Fatalf("a node that left answered: %+v", got)
	}
}

func TestALookupAnswerCarriesTheVersionOfWhatThePeerHolds(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	key := keysHere(t, f, 1, 1)[0]
	written := f.node.Set("t", key, []byte("v"), 0)
	f.wire.take()
	f.node.Handle("a", Lookup{Read: 1, Table: "t", Key: key})
	if got := only[Found](t, f.wire); !got.Hit || got.Tombstone || got.Version != written.Version || string(got.Value) != "v" {
		t.Fatalf("a value: %+v", got)
	}
	deleted := f.node.Delete("t", key, 0)
	f.node.Handle("a", Lookup{Read: 2, Table: "t", Key: key})
	if got := only[Found](t, f.wire); got.Hit || !got.Tombstone || got.Version != deleted.Version || got.Value != nil {
		t.Fatalf("a delete: %+v", got)
	}
	f.node.Handle("a", Lookup{Read: 3, Table: "t", Key: "absent"})
	if got := only[Found](t, f.wire); got.Hit || got.Tombstone || got.Version != (version.Version{}) {
		t.Fatalf("nothing: %+v", got)
	}
}

func TestAnAnswerFromANodeTheReadDidNotAskGoesNowhere(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	_, _, remote, err := f.node.Get("t", keyInPart(0))
	if err != nil || remote == nil {
		t.Fatal(err)
	}
	defer f.node.EndRead(remote)
	held := version.Version{Stamp: stamp(f), Origin: 9}
	f.node.Handle("stranger", Found{Read: remote.id, Tombstone: true, Version: held})
	f.node.Handle("a", Found{Read: remote.id, Hit: true, Value: []byte("v"), Version: held})
	if got := <-remote.Answers; !got.Hit || string(got.Value) != "v" {
		t.Fatalf("%+v", got)
	}
}

func TestAnAnswerStampedTooFarAheadIsAMissAndCounts(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	_, _, remote, err := f.node.Get("t", keyInPart(0))
	if err != nil || remote == nil {
		t.Fatal(err)
	}
	defer f.node.EndRead(remote)
	stamped := func(ahead time.Duration) version.Version {
		return version.Version{Stamp: version.Stamp(f.now.Add(ahead).UnixMilli()) << 16, Origin: 9}
	}
	f.node.Handle("a", Found{Read: remote.id, Tombstone: true, Version: stamped(version.MaxAhead + time.Second)})
	if got := <-remote.Answers; got.Tombstone || got.Hit || got.Version != (version.Version{}) {
		t.Fatalf("a peer's bad clock reached the read: %+v", got)
	}
	if got := f.node.Stats().AnswersAhead; got != 1 {
		t.Fatalf("counted %d", got)
	}
	near := stamped(version.MaxAhead - time.Second)
	f.node.Handle("a", Found{Read: remote.id, Tombstone: true, Version: near})
	if got := <-remote.Answers; !got.Tombstone || got.Version != near {
		t.Fatalf("a stamp the store would take: %+v", got)
	}
	if w := f.node.Set("t", "after", []byte("v"), 0); !w.Version.After(near) {
		t.Fatalf("a write after that read stamped %v, under %v", w.Version, near)
	}
}

func TestAnAnswerFindsItsReadAndNoOther(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("a", phase.Serving))
	f.serve()
	_, _, remote, err := f.node.Get("t", keyInPart(0))
	if err != nil || remote == nil {
		t.Fatal(err)
	}
	f.node.Handle("a", Found{Read: remote.id + 1, Hit: true, Value: []byte("stray")})
	for range len(remote.Peers) + 5 {
		f.node.Handle("a", Found{Read: remote.id, Hit: true, Value: []byte("v")})
	}
	if got := <-remote.Answers; string(got.Value) != "v" {
		t.Fatalf("%+v", got)
	}
	f.node.EndRead(remote)
	f.node.Handle("a", Found{Read: remote.id, Hit: true})
	if len(f.node.reading.open) != 0 {
		t.Fatal("a finished read is still open")
	}
}

func TestReadsNeedATableAndALiveNode(t *testing.T) {
	f := newFixture(t, store.Config{}, 1, Broken{}, member("self", phase.Serving))
	f.serve()
	if _, _, _, err := f.node.Get("no such table", "k"); err != ErrNoTable {
		t.Fatalf("no table: %v", err)
	}
	f.node.Drain(f.now)
	f.node.Quiesced()
	f.node.Tick()
	if _, _, _, err := f.node.Get("t", "k"); err != ErrClosed {
		t.Fatalf("after leaving: %v", err)
	}
}

func TestAbandonEndsADrainBeforeItsDeadline(t *testing.T) {
	f := newFixture(t, store.Config{}, 2, Broken{}, member("self", phase.Serving), member("a", phase.Serving))
	f.serve()
	f.node.Set("t", mine(t, f, 2), []byte("v"), 0)
	f.node.Drain(f.now.Add(time.Hour))
	f.node.Abandon()
	r := f.node.Report()
	if r == nil || r.Err != ErrDrainIncomplete || f.node.Phase() != phase.Gone {
		t.Fatalf("report %+v in %v", r, f.node.Phase())
	}
}

func TestOwnsAgreesWithRoles(t *testing.T) {
	view := []placement.Member{member("a", phase.Serving), member("b", phase.Draining), member("c", phase.Joining), member("d", phase.Serving)}
	p := placement.Place(view)
	for part := range placement.Partition(placement.Partitions) {
		for r := 1; r <= 3; r++ {
			owners := p.Roles(part, r).Owners
			for _, m := range view {
				if got, want := p.Owns(part, r, m.ID), slices.Contains(owners, m.ID); got != want {
					t.Fatalf("part %d r %d %s: Owns says %v, Roles says %v", part, r, m.ID, got, want)
				}
			}
		}
	}
}
