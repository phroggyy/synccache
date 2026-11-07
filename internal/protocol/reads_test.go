package protocol

import (
	"slices"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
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
