package synccache

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/peer"
	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for limit := time.Now().Add(20 * time.Second); !done(); {
		if time.Now().After(limit) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func local(seeds ...string) Config {
	cfg := Config{BindAddr: "127.0.0.1", AdvertiseAddr: "127.0.0.1", GossipPort: -1, DataPort: -1}
	if len(seeds) > 0 {
		cfg.Seeds = func() []string { return seeds }
	}
	return cfg
}

func background(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func open(t *testing.T, cfg Config, tables ...Definition) *Cache {
	t.Helper()
	c, err := Open(background(t), cfg, tables...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		c.Shutdown(ctx, nil)
	})
	return c
}

// cluster starts n Serving nodes. table builds each node's own definition of one table,
// because a table belongs to one Cache.
func cluster[T any](t *testing.T, n int, table func(i int) *Table[T]) ([]*Cache, []*Table[T]) {
	t.Helper()
	caches, tables := make([]*Cache, n), make([]*Table[T], n)
	for i := range n {
		tables[i] = table(i)
		cfg := local()
		if i > 0 {
			cfg = local(caches[0].peer.GossipAddr())
		}
		caches[i] = open(t, cfg, tables[i])
	}
	settled(t, caches...)
	return caches, tables
}

// settled waits for every node to see every other as Serving. Ready says only that a node has
// synced, and gossip takes a moment to tell the rest.
func settled(t *testing.T, caches ...*Cache) {
	t.Helper()
	eventually(t, "every node to see the others Serving", func() bool {
		for _, c := range caches {
			view := c.peer.View()
			behind := slices.ContainsFunc(view, func(m placement.Member) bool { return m.Phase != phase.Serving })
			if c.Ready() != nil || len(view) != len(caches) || behind {
				return false
			}
		}
		return true
	})
}

func simple[T any](r Replication) func(int) *Table[T] {
	return func(int) *Table[T] { return Define("t", TableConfig[T]{Replication: r, TTL: time.Hour}) }
}

func aKey[T any](t *testing.T, c *Cache, table *Table[T], owned bool, skip ...string) string {
	t.Helper()
	place := placement.Place(c.peer.View())
	for i := range 100000 {
		key := "key-" + strconv.Itoa(i)
		part := placement.PartitionOf(placement.KeyHash(key))
		if !slices.Contains(skip, key) && place.Owns(part, int(table.cfg.Replication), c.peer.ID()) == owned {
			return key
		}
	}
	t.Fatal("no such key")
	return ""
}

func freePortIsFree(t *testing.T, addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("%s is still bound: %v", addr, err)
	}
	ln.Close()
}

func TestOpenReturnsTheWholeClusterOnceAPeerAnswers(t *testing.T) {
	caches, _ := cluster(t, 3, simple[int](Replicas(2)))
	joiner := open(t, local(caches[1].peer.GossipAddr()), simple[int](Replicas(2))(0))
	if got := len(joiner.peer.View()); got != 4 {
		t.Fatalf("Open returned with a view of %d, want 4", got)
	}
}

func TestOpenBecomesTheFirstNodeWhenSeedsListNobodyFor3s(t *testing.T) {
	cfg := local()
	cfg.Seeds = func() []string { return nil }
	began := time.Now()
	c := open(t, cfg, simple[int](Replicas(2))(0))
	if took := time.Since(began); took < 3*time.Second || took > 6*time.Second {
		t.Fatalf("Open took %s, want about 3s", took)
	}
	eventually(t, "Ready", func() bool { return c.Ready() == nil })
}

func TestOpenCountsOwnAddressAsNobody(t *testing.T) {
	gossip := reservedAddr(t)
	host, port, _ := net.SplitHostPort(gossip)
	cfg := local(gossip)
	cfg.GossipPort, _ = strconv.Atoi(port)
	cfg.BindAddr = host
	began := time.Now()
	open(t, cfg, simple[int](Replicas(2))(0))
	if took := time.Since(began); took < 3*time.Second {
		t.Fatalf("Open took %s, so it joined itself", took)
	}
}

func reservedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestOpenFailsWhenSeedsListPeersAndNoneAnswer(t *testing.T) {
	dead := reservedAddr(t)
	gossip, data := reservedAddr(t), reservedAddr(t)
	_, gossipPort, _ := net.SplitHostPort(gossip)
	_, dataPort, _ := net.SplitHostPort(data)
	cfg := local(dead)
	cfg.GossipPort, _ = strconv.Atoi(gossipPort)
	cfg.DataPort, _ = strconv.Atoi(dataPort)

	table := simple[int](Replicas(2))(0)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	began := time.Now()
	c, err := Open(ctx, cfg, table)
	if c != nil || !errors.Is(err, ErrNoPeers) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Open: %v, %v", c, err)
	}
	if took := time.Since(began); took < 3500*time.Millisecond {
		t.Fatalf("Open gave up after %s, before ctx ended", took)
	}
	freePortIsFree(t, gossip)
	freePortIsFree(t, data)
	if err := table.Set(context.Background(), "k", 1); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("a table with no Cache: %v", err)
	}
}

func TestOpenRefusesWhatCouldNeverWork(t *testing.T) {
	t.Run("no tables", func(t *testing.T) {
		if _, err := Open(context.Background(), local()); err == nil {
			t.Fatal("opened")
		}
	})
	t.Run("a negative outbox", func(t *testing.T) {
		cfg := local()
		cfg.MaxOutboxBytes = -1
		if _, err := Open(context.Background(), cfg, simple[int](Replicas(1))(0)); err == nil {
			t.Fatal("opened")
		}
	})
	t.Run("two tables with one name", func(t *testing.T) {
		if _, err := Open(context.Background(), local(), simple[int](Replicas(1))(0), simple[string](Replicas(1))(0)); err == nil {
			t.Fatal("opened")
		}
	})
	t.Run("a table already open", func(t *testing.T) {
		table := simple[int](Replicas(1))(0)
		open(t, local(), table)
		if _, err := Open(context.Background(), local(), table); err == nil {
			t.Fatal("opened")
		}
	})
	t.Run("a table already open leaves the others free", func(t *testing.T) {
		free, taken := simple[int](Replicas(1))(0), Define("other", TableConfig[int]{Replication: Replicas(1), TTL: time.Hour})
		open(t, local(), taken)
		if _, err := Open(background(t), local(), free, taken); err == nil {
			t.Fatal("opened")
		}
		if err := free.Set(context.Background(), "k", 1); !errors.Is(err, ErrNotOpen) {
			t.Fatalf("a table of a failed Open: %v", err)
		}
		open(t, local(), free)
	})
	t.Run("TLS that proves nothing about the listener", func(t *testing.T) {
		cfg := local()
		cfg.TLS = &tls.Config{InsecureSkipVerify: true, Certificates: []tls.Certificate{{}}}
		if _, err := Open(context.Background(), cfg, simple[int](Replicas(1))(0)); err == nil {
			t.Fatal("opened")
		}
	})
}

func TestATableOutlivesItsCacheAndOpensAgain(t *testing.T) {
	table := simple[int](Replicas(1))(0)
	first := open(t, local(), table)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := first.Shutdown(ctx, nil); err != nil {
		t.Fatal(err)
	}
	second := open(t, local(), table)
	eventually(t, "Ready", func() bool { return second.Ready() == nil })
}

func TestDefineRefusesWhatCouldNeverWork(t *testing.T) {
	merge := func(a, _ int) int { return a }
	for name, cfg := range map[string]TableConfig[int]{
		"no replication":    {TTL: time.Hour},
		"no TTL":            {Replication: Replicas(1)},
		"Merge with LRU":    {Replication: Replicas(1), TTL: time.Hour, Merge: merge, Eviction: LRU},
		"more acks than R":  {Replication: Replicas(2), TTL: time.Hour, WriteAcks: 3},
		"negative acks":     {Replication: Replicas(2), TTL: time.Hour, WriteAcks: -1},
		"negative MaxBytes": {Replication: Replicas(2), TTL: time.Hour, MaxBytes: -1},
		"negative replicas": {Replication: Replicas(-1), TTL: time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("Define took it")
				}
			}()
			Define("t", cfg)
		})
	}
	t.Run("no name", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("Define took it")
			}
		}()
		Define("", TableConfig[int]{Replication: Replicas(1), TTL: time.Hour})
	})
}

func TestDNSSeedsResolveOnEveryCallAndListNobodyOnFailure(t *testing.T) {
	seeds := DNSSeeds("localhost:7000")()
	if !slices.Contains(seeds, "127.0.0.1:7000") {
		t.Fatalf("seeds %v", seeds)
	}
	if got := DNSSeeds("localhost")(); !slices.Contains(got, "127.0.0.1:"+strconv.Itoa(DefaultGossipPort)) {
		t.Fatalf("default port: %v", got)
	}
	if got := DNSSeeds("no-such-host.invalid")(); len(got) != 0 {
		t.Fatalf("a name that does not resolve listed %v", got)
	}
}

func TestReadyWaitsForSyncAndAStuckSyncContinuesAfterReadyTimeout(t *testing.T) {
	stalled := func(t *testing.T) string {
		p, err := peer.Start(peer.Config{BindAddr: "127.0.0.1", AdvertiseAddr: "127.0.0.1"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			p.Close(ctx)
		})
		return p.GossipAddr()
	}
	t.Run("ReadyTimeout lets a stuck sync go on", func(t *testing.T) {
		cfg := local(stalled(t))
		cfg.ReadyTimeout = 300 * time.Millisecond
		c := open(t, cfg, simple[int](Replicas(2))(0))
		if err := c.Ready(); !errors.Is(err, ErrNotReady) {
			t.Fatalf("before the timeout: %v", err)
		}
		time.Sleep(350 * time.Millisecond)
		if err := c.Ready(); err != nil {
			t.Fatalf("after the timeout: %v", err)
		}
		if got := c.Stats().Phase; got != "Joining" {
			t.Fatalf("phase %s, and the sync never finished", got)
		}
	})
	t.Run("NoReadyTimeout lets a stuck sync stop the rollout", func(t *testing.T) {
		cfg := local(stalled(t))
		cfg.ReadyTimeout = NoReadyTimeout
		c := open(t, cfg, simple[int](Replicas(2))(0))
		time.Sleep(350 * time.Millisecond)
		if err := c.Ready(); !errors.Is(err, ErrNotReady) {
			t.Fatalf("Ready: %v", err)
		}
	})
	t.Run("zero means the default", func(t *testing.T) {
		c := open(t, local(stalled(t)), simple[int](Replicas(2))(0))
		if c.readyTimeout != DefaultReadyTimeout {
			t.Fatalf("timeout %s", c.readyTimeout)
		}
	})
}

func TestGetFindsAKeyOnAnotherNode(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, simple[string](Replicas(1)))
	key := aKey(t, caches[0], tables[0], false)
	if err := tables[0].Set(ctx, key, "value"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the write to land", func() bool { return caches[0].Stats().Queued == 0 })
	for i := range caches {
		got, ok, err := tables[i].Get(ctx, key)
		if err != nil || !ok || got != "value" {
			t.Fatalf("node %d: %q %v %v", i, got, ok, err)
		}
	}
}

// A node that enters a write set pulls once, and a writer whose view lags can send past it. The
// key is alive on the other owners, so this owner must not answer with a miss.
func TestAnOwnerThatMissedAWriteStillFindsTheKey(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[string](Replicas(2)))
	stamp := version.NewClock(time.Now).Next()
	entry := store.Entry{Key: "k", Value: []byte(`"only on the other owner"`), Version: version.Version{Stamp: stamp, Origin: 1}}
	if _, err := caches[1].tableStore("t").Apply(entry); err != nil {
		t.Fatal(err)
	}
	if v, _ := caches[0].tableStore("t").Get("k"); v != nil {
		t.Fatal("the first owner holds the key, so this proves nothing")
	}
	got, ok, err := tables[0].Get(ctx, "k")
	if err != nil || !ok || got != "only on the other owner" {
		t.Fatalf("%q %v %v", got, ok, err)
	}
}

func TestAMissIsNotAnError(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, simple[string](Replicas(2)))
	before := caches[0].Stats().Misses
	got, ok, err := tables[0].Get(ctx, "absent")
	if err != nil || ok || got != "" {
		t.Fatalf("%q %v %v", got, ok, err)
	}
	if after := caches[0].Stats().Misses; after != before+1 {
		t.Fatalf("Misses %d, was %d", after, before)
	}
}

func TestAllNodesKeepsEveryEntryEverywhere(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, simple[int](AllNodes))
	if err := tables[0].Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the write to reach everyone", func() bool { return caches[0].Stats().Queued == 0 })
	for i, c := range caches {
		before := c.Stats().RemoteGets
		if got, ok, err := tables[i].Get(ctx, "k"); err != nil || !ok || got != 7 {
			t.Fatalf("node %d: %d %v %v", i, got, ok, err)
		}
		if c.Stats().RemoteGets != before {
			t.Fatalf("node %d asked the network", i)
		}
	}
}

func TestDeleteRemovesAKeyFromEveryReplica(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, func(int) *Table[int] {
		return Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	})
	if err := tables[0].Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	if err := tables[1].Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	for i := range caches {
		if _, ok, err := tables[i].Get(ctx, "k"); err != nil || ok {
			t.Fatalf("node %d: found %v, err %v", i, ok, err)
		}
	}
}

// A replica that has not yet applied a delete still answers with the old value, and this node
// knows better, so it must not ask.
func TestADeleteIsAMissOnTheDeletingNodeAtOnce(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[int](Replicas(2)))
	for i := range 200 {
		key := "k" + strconv.Itoa(i)
		if err := tables[0].Set(ctx, key, 1); err != nil {
			t.Fatal(err)
		}
		eventually(t, key+" to reach the replica", func() bool {
			held, _ := caches[1].tableStore("t").Get(key)
			return held != nil
		})
		if err := tables[0].Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
		asked := caches[0].Stats().RemoteGets
		if got, ok, err := tables[0].Get(ctx, key); err != nil || ok {
			t.Fatalf("Get of %s right after its Delete: %d %v %v", key, got, ok, err)
		}
		if caches[0].Stats().RemoteGets != asked {
			t.Fatalf("Get of %s asked the network for a delete this node holds", key)
		}
	}
}

// holding is a cluster of three at R=2 whose stores a test fills by hand, so that each owner
// answers with what the test says and no flush can repair it. reader owns nothing of key.
type holding struct {
	key           string
	first, second *store.Store
	reader        *Table[string]
	stamps        *version.Clock
}

func hold(t *testing.T) holding {
	t.Helper()
	caches, tables := cluster(t, 3, simple[string](Replicas(2)))
	key := aKey(t, caches[2], tables[2], false)
	owners := placement.Place(caches[2].peer.View()).Roles(placement.PartitionOf(placement.KeyHash(key)), 2).Owners
	stores := make(map[protocol.NodeID]*store.Store)
	for _, c := range caches {
		stores[c.peer.ID()] = c.tableStore("t")
	}
	return holding{key, stores[owners[0]], stores[owners[1]], tables[2], version.NewClock(time.Now)}
}

func (h holding) apply(t *testing.T, s *store.Store, kind store.Kind, value string) {
	t.Helper()
	e := store.Entry{Key: h.key, Kind: kind, Version: version.Version{Stamp: h.stamps.Next(), Origin: 1}}
	if kind == store.Write {
		e.Value = []byte(strconv.Quote(value))
	}
	if _, err := s.Apply(e); err != nil {
		t.Fatal(err)
	}
}

func TestAStaleReplicaCannotBringADeleteBackForAThirdNode(t *testing.T) {
	h := hold(t)
	h.apply(t, h.second, store.Write, "old")
	h.apply(t, h.first, store.Delete, "")
	if got, ok, err := h.reader.Get(background(t), h.key); err != nil || ok {
		t.Fatalf("%q %v %v", got, ok, err)
	}
}

func TestASetNewerThanADeleteIsAHitForAThirdNode(t *testing.T) {
	h := hold(t)
	h.apply(t, h.first, store.Delete, "")
	h.apply(t, h.second, store.Write, "new")
	if got, ok, err := h.reader.Get(background(t), h.key); err != nil || !ok || got != "new" {
		t.Fatalf("%q %v %v", got, ok, err)
	}
}

// readAfterWrite is one row of the table in docs/design.md: a write through one node, then a Get
// through another or the same, at once.
type readAfterWrite struct {
	name           string
	writer, reader *Table[int]
	before, after  func()
	trials         int
}

// TestReadYourWrites measures what docs/design.md says about a Get right after a write, on three
// real nodes at R=2, and fails on what it promises. Run it with -v for the counts.
func TestReadYourWrites(t *testing.T) {
	operations := []struct {
		name  string
		write func(context.Context, *Table[int], string, int) error
		fresh func(value int, ok bool, wrote int) bool
	}{
		{"Set",
			func(ctx context.Context, table *Table[int], key string, i int) error { return table.Set(ctx, key, i) },
			func(value int, ok bool, wrote int) bool { return ok && value == wrote }},
		{"Delete",
			func(ctx context.Context, table *Table[int], key string, _ int) error { return table.Delete(ctx, key) },
			func(_ int, ok bool, _ int) bool { return !ok }},
	}
	for acks := range 3 {
		t.Run(fmt.Sprintf("WriteAcks=%d", acks), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			caches, tables := cluster(t, 3, func(int) *Table[int] {
				return Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: acks})
			})
			key := aKey(t, caches[2], tables[2], false)
			part := placement.PartitionOf(placement.KeyHash(key))
			ranked := placement.Place(caches[2].peer.View()).Roles(part, 2).Owners
			owners := caches[:2]
			if ranked[0] != owners[0].peer.ID() {
				owners = []*Cache{caches[1], caches[0]}
			}
			second, outside := tables[slices.Index(caches, owners[1])], tables[2]
			refuse := owners[0].tableStore("t").Shard(part)

			rows := []readAfterWrite{
				{name: "same node, in the write set", writer: second, reader: second, trials: 100},
				{name: "same node, outside it", writer: outside, reader: outside, trials: 100},
				{name: "second owner to a node outside", writer: second, reader: outside, trials: 100},
			}
			if acks == 1 {
				rows = append(rows, readAfterWrite{
					name: "same node, outside it, first owner refuses", writer: outside, reader: outside, trials: 20,
					before: func() { refuse.Seal() }, after: func() { refuse.Unseal() },
				})
			}
			for _, row := range rows {
				eventually(t, "the last row's writes to land, so this row's are newer", func() bool {
					return !slices.ContainsFunc(caches, func(c *Cache) bool { return c.Stats().Queued > 0 })
				})
				for _, op := range operations {
					stale := 0
					for i := range row.trials {
						held := 2*i + 1
						if err := row.writer.Set(ctx, key, held); err != nil {
							t.Fatal(err)
						}
						eventually(t, "both owners to hold the older value", func() bool {
							for _, c := range owners {
								if v, _ := c.tableStore("t").Get(key); string(v) != strconv.Itoa(held) {
									return false
								}
							}
							return true
						})
						if row.before != nil {
							row.before()
						}
						if err := op.write(ctx, row.writer, key, held+1); err != nil {
							t.Fatal(err)
						}
						got, ok, err := row.reader.Get(ctx, key)
						if row.after != nil {
							row.after()
						}
						if err != nil {
							t.Fatal(err)
						}
						if !op.fresh(got, ok, held+1) {
							stale++
						}
					}
					t.Logf("%-42s WriteAcks=%d %-6s stale %d of %d", row.name, acks, op.name, stale, row.trials)
					promised := row.writer == row.reader && row.writer == second || acks == 2
					if promised && stale != 0 {
						t.Errorf("%s: %s read older data %d of %d times", row.name, op.name, stale, row.trials)
					}
				}
			}
		})
	}
}

func TestWriteAcksHoldsSetUntilThatManyNodesHoldTheWrite(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, func(int) *Table[int] {
		return Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	})
	for i := range 50 {
		key := "key-" + strconv.Itoa(i)
		if err := tables[0].Set(ctx, key, i); err != nil {
			t.Fatal(err)
		}
		holders := 0
		for _, c := range caches {
			if v, _ := c.tableStore("t").Get(key); v != nil {
				holders++
			}
		}
		if holders < 2 {
			t.Fatalf("%s: %d holders when Set returned", key, holders)
		}
	}
}

func TestAWriteOnlyOneNodeCanTakeFailsWithTooFewAcksAndCounts(t *testing.T) {
	ctx := background(t)
	value := strings.Repeat("v", 200)
	room := int64(len("key-0") + len(value) + 2 + 160)
	caches, tables := cluster(t, 2, func(i int) *Table[string] {
		cfg := TableConfig[string]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2}
		if i == 1 {
			cfg.MaxBytes = room
		}
		return Define("t", cfg)
	})
	if err := tables[0].Set(ctx, "key-0", value); err != nil {
		t.Fatalf("with room on both: %v", err)
	}
	err := tables[0].Set(ctx, "key-1", value)
	if !errors.Is(err, ErrTooFewAcks) {
		t.Fatalf("with a full target: %v", err)
	}
	if got := caches[0].Stats().FullTargets; got != 1 {
		t.Fatalf("FullTargets = %d, want 1", got)
	}
	if v, _ := caches[0].tableStore("t").Get("key-1"); v == nil {
		t.Fatal("the write is gone from the node that took it")
	}
	if v, _ := caches[1].tableStore("t").Get("key-1"); v != nil {
		t.Fatal("a full target took the write")
	}
	if got := caches[0].Stats().Queued; got != 0 {
		t.Fatalf("%d writes queued for a full target, and a node holds them", got)
	}
}

func TestASetNobodyCanHoldReturnsErrFullAtTheOutboxCap(t *testing.T) {
	ctx := background(t)
	value := strings.Repeat("v", 512)
	owner := Define("t", TableConfig[string]{Replication: Replicas(1), TTL: time.Hour, MaxBytes: 1})
	writer := simple[string](Replicas(1))(0)
	first := open(t, local(), owner)
	cfg := local(first.peer.GossipAddr())
	cfg.MaxOutboxBytes = 16 << 10
	c := open(t, cfg, writer)
	settled(t, first, c)
	accepted, refused := 0, 0
	for i := range 200 {
		key := aKey(t, c, writer, false, "key-"+strconv.Itoa(i))
		switch err := writer.Set(ctx, fmt.Sprintf("%s-%d", key, i), value); {
		case err == nil:
			accepted++
		case errors.Is(err, ErrFull):
			refused++
		default:
			t.Fatal(err)
		}
	}
	stats := c.Stats()
	t.Logf("accepted %d refused %d queued %d bytes %d", accepted, refused, stats.Queued, stats.OutboxBytes)
	if refused == 0 || stats.OutboxRefused != uint64(refused) {
		t.Fatalf("refused %d, OutboxRefused %d", refused, stats.OutboxRefused)
	}
	if stats.OutboxBytes > cfg.MaxOutboxBytes {
		t.Fatalf("%d bytes queued past a cap of %d", stats.OutboxBytes, cfg.MaxOutboxBytes)
	}
}

type nested struct {
	Name  string
	Items []int
}

func TestSetKeepsNothingOfTheCallersValue(t *testing.T) {
	ctx := background(t)
	_, tables := cluster(t, 1, simple[nested](Replicas(1)))
	v := nested{Name: "before", Items: []int{1, 2}}
	if err := tables[0].Set(ctx, "k", v); err != nil {
		t.Fatal(err)
	}
	v.Name, v.Items[0] = "after", 99
	got, ok, err := tables[0].Get(ctx, "k")
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if got.Name != "before" || got.Items[0] != 1 {
		t.Fatalf("got %+v", got)
	}
	got.Items[1] = 77
	again, _, _ := tables[0].Get(ctx, "k")
	if again.Items[1] != 2 {
		t.Fatalf("a Get shares its value: %+v", again)
	}
}

func TestAValueThatCannotBeEncodedFailsAtTheCall(t *testing.T) {
	_, tables := cluster(t, 1, simple[chan int](Replicas(1)))
	if err := tables[0].Set(context.Background(), "k", make(chan int)); err == nil {
		t.Fatal("Set took a channel")
	}
}

func TestAValueThatDoesNotDecodeIsAMissAndCounts(t *testing.T) {
	ctx := background(t)
	oldImage := Define("t", TableConfig[string]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	newImage := Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour})
	first := open(t, local(), oldImage)
	second := open(t, local(first.peer.GossipAddr()), newImage)
	eventually(t, "both to serve", func() bool {
		return first.Ready() == nil && second.Ready() == nil && first.Stats().Members == 2
	})
	if err := oldImage.Set(ctx, "k", "not a number"); err != nil {
		t.Fatal(err)
	}
	got, ok, err := newImage.Get(ctx, "k")
	if err != nil || ok || got != 0 {
		t.Fatalf("%d %v %v", got, ok, err)
	}
	stats := second.Stats()
	if stats.DecodeFailures != 1 || stats.Misses != 1 {
		t.Fatalf("%+v", stats)
	}
}

type hits map[NodeID]uint32

func maxPerSlot(a, b hits) hits {
	merged := make(hits, len(a)+len(b))
	for id, n := range a {
		merged[id] = n
	}
	for id, n := range b {
		merged[id] = max(merged[id], n)
	}
	return merged
}

func TestAMergeTableConvergesOnOneValueAndOneHash(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, func(int) *Table[hits] {
		return Define("t", TableConfig[hits]{Replication: Replicas(3), TTL: time.Hour, Merge: maxPerSlot})
	})
	for round := range 20 {
		for i, c := range caches {
			if err := tables[i].Set(ctx, "k", hits{c.ID(): uint32(round + 1)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := make(hits)
	for _, c := range caches {
		want[c.ID()] = 20
	}
	eventually(t, "every replica to hold every slot", func() bool {
		for i := range caches {
			got, ok, err := tables[i].Get(ctx, "k")
			if err != nil || !ok || !reflect.DeepEqual(got, want) {
				return false
			}
		}
		return true
	})
	first, _ := caches[0].tableStore("t").Held("k")
	stored, _ := caches[0].tableStore("t").Get("k")
	for _, c := range caches[1:] {
		v, _ := c.tableStore("t").Get("k")
		if string(v) != string(stored) {
			t.Fatalf("replicas hold different bytes: %s and %s", stored, v)
		}
		if newest, _ := c.tableStore("t").Held("k"); newest != first {
			t.Fatalf("replicas hold different versions: %+v and %+v", first, newest)
		}
	}
	if err := tables[0].Delete(ctx, "k"); !errors.Is(err, ErrMergeTombstone) {
		t.Fatalf("Delete on a merge table: %v", err)
	}
}

func TestMergeBytesIsDeterministicAndKeepsItsLawsOnWhatItCannotDecode(t *testing.T) {
	var failed atomic.Uint64
	merge := mergeBytes(maxPerSlot, &failed)
	a, b := []byte(`{"x":1,"y":5}`), []byte(`{"y":2,"z":3}`)
	once := merge(a, b)
	for range 100 {
		if got := merge(b, a); string(got) != string(once) {
			t.Fatalf("merge gave %s and %s", once, got)
		}
	}
	if got := merge(once, once); string(got) != string(once) {
		t.Fatalf("not idempotent: %s", got)
	}
	junk, other := []byte("junk"), []byte("more junk")
	if got := merge(a, junk); string(got) != string(a) || string(merge(junk, a)) != string(a) {
		t.Fatalf("a decodable value must win: %s", got)
	}
	if string(merge(junk, other)) != string(merge(other, junk)) {
		t.Fatal("two bad values depend on order")
	}
	if failed.Load() == 0 {
		t.Fatal("no decode failure was counted")
	}
}

func TestContextEndsAWaitAndLeavesTheWriteQueued(t *testing.T) {
	stalled, err := peer.Start(peer.Config{BindAddr: "127.0.0.1", AdvertiseAddr: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		stalled.Close(ctx)
	})
	table := Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	c := open(t, local(stalled.GossipAddr()), table)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := table.Set(ctx, "k", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Set: %v", err)
	}
	if got := c.Stats().Queued; got == 0 {
		t.Fatal("the write left the outbox with its caller")
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if err := table.Set(cancelled, "k", 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set with an ended ctx: %v", err)
	}
	if _, _, err := table.Get(cancelled, "k"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get with an ended ctx: %v", err)
	}
}

func TestAClosedCacheFailsEveryCall(t *testing.T) {
	table := simple[int](Replicas(1))(0)
	c := open(t, local(), table)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Shutdown(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Ready(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ready: %v", err)
	}
	if err := table.Set(ctx, "k", 1); !errors.Is(err, ErrNoCarrier) {
		t.Fatalf("Set: %v", err)
	}
	if _, _, err := table.Get(ctx, "k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get: %v", err)
	}
}

func TestShutdownHandsDataToAPeerBeforeItLeaves(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 3, simple[int](Replicas(1)))
	for i := range 200 {
		if err := tables[0].Set(ctx, "key-"+strconv.Itoa(i), i); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the writes to land", func() bool { return caches[0].Stats().Queued == 0 })
	report, err := caches[0].Shutdown(ctx, nil)
	if err != nil || len(report.ShardsAbandoned)+len(report.ShardsRelaxed)+report.WritesAbandoned != 0 {
		t.Fatalf("%+v %v", report, err)
	}
	for i := range 200 {
		key := "key-" + strconv.Itoa(i)
		eventually(t, key, func() bool {
			got, ok, err := tables[1].Get(ctx, key)
			return err == nil && ok && got == i
		})
	}
}

func TestShutdownRunsQuiesceAlongsideTheHandoffAndWaitsForIt(t *testing.T) {
	ctx := background(t)
	caches, _ := cluster(t, 2, simple[int](Replicas(2)))
	var during error
	began := time.Now()
	_, err := caches[0].Shutdown(ctx, func(context.Context) error {
		during = caches[0].Ready()
		time.Sleep(200 * time.Millisecond)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(during, ErrDraining) {
		t.Fatalf("Ready during quiesce: %v", during)
	}
	if took := time.Since(began); took < 200*time.Millisecond {
		t.Fatalf("left after %s, before quiesce returned", took)
	}
}

func TestAQuiesceErrorComesBackFromShutdown(t *testing.T) {
	boom := errors.New("boom")
	caches, _ := cluster(t, 1, simple[int](Replicas(1)))
	_, err := caches[0].Shutdown(background(t), func(context.Context) error { return boom })
	if !errors.Is(err, boom) || errors.Is(err, ErrDrainIncomplete) {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestASecondShutdownGivesTheFirstResult(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 1, simple[int](Replicas(1)))
	if err := tables[0].Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	first, err := caches[0].Shutdown(short, nil)
	second, again := caches[0].Shutdown(ctx, nil)
	if !errors.Is(err, ErrDrainIncomplete) || !errors.Is(again, ErrDrainIncomplete) {
		t.Fatalf("%v and %v", err, again)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("%+v and %+v", first, second)
	}
}

func TestADeadlineThatEndsTheDrainReportsWhatItAbandoned(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 1, simple[int](Replicas(1)))
	if err := tables[0].Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	drain, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	report, err := caches[0].Shutdown(drain, nil)
	if !errors.Is(err, ErrDrainIncomplete) {
		t.Fatalf("Shutdown: %v", err)
	}
	if len(report.ShardsAbandoned) != 1 || report.ShardsAbandoned[0].Table != "t" {
		t.Fatalf("report %+v", report)
	}
}

func TestAContextCancelledEarlyEndsTheDrainAtOnce(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 1, simple[int](Replicas(1)))
	if err := tables[0].Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	drain, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	began := time.Now()
	_, err := caches[0].Shutdown(drain, nil)
	if !errors.Is(err, ErrDrainIncomplete) {
		t.Fatalf("Shutdown: %v", err)
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("a cancelled drain took %s", took)
	}
}

func TestAContextWithNoDeadlineStillDrains(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[int](Replicas(1)))
	for i := range 50 {
		if err := tables[0].Set(ctx, "key-"+strconv.Itoa(i), i); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the writes to land", func() bool { return caches[0].Stats().Queued == 0 })
	report, err := caches[0].Shutdown(context.Background(), nil)
	if err != nil || len(report.ShardsAbandoned) != 0 {
		t.Fatalf("%+v %v", report, err)
	}
	for i := range 50 {
		if got, ok, err := tables[1].Get(ctx, "key-"+strconv.Itoa(i)); err != nil || !ok || got != i {
			t.Fatalf("key-%d: %d %v %v", i, got, ok, err)
		}
	}
}

func TestAGetDuringADrainStillAnswers(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[int](Replicas(2)))
	if err := tables[0].Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the write to land", func() bool { return caches[0].Stats().Queued == 0 })
	var got int
	var ok bool
	_, err := caches[0].Shutdown(ctx, func(context.Context) error {
		var err error
		got, ok, err = tables[0].Get(ctx, "k")
		return err
	})
	if err != nil || !ok || got != 7 {
		t.Fatalf("%d %v %v", got, ok, err)
	}
}

func TestASetDuringADrainWritesThrough(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[int](Replicas(1)))
	var during error
	_, err := caches[0].Shutdown(ctx, func(context.Context) error {
		during = tables[0].Set(ctx, "k", 7)
		return nil
	})
	if err != nil || during != nil {
		t.Fatalf("Shutdown %v, Set %v", err, during)
	}
	got, ok, err := tables[1].Get(ctx, "k")
	if err != nil || !ok || got != 7 {
		t.Fatalf("%d %v %v", got, ok, err)
	}
}

func TestASetDuringADrainWithNoCarrierFailsAtTheCall(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 1, simple[int](Replicas(1)))
	var during error
	drain, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	caches[0].Shutdown(drain, func(context.Context) error {
		during = tables[0].Set(ctx, "k", 7)
		return nil
	})
	if !errors.Is(during, ErrNoCarrier) {
		t.Fatalf("Set: %v", during)
	}
}

// README.md tells operators this: at N=2 and R=2 the only peer gives one ack of the two the
// first half of the budget asks for, so the drain waits out that half and exits relaxed.
func TestADrainWithOnePeerAtR2WaitsHalfItsBudgetAndExitsRelaxed(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 2, simple[int](Replicas(2)))
	if err := tables[0].Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the write to land", func() bool { return caches[0].Stats().Queued == 0 })
	const budget = 2 * time.Second
	drain, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	began := time.Now()
	report, err := caches[0].Shutdown(drain, nil)
	took := time.Since(began)
	if err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if len(report.ShardsRelaxed) == 0 || len(report.ShardsAbandoned) != 0 {
		t.Fatalf("report %+v", report)
	}
	if took < budget/2 || took >= budget+leaveBudget {
		t.Fatalf("took %s of a %s budget", took, budget)
	}
	if got, ok, err := tables[1].Get(ctx, "k"); err != nil || !ok || got != 7 {
		t.Fatalf("%d %v %v", got, ok, err)
	}
}

func TestATTLEndsAKeyAndATimerFreesIt(t *testing.T) {
	ctx := background(t)
	caches, tables := cluster(t, 1, func(int) *Table[int] {
		return Define("t", TableConfig[int]{Replication: Replicas(1), TTL: 100 * time.Millisecond})
	})
	if err := tables[0].Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	if caches[0].Stats().TableBytes["t"] == 0 {
		t.Fatal("no bytes charged")
	}
	eventually(t, "the sweep to free the entry", func() bool { return caches[0].Stats().TableBytes["t"] == 0 })
	if _, ok, err := tables[0].Get(ctx, "k"); err != nil || ok {
		t.Fatalf("found %v, err %v", ok, err)
	}
}

func sharedCert(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cache.internal"},
		DNSNames:              []string{"cache.internal"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ServerName:   "cache.internal",
		RootCAs:      roots,
	}
}

func TestASharedCertificateCarriesTheDataStream(t *testing.T) {
	ctx := background(t)
	shared := sharedCert(t)
	first, second := local(), local()
	first.TLS, second.TLS = shared, shared
	writer := Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	reader := Define("t", TableConfig[int]{Replication: Replicas(2), TTL: time.Hour, WriteAcks: 2})
	a := open(t, first, writer)
	second.Seeds = func() []string { return []string{a.peer.GossipAddr()} }
	b := open(t, second, reader)
	eventually(t, "both to serve", func() bool { return a.Ready() == nil && b.Ready() == nil && a.Stats().Members == 2 })
	if err := writer.Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := reader.Get(ctx, "k"); err != nil || !ok || got != 7 {
		t.Fatalf("%d %v %v", got, ok, err)
	}
}

// Each node here trusts its own certificate, so Open cannot see the fault, and every dial to
// the other fails. Stats must say so.
func TestStatsShowsADataStreamThatCannotConnect(t *testing.T) {
	first, second := local(), local()
	first.TLS, second.TLS = sharedCert(t), sharedCert(t)
	a := open(t, first, simple[int](Replicas(2))(0))
	second.Seeds = func() []string { return []string{a.peer.GossipAddr()} }
	b := open(t, second, simple[int](Replicas(2))(0))
	eventually(t, "the failed handshake to show", func() bool {
		s := b.Stats()
		return s.HandshakeFailures > 0 && strings.Contains(s.LastDialError, "certificate")
	})
}

var (
	older = version.Version{Stamp: 1 << 20, Origin: 1}
	newer = version.Version{Stamp: 2 << 20, Origin: 1}
)

func foundAfter(d time.Duration, ch chan protocol.Found, f protocol.Found) {
	time.AfterFunc(d, func() { ch <- f })
}

func TestHedgeAsksTheNextNodeAfterASilence(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	var asked []protocol.NodeID
	value, hit, err := hedge(context.Background(), []protocol.NodeID{"dead", "alive"}, answers, func(id protocol.NodeID) {
		asked = append(asked, id)
		if id == "alive" {
			answers <- protocol.Found{Hit: true, Value: []byte("v"), Version: older}
		}
	})
	if err != nil || !hit || string(value) != "v" || !slices.Equal(asked, []protocol.NodeID{"dead", "alive"}) {
		t.Fatalf("%q %v %v asked %v", value, hit, err, asked)
	}
}

func TestHedgeMovesOnAtOnceFromAMiss(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	began := time.Now()
	_, hit, err := hedge(context.Background(), []protocol.NodeID{"a", "b", "c"}, answers, func(protocol.NodeID) {
		answers <- protocol.Found{}
	})
	if err != nil || hit {
		t.Fatalf("%v %v", hit, err)
	}
	if took := time.Since(began); took > 4*time.Millisecond {
		t.Fatalf("three misses took %s", took)
	}
}

func TestHedgeTakesASilenceBehindAMissAsAMiss(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	began := time.Now()
	_, hit, err := hedge(context.Background(), []protocol.NodeID{"alive", "dead"}, answers, func(id protocol.NodeID) {
		if id == "alive" {
			answers <- protocol.Found{}
		}
	})
	if err != nil || hit {
		t.Fatalf("%v %v", hit, err)
	}
	if took := time.Since(began); took > readTimeout/4 {
		t.Fatalf("one dead replica cost a miss %s", took)
	}
}

func TestHedgeTakesALateHitOverASilence(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	foundAfter(2*hedgeAfter, answers, protocol.Found{Hit: true, Value: []byte("late"), Version: older})
	value, hit, err := hedge(context.Background(), []protocol.NodeID{"slow"}, answers, func(protocol.NodeID) {})
	if err != nil || !hit || string(value) != "late" {
		t.Fatalf("%q %v %v", value, hit, err)
	}
}

func TestHedgeLetsADeleteBeatAnOlderHit(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	_, hit, err := hedge(context.Background(), []protocol.NodeID{"deleted", "stale"}, answers, func(id protocol.NodeID) {
		if id == "deleted" {
			answers <- protocol.Found{Tombstone: true, Version: newer}
			return
		}
		answers <- protocol.Found{Hit: true, Value: []byte("old"), Version: older}
	})
	if err != nil || hit {
		t.Fatalf("%v %v", hit, err)
	}
}

func TestHedgeLetsADeleteBeatASlowReplicasOlderHit(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	_, hit, err := hedge(context.Background(), []protocol.NodeID{"slow", "deleted"}, answers, func(id protocol.NodeID) {
		if id == "deleted" {
			answers <- protocol.Found{Tombstone: true, Version: newer}
			foundAfter(hedgeAfter/5, answers, protocol.Found{Hit: true, Value: []byte("old"), Version: older})
		}
	})
	if err != nil || hit {
		t.Fatalf("%v %v", hit, err)
	}
}

func TestHedgeLetsANewerHitBeatADelete(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	value, hit, err := hedge(context.Background(), []protocol.NodeID{"deleted", "written"}, answers, func(id protocol.NodeID) {
		if id == "deleted" {
			answers <- protocol.Found{Tombstone: true, Version: older}
			return
		}
		answers <- protocol.Found{Hit: true, Value: []byte("new"), Version: newer}
	})
	if err != nil || !hit || string(value) != "new" {
		t.Fatalf("%q %v %v", value, hit, err)
	}
}

func TestHedgeTakesASilenceBehindADeleteAsAMiss(t *testing.T) {
	answers := make(chan protocol.Found, 3)
	began := time.Now()
	_, hit, err := hedge(context.Background(), []protocol.NodeID{"deleted", "dead"}, answers, func(id protocol.NodeID) {
		if id == "deleted" {
			answers <- protocol.Found{Tombstone: true, Version: newer}
		}
	})
	if err != nil || hit {
		t.Fatalf("%v %v", hit, err)
	}
	if took := time.Since(began); took > readTimeout/4 {
		t.Fatalf("one dead replica cost a delete %s", took)
	}
}

func TestHedgeFailsWhenNobodyAnswers(t *testing.T) {
	_, _, err := hedge(context.Background(), []protocol.NodeID{"a", "b"}, make(chan protocol.Found), func(protocol.NodeID) {})
	if !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("hedge: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, _, err = hedge(ctx, []protocol.NodeID{"a"}, make(chan protocol.Found), func(protocol.NodeID) {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hedge: %v", err)
	}
}

func (c *Cache) tableStore(name string) *store.Store { return c.stores[name] }
