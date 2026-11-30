package synccache

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
)

type benchValue struct {
	Remaining int
	ResetAt   time.Time
}

func benchTable(b *testing.B) (*Cache, *Table[benchValue]) {
	b.Helper()
	table := Define("bench", TableConfig[benchValue]{Replication: Replicas(1), TTL: time.Hour})
	c, err := Open(context.Background(), Config{BindAddr: "127.0.0.1", AdvertiseAddr: "127.0.0.1", GossipPort: -1, DataPort: -1}, table)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		c.Shutdown(ctx, nil)
	})
	for c.Ready() != nil {
		time.Sleep(time.Millisecond)
	}
	return c, table
}

func BenchmarkSetLocal(b *testing.B) {
	_, table := benchTable(b)
	ctx := context.Background()
	v := benchValue{Remaining: 42, ResetAt: time.Unix(1_800_000_000, 0)}
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if err := table.Set(ctx, keys[i%len(keys)], v); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetLocal(b *testing.B) {
	_, table := benchTable(b)
	ctx := context.Background()
	v := benchValue{Remaining: 42, ResetAt: time.Unix(1_800_000_000, 0)}
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
		if err := table.Set(ctx, keys[i], v); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, ok, err := table.Get(ctx, keys[i%len(keys)]); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkWriteSet(b *testing.B) {
	view := make(placement.View, 20)
	for i := range view {
		view[i] = placement.Member{ID: protocol.NodeID("node-" + strconv.Itoa(i)), Phase: phase.Serving}
	}
	p := placement.Place(view)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		var room [8]protocol.NodeID
		if len(p.AppendWriteSet(room[:0], placement.Partition(i%placement.Partitions), 3)) == 0 {
			b.Fatal("no write set")
		}
	}
}
