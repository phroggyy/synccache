package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/memberlist"
	"github.com/olric-data/olric"
	"github.com/olric-data/olric/config"
)

type node struct {
	db   *olric.Olric
	addr string
	ml   string
}

func freePort() int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func start(peers []string, replicas int) *node {
	c := config.New("local")
	c.LogOutput = io.Discard
	c.LogLevel = "ERROR"
	c.LogVerbosity = 1
	c.PartitionCount = 71
	c.ReplicaCount = replicas
	c.WriteQuorum = 1
	c.ReadQuorum = 1
	c.ReplicationMode = config.SyncReplicationMode
	mc := memberlist.DefaultLocalConfig()
	mc.BindAddr = "127.0.0.1"
	mc.BindPort = freePort()
	c.MemberlistConfig = mc
	c.BindAddr = "127.0.0.1"
	c.BindPort = freePort()
	c.MemberlistConfig.Name = net.JoinHostPort("127.0.0.1", strconv.Itoa(c.BindPort))
	c.LeaveTimeout = 500 * time.Millisecond
	c.BootstrapTimeout = 30 * time.Second
	c.Peers = peers
	ready := make(chan struct{})
	c.Started = func() { close(ready) }
	if err := c.Sanitize(); err != nil {
		panic(err)
	}
	db, err := olric.New(c)
	if err != nil {
		panic(err)
	}
	go func() {
		if err := db.Start(); err != nil {
			fmt.Fprintln(os.Stderr, "start:", err)
		}
	}()
	select {
	case <-ready:
	case <-time.After(40 * time.Second):
		panic("never started")
	}
	return &node{db: db, addr: c.MemberlistConfig.Name, ml: net.JoinHostPort("127.0.0.1", strconv.Itoa(mc.BindPort))}
}

var missing, other atomic.Int64

func survivors(n *node, keys int) int {
	var dm olric.DMap
	var err error
	for i := 0; i < 2; i++ {
		t0 := time.Now()
		if dm, err = n.db.NewEmbeddedClient().NewDMap("rl"); err == nil {
			break
		}
		fmt.Fprintln(os.Stderr, "newdmap:", err, time.Since(t0).Round(time.Millisecond))
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dmap unavailable:", err)
		return -1
	}
	var ok atomic.Int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	for i := 0; i < keys; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := dm.Get(ctx, "k"+strconv.Itoa(i))
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, olric.ErrKeyNotFound):
				missing.Add(1)
			default:
				other.Add(1)
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		fmt.Fprintln(os.Stderr, "count timed out")
	}
	return int(ok.Load())
}

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	replicas := flag.Int("replicas", 2, "ReplicaCount")
	keys := flag.Int("keys", 2000, "keys written before the rollout")
	gap := flag.Duration("gap", 0, "pause after a new pod is ready, before the oldest pod exits")
	noexit := flag.Bool("noexit", false, "control: add the new pods but never shut the old ones down")
	settle := flag.Duration("settle", 5*time.Second, "pause after the rollout before counting")
	flag.Parse()

	cluster := []*node{start(nil, *replicas)}
	for i := 1; i < *nodes; i++ {
		cluster = append(cluster, start([]string{cluster[0].ml}, *replicas))
	}
	time.Sleep(3 * time.Second)

	dm, err := cluster[0].db.NewEmbeddedClient().NewDMap("rl")
	if err != nil {
		panic(err)
	}
	written := 0
	for i := 0; i < *keys; i++ {
		if err := dm.Put(context.Background(), "k"+strconv.Itoa(i), i); err == nil {
			written++
		}
	}
	before := survivors(cluster[len(cluster)-1], *keys)
	time.Sleep(2 * time.Second)

	fmt.Fprintln(os.Stderr, "before", before, time.Now().Format("15:04:05"))
	begin := time.Now()
	for i := 0; i < *nodes; i++ {
		fmt.Fprintln(os.Stderr, "step", i, time.Now().Format("15:04:05"))
		fresh := start([]string{cluster[len(cluster)-1].ml}, *replicas)
		time.Sleep(*gap)
		if *noexit {
			cluster = append(cluster, fresh)
			continue
		}
		old := cluster[0]
		cluster = append(cluster[1:], fresh)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		e := old.db.Shutdown(ctx)
		cancel()
		if e != nil {
			fmt.Fprintln(os.Stderr, "shutdown error:", e)
		}
	}
	took := time.Since(begin)
	fmt.Fprintln(os.Stderr, "rollout done", took, time.Now().Format("15:04:05"))
	time.Sleep(*settle)
	missing.Store(0)
	other.Store(0)
	after := -1
	for i := len(cluster) - 1; i >= 0 && after < 0; i-- {
		missing.Store(0)
		other.Store(0)
		after = survivors(cluster[i], *keys)
	}
	fmt.Printf("found=%d missing=%d other-errors=%d ", after, missing.Load(), other.Load())
	fmt.Printf("nodes=%d replicas=%d gap=%s written=%d before=%d after=%d lost=%.1f%% rollout=%s\n",
		*nodes, *replicas, *gap, written, before, after, 100*float64(written-after)/float64(written), took.Round(time.Millisecond))
	os.Exit(0)
}
