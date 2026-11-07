// Command livecheck runs internal/peer as real processes on this host, with real sockets
// and real kills, and fails if the cluster does not do what docs/design.md says. CI runs it
// in the live job, and it needs nothing but a built binary:
//
//	livecheck -scenario=converge -nodes=3
//	livecheck -scenario=drain -nodes=3 -keys=500
//	livecheck -scenario=spread -nodes=20 -trials=30 -gossip=200ms
//
// The binary is both sides. Run without -child it starts its own children, sends them
// commands on stdin, and reads what they saw as JSON lines on stdout. All timestamps come
// from one host's clock, so a time seen by one process compares to a time seen by another.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/phroggyy/synccache/internal/peer"
	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

const (
	table      = "t"
	replicas   = 2
	drainTime  = 25 * time.Second
	waitLimit  = 60 * time.Second
	writeBatch = 500
	// lateAfter separates an observer gossip reached from one it missed. A gossip miss waits
	// for the next push/pull, seconds later, and the fastest run of gossip takes under 1s.
	lateAfter = 2 * time.Second
)

type options struct {
	scenario   string
	nodes      int
	trials     int
	keys       int
	value      int
	gossip     time.Duration
	retransmit int
	pushPull   time.Duration
	secret     bool

	child    bool
	name     string
	seed     string
	secret64 string
}

func main() {
	var o options
	flag.StringVar(&o.scenario, "scenario", "converge", "converge, drain, or spread")
	flag.IntVar(&o.nodes, "nodes", 3, "processes in the cluster")
	flag.IntVar(&o.trials, "trials", 30, "spread: phase changes to time")
	flag.IntVar(&o.keys, "keys", 500, "drain: keys to write before the drain")
	flag.IntVar(&o.value, "value", 16, "drain: bytes in each value")
	flag.DurationVar(&o.gossip, "gossip", 200*time.Millisecond, "memberlist's gossip interval")
	flag.IntVar(&o.retransmit, "retransmit", 0, "memberlist's RetransmitMult, or zero for the library's")
	flag.DurationVar(&o.pushPull, "pushpull", 0, "memberlist's PushPullInterval, or zero for the library's")
	flag.BoolVar(&o.secret, "secret", false, "run the cluster with a SecretKey")
	flag.BoolVar(&o.child, "child", false, "run as one member, for the parent's use")
	flag.StringVar(&o.name, "name", "", "child: this member's name")
	flag.StringVar(&o.seed, "seed", "", "child: a gossip address to join")
	flag.StringVar(&o.secret64, "key", "", "child: the SecretKey in hex")
	flag.Parse()

	var err error
	switch {
	case o.child:
		err = member(o)
	case o.scenario == "converge":
		err = converge(o)
	case o.scenario == "drain":
		err = drain(o)
	case o.scenario == "spread":
		err = spread(o)
	default:
		err = fmt.Errorf("no scenario %q", o.scenario)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
}

// event is one line from a child to the parent.
type event struct {
	Event   string           `json:"event"`
	Node    string           `json:"node"`
	At      int64            `json:"at"`
	Members map[string]uint8 `json:"members,omitempty"`
	Gossip  string           `json:"gossip,omitempty"`
	Failed  int              `json:"failed,omitempty"`
	Held    []int            `json:"held,omitempty"`
	Report  string           `json:"report,omitempty"`
	CPU     time.Duration    `json:"cpu,omitempty"`
	Uptime  time.Duration    `json:"uptime,omitempty"`
	Stats   *peer.Stats      `json:"stats,omitempty"`
}

type command struct {
	Cmd   string `json:"cmd"`
	Keys  int    `json:"keys,omitempty"`
	Value int    `json:"value,omitempty"`
}

func keyOf(i int) string { return "key-" + strconv.Itoa(i) }

func cpuTime() time.Duration {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// member is one process of the cluster, driven by commands on stdin.
func member(o options) error {
	began := time.Now()
	var (
		writing sync.Mutex
		out     = json.NewEncoder(os.Stdout)
		self    string
	)
	emit := func(e event) {
		writing.Lock()
		defer writing.Unlock()
		e.Node = self
		if e.At == 0 {
			e.At = time.Now().UnixNano()
		}
		out.Encode(e)
	}
	key, err := hex.DecodeString(o.secret64)
	if err != nil {
		return err
	}
	clock := version.NewClock(time.Now)
	tb, err := store.New(store.Config{TTL: time.Hour}, clock)
	if err != nil {
		return err
	}
	var seeds []string
	if o.seed != "" {
		seeds = []string{o.seed}
	}
	p, err := peer.Start(peer.Config{
		Name:        o.name,
		BindAddr:    "127.0.0.1",
		Seeds:       func() []string { return seeds },
		RejoinEvery: time.Second,
		SecretKey:   key,
		OnView: func(v placement.View) {
			members := make(map[string]uint8, len(v))
			for _, m := range v {
				members[string(m.ID)] = uint8(m.Phase)
			}
			emit(event{Event: "view", Members: members})
		},
		Tune: func(c *memberlist.Config) {
			c.GossipInterval = o.gossip
			if o.retransmit != 0 {
				c.RetransmitMult = o.retransmit
			}
			if o.pushPull != 0 {
				c.PushPullInterval = o.pushPull
			}
		},
	})
	if err != nil {
		return err
	}
	self = string(p.ID())
	for deadline := time.Now().Add(waitLimit); len(seeds) > 0 && len(p.View()) < 2; {
		if time.Now().After(deadline) {
			return errors.New("no peer answered")
		}
		time.Sleep(5 * time.Millisecond)
	}
	node := protocol.New(protocol.Config{
		ID:      p.ID(),
		Origin:  p.Origin(),
		Clock:   clock,
		Tables:  []protocol.Table{{Name: table, R: replicas, Store: tb}},
		Cluster: p,
	}, p.View())
	p.Attach(node)
	emit(event{Event: "ready", Gossip: p.GossipAddr()})

	report := func(name string) {
		stats := p.Stats()
		emit(event{Event: name, CPU: cpuTime(), Uptime: time.Since(began), Stats: &stats})
	}
	in := json.NewDecoder(os.Stdin)
	for {
		var c command
		if err := in.Decode(&c); err != nil {
			return nil
		}
		switch c.Cmd {
		case "set":
			failed := 0
			value := make([]byte, c.Value)
			// A batch keeps the writes in flight inside WriteTimeout at any load.
			for start := 0; start < c.Keys; start += writeBatch {
				writes := make([]*protocol.Write, min(writeBatch, c.Keys-start))
				for i := range writes {
					writes[i] = node.Set(table, keyOf(start+i), value, replicas)
				}
				for _, w := range writes {
					<-w.Done()
					if w.Err() != nil {
						failed++
					}
				}
			}
			emit(event{Event: "set", Failed: failed})
		case "audit":
			var held []int
			for i := range c.Keys {
				if newest, _ := tb.Held(keyOf(i)); newest != (version.Version{}) {
					held = append(held, i)
				}
			}
			emit(event{Event: "audit", Held: held})
		case "drain":
			at := time.Now()
			node.Drain(at.Add(drainTime))
			emit(event{Event: "draining", At: at.UnixNano()})
		case "quiesce":
			node.Quiesced()
			for node.Report() == nil {
				time.Sleep(time.Millisecond)
			}
			r := node.Report()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			p.Close(ctx)
			cancel()
			stats := p.Stats()
			emit(event{
				Event:  "exited",
				Report: fmt.Sprintf("err=%v relaxed=%d abandoned=%d writes=%d", r.Err, len(r.Relaxed), len(r.Abandoned), r.WritesAbandoned),
				CPU:    cpuTime(),
				Uptime: time.Since(began),
				Stats:  &stats,
			})
			return nil
		case "stats":
			report("stats")
		}
	}
}

// child is the parent's handle on one process.
type child struct {
	id     string
	gossip string
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	send   *json.Encoder
}

func (c *child) tell(cmd command) error { return c.send.Encode(cmd) }

// cluster is the parent's side of a run. views holds the last view each process adopted,
// and draining holds, per member, when each observer first adopted it as Draining.
type cluster struct {
	o        options
	secret   string
	events   chan event
	children map[string]*child
	views    map[string]map[string]uint8
	draining map[string]map[string]int64
	started  map[string]int64
	exited   map[string]event
	audits   map[string][]int
	stats    map[string]event
	sets     chan event
	serial   int
}

func newCluster(o options) (*cluster, error) {
	c := &cluster{
		o:        o,
		events:   make(chan event, 1024),
		children: make(map[string]*child),
		views:    make(map[string]map[string]uint8),
		draining: make(map[string]map[string]int64),
		started:  make(map[string]int64),
		exited:   make(map[string]event),
		audits:   make(map[string][]int),
		stats:    make(map[string]event),
		sets:     make(chan event, 1),
	}
	if o.secret {
		key := make([]byte, 32)
		rand.Read(key)
		c.secret = hex.EncodeToString(key)
	}
	return c, nil
}

// spawn starts one process and waits for it to say it is ready.
func (c *cluster) spawn(seed string) (*child, error) {
	c.serial++
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(self, "-child", "-name=node-"+strconv.Itoa(c.serial), "-seed="+seed, "-key="+c.secret,
		"-gossip="+c.o.gossip.String(), "-retransmit="+strconv.Itoa(c.o.retransmit), "-pushpull="+c.o.pushPull.String())
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	ready := make(chan event, 1)
	go func() {
		lines := bufio.NewScanner(stdout)
		lines.Buffer(make([]byte, 1<<20), 16<<20)
		for lines.Scan() {
			var e event
			if json.Unmarshal(lines.Bytes(), &e) != nil {
				continue
			}
			if e.Event == "ready" {
				ready <- e
				continue
			}
			c.events <- e
		}
	}()
	limit := time.After(waitLimit)
	for {
		select {
		case e := <-ready:
			ch := &child{id: e.Node, gossip: e.Gossip, cmd: cmd, stdin: stdin, send: json.NewEncoder(stdin)}
			c.children[ch.id] = ch
			return ch, nil
		case e := <-c.events:
			c.apply(e)
		case <-limit:
			cmd.Process.Kill()
			return nil, errors.New("a process never became ready")
		}
	}
}

func (c *cluster) stop() {
	for _, ch := range c.children {
		ch.cmd.Process.Kill()
		ch.cmd.Wait()
	}
}

// reap waits for a process that was told to exit.
func (c *cluster) reap(ch *child) {
	ch.stdin.Close()
	ch.cmd.Wait()
	delete(c.children, ch.id)
	delete(c.views, ch.id)
}

func (c *cluster) apply(e event) {
	switch e.Event {
	case "view":
		c.views[e.Node] = e.Members
		for id, p := range e.Members {
			if phase.Phase(p) != phase.Draining {
				continue
			}
			if c.draining[id] == nil {
				c.draining[id] = make(map[string]int64)
			}
			if _, seen := c.draining[id][e.Node]; !seen {
				c.draining[id][e.Node] = e.At
			}
		}
	case "draining":
		c.started[e.Node] = e.At
	case "exited":
		c.exited[e.Node] = e
	case "audit":
		c.audits[e.Node] = e.Held
	case "stats":
		c.stats[e.Node] = e
	case "set":
		c.sets <- e
	}
}

// until reads events until done says so.
func (c *cluster) until(what string, limit time.Duration, done func() bool) error {
	deadline := time.After(limit)
	for !done() {
		select {
		case e := <-c.events:
			c.apply(e)
		case <-deadline:
			return fmt.Errorf("timed out after %s waiting for %s", limit, what)
		}
	}
	return nil
}

// agreed reports whether every process holds the same view of exactly the running children,
// all Serving.
func (c *cluster) agreed() bool {
	for id := range c.children {
		view := c.views[id]
		if len(view) != len(c.children) {
			return false
		}
		for member := range c.children {
			if p, ok := view[member]; !ok || phase.Phase(p) != phase.Serving {
				return false
			}
		}
	}
	return true
}

func (c *cluster) start(n int) error {
	first, err := c.spawn("")
	if err != nil {
		return err
	}
	for range n - 1 {
		if _, err := c.spawn(first.gossip); err != nil {
			return err
		}
	}
	return c.until("every process to agree on one view", waitLimit, c.agreed)
}

func (c *cluster) checkBoundary() error {
	for id, ch := range c.children {
		ch.tell(command{Cmd: "stats"})
		if err := c.until("stats", waitLimit, func() bool { _, ok := c.stats[id]; return ok }); err != nil {
			return err
		}
	}
	for id, e := range c.stats {
		if e.Stats.BadFrames+e.Stats.BadHandshakes+e.Stats.BadMeta+e.Stats.Oversize != 0 {
			return fmt.Errorf("%s refused traffic from honest peers: %+v", id, *e.Stats)
		}
	}
	return nil
}

func converge(o options) error {
	c, err := newCluster(o)
	if err != nil {
		return err
	}
	defer c.stop()
	began := time.Now()
	if err := c.start(o.nodes); err != nil {
		return err
	}
	fmt.Printf("converged: %d processes agree on one view, all Serving, %s after the first started\n", o.nodes, time.Since(began).Round(time.Millisecond))

	ids := slices.Sorted(maps.Keys(c.children))
	victim := c.children[ids[len(ids)-1]]
	killed := time.Now()
	if err := victim.cmd.Process.Kill(); err != nil {
		return err
	}
	victim.cmd.Wait()
	delete(c.children, victim.id)
	delete(c.views, victim.id)
	fmt.Printf("killed: %s with SIGKILL\n", victim.id)
	declared := make(map[string]time.Duration)
	if err := c.until("survivors to declare the killed process dead", waitLimit, func() bool {
		for id := range c.children {
			if _, listed := c.views[id][victim.id]; listed {
				continue
			}
			if _, ok := declared[id]; !ok {
				declared[id] = time.Since(killed)
			}
		}
		return len(declared) == len(c.children)
	}); err != nil {
		return err
	}
	for id, d := range declared {
		fmt.Printf("declared dead: by %s after %s\n", id, d.Round(time.Millisecond))
	}
	return c.checkBoundary()
}

func drain(o options) error {
	c, err := newCluster(o)
	if err != nil {
		return err
	}
	defer c.stop()
	if err := c.start(o.nodes); err != nil {
		return err
	}
	ids := slices.Sorted(maps.Keys(c.children))
	writer, victim := c.children[ids[0]], c.children[ids[len(ids)-1]]
	writer.tell(command{Cmd: "set", Keys: o.keys, Value: o.value})
	var set event
	if err := c.until("the writes", waitLimit, func() bool {
		select {
		case set = <-c.sets:
			return true
		default:
			return false
		}
	}); err != nil {
		return err
	}
	if set.Failed != 0 {
		return fmt.Errorf("%d of %d writes failed to reach %d nodes", set.Failed, o.keys, replicas)
	}
	fmt.Printf("wrote: %d keys of %d bytes, each held by %d nodes before the drain\n", o.keys, o.value, replicas)

	victim.tell(command{Cmd: "drain"})
	survivors := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return id == victim.id })
	if err := c.until("every peer to adopt the drain", waitLimit, func() bool {
		for _, id := range survivors {
			if _, seen := c.draining[victim.id][id]; !seen {
				return false
			}
		}
		return c.started[victim.id] != 0
	}); err != nil {
		return err
	}
	for _, id := range survivors {
		fmt.Printf("phase reached: %s adopted %s as Draining after %s\n", id, victim.id, time.Duration(c.draining[victim.id][id]-c.started[victim.id]).Round(time.Millisecond))
	}

	victim.tell(command{Cmd: "quiesce"})
	if err := c.until("the drain to exit", waitLimit, func() bool { _, ok := c.exited[victim.id]; return ok }); err != nil {
		return err
	}
	exit := c.exited[victim.id]
	fmt.Printf("exited: %s took %s from drain to exit: %s\n", victim.id, time.Duration(exit.At-c.started[victim.id]).Round(time.Millisecond), exit.Report)
	if !strings.HasPrefix(exit.Report, "err=<nil> relaxed=0 abandoned=0 writes=0") {
		return fmt.Errorf("the drain did not hand everything off: %s", exit.Report)
	}
	c.reap(victim)
	if err := c.until("survivors to drop the leaver", waitLimit, func() bool {
		for _, id := range survivors {
			if _, listed := c.views[id][victim.id]; listed {
				return false
			}
		}
		return true
	}); err != nil {
		return err
	}

	wanted := min(replicas, len(survivors))
	var copies []int
	audit := func() error {
		clear(c.audits)
		for _, id := range survivors {
			c.children[id].tell(command{Cmd: "audit", Keys: o.keys})
		}
		if err := c.until("audits", waitLimit, func() bool { return len(c.audits) == len(survivors) }); err != nil {
			return err
		}
		copies = make([]int, o.keys)
		for _, held := range c.audits {
			for _, i := range held {
				copies[i]++
			}
		}
		return nil
	}
	settle := time.Now().Add(waitLimit)
	for {
		if err := audit(); err != nil {
			return err
		}
		if slices.Min(copies) >= wanted || time.Now().After(settle) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Printf("audit: fewest copies of any key on the survivors is %d, wanted %d\n", slices.Min(copies), wanted)
	if slices.Min(copies) == 0 {
		return errors.New("a key has no holder")
	}
	if slices.Min(copies) < wanted {
		return errors.New("the survivors never reached R copies")
	}
	return c.checkBoundary()
}

// spread times a phase change reaching every peer. A trial drains one member and holds the
// gate shut, so the phase stays visible, times every observer's Node adopting it, and then
// lets the member exit and replaces it. That is one step of a rollout at full size.
func spread(o options) error {
	c, err := newCluster(o)
	if err != nil {
		return err
	}
	defer c.stop()
	if err := c.start(o.nodes); err != nil {
		return err
	}
	var (
		first, median, last, replaced, late []time.Duration
		seed                                = ""
		cpu, uptime                         time.Duration
		observers                           int
	)
	for trial := range o.trials {
		ids := slices.Sorted(maps.Keys(c.children))
		victim := c.children[ids[trial%len(ids)]]
		for _, id := range ids {
			if id != victim.id {
				seed = c.children[id].gossip
				break
			}
		}
		victim.tell(command{Cmd: "drain"})
		peers := len(ids) - 1
		if err := c.until("the phase to reach every peer", waitLimit, func() bool {
			seen := 0
			for observer := range c.draining[victim.id] {
				if observer != victim.id {
					seen++
				}
			}
			return seen == peers && c.started[victim.id] != 0
		}); err != nil {
			return err
		}
		var delays []time.Duration
		for observer, at := range c.draining[victim.id] {
			if observer != victim.id {
				delays = append(delays, time.Duration(at-c.started[victim.id]))
			}
		}
		slices.Sort(delays)
		observers += len(delays)
		for _, d := range delays {
			if d > lateAfter {
				late = append(late, d)
			}
		}
		first = append(first, delays[0])
		median = append(median, delays[len(delays)/2])
		last = append(last, delays[len(delays)-1])

		victim.tell(command{Cmd: "quiesce"})
		if err := c.until("the drain to exit", waitLimit, func() bool { _, ok := c.exited[victim.id]; return ok }); err != nil {
			return err
		}
		exit := c.exited[victim.id]
		cpu += exit.CPU
		uptime += exit.Uptime
		c.reap(victim)
		began := time.Now()
		if _, err := c.spawn(seed); err != nil {
			return err
		}
		if err := c.until("the replacement to converge", waitLimit, c.agreed); err != nil {
			return err
		}
		replaced = append(replaced, time.Since(began))
	}
	slices.Sort(replaced)
	slices.Sort(first)
	slices.Sort(median)
	slices.Sort(last)
	fmt.Printf("spread: nodes=%d gossip=%s trials=%d\n", o.nodes, o.gossip, o.trials)
	fmt.Printf("spread: first peer  p50=%s\n", percentile(first, 50))
	fmt.Printf("spread: median peer p50=%s\n", percentile(median, 50))
	fmt.Printf("spread: every peer  p50=%s p90=%s p99=%s max=%s min=%s\n", percentile(last, 50), percentile(last, 90), percentile(last, 99), last[len(last)-1].Round(time.Millisecond), last[0].Round(time.Millisecond))
	slices.Sort(late)
	fmt.Printf("spread: %d of %d observers took over %s, in %d of %d trials: %v\n", len(late), observers, lateAfter, countOver(last, lateAfter), o.trials, late)
	fmt.Printf("spread: every peer in gossip rounds p50=%.1f\n", float64(percentile(last, 50))/float64(o.gossip))
	fmt.Printf("spread: a replacement started and seen Serving by all p50=%s max=%s\n", percentile(replaced, 50), replaced[len(replaced)-1].Round(time.Millisecond))
	if uptime > 0 {
		fmt.Printf("spread: one process used %.1f%% of a core, so %d used about %.2f cores\n", 100*float64(cpu)/float64(uptime), o.nodes, float64(o.nodes)*float64(cpu)/float64(uptime))
	}
	if load, err := os.ReadFile("/proc/loadavg"); err == nil {
		fmt.Printf("spread: loadavg %s", load)
	}
	return c.checkBoundary()
}

func countOver(sorted []time.Duration, limit time.Duration) int {
	n := 0
	for _, d := range sorted {
		if d > limit {
			n++
		}
	}
	return n
}

func percentile(sorted []time.Duration, p int) time.Duration {
	return sorted[(len(sorted)-1)*p/100].Round(time.Millisecond)
}
