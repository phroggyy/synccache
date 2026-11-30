package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	readyLimit = 60 * time.Second
	// settle outlasts one anti-entropy pass, which is what repairs a replica that missed a
	// write: a new owner can pull a shard just before a write reaches it.
	settle = 45 * time.Second
)

type rolloutOptions struct {
	nodes, rounds, generations, replicas, writeAcks, surge int
	keys, writers, rate, value, basePort                   int
	overlap, secret                                        bool
}

type pod struct {
	name   string
	gossip string
	http   string
	cmd    *exec.Cmd
	exit   chan exitLine
}

type fleet struct {
	serveArgs []string
	nextPort  int
	serial    int
	client    *http.Client

	mu   sync.Mutex
	pods []*pod
}

func newFleet(basePort int, serveArgs ...string) *fleet {
	return &fleet{
		serveArgs: serveArgs,
		nextPort:  basePort,
		client: &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 64},
		},
	}
}

func (f *fleet) seeds() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	seeds := make([]string, len(f.pods))
	for i, p := range f.pods {
		seeds[i] = p.gossip
	}
	return seeds
}

func (f *fleet) live() []*pod {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.pods)
}

func (f *fleet) spawn() (*pod, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	f.serial++
	port := f.nextPort
	f.nextPort += 3
	p := &pod{
		name:   "pod-" + strconv.Itoa(f.serial),
		gossip: "127.0.0.1:" + strconv.Itoa(port),
		http:   "127.0.0.1:" + strconv.Itoa(port+2),
		exit:   make(chan exitLine, 1),
	}
	args := append([]string{
		"serve", "-name=" + p.name, "-bind=127.0.0.1", "-advertise=127.0.0.1",
		"-gossip-port=" + strconv.Itoa(port), "-data-port=" + strconv.Itoa(port+1), "-http=" + p.http,
	}, f.serveArgs...)
	if seeds := f.seeds(); len(seeds) > 0 {
		args = append(args, "-peers="+strings.Join(seeds, ","))
	}
	p.cmd = exec.Command(self, args...)
	p.cmd.Stderr = os.Stderr
	out, err := p.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := p.cmd.Start(); err != nil {
		return nil, err
	}
	go func() {
		lines := bufio.NewScanner(out)
		for lines.Scan() {
			var e exitLine
			if json.Unmarshal(lines.Bytes(), &e) == nil && e.Event == "exited" {
				p.exit <- e
			}
		}
		p.cmd.Wait()
		close(p.exit)
	}()
	f.mu.Lock()
	f.pods = append(f.pods, p)
	f.mu.Unlock()
	return p, nil
}

func (f *fleet) ready(p *pod) error {
	limit := time.Now().Add(readyLimit)
	for time.Now().Before(limit) {
		resp, err := f.client.Get("http://" + p.http + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("%s never became ready", p.name)
}

func (f *fleet) retire(p *pod) error {
	f.mu.Lock()
	f.pods = slices.DeleteFunc(f.pods, func(o *pod) bool { return o == p })
	f.mu.Unlock()
	return p.cmd.Process.Signal(syscall.SIGTERM)
}

func (f *fleet) kill() {
	for _, p := range f.live() {
		p.cmd.Process.Kill()
	}
}

type drainResult struct {
	pod  string
	line exitLine
	ok   bool
}

func (r drainResult) String() string {
	if !r.ok {
		return r.pod + " died without a report"
	}
	return fmt.Sprintf("%s took %s, relaxed=%d abandoned=%d writes=%d err=%q", r.pod, r.line.Took, r.line.Relaxed, r.line.Abandoned, r.line.Writes, r.line.Err)
}

func (r drainResult) clean() bool {
	return r.ok && r.line.Relaxed == 0 && r.line.Abandoned == 0 && r.line.Writes == 0 && r.line.Err == ""
}

type tally struct {
	mu                sync.Mutex
	acked             map[string]uint64
	writes, failures  atomic.Uint64
	refused           atomic.Uint64
	failuresByMessage sync.Map
}

func (t *tally) ack(key string, seq uint64) {
	t.mu.Lock()
	t.acked[key] = max(t.acked[key], seq)
	t.mu.Unlock()
	t.writes.Add(1)
}

func (t *tally) fail(reason string) {
	t.failures.Add(1)
	n, _ := t.failuresByMessage.LoadOrStore(reason, new(atomic.Uint64))
	n.(*atomic.Uint64).Add(1)
}

func (t *tally) reasons() string {
	var out []string
	t.failuresByMessage.Range(func(k, v any) bool {
		out = append(out, fmt.Sprintf("%d x %s", v.(*atomic.Uint64).Load(), k))
		return true
	})
	slices.Sort(out)
	return strings.Join(out, "; ")
}

func (f *fleet) write(t *tally, key string, seq uint64, pad string) {
	live := f.live()
	if len(live) == 0 {
		t.fail("no pod")
		return
	}
	p := live[mathrand.IntN(len(live))]
	body, _ := json.Marshal(Value{Seq: seq, Pad: pad})
	req, _ := http.NewRequest(http.MethodPut, "http://"+p.http+"/keys/"+key, bytes.NewReader(body))
	resp, err := f.client.Do(req)
	if err != nil {
		t.fail("the pod hung up")
		return
	}
	reply, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.ack(key, seq)
		return
	}
	t.fail(strings.TrimSpace(string(reply)))
}

// startWriters writes until stop, across every phase of every pod. Each key has one writer, so
// a key's seq only rises.
func (f *fleet) startWriters(ctx context.Context, o rolloutOptions, t *tally) *sync.WaitGroup {
	var writers sync.WaitGroup
	pad := strings.Repeat("x", o.value)
	per := o.keys / o.writers
	gap := time.Second * time.Duration(o.writers) / time.Duration(o.rate)
	for w := range o.writers {
		writers.Go(func() {
			tick := time.NewTicker(gap)
			defer tick.Stop()
			for seq := uint64(1); ; seq++ {
				select {
				case <-tick.C:
				case <-ctx.Done():
					return
				}
				key := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(int(seq)%per)
				f.write(t, key, seq, pad)
			}
		})
	}
	return &writers
}

// checked is what reading every acknowledged key found. Lost counts keys no pod could return at
// their acked seq, and behind counts reads of keys some pod still has. Both must end at zero.
type checked struct {
	lost, behind int
	// lagged counts keys some pod had not caught up on at the first pass, took is how long the
	// last of them needed, and first shows what each pod answered at that first pass.
	lagged int
	took   time.Duration
	first  []string
}

// check reads every acknowledged key through every live pod. A key must come back at its acked
// seq or a newer one. A replica that missed a write serves an older value until anti-entropy
// repairs it, and at R=1 a key can wait for a release or a flush, so a key that lags is read
// again until settle ends, and only then does it count.
func (f *fleet) check(t *tally) (c checked, err error) {
	pods := f.live()
	began := time.Now()
	pending := make(map[string]uint64, len(t.acked))
	for k, seq := range t.acked {
		pending[k] = seq
	}
	for pass := 0; ; pass++ {
		c.lost, c.behind = 0, 0
		for key, seq := range pending {
			answers, current := make([]string, 0, len(pods)), 0
			for _, p := range pods {
				got, ok, err := f.read(p, key)
				if err != nil {
					return c, err
				}
				if ok && got >= seq {
					current++
				}
				answers = append(answers, fmt.Sprintf("%s=%d/%v", p.name, got, ok))
			}
			switch current {
			case len(pods):
				delete(pending, key)
			case 0:
				c.lost++
			default:
				c.behind += len(pods) - current
			}
			if pass == 0 && current < len(pods) {
				c.first = append(c.first, fmt.Sprintf("%s acked=%d %s", key, seq, strings.Join(answers, " ")))
			}
		}
		if pass == 0 {
			c.lagged = len(pending)
		}
		c.took = time.Since(began)
		if len(pending) == 0 || c.took > settle {
			return c, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (f *fleet) read(p *pod, key string) (seq uint64, ok bool, err error) {
	resp, err := f.client.Get("http://" + p.http + "/keys/" + key)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		io.Copy(io.Discard, resp.Body)
		return 0, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 0, false, fmt.Errorf("read of %s through %s: %s", key, p.name, resp.Status)
	}
	var v Value
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return 0, false, err
	}
	return v.Seq, true, nil
}

func (f *fleet) stats(p *pod) (map[string]any, error) {
	resp, err := f.client.Get("http://" + p.http + "/stats")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var s map[string]any
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

func (f *fleet) noneRefusedHonestTraffic() error {
	for _, p := range f.live() {
		s, err := f.stats(p)
		if err != nil {
			return err
		}
		for _, field := range []string{"BadFrames", "BadMeta", "Oversize", "StampsRefused", "WritesNever"} {
			if n, _ := s[field].(float64); n != 0 {
				return fmt.Errorf("%s has %s=%v", p.name, field, n)
			}
		}
	}
	return nil
}

func secretArgs(secret bool) []string {
	if !secret {
		return nil
	}
	key := make([]byte, 32)
	rand.Read(key)
	return []string{"-secret=" + hex.EncodeToString(key)}
}

func rollout(args []string) error {
	var o rolloutOptions
	fs := flag.NewFlagSet("rollout", flag.ExitOnError)
	fs.IntVar(&o.nodes, "nodes", 5, "processes in the cluster")
	fs.IntVar(&o.rounds, "rounds", 3, "separate clusters to replace")
	fs.IntVar(&o.generations, "generations", 2, "times to replace every process of a cluster")
	fs.IntVar(&o.replicas, "replicas", 2, "R")
	fs.IntVar(&o.writeAcks, "write-acks", 0, "WriteAcks")
	fs.IntVar(&o.surge, "surge", 1, "new processes per wave, as maxSurge")
	fs.IntVar(&o.keys, "keys", 2000, "keys the writers cycle through")
	fs.IntVar(&o.writers, "writers", 4, "concurrent writers")
	fs.IntVar(&o.rate, "rate", 400, "writes a second, across all writers")
	fs.IntVar(&o.value, "value", 64, "bytes in each value")
	fs.IntVar(&o.basePort, "base-port", 21000, "first port to use")
	fs.BoolVar(&o.overlap, "overlap", false, "start each wave without waiting for the last to exit, so drains overlap")
	fs.BoolVar(&o.secret, "secret", false, "run the cluster with a SecretKey")
	if err := fs.Parse(args); err != nil {
		return err
	}
	failed := 0
	for round := 1; round <= o.rounds; round++ {
		if err := oneRollout(o, round); err != nil {
			fmt.Printf("rollout: round=%d FAILED: %v\n", round, err)
			failed++
		}
		o.basePort += 3 * (o.nodes + o.nodes*o.generations + 2)
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d rounds failed", failed, o.rounds)
	}
	fmt.Printf("rollout: all %d rounds kept every acknowledged key\n", o.rounds)
	return nil
}

func oneRollout(o rolloutOptions, round int) error {
	began := time.Now()
	serveArgs := append([]string{"-replicas=" + strconv.Itoa(o.replicas), "-write-acks=" + strconv.Itoa(o.writeAcks)}, secretArgs(o.secret)...)
	f := newFleet(o.basePort, serveArgs...)
	defer f.kill()
	for range o.nodes {
		p, err := f.spawn()
		if err != nil {
			return err
		}
		if err := f.ready(p); err != nil {
			return err
		}
	}

	t := &tally{acked: make(map[string]uint64)}
	stop, cancel := context.WithCancel(context.Background())
	defer cancel()
	writers := f.startWriters(stop, o, t)
	time.Sleep(time.Second)

	var (
		drains sync.WaitGroup
		mu     sync.Mutex
		ended  []drainResult
	)
	drain := func(p *pod) {
		drains.Go(func() {
			line, ok := <-p.exit
			mu.Lock()
			ended = append(ended, drainResult{p.name, line, ok})
			mu.Unlock()
		})
	}
	for range o.generations {
		old := f.live()
		for start := 0; start < len(old); start += o.surge {
			wave := old[start:min(start+o.surge, len(old))]
			for range wave {
				p, err := f.spawn()
				if err != nil {
					return err
				}
				if err := f.ready(p); err != nil {
					return err
				}
			}
			for _, p := range wave {
				if err := f.retire(p); err != nil {
					return err
				}
				drain(p)
			}
			if !o.overlap {
				drains.Wait()
			}
		}
	}
	drains.Wait()
	cancel()
	writers.Wait()

	found, err := f.check(t)
	if err != nil {
		return err
	}
	dirty := slices.DeleteFunc(slices.Clone(ended), drainResult.clean)
	fmt.Printf("rollout: round=%d nodes=%d R=%d acks=%d surge=%d overlap=%v replaced=%d keys=%d acked=%d failed=%d lost=%d behind=%d lagged=%d converged=%s dirty=%d took=%s\n",
		round, o.nodes, o.replicas, o.writeAcks, o.surge, o.overlap, len(ended), len(t.acked), t.writes.Load(), t.failures.Load(),
		found.lost, found.behind, found.lagged, found.took.Round(time.Millisecond), len(dirty), time.Since(began).Round(time.Millisecond))
	for _, line := range found.first {
		fmt.Printf("rollout: round=%d lagged: %s\n", round, line)
	}
	if reasons := t.reasons(); reasons != "" {
		fmt.Printf("rollout: round=%d unacknowledged writes: %s\n", round, reasons)
	}
	for _, r := range ended {
		fmt.Printf("rollout: round=%d drain: %s\n", round, r)
	}
	if err := f.noneRefusedHonestTraffic(); err != nil {
		return err
	}
	if t.writes.Load() == 0 {
		return errors.New("no write was acknowledged, so this run proves nothing")
	}
	if found.lost+found.behind > 0 {
		return fmt.Errorf("%d keys lost and %d reads still behind after %s", found.lost, found.behind, found.took.Round(time.Millisecond))
	}
	if len(dirty) > 0 {
		return fmt.Errorf("%d of %d drains left something behind", len(dirty), len(ended))
	}
	return nil
}
