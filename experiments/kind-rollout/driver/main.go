// Command driver proves synccache on a real Deployment. It runs inside the cluster, so it reaches
// the Service and every pod the way a client would. It writes keys while kubectl rollout restart
// replaces every pod, then reads each key through the Service and through each pod.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type options struct {
	shape, commit, namespace, deployment, selector, service string

	pods, rounds, keys, fill, deletes, pairs, value    int
	writers, writeRate, readRate, deleteRate, pairRate int

	settle, idle, lead, rolloutLimit time.Duration
	pairGap                          time.Duration
	restart, podReads, expectLoss    bool
	tolerateUndonePairs              bool
}

func parse() options {
	var o options
	flag.StringVar(&o.shape, "shape", "", "name of this trial, for the report")
	flag.StringVar(&o.commit, "commit", "", "commit the pods run, for the report")
	flag.StringVar(&o.namespace, "namespace", "default", "namespace of the Deployment")
	flag.StringVar(&o.deployment, "deployment", "synccache", "Deployment to restart")
	flag.StringVar(&o.selector, "selector", "app=synccache", "label selector of its pods")
	flag.StringVar(&o.service, "service", "synccache:8080", "ClusterIP Service in front of them")
	flag.IntVar(&o.pods, "pods", 5, "replicas the Deployment runs")
	flag.IntVar(&o.rounds, "rounds", 10, "rollouts in a row")
	flag.IntVar(&o.keys, "keys", 500, "keys the writers cycle through")
	flag.IntVar(&o.fill, "fill", 500, "keys written once, before the first round, and never again")
	flag.IntVar(&o.deletes, "deletes", 50, "keys to delete during each round")
	flag.IntVar(&o.pairs, "pairs", 50, "keys to Set through one pod and Delete through another during each round")
	flag.IntVar(&o.pairRate, "pair-rate", 10, "pairs a second")
	flag.DurationVar(&o.pairGap, "pair-gap", 0, "how long a pair waits between its first write's answer and its second write")
	flag.IntVar(&o.value, "value", 64, "bytes in each value")
	flag.IntVar(&o.writers, "writers", 4, "concurrent writers")
	flag.IntVar(&o.writeRate, "write-rate", 100, "writes a second, across all writers")
	flag.IntVar(&o.readRate, "read-rate", 50, "background reads a second through the Service")
	flag.IntVar(&o.deleteRate, "delete-rate", 8, "deletes a second")
	flag.DurationVar(&o.settle, "settle", 45*time.Second, "how long a key may lag after a rollout")
	flag.DurationVar(&o.idle, "idle", 20*time.Second, "how long a round lasts with -restart=false")
	flag.DurationVar(&o.lead, "lead", 2*time.Second, "how long writers run before each restart")
	flag.DurationVar(&o.rolloutLimit, "rollout-limit", 5*time.Minute, "how long one rollout may take")
	flag.BoolVar(&o.restart, "restart", true, "run kubectl rollout restart, or just wait out -idle")
	flag.BoolVar(&o.podReads, "pod-reads", true, "read every key through every pod as well as the Service")
	flag.BoolVar(&o.expectLoss, "expect-loss", false, "pass only if keys are lost, to show this driver can see a loss")
	flag.BoolVar(&o.tolerateUndonePairs, "tolerate-undone-pairs", false, "count a pair whose second write lost and go on, where the design says some can")
	flag.Parse()
	return o
}

func main() {
	o := parse()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := newDriver(o)
	go d.pods.watch(ctx)
	if err := d.run(ctx); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
}

type route struct {
	name   string
	base   string
	client *http.Client
}

type driver struct {
	o       options
	pods    *fleet
	truth   *truth
	service route
	direct  *http.Client
	pad     string
	seq     atomic.Uint64
	rolling atomic.Bool
	reports []roundReport

	mu      sync.Mutex
	after   map[string]*tally
	during  map[string]*tally
	acked   int
	unacked map[string]int
	unread  map[string]int
	deleted int
	undone  int
	windows map[string][]time.Duration
}

func newDriver(o options) *driver {
	return &driver{
		o:     o,
		pods:  newFleet(o.namespace, o.selector),
		truth: newTruth(),
		service: route{
			name: "service",
			base: "http://" + o.service,
			// A Service picks a pod per connection, so a kept connection would pin every
			// request to one pod.
			client: &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}},
		},
		direct:  &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 32}},
		pad:     strings.Repeat("x", o.value),
		after:   make(map[string]*tally),
		during:  make(map[string]*tally),
		unacked: make(map[string]int),
		unread:  make(map[string]int),
		windows: make(map[string][]time.Duration),
	}
}

func (d *driver) podRoute(l life) route {
	return route{name: l.Name, base: "http://" + l.IP + ":8080", client: d.direct}
}

func (d *driver) randomPod() (route, bool) {
	ready := d.pods.serving()
	if len(ready) == 0 {
		return route{}, false
	}
	return d.podRoute(ready[rand.IntN(len(ready))]), true
}

func (d *driver) otherPod(than route) (route, bool) {
	ready := slices.DeleteFunc(d.pods.serving(), func(l life) bool { return l.Name == than.name })
	if len(ready) == 0 {
		return route{}, false
	}
	return d.podRoute(ready[rand.IntN(len(ready))]), true
}

type value struct {
	Seq uint64 `json:"seq"`
	Pad string `json:"pad,omitempty"`
}

func (r route) send(method, key string, body []byte) (status int, text string, err error) {
	req, err := http.NewRequest(method, r.base+"/keys/"+key, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(reply)), err
}

func (r route) read(key string) reply {
	status, body, err := r.send(http.MethodGet, key, nil)
	switch {
	case err != nil:
		return reply{fail: true, why: transportFailure(err)}
	case status == http.StatusNotFound:
		return reply{}
	case status != http.StatusOK:
		return reply{fail: true, why: fmt.Sprintf("%d %s", status, body)}
	}
	var v value
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		return reply{fail: true, why: err.Error()}
	}
	return reply{seq: v.Seq, hit: true}
}

// transportFailure names how a request died, without the address, so that failures can be
// counted by kind.
func transportFailure(err error) string {
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection reset"
	case errors.Is(err, io.EOF):
		return "connection closed"
	case errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
		return "timed out"
	}
	return "other: " + err.Error()
}

func (d *driver) writeFailed(status int, text string, err error) {
	reason := fmt.Sprintf("%d %s", status, text)
	if err != nil {
		reason = transportFailure(err)
	}
	d.mu.Lock()
	d.unacked[reason]++
	d.mu.Unlock()
}

// judged reads a key and notes why a read failed, by the window it failed in.
func (d *driver) judged(r route, p promise) answer {
	got := r.read(p.key)
	if got.fail {
		d.mu.Lock()
		d.unread[d.window()+": "+got.why]++
		d.mu.Unlock()
	}
	return p.judge(got)
}

func (d *driver) count(table map[string]*tally, kind string, a answer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := table[kind]
	if t == nil {
		t = new(tally)
		table[kind] = t
	}
	t[a]++
}

func (d *driver) window() string {
	if d.rolling.Load() {
		return "during a rollout"
	}
	return "between rollouts"
}

// readBack reads a key straight after its write came back acknowledged. A read through the
// Service may land on any pod. A write through a pod reads back through that pod and another.
func (d *driver) readBack(op string, took route, p promise) {
	window := d.window()
	if took.name == "service" {
		d.count(d.after, fmt.Sprintf("%s through the Service, read through the Service, %s", op, window), d.judged(took, p))
		return
	}
	d.count(d.after, fmt.Sprintf("%s through a pod, read through that pod, %s", op, window), d.judged(took, p))
	if other, ok := d.otherPod(took); ok {
		d.count(d.after, fmt.Sprintf("%s through a pod, read through another pod, %s", op, window), d.judged(other, p))
	}
}

func (d *driver) writeThrough(r route, key string, seq uint64) bool {
	body, _ := json.Marshal(value{Seq: seq, Pad: d.pad})
	status, text, err := r.send(http.MethodPut, key, body)
	if err != nil || status != http.StatusOK {
		d.writeFailed(status, text, err)
		return false
	}
	d.truth.acked(key, seq)
	d.mu.Lock()
	d.acked++
	d.mu.Unlock()
	return true
}

// writeAll writes keys before a round starts, when a write that fails has no rollout to blame,
// so a few tries are enough for each.
func (d *driver) writeAll(keys []string) error {
	for _, key := range keys {
		for attempt := 0; !d.writeThrough(d.service, key, d.seq.Add(1)); attempt++ {
			if attempt == 5 {
				return fmt.Errorf("could not write %s before a round", key)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return nil
}

func (d *driver) routeFor(step int) route {
	if step%2 == 0 {
		return d.service
	}
	if r, ok := d.randomPod(); ok {
		return r
	}
	return d.service
}

// writer owns its keys, so a key's seq only rises, and every write reads back at once.
func (d *driver) writer(ctx context.Context, keys []string) {
	tick := time.NewTicker(time.Second * time.Duration(d.o.writers) / time.Duration(d.o.writeRate))
	defer tick.Stop()
	for step := 0; ; step++ {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		key, r := keys[step%len(keys)], d.routeFor(step+step/len(keys))
		seq := d.seq.Add(1)
		if d.writeThrough(r, key, seq) {
			d.readBack("Set", r, promise{key: key, seq: seq})
		}
	}
}

// deleter removes doomed keys one at a time, and a Delete that failed goes round again.
func (d *driver) deleter(ctx context.Context, doomed []string) {
	tick := time.NewTicker(time.Second / time.Duration(d.o.deleteRate))
	defer tick.Stop()
	for step := 0; len(doomed) > 0; step++ {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		key := doomed[0]
		doomed = doomed[1:]
		r := d.routeFor(step)
		d.truth.deleting(key)
		status, text, err := r.send(http.MethodDelete, key, nil)
		if err != nil || status != http.StatusOK {
			d.writeFailed(status, "delete: "+text, err)
			d.mu.Lock()
			d.undone++
			d.mu.Unlock()
			doomed = append(doomed, key)
			continue
		}
		d.truth.deleted(key)
		d.mu.Lock()
		d.deleted++
		d.mu.Unlock()
		d.readBack("Delete", r, promise{key: key, deleted: true})
	}
}

// pairer runs one pair on each key in turn, through two different pods.
func (d *driver) pairer(ctx context.Context, keys []string, pair func(first, second route, key string)) {
	tick := time.NewTicker(time.Second / time.Duration(d.o.pairRate))
	defer tick.Stop()
	for _, key := range keys {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		if first, ok := d.randomPod(); ok {
			if second, ok := d.otherPod(first); ok {
				pair(first, second, key)
			}
		}
	}
}

// setThenDelete writes a key through one pod and deletes it through another as soon as the Set
// returns, then reads it through every pod. The Delete came second, so it must win, and a key
// that still reads as a value once it settles is a Delete that lost. Both stamps fall between
// sending the Set and the Delete's answer, so that window is the most they can be apart. On a
// shared clock a Delete can lose only if the two stamps share a millisecond.
func (d *driver) setThenDelete(first, second route, key string) {
	body, _ := json.Marshal(value{Seq: d.seq.Add(1), Pad: d.pad})
	sent := time.Now()
	status, text, err := first.send(http.MethodPut, key, body)
	if err != nil || status != http.StatusOK {
		d.writeFailed(status, text, err)
		return
	}
	time.Sleep(d.o.pairGap)
	status, text, err = second.send(http.MethodDelete, key, nil)
	window := time.Since(sent)
	if err != nil || status != http.StatusOK {
		d.writeFailed(status, "delete: "+text, err)
		return
	}
	d.truth.deleted(key)
	d.recordPair(setThenDelete, window, promise{key: key, deleted: true})
}

// deleteThenSet deletes a key that holds a value through one pod and sets it through another as
// soon as the Delete returns. The design lets that Set lose when the two stamps share a
// millisecond, and it then reads as a miss everywhere, so these keys are counted apart.
func (d *driver) deleteThenSet(first, second route, key string) {
	seq := d.seq.Add(1)
	body, _ := json.Marshal(value{Seq: seq, Pad: d.pad})
	d.truth.deleting(key)
	sent := time.Now()
	status, text, err := first.send(http.MethodDelete, key, nil)
	if err != nil || status != http.StatusOK {
		d.writeFailed(status, "delete: "+text, err)
		return
	}
	time.Sleep(d.o.pairGap)
	status, text, err = second.send(http.MethodPut, key, body)
	window := time.Since(sent)
	if err != nil || status != http.StatusOK {
		d.writeFailed(status, text, err)
		return
	}
	d.truth.acked(key, seq)
	d.recordPair(deleteThenSet, window, promise{key: key, seq: seq})
}

func (d *driver) recordPair(kind string, window time.Duration, p promise) {
	d.mu.Lock()
	d.windows[kind] = append(d.windows[kind], window)
	d.mu.Unlock()
	label := kind + " through two pods, read through every pod, " + d.window()
	for _, l := range d.pods.serving() {
		d.count(d.after, label, d.judged(d.podRoute(l), p))
	}
}

func (d *driver) reader(ctx context.Context, keys []string) {
	tick := time.NewTicker(time.Second / time.Duration(d.o.readRate))
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		key := keys[rand.IntN(len(keys))]
		if p, ok := d.truth.of(key); ok {
			d.count(d.during, d.window(), d.judged(d.service, p))
		}
	}
}

func keyNames(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = prefix + strconv.Itoa(i)
	}
	return keys
}

// fillKeys writes keys through pods at the rate they accept them. Every key must end
// acknowledged, or the round would test less than it says.
func (d *driver) fillKeys(ctx context.Context, keys []string) error {
	jobs := make(chan string)
	var workers sync.WaitGroup
	var failed atomic.Int64
	for range 16 {
		workers.Go(func() {
			for key := range jobs {
				for attempt := 0; ; attempt++ {
					r, ok := d.randomPod()
					if ok && d.writeThrough(r, key, d.seq.Add(1)) {
						break
					}
					if attempt == 20 {
						failed.Add(1)
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
			}
		})
	}
	for _, key := range keys {
		jobs <- key
	}
	close(jobs)
	workers.Wait()
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%d keys never came back acknowledged", n)
	}
	return ctx.Err()
}

func (d *driver) statsOf(l life) (map[string]any, error) {
	resp, err := d.direct.Get("http://" + l.IP + ":8080/stats")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var s map[string]any
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

// converged waits for every pod to count the same members, so a round starts from one cluster.
func (d *driver) converged(ctx context.Context) error {
	limit := time.Now().Add(90 * time.Second)
	for {
		ready, members := d.pods.serving(), 0
		for _, l := range ready {
			if s, err := d.statsOf(l); err == nil {
				if n, _ := s["Members"].(float64); int(n) == d.o.pods {
					members++
				}
			}
		}
		if len(ready) == d.o.pods && members == d.o.pods {
			return nil
		}
		if time.Now().After(limit) {
			return fmt.Errorf("%d of %d pods ready and %d count %d members", len(ready), d.o.pods, members, d.o.pods)
		}
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (d *driver) heldBy(l life) (float64, error) {
	s, err := d.statsOf(l)
	if err != nil {
		return 0, err
	}
	tables, _ := s["TableBytes"].(map[string]any)
	held, _ := tables["demo"].(float64)
	return held, nil
}

// printHeld shows what each pod charges for the demo table, which is the size a drain and a sync
// have to move.
func (d *driver) printHeld(round int) {
	for _, l := range d.pods.serving() {
		held, err := d.heldBy(l)
		fmt.Printf("held round=%d pod=%s bytes=%.0f err=%v\n", round, l.Name, held, err)
	}
}

// emptyCluster refuses to start on pods that already hold data. The pods of an earlier trial
// hand their keys to any new pod that shares their label, and the keys then ride along unseen.
func (d *driver) emptyCluster() error {
	for _, l := range d.pods.serving() {
		held, err := d.heldBy(l)
		if err != nil {
			return err
		}
		if held != 0 {
			return fmt.Errorf("%s already charges %.0f bytes, so this trial would not start from nothing", l.Name, held)
		}
	}
	return nil
}

func (d *driver) complaints() []string {
	var out []string
	for _, l := range d.pods.serving() {
		s, err := d.statsOf(l)
		if err != nil {
			out = append(out, fmt.Sprintf("%s has no stats: %v", l.Name, err))
			continue
		}
		for _, field := range []string{"BadFrames", "BadMeta", "Oversize", "StampsRefused", "WritesNever"} {
			if n, _ := s[field].(float64); n != 0 {
				out = append(out, fmt.Sprintf("%s has %s=%v", l.Name, field, n))
			}
		}
		if n, _ := s["Members"].(float64); int(n) != d.o.pods {
			out = append(out, fmt.Sprintf("%s counts %v members", l.Name, n))
		}
	}
	return out
}

// verification is what reading every key found: the first pass, straight after the rollout,
// and the last, once settle ended or every key was correct on every route.
type verification struct {
	first, final *sheet
	took         time.Duration
	lagged       []string
}

func (d *driver) routes() []route {
	routes := []route{d.service}
	if d.o.podReads {
		for _, l := range d.pods.serving() {
			routes = append(routes, d.podRoute(l))
		}
	}
	return routes
}

func routeNames(routes []route) []string {
	names := make([]string, len(routes))
	for i, r := range routes {
		names[i] = r.name
	}
	return names
}

func (d *driver) sweep(s *sheet, routes []route, promises []promise) {
	type job struct {
		p promise
		i int
	}
	jobs := make(chan job)
	var workers sync.WaitGroup
	var mu sync.Mutex
	for range 16 {
		workers.Go(func() {
			for j := range jobs {
				a := j.p.judge(routes[j.i].read(j.p.key))
				mu.Lock()
				s.answers[j.p][j.i] = a
				mu.Unlock()
			}
		})
	}
	for _, p := range promises {
		for i := range routes {
			jobs <- job{p, i}
		}
	}
	close(jobs)
	workers.Wait()
}

func (d *driver) verify(ctx context.Context) verification {
	routes, promises := d.routes(), d.truth.all()
	v := verification{final: newSheet(routeNames(routes), promises)}
	began := time.Now()
	pending := promises
	for pass := 0; ; pass++ {
		d.sweep(v.final, routes, pending)
		if pass == 0 {
			v.first = newSheet(v.final.routes, nil)
			for p, row := range v.final.answers {
				v.first.answers[p] = slices.Clone(row)
			}
			for _, p := range v.final.unsettled() {
				v.lagged = append(v.lagged, describe(p, v.final))
			}
			slices.Sort(v.lagged)
		}
		pending = v.final.unsettled()
		v.took = time.Since(began)
		if len(pending) == 0 || v.took > d.o.settle || ctx.Err() != nil {
			return v
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func describe(p promise, s *sheet) string {
	parts := make([]string, len(s.routes))
	for i, route := range s.routes {
		parts[i] = route + "=" + s.answers[p][i].String()
	}
	kind := "live"
	if p.deleted {
		kind = "deleted"
	}
	return fmt.Sprintf("%s %s seq=%d %s", kind, p.key, p.seq, strings.Join(parts, " "))
}

func isService(route string) bool { return route == "service" }
func isPod(route string) bool     { return route != "service" }

type roundReport struct {
	Round           int
	Rollout         time.Duration
	Drained         time.Duration
	Replaced        int
	Acked           int
	Unacked         int
	DeletesAcked    int
	DeletesRetried  int
	KeysWrittenOnce int
	Keys            int
	DeletedKeys     int
	FirstService    summary
	FirstPods       summary
	FinalService    summary
	FinalPods       summary
	Lagged          int
	Settle          time.Duration
	Lost            int
	Resurrected     int
	PairsUndone     int
	SetsBeaten      int
	Dirty           int
	NoExitLine      int
	Restarts        int
	Overlap         overlap
	Path            criticalPath
	LoadBefore      string
	LoadAfter       string
	BusyCPUs        float64
	Problems        []string
	Pods            []life `json:"-"`
	began           time.Time
}

func (r *roundReport) passed() bool {
	return r.Lost == 0 && r.Resurrected == 0 && r.Dirty == 0 && r.Restarts == 0 && len(r.Problems) == 0 &&
		r.FinalService.clean() && r.FinalPods.clean()
}

func (d *driver) round(ctx context.Context, n int) (*roundReport, error) {
	doomed := keyNames(fmt.Sprintf("d%d-", n), d.o.deletes)
	setThenDeleteKeys := keyNames(fmt.Sprintf("%s%d-", pairPrefix, n), d.o.pairs)
	deleteThenSetKeys := keyNames(fmt.Sprintf("%s%d-", reversePrefix, n), d.o.pairs)
	if err := d.writeAll(slices.Concat(doomed, deleteThenSetKeys)); err != nil {
		return nil, err
	}
	d.mu.Lock()
	ackedBefore, deletedBefore, undoneBefore := d.acked, d.deleted, d.undone
	unackedBefore := total(d.unacked)
	d.mu.Unlock()

	d.printHeld(n)
	old := d.pods.alive()
	keys := keyNames("k", d.o.keys)
	load := sampleLoad()
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	per := len(keys) / d.o.writers
	for w := range d.o.writers {
		slice := keys[w*per : (w+1)*per]
		workers.Go(func() { d.writer(work, slice) })
	}
	workers.Go(func() { d.reader(work, keys) })
	time.Sleep(d.o.lead)

	began := time.Now()
	r := &roundReport{Round: n, began: began, LoadBefore: load.avg}
	workers.Go(func() { d.deleter(work, doomed) })
	workers.Go(func() { d.pairer(work, setThenDeleteKeys, d.setThenDelete) })
	workers.Go(func() { d.pairer(work, deleteThenSetKeys, d.deleteThenSet) })
	if d.o.restart {
		d.rolling.Store(true)
		if out, err := d.pods.kubectl(ctx, "rollout", "restart", "deployment/"+d.o.deployment).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("rollout restart: %v: %s", err, out)
		}
		timeout := "--timeout=" + d.o.rolloutLimit.String()
		if out, err := d.pods.kubectl(ctx, "rollout", "status", "deployment/"+d.o.deployment, timeout).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("rollout status: %v: %s", err, out)
		}
		r.Rollout = time.Since(began)
		rolled := began.Add(r.Rollout)
		fresh := slices.DeleteFunc(d.pods.snapshot(), func(l life) bool { return l.Created.Before(began) })
		r.Path = walkPath(fresh, began, rolled)
		if err := d.pods.await(ctx, 45*time.Second, oldPodsReported(old)); err != nil {
			r.Problems = append(r.Problems, "an old pod outlasted the wait")
		}
		r.Drained = time.Since(began)
		d.rolling.Store(false)
	} else {
		time.Sleep(d.o.idle)
	}
	cancel()
	workers.Wait()

	r.LoadAfter = readLoadavg()
	r.BusyCPUs = load.busy()
	if d.o.restart {
		if err := d.converged(ctx); err != nil {
			r.Problems = append(r.Problems, err.Error())
		}
	}
	v := d.verify(ctx)
	r.fill(d, v, old, began)
	d.mu.Lock()
	r.Acked, r.DeletesAcked, r.DeletesRetried = d.acked-ackedBefore, d.deleted-deletedBefore, d.undone-undoneBefore
	r.Unacked = total(d.unacked) - unackedBefore
	d.mu.Unlock()
	r.Problems = append(r.Problems, d.complaints()...)
	if lagged := v.lagged; len(lagged) > 0 {
		for _, line := range lagged[:min(len(lagged), 25)] {
			fmt.Printf("lagged round=%d %s\n", n, line)
		}
	}
	return r, nil
}

// oldPodsReported holds once every old pod has gone and its exit line had time to arrive.
func oldPodsReported(old []life) func([]life) bool {
	return func(lives []life) bool {
		return !slices.ContainsFunc(lives, func(l life) bool {
			wasOld := slices.ContainsFunc(old, func(o life) bool { return o.Name == l.Name })
			waiting := l.Gone.IsZero() || (l.Exit == nil && time.Since(l.Gone) < 3*time.Second)
			return wasOld && waiting
		})
	}
}

func total(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func (r *roundReport) fill(d *driver, v verification, old []life, began time.Time) {
	r.FirstService, r.FirstPods = v.first.summarize(isService), v.first.summarize(isPod)
	r.FinalService, r.FinalPods = v.final.summarize(isService), v.final.summarize(isPod)
	r.Lagged, r.Settle = len(v.lagged), v.took
	lost, resurrected := v.final.lost()
	r.PairsUndone, r.SetsBeaten = countPrefix(resurrected, pairPrefix), countPrefix(lost, reversePrefix)
	for _, p := range slices.Concat(lost, resurrected) {
		label := "LOST"
		switch {
		case strings.HasPrefix(p.key, pairPrefix):
			label = "UNDONE"
		case strings.HasPrefix(p.key, reversePrefix):
			label = "BEATEN"
		}
		fmt.Printf("%s round=%d %s\n", label, r.Round, describe(p, v.final))
	}
	if d.o.tolerateUndonePairs {
		drop := func(prefix string) func(promise) bool {
			return func(p promise) bool {
				if !strings.HasPrefix(p.key, prefix) {
					return false
				}
				delete(v.first.answers, p)
				delete(v.final.answers, p)
				d.truth.deleting(p.key)
				return true
			}
		}
		resurrected = slices.DeleteFunc(resurrected, drop(pairPrefix))
		lost = slices.DeleteFunc(lost, drop(reversePrefix))
		r.FirstService, r.FirstPods = v.first.summarize(isService), v.first.summarize(isPod)
		r.FinalService, r.FinalPods = v.final.summarize(isService), v.final.summarize(isPod)
	}
	r.Lost, r.Resurrected = len(lost), len(resurrected)
	for p := range v.final.answers {
		switch {
		case p.deleted:
			r.DeletedKeys++
		case isWrittenOnce(p.key):
			r.KeysWrittenOnce++
		default:
			r.Keys++
		}
	}
	r.Pods = slices.DeleteFunc(d.pods.snapshot(), func(l life) bool {
		return l.Created.Before(began) && !slices.ContainsFunc(old, func(o life) bool { return o.Name == l.Name })
	})
	for _, l := range r.Pods {
		r.Restarts += l.Restarts
		if l.Deleting.IsZero() {
			continue
		}
		r.Replaced++
		switch {
		case l.Exit == nil:
			r.NoExitLine++
			r.Dirty++
		case !l.Exit.clean():
			r.Dirty++
			fmt.Printf("dirty round=%d pod=%s %+v\n", r.Round, l.Name, *l.Exit)
		}
	}
	if d.o.restart {
		r.Overlap = measureOverlap(r.Pods)
	}
}

func (d *driver) run(ctx context.Context) error {
	fmt.Printf("trial shape=%s commit=%s pods=%d rounds=%d keys=%d fill=%d deletes=%d pairs=%d pair-rate=%d pair-gap=%s tolerate-undone-pairs=%v value=%d writers=%d write-rate=%d read-rate=%d settle=%s restart=%v pod-reads=%v expect-loss=%v cpus=%d load=%q\n",
		d.o.shape, d.o.commit, d.o.pods, d.o.rounds, d.o.keys, d.o.fill, d.o.deletes, d.o.pairs, d.o.pairRate, d.o.pairGap, d.o.tolerateUndonePairs, d.o.value, d.o.writers, d.o.writeRate, d.o.readRate, d.o.settle, d.o.restart, d.o.podReads, d.o.expectLoss, runtime.NumCPU(), readLoadavg())
	if err := d.pods.await(ctx, 120*time.Second, func([]life) bool { return len(d.pods.serving()) == d.o.pods }); err != nil {
		return fmt.Errorf("pods never became ready: %w", err)
	}
	if err := d.converged(ctx); err != nil {
		return err
	}
	if err := d.emptyCluster(); err != nil {
		return err
	}
	for _, l := range d.pods.serving()[:1] {
		fmt.Printf("image %s\n", l.Image)
	}
	if err := d.writeAll(keyNames("k", d.o.keys)); err != nil {
		return err
	}
	if d.o.fill > 0 {
		began := time.Now()
		if err := d.fillKeys(ctx, keyNames(writtenOncePrefix, d.o.fill)); err != nil {
			return err
		}
		fmt.Printf("filled keys=%d took=%s\n", d.o.fill, time.Since(began).Round(time.Millisecond))
	}
	failed := false
	for n := 1; n <= d.o.rounds && !failed; n++ {
		r, err := d.round(ctx, n)
		if err != nil {
			d.conclude()
			return err
		}
		d.reports = append(d.reports, *r)
		line, _ := json.Marshal(r)
		fmt.Printf("round %s\n", line)
		for _, l := range r.Pods {
			fmt.Println(timeline(l, n))
		}
		failed = !r.passed()
	}
	d.conclude()
	lost := 0
	for _, r := range d.reports {
		lost += r.Lost
	}
	switch {
	case d.o.expectLoss && lost == 0:
		return errors.New("this run was meant to lose keys and lost none, so the driver cannot see a loss")
	case d.o.expectLoss:
		fmt.Printf("as expected, this run lost %d keys\n", lost)
		return nil
	case failed:
		return errors.New("a round failed, so this run stops here with the state it found")
	}
	fmt.Printf("every round kept every acknowledged key\n")
	return nil
}
