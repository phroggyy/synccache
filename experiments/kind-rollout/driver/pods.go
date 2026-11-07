package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

// life is one pod's timeline, stamped when the watch delivered each change, because the API's
// own timestamps stop at whole seconds.
type life struct {
	Name, Node, IP, Image                   string
	Created, Running, Ready, Deleting, Gone time.Time
	Restarts                                int
	Opened, Serving                         time.Duration
	Exit                                    *exitLine
	logged                                  bool
}

// exitLine matches what synccache-demo serve prints.
type exitLine struct {
	Event     string `json:"event"`
	Took      string `json:"took"`
	Gate      string `json:"gate"`
	Quiesce   string `json:"quiesce"`
	Relaxed   int    `json:"relaxed"`
	Abandoned int    `json:"abandoned"`
	Writes    int    `json:"writes"`
	Err       string `json:"err,omitempty"`
}

func (e *exitLine) clean() bool {
	return e != nil && e.Relaxed == 0 && e.Abandoned == 0 && e.Writes == 0 && e.Err == ""
}

func (e *exitLine) took() time.Duration    { return parseDuration(e.Took) }
func (e *exitLine) gate() time.Duration    { return parseDuration(e.Gate) }
func (e *exitLine) quiesce() time.Duration { return parseDuration(e.Quiesce) }

func parseDuration(s string) time.Duration {
	d, _ := time.ParseDuration(s)
	return d
}

type watchEvent struct {
	Type   string `json:"type"`
	Object struct {
		Metadata struct {
			Name              string  `json:"name"`
			DeletionTimestamp *string `json:"deletionTimestamp"`
		} `json:"metadata"`
		Spec struct {
			NodeName   string `json:"nodeName"`
			Containers []struct {
				Image string `json:"image"`
			} `json:"containers"`
		} `json:"spec"`
		Status struct {
			PodIP      string `json:"podIP"`
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
			ContainerStatuses []struct {
				RestartCount int `json:"restartCount"`
				State        struct {
					Running *struct{} `json:"running"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	} `json:"object"`
}

func (e *watchEvent) ready() bool {
	for _, c := range e.Object.Status.Conditions {
		if c.Type == "Ready" {
			return c.Status == "True"
		}
	}
	return false
}

type fleet struct {
	namespace, selector string

	mu    sync.Mutex
	lives map[string]*life
	wake  chan struct{}
}

func newFleet(namespace, selector string) *fleet {
	return &fleet{namespace: namespace, selector: selector, lives: make(map[string]*life), wake: make(chan struct{}, 1)}
}

func (f *fleet) kubectl(ctx context.Context, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, "kubectl", append([]string{"-n", f.namespace}, args...)...)
}

func (f *fleet) watch(ctx context.Context) {
	for ctx.Err() == nil {
		cmd := f.kubectl(ctx, "get", "pods", "-l", f.selector, "--watch", "--output-watch-events", "-o", "json")
		out, err := cmd.StdoutPipe()
		if err == nil {
			cmd.Stderr = os.Stderr
			err = cmd.Start()
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "watch:", err)
			time.Sleep(time.Second)
			continue
		}
		decoder := json.NewDecoder(out)
		for {
			var e watchEvent
			if decoder.Decode(&e) != nil {
				break
			}
			f.observe(ctx, &e, time.Now())
		}
		cmd.Wait()
		f.markUnlistedGone(ctx)
	}
}

// markUnlistedGone covers a watch that ended, since a pod that left during the gap sends no
// DELETED event. Such a pod's Gone is late by the length of the gap.
func (f *fleet) markUnlistedGone(ctx context.Context) {
	out, err := f.kubectl(ctx, "get", "pods", "-l", f.selector, "-o", "name").Output()
	if err != nil {
		return
	}
	listed := strings.Fields(strings.ReplaceAll(string(out), "pod/", ""))
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, l := range f.lives {
		if l.Gone.IsZero() && !slices.Contains(listed, name) {
			l.Gone = now
		}
	}
}

func (f *fleet) observe(ctx context.Context, e *watchEvent, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	defer f.poke()
	name := e.Object.Metadata.Name
	l := f.lives[name]
	if l == nil {
		l = &life{Name: name, Created: now}
		f.lives[name] = l
	}
	if e.Type == "DELETED" {
		l.Gone = now
		return
	}
	l.Node, l.IP = e.Object.Spec.NodeName, e.Object.Status.PodIP
	if len(e.Object.Spec.Containers) > 0 {
		l.Image = e.Object.Spec.Containers[0].Image
	}
	for _, c := range e.Object.Status.ContainerStatuses {
		l.Restarts = max(l.Restarts, c.RestartCount)
		if c.State.Running != nil && l.Running.IsZero() {
			l.Running = now
		}
	}
	if e.ready() && l.Ready.IsZero() {
		l.Ready = now
	}
	if e.Object.Metadata.DeletionTimestamp != nil && l.Deleting.IsZero() {
		l.Deleting = now
	}
	if !l.Running.IsZero() && !l.logged {
		l.logged = true
		go f.follow(ctx, name)
	}
}

func (f *fleet) poke() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// follow reads a pod's log to its end. The pod's log goes with the pod, so this is the only
// place its exit line can be read.
func (f *fleet) follow(ctx context.Context, name string) {
	for attempt := 0; attempt < 20 && ctx.Err() == nil; attempt++ {
		cmd := f.kubectl(ctx, "logs", "-f", name)
		out, err := cmd.StdoutPipe()
		if err != nil || cmd.Start() != nil {
			time.Sleep(250 * time.Millisecond)
			continue
		}
		lines, seen := bufio.NewScanner(out), 0
		for lines.Scan() {
			seen++
			fmt.Printf("pod %s: %s\n", name, lines.Text())
			var e exitLine
			if json.Unmarshal(lines.Bytes(), &e) == nil {
				f.record(name, &e)
			}
		}
		cmd.Wait()
		if seen > 0 {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (f *fleet) record(name string, e *exitLine) {
	f.mu.Lock()
	defer f.mu.Unlock()
	defer f.poke()
	l := f.lives[name]
	switch e.Event {
	case "opened":
		l.Opened = e.took()
	case "serving":
		l.Serving = e.took()
	case "exited":
		l.Exit = e
	}
}

// snapshot copies every pod's timeline, in name order.
func (f *fleet) snapshot() []life {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]life, 0, len(f.lives))
	for _, name := range slices.Sorted(maps.Keys(f.lives)) {
		out = append(out, *f.lives[name])
	}
	return out
}

// serving lists pods that are ready and not terminating.
func (f *fleet) serving() []life {
	return slices.DeleteFunc(f.snapshot(), func(l life) bool {
		return l.Ready.IsZero() || !l.Deleting.IsZero() || !l.Gone.IsZero() || l.IP == ""
	})
}

func (f *fleet) alive() []life {
	return slices.DeleteFunc(f.snapshot(), func(l life) bool { return !l.Gone.IsZero() })
}

// await blocks until ok holds of the timelines, or until the limit.
func (f *fleet) await(ctx context.Context, limit time.Duration, ok func([]life) bool) error {
	deadline := time.After(limit)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !ok(f.snapshot()) {
		select {
		case <-f.wake:
		case <-tick.C:
		case <-deadline:
			return errors.New("timed out")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// overlap is what the Deployment controller did while pods were terminating.
type overlap struct {
	// Peak is the most pods terminating at one instant.
	Peak int
	// Created counts pods created while an older pod was terminating.
	Created int
	// Waves counts pods that began to terminate while a pod of an earlier wave still was. A
	// new pod going ready between the two is what makes it a later wave.
	Waves int
	// DrainWaves is Waves counting only earlier pods whose drain had not yet ended.
	DrainWaves int
}

func measureOverlap(lives []life) overlap {
	var o overlap
	terminating := func(l life, at time.Time) bool {
		return !l.Deleting.IsZero() && !at.Before(l.Deleting) && (l.Gone.IsZero() || at.Before(l.Gone))
	}
	draining := func(l life, at time.Time) bool {
		return terminating(l, at) && l.Exit != nil && at.Before(l.Deleting.Add(l.Exit.took()))
	}
	newWaveBetween := func(from, to time.Time) bool {
		return slices.ContainsFunc(lives, func(x life) bool { return x.Ready.After(from) && !x.Ready.After(to) })
	}
	for _, l := range lives {
		if !l.Deleting.IsZero() {
			peak := 0
			for _, other := range lives {
				if terminating(other, l.Deleting) {
					peak++
				}
			}
			o.Peak = max(o.Peak, peak)
		}
		if slices.ContainsFunc(lives, func(old life) bool { return old.Name != l.Name && terminating(old, l.Created) }) {
			o.Created++
		}
		if l.Deleting.IsZero() {
			continue
		}
		earlier := func(during func(life, time.Time) bool) bool {
			return slices.ContainsFunc(lives, func(a life) bool {
				return a.Name != l.Name && a.Deleting.Before(l.Deleting) && during(a, l.Deleting) && newWaveBetween(a.Deleting, l.Deleting)
			})
		}
		if earlier(terminating) {
			o.Waves++
		}
		if earlier(draining) {
			o.DrainWaves++
		}
	}
	return o
}

// criticalPath accounts for a rollout's whole length. It walks back from the last new pod to go
// Ready, through the Ready that let Kubernetes create each pod on the path, so the fields sum
// to the rollout.
type criticalPath struct {
	Hops int
	// Lead is the restart to the first pod on the path being created, and Tail is the last
	// Ready to rollout status returning.
	Lead, Tail time.Duration
	// Start, Open, Sync, and Probe sum over the pods on the path. Probe is what is left of a
	// pod's time to Ready once its process reached Serving.
	Start, Open, Sync, Probe time.Duration
	// Gaps is each Ready on the path to the next pod on it being created.
	Gaps time.Duration
}

func walkPath(fresh []life, began, done time.Time) criticalPath {
	var p criticalPath
	lastReady := func(before time.Time) (life, bool) {
		var found life
		for _, l := range fresh {
			if !l.Ready.IsZero() && !l.Ready.After(before) && l.Ready.After(found.Ready) {
				found = l
			}
		}
		return found, !found.Ready.IsZero()
	}
	cur, ok := lastReady(done)
	if !ok {
		return p
	}
	p.Tail = done.Sub(cur.Ready)
	for {
		p.Hops++
		p.Start += cur.Running.Sub(cur.Created)
		p.Open += cur.Opened
		p.Sync += cur.Serving - cur.Opened
		p.Probe += cur.Ready.Sub(cur.Running) - cur.Serving
		prev, ok := lastReady(cur.Created)
		if !ok {
			p.Lead = cur.Created.Sub(began)
			return p
		}
		p.Gaps += cur.Created.Sub(prev.Ready)
		cur = prev
	}
}
