package main

import (
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

func readLoadavg() string {
	raw, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return "unknown"
	}
	return strings.Join(strings.Fields(string(raw))[:3], " ")
}

// cpuTimes reads the machine's total and idle jiffies. A container shares /proc/stat with its
// host, so this is the whole VM, the other tenants included.
func cpuTimes() (total, idle uint64) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0
	}
	fields := strings.Fields(strings.SplitN(string(raw), "\n", 2)[0])
	for i, f := range fields[1:] {
		n, _ := strconv.ParseUint(f, 10, 64)
		total += n
		if i == 3 || i == 4 {
			idle += n
		}
	}
	return total, idle
}

type loadSample struct {
	avg         string
	total, idle uint64
}

func sampleLoad() loadSample {
	total, idle := cpuTimes()
	return loadSample{avg: readLoadavg(), total: total, idle: idle}
}

// busy is how many CPUs the VM kept busy since the sample.
func (s loadSample) busy() float64 {
	total, idle := cpuTimes()
	if total <= s.total {
		return 0
	}
	used := float64(total-s.total) - float64(idle-s.idle)
	return used / float64(total-s.total) * float64(runtime.NumCPU())
}

func timeline(l life, round int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "life round=%d pod=%s node=%s", round, l.Name, l.Node)
	since := func(name string, from, to time.Time) {
		if !from.IsZero() && !to.IsZero() {
			fmt.Fprintf(&b, " %s=%s", name, to.Sub(from).Round(time.Millisecond))
		}
	}
	since("start", l.Created, l.Running)
	if l.Opened > 0 {
		fmt.Fprintf(&b, " open=%s sync=%s", l.Opened, l.Serving-l.Opened)
	}
	since("ready", l.Created, l.Ready)
	since("terminate", l.Deleting, l.Gone)
	if l.Exit != nil {
		fmt.Fprintf(&b, " drain=%s gate=%s quiesce=%s relaxed=%d abandoned=%d writes=%d err=%q", l.Exit.Took, l.Exit.Gate, l.Exit.Quiesce, l.Exit.Relaxed, l.Exit.Abandoned, l.Exit.Writes, l.Exit.Err)
	}
	return b.String()
}

func spread(values []time.Duration) string {
	if len(values) == 0 {
		return "none"
	}
	slices.Sort(values)
	round := func(d time.Duration) time.Duration { return d.Round(time.Millisecond) }
	return fmt.Sprintf("median %s, range %s to %s, n=%d", round(median(values)), round(values[0]), round(values[len(values)-1]), len(values))
}

// median expects sorted values.
func median(sorted []time.Duration) time.Duration {
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func (d *driver) conclude() {
	fmt.Println("| Round | Rollout | Every old pod gone | Keys written once found | Missing | Failed | Rewritten keys found | Stale | Missing | Failed | Deletes acked | Deleted keys back | Lagged at first read | Settled in | Writes acked | Writes unacked | Peak terminating | Load before | CPUs busy |")
	fmt.Println("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
	var rollouts, drained, settles, start, open, sync, ready, drains, gates, quiesces, leaves, terminates, afterExit []time.Duration
	var lead, pathStart, pathOpen, pathSync, pathProbe, gaps, tail []time.Duration
	for _, r := range d.reports {
		once, s := r.FinalService.Still, r.FinalService.Live
		fmt.Printf("| %d | %s | %s | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %s | %d | %d | %d | %s | %.2f |\n",
			r.Round, r.Rollout.Round(time.Millisecond), r.Drained.Round(time.Millisecond), once[correct], once[missing], once[failed], s[correct], s[behind], s[missing], s[failed],
			r.DeletesAcked, r.Resurrected, r.Lagged, r.Settle.Round(time.Millisecond), r.Acked, r.Unacked, r.Overlap.Peak, r.LoadBefore, r.BusyCPUs)
		rollouts, drained, settles = append(rollouts, r.Rollout), append(drained, r.Drained), append(settles, r.Settle)
		lead, tail, gaps = append(lead, r.Path.Lead), append(tail, r.Path.Tail), append(gaps, r.Path.Gaps)
		pathStart, pathOpen = append(pathStart, r.Path.Start), append(pathOpen, r.Path.Open)
		pathSync, pathProbe = append(pathSync, r.Path.Sync), append(pathProbe, r.Path.Probe)
		for _, l := range r.Pods {
			if l.Created.After(r.began) {
				start = append(start, l.Running.Sub(l.Created))
				open, sync = append(open, l.Opened), append(sync, l.Serving-l.Opened)
				ready = append(ready, l.Ready.Sub(l.Created))
			}
			if l.Exit != nil {
				drains, gates = append(drains, l.Exit.took()), append(gates, l.Exit.gate())
				quiesces = append(quiesces, l.Exit.quiesce())
				leaves = append(leaves, l.Exit.took()-l.Exit.gate())
			}
			if !l.Deleting.IsZero() && !l.Gone.IsZero() {
				terminates = append(terminates, l.Gone.Sub(l.Deleting))
				if l.Exit != nil {
					afterExit = append(afterExit, l.Gone.Sub(l.Deleting)-l.Exit.took())
				}
			}
		}
	}
	rows := []struct {
		name   string
		values []time.Duration
	}{
		{"rollout, restart to rollout status", rollouts},
		{"every old pod gone, from restart", drained},
		{"first read to settled", settles},
		{"pod created to container running", start},
		{"process start to Open returned", open},
		{"Open returned to Serving", sync},
		{"pod created to Ready", ready},
		{"drain, SIGTERM to Shutdown returned", drains},
		{"drain, SIGTERM to gate open", gates},
		{"drain, SIGTERM to HTTP server stopped", quiesces},
		{"drain, gate open to Shutdown returned", leaves},
		{"pod terminating to pod gone", terminates},
		{"Shutdown returned to pod gone", afterExit},
		{"critical path, restart to first pod created", lead},
		{"critical path, pods created to container running", pathStart},
		{"critical path, process start to Open returned", pathOpen},
		{"critical path, Open returned to Serving", pathSync},
		{"critical path, Serving to pod Ready", pathProbe},
		{"critical path, pod Ready to next pod created", gaps},
		{"critical path, last Ready to rollout status", tail},
	}
	for _, row := range rows {
		fmt.Printf("timing %s: %s\n", row.name, spread(row.values))
	}
	var firstService, firstPods, finalService, finalPods summary
	var peak, created, waves, drainWaves int
	for _, r := range d.reports {
		firstService.add(r.FirstService)
		firstPods.add(r.FirstPods)
		finalService.add(r.FinalService)
		finalPods.add(r.FinalPods)
		peak = max(peak, r.Overlap.Peak)
		created += r.Overlap.Created
		waves += r.Overlap.Waves
		drainWaves += r.Overlap.DrainWaves
	}
	for _, row := range []struct {
		name string
		s    summary
	}{
		{"first read through the Service", firstService},
		{"first read through each pod", firstPods},
		{"last read through the Service", finalService},
		{"last read through each pod", finalPods},
	} {
		fmt.Printf("%s: keys written once %s; rewritten keys %s; deleted keys %s\n", row.name, row.s.Still, row.s.Live, row.s.Deleted)
	}
	fmt.Printf("overlap peak-terminating=%d created-while-terminating=%d began-terminating-during-an-earlier-wave=%d began-terminating-during-an-earlier-drain=%d\n", peak, created, waves, drainWaves)
	undone, beaten := 0, 0
	for _, r := range d.reports {
		undone += r.PairsUndone
		beaten += r.SetsBeaten
	}
	for _, pair := range []struct {
		kind, outcome string
		lost          int
	}{{setThenDelete, "deletes-undone", undone}, {deleteThenSet, "sets-beaten", beaten}} {
		w := d.windows[pair.kind]
		fmt.Printf("pair %s: pairs=%d under-1ms=%d under-2ms=%d under-5ms=%d %s-after-settle=%d window %s\n",
			pair.kind, len(w), under(w, time.Millisecond), under(w, 2*time.Millisecond), under(w, 5*time.Millisecond), pair.outcome, pair.lost, spread(slices.Clone(w)))
	}
	for _, table := range []struct {
		title string
		rows  map[string]*tally
	}{{"read right after an acknowledged write", d.after}, {"background read through the Service", d.during}} {
		for _, kind := range slices.Sorted(maps.Keys(table.rows)) {
			fmt.Printf("%s: %s: %s\n", table.title, kind, table.rows[kind])
		}
	}
	for _, reason := range slices.Sorted(maps.Keys(d.unacked)) {
		fmt.Printf("unacknowledged %d x %s\n", d.unacked[reason], reason)
	}
	for _, reason := range slices.Sorted(maps.Keys(d.unread)) {
		fmt.Printf("read failed %d x %s\n", d.unread[reason], reason)
	}
}
