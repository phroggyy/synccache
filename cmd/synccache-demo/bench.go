package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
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

	"github.com/phroggyy/synccache"
)

func benchTables() [4]*synccache.Table[Value] {
	define := func(name string, r synccache.Replication, acks int) *synccache.Table[Value] {
		return synccache.Define(name, synccache.TableConfig[Value]{Replication: r, TTL: time.Hour, WriteAcks: acks})
	}
	return [4]*synccache.Table[Value]{
		define("bench-acks-0", synccache.Replicas(2), 0),
		define("bench-acks-1", synccache.Replicas(2), 1),
		define("bench-acks-2", synccache.Replicas(2), 2),
		define("bench-solo", synccache.Replicas(1), 0),
	}
}

type benchJob struct {
	Op      string `json:"op"`
	Clients int    `json:"clients"`
	Seconds int    `json:"seconds"`
	Value   int    `json:"value"`
	// Unique writes a new key every time, so the outbox cannot coalesce anything.
	Unique bool `json:"unique"`
}

// benchResult is one job. Errors counts failed operations, and
// Full the part of them that were ErrFull, and none of them is in the latencies. Remote counts
// reads that crossed the network, so a job can show it timed the path it claims to.
type benchResult struct {
	Op                 string  `json:"op"`
	Clients            int     `json:"clients"`
	Ops                int     `json:"ops"`
	Errors             int     `json:"errors"`
	Full               int     `json:"full"`
	Wrong              int     `json:"wrong"`
	Remote             uint64  `json:"remote"`
	Queued             int     `json:"queued"`
	OutboxBytes        int64   `json:"outbox_bytes"`
	PerSecond          float64 `json:"per_second"`
	P50, P90, P99, Max time.Duration
	CPU                float64 `json:"cpu"`
	// Fleet is the CPU every process used during the job, in cores. The driver fills it in.
	Fleet float64 `json:"-"`
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

const benchKeys = 4096

// sortedByHome writes keys into the solo table and sorts them by whether a read of each
// crossed the network. R=1 gives every key one home, so a job can time either kind alone.
func sortedByHome(ctx context.Context, c *synccache.Cache, solo *synccache.Table[Value]) (local, remote []string, err error) {
	for i := range benchKeys {
		key := "solo-" + strconv.Itoa(i)
		if err := solo.Set(ctx, key, Value{Seq: uint64(i)}); err != nil {
			return nil, nil, err
		}
	}
	for limit := time.Now().Add(10 * time.Second); c.Stats().Queued > 0 && time.Now().Before(limit); {
		time.Sleep(10 * time.Millisecond)
	}
	for i := range benchKeys {
		key := "solo-" + strconv.Itoa(i)
		before := c.Stats().RemoteGets
		if _, _, err := solo.Get(ctx, key); err != nil {
			return nil, nil, err
		}
		if c.Stats().RemoteGets == before {
			local = append(local, key)
		} else {
			remote = append(remote, key)
		}
	}
	return local, remote, nil
}

func runBench(ctx context.Context, c *synccache.Cache, tables [4]*synccache.Table[Value], job benchJob) benchResult {
	pad := strings.Repeat("x", job.Value)
	var (
		op   func(ctx context.Context, i int) (ok, right bool)
		full atomic.Int64
	)
	run := time.Now().UnixNano()
	write := func(t *synccache.Table[Value]) func(context.Context, int) (bool, bool) {
		return func(ctx context.Context, i int) (bool, bool) {
			key := "w-" + strconv.Itoa(i%benchKeys)
			if job.Unique {
				key = "u-" + strconv.FormatInt(run, 36) + "-" + strconv.Itoa(i)
			}
			err := t.Set(ctx, key, Value{Seq: uint64(i), Pad: pad})
			if errors.Is(err, synccache.ErrFull) {
				full.Add(1)
			}
			return err == nil, true
		}
	}
	read := func(keys []string, wantHit bool) func(context.Context, int) (bool, bool) {
		return func(ctx context.Context, i int) (bool, bool) {
			_, hit, err := tables[3].Get(ctx, keys[i%len(keys)])
			return err == nil, hit == wantHit
		}
	}
	var local, remote []string
	if strings.HasPrefix(job.Op, "get-") {
		var err error
		if local, remote, err = sortedByHome(ctx, c, tables[3]); err != nil {
			return benchResult{Op: job.Op, Errors: 1}
		}
	}
	switch job.Op {
	case "set-acks-0":
		op = write(tables[0])
	case "set-acks-1":
		op = write(tables[1])
	case "set-acks-2":
		op = write(tables[2])
	case "get-local":
		op = read(local, true)
	case "get-remote":
		op = read(remote, true)
	case "get-miss":
		absent := make([]string, 0, len(remote))
		for _, k := range remote {
			absent = append(absent, k+"-absent")
		}
		op = read(absent, false)
	default:
		return benchResult{Op: job.Op, Errors: 1}
	}

	var (
		mu        sync.Mutex
		latencies []int64
		errs      atomic.Int64
		wrong     atomic.Int64
		clients   sync.WaitGroup
	)
	limit := time.Now().Add(time.Duration(job.Seconds) * time.Second)
	cpu := processCPU()
	remoteBefore := c.Stats().RemoteGets
	began := time.Now()
	for client := range job.Clients {
		clients.Go(func() {
			kept := make([]int64, 0, 1<<16)
			for i := client; time.Now().Before(limit); i += job.Clients {
				start := time.Now()
				ok, right := op(ctx, i)
				took := time.Since(start)
				switch {
				case !ok:
					errs.Add(1)
				case !right:
					wrong.Add(1)
				default:
					kept = append(kept, int64(took))
				}
			}
			mu.Lock()
			latencies = append(latencies, kept...)
			mu.Unlock()
		})
	}
	clients.Wait()
	elapsed := time.Since(began)
	slices.Sort(latencies)
	stats := c.Stats()
	result := benchResult{
		Op: job.Op, Clients: job.Clients, Ops: len(latencies), Errors: int(errs.Load()), Full: int(full.Load()), Wrong: int(wrong.Load()),
		Remote: stats.RemoteGets - remoteBefore, Queued: stats.Queued, OutboxBytes: stats.OutboxBytes,
	}
	result.CPU = (processCPU() - cpu).Seconds() / elapsed.Seconds()
	result.PerSecond = float64(len(latencies)) / elapsed.Seconds()
	if n := len(latencies); n > 0 {
		result.P50, result.P90, result.P99, result.Max = time.Duration(latencies[n/2]), time.Duration(latencies[n*90/100]), time.Duration(latencies[n*99/100]), time.Duration(latencies[n-1])
	}
	return result
}

// fleetCPU sums what every process has used, from /proc, where one exists. A job's limiter is
// often the machine and not the node it ran on, and only the sum shows that.
func fleetCPU(f *fleet) time.Duration {
	var total time.Duration
	for _, p := range f.live() {
		stat, err := os.ReadFile("/proc/" + strconv.Itoa(p.cmd.Process.Pid) + "/stat")
		if err != nil {
			continue
		}
		fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
		if len(fields) < 13 {
			continue
		}
		user, _ := strconv.ParseInt(fields[11], 10, 64)
		system, _ := strconv.ParseInt(fields[12], 10, 64)
		total += time.Duration(user+system) * 10 * time.Millisecond
	}
	return total
}

func postBench(client *http.Client, target *pod, job benchJob) (benchResult, error) {
	body, _ := json.Marshal(job)
	resp, err := client.Post("http://"+target.http+"/bench", "application/json", bytes.NewReader(body))
	if err != nil {
		return benchResult{}, err
	}
	defer resp.Body.Close()
	var r benchResult
	return r, json.NewDecoder(resp.Body).Decode(&r)
}

// benchStall times writes while one process cannot answer. Gossip takes seconds to declare it
// dead, so the writes meant for it pile up in the outbox, and every flush walks that queue
// under the node's lock. ErrFull is an expected answer here and not a failure.
func benchStall(client *http.Client, f *fleet, target *pod, seconds, value int) error {
	show := func(label string, r benchResult) {
		fmt.Printf("bench: stall %-8s p50=%-9s p99=%-9s max=%-11s ops/s=%-7d full=%d other_errors=%d queued=%d outbox=%.1fMB cpu=%d%%\n",
			label, micros(int64(r.P50)), micros(int64(r.P99)), micros(int64(r.Max)), int64(r.PerSecond), r.Full, r.Errors-r.Full, r.Queued, float64(r.OutboxBytes)/1e6, int(r.CPU*100))
	}
	job := benchJob{Op: "set-acks-0", Clients: 4, Seconds: seconds, Value: value, Unique: true}
	r, err := postBench(client, target, job)
	if err != nil {
		return err
	}
	show("before", r)
	frozen := f.live()[1]
	if err := frozen.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	defer frozen.cmd.Process.Signal(syscall.SIGCONT)
	if r, err = postBench(client, target, job); err != nil {
		return err
	}
	show("during", r)
	return nil
}

func median(values []int64) int64 {
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)/2]
}

func micros(ns int64) string { return strconv.FormatFloat(float64(ns)/1000, 'f', 1, 64) + "us" }

func bench(args []string) error {
	var (
		nodes, rounds, seconds, value, basePort int
		clients                                 string
		stall                                   bool
	)
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	fs.IntVar(&nodes, "nodes", 5, "processes in the cluster")
	fs.IntVar(&rounds, "rounds", 5, "alternating passes over every operation")
	fs.IntVar(&seconds, "seconds", 3, "seconds per operation and pass")
	fs.IntVar(&value, "value", 64, "bytes in each value")
	fs.StringVar(&clients, "clients", "1,16", "concurrent clients, as a comma-separated list")
	fs.IntVar(&basePort, "base-port", 26000, "first port to use")
	fs.BoolVar(&stall, "stall", false, "freeze one process with SIGSTOP and write new keys, which gossip takes seconds to notice")
	if err := fs.Parse(args); err != nil {
		return err
	}
	f := newFleet(basePort, "-replicas=2")
	defer f.kill()
	for range nodes {
		p, err := f.spawn()
		if err != nil {
			return err
		}
		if err := f.ready(p); err != nil {
			return err
		}
	}
	fmt.Printf("bench: nodes=%d cores=%d value=%dB rounds=%d seconds=%d\n", nodes, runtime.NumCPU(), value, rounds, seconds)
	if load, err := os.ReadFile("/proc/loadavg"); err == nil {
		fmt.Printf("bench: loadavg before %s", load)
	}
	client := &http.Client{Timeout: time.Duration(seconds+60) * time.Second}
	target := f.live()[0]
	if stall {
		return benchStall(client, f, target, seconds, value)
	}
	ops := []string{"get-local", "get-remote", "get-miss", "set-acks-0", "set-acks-1", "set-acks-2"}
	for _, count := range strings.Split(clients, ",") {
		n, err := strconv.Atoi(count)
		if err != nil {
			return err
		}
		results := make(map[string][]benchResult)
		for range rounds {
			for _, op := range ops {
				before, began := fleetCPU(f), time.Now()
				r, err := postBench(client, target, benchJob{Op: op, Clients: n, Seconds: seconds, Value: value})
				if err != nil {
					return err
				}
				r.Fleet = (fleetCPU(f) - before).Seconds() / time.Since(began).Seconds()
				results[op] = append(results[op], r)
			}
		}
		for _, op := range ops {
			var p50, p99, perSecond, cpu, fleetUse []int64
			errs, wrong, total := 0, 0, 0
			var remote uint64
			for _, r := range results[op] {
				remote += r.Remote
				p50 = append(p50, int64(r.P50))
				p99 = append(p99, int64(r.P99))
				perSecond = append(perSecond, int64(r.PerSecond))
				cpu = append(cpu, int64(r.CPU*100))
				fleetUse = append(fleetUse, int64(r.Fleet*100))
				errs += r.Errors
				wrong += r.Wrong
				total += r.Ops
			}
			fmt.Printf("bench: clients=%-2d %-16s p50=%-9s (%s to %s) p99=%-9s (%s to %s) ops/s=%-7d node_cpu=%d%% all_cpu=%d%% ops=%d remote=%d errors=%d wrong=%d\n",
				n, op, micros(median(p50)), micros(slices.Min(p50)), micros(slices.Max(p50)),
				micros(median(p99)), micros(slices.Min(p99)), micros(slices.Max(p99)), median(perSecond), median(cpu), median(fleetUse), total, remote, errs, wrong)
			if errs+wrong > 0 {
				return fmt.Errorf("%s: %d errors and %d wrong answers", op, errs, wrong)
			}
		}
	}
	if load, err := os.ReadFile("/proc/loadavg"); err == nil {
		fmt.Printf("bench: loadavg after %s", load)
	}
	return nil
}
