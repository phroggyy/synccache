// Command synccache-demo is a small key-value server built on synccache, and the drivers that
// prove the library on real processes.
//
//	synccache-demo serve -dns=workers-headless.prod.svc.cluster.local -replicas=3 -write-acks=2
//	synccache-demo rollout -nodes=5 -rounds=3 -replicas=2
//	synccache-demo bench -nodes=5 -rounds=5
//
// serve stops the way docs/design.md says an application must: SIGTERM starts Cache.Shutdown,
// which stops the HTTP server alongside the handoff. rollout replaces every process while
// writing through them, then reads every acknowledged key back. bench times Set and Get
// inside one member of a cluster.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/phroggyy/synccache"
)

// Value is what the demo table holds. Seq lets a driver tell a stale read from a current one.
type Value struct {
	Seq uint64 `json:"seq"`
	Pad string `json:"pad,omitempty"`
}

// exitLine is the last thing serve prints. A driver reads it to judge the drain.
type exitLine struct {
	Event     string `json:"event"`
	Took      string `json:"took"`
	Relaxed   int    `json:"relaxed"`
	Abandoned int    `json:"abandoned"`
	Writes    int    `json:"writes"`
	Err       string `json:"err,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: synccache-demo serve|rollout|bench [flags]")
		os.Exit(2)
	}
	run := map[string]func([]string) error{"serve": serve, "rollout": rollout, "bench": bench}[os.Args[1]]
	if run == nil {
		fmt.Fprintf(os.Stderr, "no command %q\n", os.Args[1])
		os.Exit(2)
	}
	if err := run(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
}

type serveOptions struct {
	name, bind, advertise, http string
	gossipPort, dataPort        int
	dns, peers, secret          string
	replicas, writeAcks         int
	ttl, join, drain            time.Duration
	maxBytes                    int64
	lru                         bool
}

func (o *serveOptions) parse(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	fs.StringVar(&o.name, "name", "", "this process, for an operator")
	fs.StringVar(&o.bind, "bind", "", "address both cache ports bind")
	fs.StringVar(&o.advertise, "advertise", "", "address peers use")
	fs.StringVar(&o.http, "http", ":8080", "address of the HTTP API")
	fs.IntVar(&o.gossipPort, "gossip-port", 0, "gossip port, or zero for the default")
	fs.IntVar(&o.dataPort, "data-port", 0, "data port, or zero for the default")
	fs.StringVar(&o.dns, "dns", "", "a name that resolves to the seeds")
	fs.StringVar(&o.peers, "peers", "", "comma-separated seeds, if not -dns")
	fs.StringVar(&o.secret, "secret", "", "SecretKey in hex")
	fs.IntVar(&o.replicas, "replicas", 2, "R of the demo table")
	fs.IntVar(&o.writeAcks, "write-acks", 0, "WriteAcks of the demo table")
	fs.DurationVar(&o.ttl, "ttl", time.Hour, "TTL of the demo table")
	fs.DurationVar(&o.join, "join", 30*time.Second, "how long Open may wait for a peer")
	fs.DurationVar(&o.drain, "drain", 25*time.Second, "Shutdown's budget")
	fs.Int64Var(&o.maxBytes, "max-bytes", 0, "MaxBytes of the demo table")
	fs.BoolVar(&o.lru, "lru", false, "evict at MaxBytes")
	return fs.Parse(args)
}

func (o *serveOptions) config() (synccache.Config, error) {
	cfg := synccache.Config{
		Name:          o.name,
		BindAddr:      o.bind,
		AdvertiseAddr: o.advertise,
		GossipPort:    o.gossipPort,
		DataPort:      o.dataPort,
	}
	switch {
	case o.dns != "":
		cfg.Seeds = synccache.DNSSeeds(o.dns)
	case o.peers != "":
		seeds := strings.Split(o.peers, ",")
		cfg.Seeds = func() []string { return seeds }
	}
	key, err := hex.DecodeString(o.secret)
	cfg.SecretKey = key
	return cfg, err
}

func serve(args []string) error {
	var o serveOptions
	if err := o.parse(args); err != nil {
		return err
	}
	cfg, err := o.config()
	if err != nil {
		return err
	}
	tableCfg := synccache.TableConfig[Value]{
		Replication: synccache.Replicas(o.replicas),
		TTL:         o.ttl,
		MaxBytes:    o.maxBytes,
		WriteAcks:   o.writeAcks,
	}
	if o.lru {
		tableCfg.Eviction = synccache.LRU
	}
	table := synccache.Define("demo", tableCfg)
	benches := benchTables()

	joining, cancelJoin := context.WithTimeout(context.Background(), o.join)
	defer cancelJoin()
	cache, err := synccache.Open(joining, cfg, table, benches[0], benches[1], benches[2], benches[3])
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := cache.Ready(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(cache.Stats())
	})
	mux.HandleFunc("GET /keys/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, ok, err := table.Get(r.Context(), r.PathValue("key"))
		switch {
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case !ok:
			http.Error(w, "miss", http.StatusNotFound)
		default:
			json.NewEncoder(w).Encode(v)
		}
	})
	mux.HandleFunc("PUT /keys/{key}", func(w http.ResponseWriter, r *http.Request) {
		var v Value
		if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := table.Set(r.Context(), r.PathValue("key"), v); err != nil {
			http.Error(w, err.Error(), writeStatus(err))
		}
	})
	mux.HandleFunc("DELETE /keys/{key}", func(w http.ResponseWriter, r *http.Request) {
		if err := table.Delete(r.Context(), r.PathValue("key")); err != nil {
			http.Error(w, err.Error(), writeStatus(err))
		}
	})
	mux.HandleFunc("POST /bench", func(w http.ResponseWriter, r *http.Request) {
		var job benchJob
		if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		json.NewEncoder(w).Encode(runBench(r.Context(), cache, benches, job))
	})

	ln, err := net.Listen("tcp", o.http)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)

	stop, cancelStop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancelStop()
	<-stop.Done()

	drain, cancel := context.WithTimeout(context.Background(), o.drain)
	defer cancel()
	began := time.Now()
	report, err := cache.Shutdown(drain, srv.Shutdown)
	line := exitLine{
		Event:     "exited",
		Took:      time.Since(began).Round(time.Millisecond).String(),
		Relaxed:   len(report.ShardsRelaxed),
		Abandoned: len(report.ShardsAbandoned),
		Writes:    report.WritesAbandoned,
	}
	if err != nil {
		line.Err = err.Error()
	}
	json.NewEncoder(os.Stdout).Encode(line)
	return err
}

func writeStatus(err error) int {
	switch {
	case errors.Is(err, synccache.ErrFull):
		return http.StatusInsufficientStorage
	case errors.Is(err, context.Canceled):
		return 499
	default:
		return http.StatusServiceUnavailable
	}
}
