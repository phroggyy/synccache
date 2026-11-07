# synccache design

synccache is a Go library that keeps shared in-memory state alive while the pods that hold it are replaced. You embed it in your application, like groupcache. Unlike groupcache, each entry lives on R nodes, and a pod that shuts down hands its data to another node before it exits.

This document explains the design and why it has this shape. The drain and release protocol is specified in [`model/Drain.tla`](../model/Drain.tla) and checked by TLC, and [what the model proves](#what-the-model-proves) lists its scope.

Numbers carry a label. Measured means someone ran it. Derived means computed from stated inputs. Guessed means picked by judgment.

## What synccache promises

synccache is built for a worker tier on Kubernetes that ships a new image every 5 to 10 minutes at peak, which replaces every pod each time.

- A graceful rollout loses no acknowledged write, provided a live non-draining node exists and each drain finishes inside its grace period.
- A node that holds the last copy of data does not exit until another node has acknowledged it, or until its shutdown deadline ends.
- Reads and writes never wait for a coordinator, because no coordinator exists.
- Replicas converge. Consistency is eventual, and a read can be a few milliseconds stale.

synccache does not promise these things:

- It does not survive every pod dying at once. A `Recreate` rollout, a scale to zero, or a zone holding every replica loses all data. No design without disk avoids this.
- It does not outlast SIGKILL. `terminationGracePeriodSeconds` caps every drain, and a drain that runs out of time behaves like a crash.
- It does not protect a write from a crash in the moment after you write it. A default `Set` returns once the write is queued, possibly before any owner holds it. `WriteAcks: 1` waits for one holder, and `WriteAcks: 2` also survives one crash during a rollout at R=2.
- It does not count exactly under the default conflict rule. See [versions and conflicts](#versions-and-conflicts).
- It does not keep a key that an LRU table evicts. Eviction removes that version from every replica that applies it. See [memory limits](#memory-limits).

## Existing libraries do not cover rapid rotation

groupcache gives each entry one owner. `golang/groupcache` has only `Get`, filling on a miss, and the mailgun fork adds best-effort `Set` and `Remove`. Neither has replicas or handoff, so an owner's pod takes its entries with it.

Olric comes much closer, and you should know that before you build this. It is embeddable Go, uses memberlist, replicates, and rebalances. Two things in its source do not fit this workload:

- `Olric.Shutdown` cancels its services and broadcasts a leave. Nothing waits for partitions to reach a new owner, and a trial `Shutdown` returned in about 100ms (measured).
- Its oldest member is the coordinator that computes and pushes the partition table. A rolling update tends to remove old pods first, so the role can move at every step.

A small trial agrees with this reading. [`experiments/olric-rollout`](../experiments/olric-rollout) replaces all 5 nodes of an Olric v0.7.4 cluster one at a time, then reads every key. To rerun it, use `go run . -gap 30s -keys 500 -settle 40s -replicas 3`, and add `-noexit` for the control.

| Run | Keys found | Keys missing | Reads failed |
| --- | --- | --- | --- |
| Control, 5 pods added and none removed, 2 replicas | 500 | 0 | 0 |
| 2 replicas | 191 | 48 | 261 |
| 3 replicas | 494 | 6 | 0 |
| 2 replicas, two more runs | no result | no result | no result |
| 3 replicas, two more runs | no result | no result | no result |

"No result" means the run hit its 280s limit before it could read the keys. In an earlier diagnostic run, `NewDMap` blocked for 30s per attempt on surviving nodes, which would explain this, but I did not capture the cause in these runs. An earlier grid of 27 runs with a 10s wait reported far fewer readable keys, but it could not tell a missing key from a failed read, so I do not rely on it.

Treat this as evidence of a gap and not as a verdict on Olric. It is six runs in one process on localhost with default settings, the cause of the failed reads is not established, and tuning may help. Only two of the six rollout runs produced data, and the 3-replica result rests on one run with 6 missing keys. It is enough to show a default cluster can lose keys and availability in this rollout, and not enough to say how often.

## Use the cache from your application

This worker tier calls a third-party API and shares the latest rate-limit headers across pods. The newest value is the right answer here, so the default last-writer-wins rule fits.

```go
type UpstreamLimit struct {
	Remaining int
	ResetAt   time.Time
}

var limits = synccache.Define("upstream-limits", synccache.TableConfig[UpstreamLimit]{
	Replication: synccache.Replicas(3),
	TTL:         2 * time.Minute,
})

func main() {
	joining, cancelJoin := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelJoin()
	cache, err := synccache.Open(joining, synccache.Config{
		Seeds: synccache.DNSSeeds("workers-headless.prod.svc.cluster.local"),
	}, limits)
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := cache.Ready(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	srv := &http.Server{Addr: ":8080", Handler: mux}
	go srv.ListenAndServe()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	// terminationGracePeriodSeconds is 30. Keep 5s for process exit.
	drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	report, err := cache.Shutdown(drain, srv.Shutdown)
	if err != nil {
		slog.Error("abandoned cache data", "shards", report.ShardsAbandoned)
	}
}

func (w *Worker) call(ctx context.Context, key string, req *http.Request) (*http.Response, error) {
	if lim, ok, _ := limits.Get(ctx, key); ok && lim.Remaining == 0 && time.Now().Before(lim.ResetAt) {
		return nil, ErrThrottled
	}
	resp, err := w.client.Do(req)
	if err == nil {
		limits.Set(ctx, key, parseLimit(resp.Header))
	}
	return resp, err
}
```

`Shutdown` takes your application's stop function so the order cannot be wired wrongly. The node starts draining, runs `srv.Shutdown` alongside the handoff, and leaves only after both finish.

The public API is `Define`, `Open`, `DNSSeeds`, `Table.Get`, `Table.Set`, `Table.Delete`, `Cache.Ready`, `Cache.Shutdown`, and `Cache.Stats`. It hides membership, placement, digests, clocks, and repair. You choose R, the TTL, the merge rule, and `WriteAcks`, because those are product decisions.

## One rule keeps the data safe

> A membership view decides where a node sends data. Only an acknowledgement that is true at this moment decides when a node may discard data.

Membership views differ between nodes for about a second after every change (derived, 0.6s gossip spread at N=20). A design that trusts them must be wrong some of the time. In this design a wrong view costs an extra copy or a stale read. It cannot cost the last copy.

The phrase "at this moment" is the part that is easy to get wrong. An earlier draft kept receipts and spent them later, and TLC showed that loses data with no crash involved. [The rejected receipt book](#stored-receipts-lose-data) has the trace.

## Core data

| Type | Contents | Single writer |
| --- | --- | --- |
| `NodeID` | pod name plus a boot nonce, valid for one process lifetime | `Open` |
| `Phase` | `Joining`, `Serving`, `Draining`, `Gone`, forward only | the lifecycle state machine |
| `view` | sorted members with phases, this node's belief | the view goroutine |
| `placement` | immutable rank table, behind an atomic pointer | `place`, a pure function |
| `entry` | key, value bytes, `Version`, tombstone flag, hash | the shard lock |
| `shard` | one (table, partition): one map of entries, one map of deletes under live entries, 64 bucket digests, `sealed` flag | the shard lock |
| `evictions` | one table's eviction tombstones, each a seeded key fingerprint and a `Version` | the shard lock of the key, then its own lock |
| `outbox` | per-peer async writes, coalesced by key and kind | the write path adds, the flusher removes |
| `custody` | one sealed shard and the acknowledgements earned under that seal | the node lock |
| `session` | the sender's side of one exchange. The receiver keeps nothing | the node lock |

A shard is the unit of placement, sync, and handoff. Handing off whole shards means a drain compares a digest per shard and never scans keys one by one.

Every phase rule lives in one table, so a new rule is one row and not a new branch:

| Phase | Gets writes | Readers try it | May acknowledge a handoff | `Ready()` |
| --- | --- | --- | --- | --- |
| `Joining` | yes | last | yes | error |
| `Serving` | yes | first | yes | nil |
| `Draining` | no | after owners | no | error |
| `Gone` | no | no | no | error |

A restarted pod has a new `NodeID`, so it is a new member. Phase only moves forward, so a stale message cannot revive a draining node.

## Every node computes placement alone

A key hashes to one of P=1024 fixed partitions. The hash is FNV-1a through the splitmix64 finalizer. Its top 10 bits pick the partition and the next 6 pick the digest bucket, so the keys of one shard spread over all 64 buckets. This hash and the entry hash are wire format, and golden tests pin both. For each partition, `place` ranks all members by a rendezvous score of (member, partition). Every role comes from that ranking:

- `owners` are the first R `Serving` members.
- `incoming` are `Joining` members inside the first R of `Serving` and `Joining`.
- `outgoing` are `Draining` members inside the first R of `Serving` and `Draining`.

The write set is `owners` plus `incoming`. The read order is `owners`, then `outgoing`, then `incoming`. The same view gives the same placement on every node, with no messages.

No node is special, so a rollout cannot remove anything the cluster depends on. This is the main reason for choosing derived placement over a coordinator. Rendezvous moves only the partitions a member ranks in, and top-2 is a prefix of top-3, so tables with different R share one rank table.

## One exchange moves all bulk data

Join sync, anti-entropy, rebalancing, and drain are the same pairwise exchange, so a fix to one fixes all of them.

1. The sender offers `(shard, digest)` pairs. A matching digest moves no data.
2. On a mismatch, the sender and receiver compare the 64 bucket digests.
3. The sender lists a ref for each entry in the differing buckets. A ref is an entry without its value: its key, version, kind, and hashes.
4. The receiver asks for what it lacks and merges it. It then acknowledges the offer, which means "I hold every entry you offered, or something newer, or an eviction covers it".

The acknowledgement names the offer, and it does not claim the two digests are equal. A receiver keeps taking writes, so its own digest usually differs from a frozen offer. A matching digest is a shortcut that skips the transfer, and the ref comparison is what proves the receiver holds the entries.

A receiver lacks an entry only if merging it would change the shard, and `Shard.Lacks` answers that from the ref alone. A sealed shard stands still while its receivers take writes, so a receiver soon holds something newer for most keys. Asking for those would send the whole shard on every attempt, and the receiver would discard it. A ref names the key and not just the key hash for two reasons. A key hash can be forged, and a newer entry under a forged hash must not pass for the one offered. An eviction tombstone is also found by key, so the receiver needs the key to see that a tombstone covers an entry. A merge table asks for whatever it does not hold exactly, because a merge rule needs the value.

The steps are separate messages, and a shard can change between them, so each message that can earn an acknowledgement checks again:

- The receiver checks its phase and the seal under the shard lock when it compares and when it merges. Comparing and merging are the only two places an acknowledgement is earned.
- The receiver hands out its shard's generation when it compares, and a free starts a new one. A receiver that freed the shard in between refuses, so an acknowledgement is true when it is given.
- A sender ties an exchange to one seal, and a seal, free, or unseal ends the exchange. An acknowledgement from an earlier seal then finds nothing to credit, so it cannot become a stored receipt.
- Past 1024 entries a transfer goes in chunks. The sender sends a chunk only after an answer that names the one before it, so the last chunk cannot overtake one the receiver never merged.

An acknowledgement that rests on an eviction proves less than the other two cases. The receiver holds no entry for that key, and its tombstone may be dropped later. This applies only to a live entry at or below a version that an LRU table has evicted, so the entry was already on its way out of the cluster. [Memory limits](#memory-limits) has the rules, and [the model](#what-the-model-proves) does not cover them.

`Digest` is an XOR of entry hashes. It ignores order, and one write updates it in O(1). `apply` is idempotent, so a crash or retry repeats nothing that took effect.

A bucket exists only as a digest, and a shard keeps its entries in one map. Listing refs therefore scans the whole shard, so the sender names every differing bucket in one call. At 1024 entries a shard, which is 1M keys on a node, listing one bucket takes about 47µs and listing all 64 about 290µs (measured on a busy machine, median of 5, `BenchmarkRefs`). A ref that names its key costs that much. The same run gave 41µs and 161µs for a ref of two hashes. A key has two refs when a delete sits under its live entry, and `Read` returns both entries.

| Situation | Who runs it | Direction | Pace |
| --- | --- | --- | --- |
| Join sync | a joiner, for its `incoming` shards | pull | full speed |
| New owner | a node that just entered `owners` | pull | at once |
| Anti-entropy | owners, with each co-owner | both | every 30s |
| Release | a node holding a shard it no longer owns | push | next tick |
| Drain | a draining node | push | full speed |

## Writes and reads

Any node can call `Set` as soon as `Open` returns, whether or not it owns the key. There is no separate client role. `Set` stamps a `Version`, applies locally if this node is in the write set, queues the write for the other targets, and returns. The outbox coalesces writes of one kind to one key, and flushes every 5ms. A delete keeps its own place beside a later `Set`, and a merge table coalesces nothing, because neither is replaced by what follows it. `WriteAcks: n` waits for n acknowledgements instead.

A write stays in the outbox until a target applies it. A refusal carries the responder's phase, so the sender corrects its view and sends the write to the new write set. That is why a lagging writer needs no special case during a drain.

Three answers end a target's place in the outbox sooner. A stamp too far ahead fails the write. A target that can never take the write drops out and is counted, which happens only when a rollout changes a table's configuration, so that two nodes disagree about the table. A target at `MaxBytes` drops out once some node has applied the write, because the exchange can bring the write there when it has room. A write that nothing else holds stays, because the outbox is its only copy. [Size a pod](#size-a-pod-from-maxbytes) says what that costs.

`Get` reads locally if this node is an owner of the shard. A `Joining` node never answers from its own partly filled shard first. Otherwise `Get` asks the first node in the read order and hedges to the rest after 5ms. There is no quorum, so the first hit wins.

## Join and sync

1. `Open` draws a boot nonce, starts gossip, publishes `Joining`, and blocks until the node has a membership view.
2. Peers add the node to the write set wherever it is `incoming`, so writes reach it during sync and no catch-up phase exists.
3. The node pulls each `incoming` shard from `owners`, then `outgoing`.
4. When every `incoming` shard has reconciled, the node publishes `Serving`, and `Ready` returns nil.

`Open` returns only once this node knows the cluster, so your code can never hold a `Cache` without a view. A node with no view would see only itself, treat itself as the owner of every key, and write to the wrong place. Three outcomes end the wait:

| What the seeds do | What `Open` does |
| --- | --- |
| A peer answers | Returns with the full member list, which memberlist delivers in one TCP exchange |
| Seeds list no other address for 3s | Returns as the first node of a new cluster |
| Seeds list peers and none answer | Keeps trying until `ctx` ends, then returns an error and no `Cache` |

Waiting for a view is not waiting for sync. `Open` returns while the node is still `Joining`, so `Set` works during sync and goes to the real write set. Only `Ready` waits for sync. If `Open` returns an error, you choose whether to fail startup, which lets Kubernetes restart the pod, or to run without the cache.

`ReadyTimeout`, 60s by default, makes `Ready` return nil anyway after a stuck sync, so a wedged cache does not block a deploy forever. Set it to zero to let a stalled sync stop the rollout. A table at `MaxBytes` can refuse what a pull offers, which is one way a sync stalls.

## Drain and handoff

`Shutdown(ctx, quiesce)` runs these steps:

1. Set the phase to `Draining`. `Ready` starts returning `ErrDraining`.
2. Seal every shard under its lock. A sealed shard refuses inbound writes and handoffs, and the refusal carries the phase. The seal is the snapshot, and nothing can arrive after it.
3. Publish `Draining` and start `quiesce`.
4. Push every held shard to the write set. Each receiver checks its own phase and merges under the same shard lock, so its acknowledgement proves it was not draining at that instant, and that it holds everything offered, apart from entries an eviction covers.
5. If a peer refuses, offer further down the rank. Any non-draining member may take a shard, and it passes the shard to the owners later.
6. When the gate opens, flush, call `memberlist.Leave`, and return the report.

`Set` from your own handlers during a drain writes through synchronously to the write set, and returns `ErrNoCarrier` if nobody acknowledges. So does a `Set` after the node has left. You see the failure, so nothing vanishes silently. `Get` keeps working from the sealed store.

Exactly this gates exit:

```text
exit when  every shard has need acknowledgements of its sealed contents
      and  the outbox is empty
      and  quiesce returned
or         ctx ends: report abandoned shards and return ErrDrainIncomplete

need = min(R, 2)    first half of the ctx budget
need = 1            second half, so one stalled peer cannot cost the whole deadline
no carrier in view  the gate stays closed and the node waits for ctx
```

A draining node acknowledges nothing, so two drainers cannot satisfy each other. TLC finds that exact loss when a draining peer may acknowledge.

A drain starts every shard with no acknowledgements, even one that a release had sealed, so the gate counts only what this drain earned. An exchange that goes silent for a second ends every exchange with that peer, so a crashed target costs one timeout and not one per shard. Otherwise a drain of many shards spends its first half waiting, then leaves on one acknowledgement, and that can be the dead target's. A queued write holds the gate until each target applies it, the view drops that target, or one of the answers in [Writes and reads](#writes-and-reads) ends its place. A crash that goes unnoticed past `ctx` therefore ends the drain with `ErrDrainIncomplete`, though another target may hold the write.

One acknowledgement is enough when nothing crashes. It is not enough during a rollout with crashes, even with two copies of every write. A node exits on an ack from a peer that already held the data, the copy count falls to one, and that peer crashes. Waiting for two acknowledgements closes this at R=2, and only for writes made with `WriteAcks: 2` (TLC, one crash). A default async write can still die with its one holder before any handoff starts.

The second half of the budget drops to one acknowledgement on purpose. Without that, one stalled peer holds the gate shut until SIGKILL, and if the stalled drain is the only carrier the data dies with it. A relaxed exit leaves one custodian, which beats none, but TLC confirms it loses the data if that custodian then crashes. The report names every relaxed shard.

Concurrent drains are the normal case, not an edge case. Kubernetes moves on when a new pod is ready, so several pods can drain at once. The gate handles any number, as long as a non-draining member exists.

## Release a shard without trusting old news

Rebalancing means a non-draining node sometimes holds a shard it no longer owns. It frees that shard with the same steps as a drain, one shard at a time:

1. Seal the shard, so it refuses inbound data.
2. Hand it to `need` nodes in its write set, which must acknowledge now.
3. Free it on those acknowledgements. On any refusal or timeout, unseal and try next pass.

A sealed shard refuses inbound writes and handoffs, and sealing clears any earlier acknowledgements, so only acknowledgements earned during the seal can free the data. That closes the race below, because a node that is leaving cannot be relied on by a peer it is relying on. No receipt outlives the moment it was true. Safety needs no ordering between nodes. Pushing only to the write set exists to stop two nodes passing a shard back and forth, which wastes bandwidth and loses nothing.

### Stored receipts lose data

The exploration's strongest candidate kept a receipt book, and let a node release later on receipts it had collected, with custody allowed to move only up a fixed rank order. It read as sound, and an independent reviewer praised that invariant. TLC broke it in six steps with no crash:

1. A client writes to node B.
2. B replicates up to node A and keeps A's receipt.
3. A receives SIGTERM and starts draining.
4. A hands the shard to B, and B acknowledges.
5. B, whose view is stale, releases its copy on A's old receipt.
6. A exits on B's acknowledgement. No node holds the write.

Requiring two receipts narrows this and does not close it. Voiding a node's receipts when it acknowledges a drainer fails too, because a receipt can also outlive a node that has already left. Expiring a receipt when its sender leaves the view does not help either, because the view is what is stale, and crash detection alone takes about 7s (derived). All these failures share one premise, that a receipt stays true after it is issued. Removing stored receipts removes the premise. This is why the design takes the seal from the other candidate.

## Versions and conflicts

`Version` is a hybrid logical clock stamp, 48 bits of milliseconds and 16 logical, plus the writer's tag. Every write carries its stamp, so a write that follows another through replication wins whatever the wall clocks say. Two writes that never saw each other order by wall clock, so "most recent" is accurate to clock skew plus replication lag. Stamps more than 5s ahead are refused and counted, so one bad clock cannot pin a key.

Last-writer-wins is the default, and it is the right rule when the newest value is the answer, as in the upstream-limit example. It is the wrong rule for counting. Two workers that read 5 and both write 6 lose an increment.

For counting, a table supplies a `Merge` function that must be commutative, associative, and idempotent. Each worker writes only its own slot, and the merge takes the larger count per slot.

```go
type Hits map[synccache.NodeID]uint32

var hits = synccache.Define("hits-per-minute", synccache.TableConfig[Hits]{
	Replication: synccache.Replicas(2),
	TTL:         2 * time.Minute,
	Merge:       maxPerSlot,
})
```

Put the time window in the key, so the TTL removes old slots. Pod churn adds a slot per identity, and no node can safely prune them without coordination. gubernator solves the same problem differently, with one owner that totals hits. That owner is unstable here during view lag, so `Merge` is the design's answer unless you choose otherwise.

## One scheme covers every replication level

`Replication` is a number, and `AllNodes` is that number set to the member count. Nothing else branches on it.

| | `Replicas(1)` | `Replicas(3)` | `AllNodes` |
| --- | --- | --- | --- |
| Memory per node, 1M keys, N=20 (derived) | 10 MB | 30 MB | 200 MB |
| Reads | usually one hop | usually one hop | always local |
| Crash | loses that node's shards | loses nothing unless all R die within the repair window | loses nothing |
| Drain | pushes everything it holds | mostly digests and refs | mostly digests and refs |
| Write fan-out | 1 | 3 | N-1 |

groupcache cannot sit underneath. `golang/groupcache` has only `Get`, filling on a miss through a getter, so it cannot hold a value you push. `Replicas(1)` is the same code path with R=1, and it gains a safe drain that groupcache lacks.

## Membership: gossip for membership, direct TCP for data

Use `hashicorp/memberlist` for membership and phases, and one persistent TCP stream per peer for data.

| Option | Verdict | Why |
| --- | --- | --- |
| memberlist gossip | chosen | One dependency and about 100 lines of delegate code. Suspicion and indirect probes stop a CPU-throttled pod being evicted mid-rollout, which is the worst moment for it. |
| Direct connections | rejected | With no coordinator, each node needs N-1 heartbeats and a hand-rolled failure detector, which is hand-rolled gossip without its proofs. |
| EndpointSlice watch | rejected | It needs RBAC, ties the library to Kubernetes, and cannot carry `Joining` or `Draining`. |

Gossip stops being complex once you use a library for it. `Phase` rides in `NodeMeta`, and `UpdateNode` spreads it, so peers drop a draining node from placement in about 0.6s (derived, 200ms rounds, fan-out 3, N=20). Cache data never rides gossip.

memberlist leaves two jobs to this library. A rejoin goroutine resolves seeds every 5s and calls `Join` on unknown addresses, because memberlist forgets dead nodes and a healed partition would stay split. `NodeID` adds a boot nonce, because memberlist defaults `Name` to the hostname.

## Secure traffic between nodes

Security is optional, so a private network can run without it. `Config.SecretKey` encrypts gossip through memberlist. `Config.TLS` enables TLS on the data stream with a shared cluster secret. Every node in a cluster must use the same settings.

## Run it on Kubernetes

```yaml
strategy:
  rollingUpdate:
    maxUnavailable: 0   # required
    maxSurge: 2         # at most R-1 for the strongest guarantee
terminationGracePeriodSeconds: 30
readinessProbe: { httpGet: { path: /readyz, port: 8080 }, periodSeconds: 1 }
# Headless Service for seeds, with publishNotReadyAddresses: true.
```

`maxUnavailable: 0` is what makes readiness pace the rollout. Readiness is the main throttle, because a pod reports ready only after its sync, so a rollout cannot outrun replication. A higher value lets Kubernetes kill old pods before new ones are ready.

`maxSurge` at most R-1 limits how many owners one wave can contain, so a SIGKILL of a whole wave leaves an owner of every partition alive. This holds only if each drain finishes before the next wave starts. Terminating pods can overlap later waves, and that Kubernetes behavior is from memory and not verified here, so treat this as a strong default and not a guarantee. The drain gate still holds either way.

The grace period must cover the drain. With a guessed 50 MB/s of usable bandwidth, a 30 MB pod at R=1 sent all of it and took 0.9s, and one at R=3 sent about 40 KB of digests and took under 10ms (simulated, `TestDrainMoves`). The new owner at R=3 then pulls its copy from the other owners, and the drain does not wait for that. At R=2 a pod sent about half, because new owners pull from the other owner as soon as the view spreads. Listing costs about 120ms of CPU at most on top (derived). Size `terminationGracePeriodSeconds` to your data, and check `ErrDrainIncomplete` in your logs.

Set the pod's memory limit from [the measured bound](#size-a-pod-from-maxbytes), and not from `MaxBytes`. A process holding one full 30 MB table reached 73 MB of RSS (measured), so a limit equal to `MaxBytes` gets the pod OOM-killed.

## Failure behavior

| Failure | What happens | Data outcome |
| --- | --- | --- |
| Crash, OOM kill, eviction | Peers detect it in about 7s typical, 33s worst (derived). New owners pull from survivors | R>=2: only unflushed writes on that node, and a default `Set` held only there because its other targets were full. R=1: its shards are gone |
| SIGKILL mid-drain | Same as a crash | R>=2: none unless every owner was draining. R=1: unacknowledged shards are gone |
| Drain relaxes to one ack, then that peer crashes | The last copy goes with it. The report warned of the relaxed exit | That shard is lost, even at R=3 |
| Network partition | Both sides declare the other dead, re-replicate, and accept writes. Each finds the other within 5s of healing, and shards merge within a second of that (simulated) | No shard loss. One side's concurrent writes lose under last-writer-wins, and merge tables keep both |
| Minority side of a partition | Re-replicates to R among fewer nodes | Memory grows, about 2.4x on a 5-of-20 side (derived). At `MaxBytes`, TTL-only tables refuse new keys. LRU tables evict, and refuse a new key only when eviction cannot make room for it |
| Rollout faster than sync | Readiness stops it. If `ReadyTimeout` fires or the probe is unwired, drainers still hold, because `Joining` nodes can acknowledge | Stale reads, and no loss while drains finish |
| Every pod replaced with no overlap | Old pods wait out `ctx` with no carrier, and report | All data is lost. Do not use `Recreate` |
| Isolated start | DNS is empty for 3s while a cluster exists, so `Open` returns as a first node and the pod goes `Serving` empty. Rejoin merges it within 5s, and it then releases any writes it took to their owners | Reads miss on it until it fills. Its writes stay on it until the merge, so other nodes miss them until then |
| Seeds list peers and none answer | `Open` returns an error when `ctx` ends, and no `Cache` exists | Nothing to lose. The pod restarts or runs without the cache, as you choose |
| False-dead flap | A throttled pod drops out and returns, and its share moves out and back | No loss, about 60 MB moved per flap (derived) |
| A target at `MaxBytes` | A write some node holds drops out of the outbox, and the exchange brings it there when it has room. A write nothing else holds waits in the outbox | No loss where a node holds the write. Otherwise the `Set` lasts until a target has room or its TTL ends, and a drain that ends first counts it in `WritesAbandoned` |
| Bad clock | Past 5s fast, its writes are refused and counted. A drain that holds such a write takes its budget and ends with `ErrDrainIncomplete`. Under 5s, it wins more conflicts | That pod's writes |

Derived placement gives up some things a coordinator would provide. No node can answer "is every partition at R copies?", so you sum per-node metrics. Nothing damps a flapping pod centrally. Copies move about 1.6x to 1.9x the minimum per rollout (measured in an exploratory placement simulation that is not kept in this repo), which is about 8 MB/s across the cluster on a guessed workload of 1M keys at N=20. I accept all three to keep a rollout from deleting anything the cluster depends on.

## What the model proves

[`model/Drain.tla`](../model/Drain.tla) specifies write, join, drain, transfer, release, exit, and crash. [`model/scenarios.tsv`](../model/scenarios.tsv) lists each configuration and the verdict it must produce, and `check.sh` fails if any verdict differs.

To run the check, set `TLA2TOOLS` to `model/tla2tools.jar`, then run `model/check.sh`, which takes about 3 minutes (measured). Set `SLOW=1` to add the two largest rollouts, which took about 50 minutes in total, and a three-write delete row, which took about 3 minutes (measured). The repo keeps its own copy of `tla2tools.jar` v1.8.0, because upstream rebuilds that release on every commit, so a download cannot stay pinned to one hash.

| Property | Bounds | Result |
| --- | --- | --- |
| A graceful rollout loses no acknowledged write, with drains only | 3 of 5 nodes replaced, 1 write | holds, 1,114,060 states |
| The design, with drains, seals, and releases, loses no acknowledged write during a rollout | 2 of 4 nodes replaced, 2 writes | holds, 8,911,448 states (slow) |
| The same | 3 of 5 nodes replaced, 1 write | holds, 249,006,940 states (slow) |
| The same, with no joins | 3 nodes, 2 partitions, 1 write | holds, 1,854,142 states |
| Two exit acks with `WriteAcks: 2` survive one crash at R=2 during a rollout | 2 of 4 nodes replaced, 1 write | holds, 1,437,134 states |
| A drain finishes while enough active peers remain | 2 of 3 nodes replaced, 1 write | holds, 9,326 states |
| Exit without an ack | broken variant | loses data, as it must |
| Draining peers acknowledge each other | broken variant | loses data, as it must |
| Gate on a snapshot while still taking writes | broken variant | loses data, as it must |
| Peers never acknowledge | broken variant | drain stalls, as it must |
| Stored receipts, in any direction or upward only, with one or two acks, or voided on handoff | broken variants | lose data, as they must |
| A sealed holder still acknowledges a drainer | broken variant | loses data, as it must |
| A sealed holder still takes writes | broken variant | loses data, as it must |
| Evicting a version loses only that version and older | 3 nodes, 2 writes, with and without a rollout | holds, up to 826,595 states |
| An eviction marker stamped "now" | broken variant | loses a newer write, as it must |
| Some live node holds every acknowledged delete, even under a later live entry | 3 nodes, 2 writes, with and without a rollout | holds, up to 1,687,936 states |
| The same, with a value from before the delete | 2 of 3 nodes replaced, 3 writes | holds, 26,044,613 states (slow) |
| A handoff moves only a node's newest entry | broken variant | loses a delete, as it must |
| One exit ack with one crash | limit of the design | loses data, which is why `need` is 2 |
| Two exit acks with default async writes and one crash | limit of the design | loses data, which is why `WriteAcks: 2` exists |

Witness runs prove these passes are not vacuous. They show every original node can leave after handing data to a peer, for the design's rollouts that a release really happens during the rollout, and that a delete under a live entry outlives every original node. All 46 checks in `scenarios.tsv` give the expected verdict, 43 by default and 3 with `SLOW=1`.

The model's scope is small. No single run combines the largest values. Each row in the table states its own bounds. It treats versions as totally ordered, which is last-writer-wins without a merge rule. "Active" in the model means `Joining` or `Serving`. A transfer is one atomic step, because versions only grow, so a delayed transfer acts like an earlier one. An acknowledged write in the model is one a node has stored, so a default `Set` still in the outbox is outside the safety claim. The exit gate's empty-outbox condition covers it in a graceful drain, and that condition is not modeled. The model does not cover network partitions, placement, clocks, TTLs, or the wait in `Open`. Eviction is modeled as a discard of one version, so `NoLoss` means an acknowledged write survives unless an eviction discarded that version or a newer one. The model covers the marker, its spread on the write path, dropping it, and an acknowledgement that rests on it. It covers a delete under a live entry, a handoff that carries it, and an eviction that leaves it as the key's entry. With no TTL in the model, a delete lasts forever there, so `NoDeleteLoss` speaks for a delete's TTL and no longer. The model does not cover the fingerprint table or memory bounds, which Go tests cover. The result that two acks survive one crash is proven for R=2 only, and extending it to larger R is an inference.

## What simulation adds

TLC searches every order of a small model. [`internal/simcluster`](../internal/simcluster) runs the real code over seeded schedules, with far more nodes, keys, and faults, and it reaches what the model abstracts away: a transfer of several messages, late and repeated messages, the outbox, and a shard of many keys. Every delay, drop, and interleaving comes from one seed, so a failure replays exactly.

`TestRollout` replaces every pod while clients write from every phase, and checks `NoLoss` and `NoDeleteLoss` after each step. Each seed draws 2 to 5 pods, R from 1 to 3, and a mix of drops, repeats, reordering, stalls, clock skew, false deaths, short partitions, slow gossip, tiny chunks, and a second table.

| Run | Schedules | Steps | Result |
| --- | --- | --- | --- |
| Graceful | 50,000 | 127M | no loss, and every drain left through the gate with `min(R, 2)` acks for every shard |
| One crash at R=2 with `WriteAcks: 2` | 50,000 | 223M | no loss |
| Each wave starts before the last is ready | 50,000 | 91M | no loss, and the same for every drain |
| One crash, with the false acknowledgement below allowed | 50,000 | 229M | no loss |

These are measured, on seeds after 13,000,000, and a run prints the model's witnesses so a pass cannot be empty. A relaxed exit stays possible by design, and a schedule with no crash fails if one happens, so a fresh seed that relaxes is news. CI runs 5,000 schedules of each. To run more, use `go test ./internal/simcluster -run TestRollout -schedules=50000 -timeout=4h`, which took about 40 minutes on 10 busy cores. Seeds start at 1, so that repeats the same schedules. To run seeds nobody has run, use `go test ./internal/simcluster -run TestRollout -seedbase=13000000 -schedules=50000 -timeout=4h`, which starts after seed 13,000,000. To replay one seed, add `-seed=N -v`.

A pass only means something if the suite can fail. `TestEveryBrokenVariantLosesData` removes one rule at a time and must see the loss TLC saw, and `TestStoredReceiptTraces` replays four of TLC's own traces against the real code.

Simulation also reaches schedules TLC cannot, because TLC's transfer is one atomic step and it has no outbox. None of these is a flaw in the protocol, so the spec did not change.

Two were bugs in the first version of this code. Review found both, not a random seed, because the schedules could not yet reach them. Each then failed in simulation before its fix, and the schedules now reach the first.

- A repeated request for the next chunk let the last chunk overtake one the receiver never merged, which acknowledged a transfer that had not finished and lost data.
- One crashed target held a drain's queue until the drain relaxed to one acknowledgement. That acknowledgement could be the dead target's, which lost a write made with `WriteAcks: 2`.

Fresh seeds found a third, which lost no data and cost a drain its second acknowledgement. A receiver asked for every entry it did not hold byte for byte, so a sealed shard that had gone stale moved whole on every attempt, and one lost message restarted all of it. In one failing drain, 33 attempts of up to 28 messages earned one acknowledgement, where a rate of about 16% an attempt predicts five. Of the 675 keys those attempts asked for, none was older at the receiver. The two owners held something newer or an eviction covered the key, and the other three nodes kept freeing the shard. It is rare. With the old rule, 3,000 schedules forced into the shape that stalled, LRU with 5% drops and tiny exchanges on seeds 1 to 3000, relaxed one drain, and none with either LRU or the drops turned off. With `Shard.Lacks` those 3,000 relax none, and so do 25,000 fresh schedules of that shape at seed base 45000000 (measured). The change is a `Transfer` whose `Max` changes nothing, so the spec did not change. `Broken.ExactRefs` restores the old rule, and `TestADrainOfAStaleShardEarnsItsSecondAck` then fails on the three seeds that found it.

Two are rules the code has had from the start, and removing either loses data in a way TLC cannot show.

- A late acknowledgement must not count toward a later seal, because that is a stored receipt. It loses data with no crash.
- The outbox must not fold a delete into a later write, or no node may hold the delete.

A receiver that frees a shard after comparing it refuses to acknowledge, so that an acknowledgement is always true when given. This one is a rule and not a fix. Exchanges reach this state about 2 times in 5 schedules, and with the rule removed the receiver gave each of those false acknowledgements and no schedule lost data, because the receiver's own free had earned `need` acknowledgements from other nodes, and the trace matches a model `Transfer` at the moment of the comparison.

[`model/README.md`](../model/README.md) names the code behind each spec action and each place the code differs from the spec.

## How this design was chosen

Two designs competed. One derived placement on every node. The other published an epoch-numbered assignment table from a rotating scribe. A cross-judge on a different model family scored them independently and recommended derived placement.

This design takes derived placement as the base, because safety rests on no shared structure and there is less to build. The table design needed scribe election, fork ordering, and table distribution, then needed the same acknowledgement path anyway, because its table could not be trusted to gate exit.

| Taken from the table design | Why |
| --- | --- |
| Seal, hand off, free | Replaces the receipt book that TLC broke |
| `Shutdown(ctx, quiesce)` and `Ready() error` | The stop order cannot be wired wrongly |
| 64 digest buckets per shard | A mismatch moves 1/64 of a shard's refs |
| Treating concurrent drains as normal | Keeps `maxSurge` from being read as a guarantee |

The exploration also rejected three other ideas. Raft over membership fails because voters would change at every rollout step with no disk. A Kubernetes Lease needs client-go and RBAC, and ties the library to Kubernetes. Per-key rendezvous with no partitions leaves no unit for digests or handoff.

## Decisions for v1

| Question | Decision |
| --- | --- |
| Build this, or use Olric? | Build it. The Olric comparison above stays as context. |
| Conflict rule | Last-writer-wins by default, with `Merge` per table. Owner aggregation is out of v1. |
| Stalled sync | `ReadyTimeout` defaults to 60s, then `Ready` returns nil so a deploy can continue. Zero blocks instead. |
| Memory limit | Set per table. See [memory limits](#memory-limits). |
| Value encoding changes between images | A decode failure counts as a miss, and `Stats` counts it. You version your own value types. |
| Security between nodes | Optional shared key for gossip, and TLS with a shared cluster secret on the data stream. Mutual TLS is on the roadmap. |

## Memory limits

Every table has a TTL, and tombstones rely on it. A write expires at its stamp's time plus the TTL, and no entry stores another expiry. A later write therefore expires later on every clock, so a tombstone outlives everything it beat, and a stale replica cannot bring back a key after its tombstone has gone. An entry that has already expired when it arrives needs no holder, so `apply` accepts it and keeps nothing.

`MaxBytes` caps what one table charges for its entries on one node, and each table chooses what happens at that cap. Each entry is charged its key, its value, and 160 bytes. The charge tracks the heap and is not the heap, so [size a pod](#size-a-pod-from-maxbytes) from the measured bound. Only a write that adds a key can be refused or cause an eviction. A change to a key the node holds and any delete tombstone always apply, because refusing them would leave a stale replica, so these can pass the cap by what they add. The exception is an entry larger than `MaxBytes`, because a replica without that key could never take it. `Set` fails such an entry with `ErrFull` at the call, even for a key the node holds.

- A TTL-only table is the default. `Set` returns `ErrFull` for new keys until entries expire. Writes pay for at most 64 scans per TTL, so a refusal can outlast an expiry by up to TTL/64.
- A table with `Eviction: synccache.LRU` evicts its least recently used keys on that node, and each eviction frees the whole entry.

Eviction is a replicated delete of one version. The evicting node removes the entry and sends an eviction tombstone that carries the victim's own `Version`, and that tombstone follows the normal write path. It beats the victim and any older live entry, and it wins a tie against a live entry at an equal version. A concurrent `Set` with a higher `Version` survives on every replica, even if the evicting node never saw it. The cost is that one node's memory pressure removes that version from every replica.

A node does not store an eviction tombstone as an entry. It holds a key fingerprint and a `Version` in a table of its own, outside `MaxBytes`, digests, refs, and `Read`. The tombstone expires when its victim would have.

An eviction never removes a delete. A user `Delete` writes a tombstone that is an entry stamped at the delete, so it holds for a full TTL, counts against `MaxBytes`, and is never dropped. On a table that evicts, a later `Set` does not replace it. The delete stays under the live entry as an entry of its own, with its charge, its own ref, and its place in digests, and it expires on its own TTL. Evicting the live entry leaves the delete as the key's entry, and the eviction still frees the live entry's whole charge. A tombstone that a full budget can drop therefore never stands in for a delete.

Because a delete under a live entry is an entry, the exchange moves it. A node that received only the later write has a different digest, so it pulls the delete from any replica that holds it. A later write can overtake a delete on its way to a node, and this is how the delete still arrives. A handoff carries the delete, and the exit gate covers it, so through a graceful rollout some live node holds every acknowledged delete until its TTL ends (TLC, with no crash).

A value from before a delete can still return on a node that has not heard the delete. That node must have evicted the later entry, dropped its eviction tombstone, and taken the old value from a stale replica. The value lasts until the next exchange with a node that holds the delete. If every node that held the delete crashes first, the value lasts until its own TTL ends.

A key's state is three maximums: its newest delete, its newest eviction, and its newest live entry above that eviction. The key holds the delete, and the live entry too if that is the higher of the two. That is why `apply` gives one answer in any order. A table that does not evict keeps no delete under a `Set`, because nothing removes that `Set` before everything the delete guarded has expired.

Eviction tombstones have their own budget of `MaxBytes`/16, with a floor of 128 KiB. Each is charged 128 bytes, against 65 to 111 bytes on the heap (measured, and flat over 20 turnovers of the budget), so a 30 MB table holds about 14,600 of them. That covers one 30s anti-entropy pass at about 490 evictions a second (derived). When the budget fills, the node drops its oldest tombstone, and raising a tombstone's version makes it the newest.

An evicted key can return. A replica that still holds the key can hand it back through anti-entropy once a node has dropped its tombstone, and the key may come back at an older version than the one evicted. It then lives until that entry's own TTL ends. For a cache this costs one stale read and some memory, and nothing else.

Eviction tombstones travel only on the write path. They hold no key, so the exchange cannot list or send them, and a shard handoff leaves them behind. A replica that misses one keeps its copy until that copy expires, and a new owner can refill the key. A table that does not evict ignores an eviction from a peer, which can only happen while a configuration change rolls out. It has nowhere to hold a tombstone, so it keeps its record until that expires.

Digests count only entries, so holding, dropping, or expiring an eviction tombstone changes no digest. Two replicas differ only where one holds a live entry and the other holds a tombstone that covers it. Each anti-entropy pass then lists that entry again, and the receiver asks for nothing. The difference ends when the tombstone goes, because the receiver then takes the entry, or when the entry expires. An entry at or below a tombstone's version expires no later than the tombstone, so the difference lasts at most one TTL past the victim's stamp.

A tombstone is keyed on a 64-bit fingerprint under a seed each node draws for itself, and not on the key hash. The key hash is unseeded wire format, and two keys that share it can be found in minutes on a laptop (measured), so a tombstone for one crafted key would otherwise refuse writes to another. Nobody outside the node knows the seed, and the fingerprint never leaves the node.

An LRU table returns `ErrFull` only when evicting everything it may would still leave no room. Delete tombstones and sealed shards hold bytes that no eviction frees, and an entry larger than `MaxBytes` can never fit. The table checks this first, so a refused write evicts nothing. Otherwise a write evicts its least recently used keys until it fits. Each eviction frees at least 160 bytes, so a table past the cap catches up on its next new key, and that key can evict more than its own size. A race can still return evictions with an error, because a seal or a delete can land between an eviction and the retry. Those evictions stand, and the caller replicates them. With room for 1000 entries of 64 bytes, a table took 1400 new keys inside one TTL and kept 1000 of them live (measured).

`Merge` tables cannot use `LRU`, because a tombstone breaks a merge rule's associativity. `Define` rejects that combination. A merge table has no deletes for the same reason, so `Delete` on one fails with `ErrMergeTombstone` at the call.

### Size a pod from `MaxBytes`

`MaxBytes` is not the memory a process uses. In every case measured, the live heap of one table on one node, after a garbage collection, stayed within this bound:

```text
  1.25 x MaxBytes              entries
+ max(MaxBytes/16, 128 KiB)    eviction tombstones, LRU tables only
+ 1.1 MB                       the table's 1024 shards, 0.6 MB, and their maps, up to 0.5 MB
```

`TestHeapStaysInsideTheDocumentedBound` measures this on Go 1.26.4, arm64, for a table at its cap and again after new keys have turned it over four times. It fails if any case passes the bound. Rerun it with `go test ./internal/store -run TestHeapStaysInsideTheDocumentedBound -v`. This is a measured limit and not a proof, so a shape nobody has tried could pass it.

How much of the 1.25 you use depends on your entries. The table gives heap per byte of `MaxBytes` after churn on a 16 MiB table, with tombstones and the empty table's 0.6 MB left out (measured).

| Entries | Heap per byte of `MaxBytes` |
| --- | --- |
| Values that fill a size class, such as 64 B, 1 KiB, 4 KiB, or 32 KiB | 0.94 to 1.00 |
| Values under 64 B | 1.04 to 1.13 |
| Values just past a size class, such as 1025 B, 4097 B, or 32,769 B | 1.01 to 1.21 |
| Values of 256 KiB and up | 0.88 to 0.96 |
| 64 B values with keys of 8 B to 129 B | 0.96 to 1.05 |
| Values that grew from 0 B to 4 KiB during the churn | 0.99 |

The heap passes `MaxBytes` in several of these rows before tombstones and the fixed cost, so leave the headroom. Small entries pass it because Go map slots cost more than the 160 bytes allow once a shard's map has doubled. Awkward sizes pass it because Go rounds an allocation up to a size class and the charge counts the bytes you wrote. Go rounds a 32,769-byte value up to 40,960, which makes 1.25 the allocator's worst case (derived). A table whose values fill their size class stays near 1.0.

A small table pays more per byte, because each of its 1024 shards keeps a Go map of 250 to 500 bytes once it holds entries, however little those entries weigh. A 1 MiB table reached 1.45 per byte when tiny values gave way to 32,769-byte values (measured). The last line of the bound covers this, so the bound still held at 1 MiB.

Delete tombstones and key changes add to the bound, because they can pass the cap. An LRU table that took a delete under every entry charged 35.6 MB against a 16 MiB `MaxBytes`, and held 32.4 MB (measured). The heap followed the charge, so count a table's deletes per TTL as extra bytes at the key plus 160 each.

The garbage collector adds the rest. With the default `GOGC=100`, the heap grows to about twice its live size before each collection. Peak heap in use measured 1.96 to 2.25 times live heap, and process RSS measured about twice live heap plus 10 MB. So set:

```text
pod memory limit >= 2.25 x (sum of table bounds + your application's live heap) + 10 MB
```

A 30 MB LRU table in an application with 20 MB of its own live heap has a table bound of 41 MB, so the limit is about 147 MB (derived). If you know your values fill a size class, use the measured 31 MB in place of the bound, which gives about 125 MB (derived). Setting `GOMEMLIMIT` lets a pod run tighter, because the collector then works harder as the heap nears it. With 31 MB of live heap, `GOMEMLIMIT=48MiB` held RSS at 50 MB with no slowdown. `GOMEMLIMIT=36MiB` doubled the run time, and RSS still reached 44 MB, because the limit is soft. Keep it at 1.6 times live heap or more (measured, one run each).

The outbox is outside this formula. It usually holds a few milliseconds of writes. A default `Set` from a non-owner whose targets are all at `MaxBytes` has no other copy, so the outbox keeps it until a target has room or its TTL ends, and a target then accepts it and keeps nothing. That queue can reach your rate of new keys times the TTL, and nothing bounds it by bytes. At 1,000 new keys a second with 1 KB values and a 2 minute TTL, it reaches 120 MB (derived). Until that changes, size `MaxBytes` so that owners do not fill. `WriteAcks: 1` does not shrink this queue, but it tells the caller that nobody took the write.

## Roadmap

- Mutual TLS between nodes, which needs certificate distribution.
- Owner aggregation for high-volume exact counting.
- A second digest level for shards past a few million entries per node.

## First implementation step

Build `place` and the reconcile planner as pure functions, with a deterministic in-memory cluster that fakes membership, peers, and the clock. Replay every row of the failure table against it before writing network code.
