# synccache design

synccache is a Go library that keeps shared in-memory state alive while the pods that hold it are replaced. You embed it in your application, like groupcache. Unlike groupcache, each entry lives on R nodes, and a pod that shuts down hands its data to another node before it exits.

This document explains the design and why it has this shape. The drain and release protocol is specified in [`model/Drain.tla`](../model/Drain.tla) and checked by TLC, and [what the model proves](#what-the-model-proves) lists its scope.

Numbers carry a label. Measured means someone ran it. Derived means computed from stated inputs. Guessed means picked by judgment.

## What synccache promises

synccache is built for a worker tier on Kubernetes that ships a new image every 5 to 10 minutes at peak, which replaces every pod each time.

- A graceful rollout loses no acknowledged write, provided a live non-draining node exists and each drain finishes inside its grace period.
- A node that holds the last copy of data does not exit until another node has acknowledged it, or until its shutdown deadline ends.
- Reads and writes never wait for a coordinator, because no coordinator exists.
- Replicas converge. Consistency is eventual. A read is usually a few milliseconds stale, and during a rollout a replica that missed a write can serve the older value until the next anti-entropy pass, up to 30s later. At R=1 there is no replica, and an acknowledged write can instead read as a miss on every pod until a release or a flush lands, even at `WriteAcks: 1` ([measured](#what-real-processes-add)).
- A node in a key's write set that has reconciled the shard reads its own `Set` and `Delete` at once. [What a `Get` sees right after a write](#what-a-get-sees-right-after-a-write) says what every other node gets, and how `WriteAcks` changes that.

synccache does not promise these things:

- It does not survive every pod dying at once. A `Recreate` rollout, a scale to zero, or a zone holding every replica loses all data. No design without disk avoids this.
- It does not outlast SIGKILL. `terminationGracePeriodSeconds` caps every drain, and a drain that runs out of time behaves like a crash.
- It does not protect a write from a crash in the moment after you write it. A default `Set` returns once the write is queued, possibly before any owner holds it. `WriteAcks: 1` waits for one holder, and `WriteAcks: 2` also survives one crash during a rollout at R=2.
- It does not hold a default `Set` forever if nobody has room for it. Such a write waits in the outbox and ends with its TTL. See [what a full cluster does](#what-a-full-cluster-does-to-a-write).
- It does not count exactly under the default conflict rule. See [versions and conflicts](#versions-and-conflicts).
- It does not order a `Delete` behind a `Set` when the node you delete through runs behind the writer's clock, and neither does a `Set` behind a `Set`. A `Delete` that loses returns nil, and the value stays until its TTL ends. See [versions and conflicts](#versions-and-conflicts).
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

The public API is `Define`, `Open`, `DNSSeeds`, `Table.Get`, `Table.Set`, `Table.Delete`, `Cache.ID`, `Cache.Ready`, `Cache.Shutdown`, and `Cache.Stats`. It hides membership, placement, digests, clocks, and repair. You choose R, the TTL, the merge rule, and `WriteAcks`, because those are product decisions. `TestThePublicAPINamesNoPrivateType` fails if an exported signature or field names an internal or memberlist type.

A table belongs to one running `Cache`, because `Get` and `Set` take no `Cache` of their own. `Define` panics on a config that can never work, because it runs once, in code, where a developer sees the panic. That covers a missing name, TTL, or `Replication`, `Merge` with `LRU`, and `WriteAcks` above R.

A value crosses the network as JSON, and `Set` encodes it before it returns, so nothing of the caller's stays behind. The store, the outbox, and a link's queue all keep the bytes they are given without copying them, and these bytes belong to nobody else. JSON also suits `Merge`. Replicas compare hashes of the merged bytes, and `encoding/json` sorts map keys, so two replicas that merge to one value hold the same bytes. Gob orders a map at random, and those replicas would never agree.

## One rule keeps the data safe

> A membership view decides where a node sends data. Only an acknowledgement that is true at this moment decides when a node may discard data.

Membership views differ between nodes for about half a second after every change ([measured](#how-fast-a-phase-spreads) at N=20). A design that trusts them must be wrong some of the time. In this design a wrong view costs an extra copy or a stale read. It cannot cost the last copy.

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

Three answers end a target's place in the outbox sooner. A stamp too far ahead fails the write. A target that can never take the write drops out and is counted, which happens only when a rollout changes a table's configuration, so that two nodes disagree about the table. A target at `MaxBytes` drops out once some node has applied the write, because the exchange can bring the write there when it has room. `Stats.FullTargets` counts each one, because that write has fewer than R copies until then, and a `WriteAcks: 2` caller gets `ErrTooFewAcks`. A write that nothing else holds stays, because the outbox is its only copy. The node asks that target again every second and not every 100ms, because only time makes room.

`MaxOutboxBytes`, 16 MiB by default, caps what new writes may add to the outbox. Each place in the outbox charges the write's key, its value, and 640 bytes, so a write to two targets charges twice. The cap only ever refuses what is new. An accepted write is never dropped to make room, so moving a write to a new target can pass the cap, as a delete can pass `MaxBytes`. An empty outbox takes anything, so a value larger than the cap can still leave.

| At the cap | What happens |
| --- | --- |
| A write this node holds, with `WriteAcks` of 0 or 1 | `Set` returns nil. The write skips the outbox, and the next anti-entropy pass brings it to the other owners. `Stats.OutboxBypassed` counts it |
| A write this node holds, with `WriteAcks` of 2 or more | `Set` fails with `ErrTooFewAcks` at once, and this node keeps the write |
| A write nobody holds | `Set` fails with `ErrFull`. Nothing is applied or queued. `Stats.OutboxRefused` counts it |
| An eviction | It stays home, and `Stats.EvictionsUnsent` counts it. Replicas keep their copy until it expires |

`Get` answers locally if this node owns the shard, has reconciled it, and holds an entry for the key. A delete is an entry, so a tombstone ends the read there as a miss, as a value ends it as a hit. Everything else asks the read order, and that includes a key an owner holds nothing of. A node that enters a write set pulls once, and a writer whose view lags can still send past it, so an owner can lack a key the other owners hold. Before this rule, the last pod to join a rollout answered a miss for an acknowledged key for up to 26s, until anti-entropy reached it ([`lag-before.log`](runs/p5/lag-before.log)). A true miss costs a round trip, which a caller about to refill from upstream will not notice. A `Joining` node never answers from its own partly filled shard first.

`Get` asks the first node in the read order and moves to the next at a miss, or after 5ms. There is no quorum, so it returns the newest answer it saw. Each answer carries the version of what that node holds and says whether it is a delete. A hit ends the read at once unless a newer delete came first. A delete counts as a miss that an older hit cannot undo, and a newer hit beats it, so a `Set` after the delete is a hit. Once everyone has been asked and one node has missed, a node still silent one hedge later counts as a miss, because it may be dead and not yet declared so, and that must not cost every miss a timeout. A replica slower than that loses to the miss. `Get` fails with `ErrNoAnswer` only when nobody answers within 1s.

A hit that ends the read at once keeps a remote `Get` to one round trip, and it has a price. A read that reaches a stale replica first never hears of the delete behind it, so it returns the deleted value until anti-entropy repairs that replica. Waiting for every owner would close that gap and charge every remote hit the slowest owner, which is the wrong trade for a cache that promises eventual consistency.

An answer passes the check a write passes. A stamp more than 5s ahead of this node's clock counts as a miss, and `Stats.StampsRefused` counts it, so one bad clock cannot hide a value behind a delete. A stamp inside that limit moves this node's clock, as a write's does, so a later `Set` here beats what the `Get` saw. An answer from a node the read did not ask goes nowhere.

A local answer does not ask anyone, so the same race can return an older value, and a local delete can hide a newer `Set` the same way. Anti-entropy repairs that replica within one pass.

A read risks no data, so it takes none of the node's locks. It reads an atomic copy of the placement, and `Shard.Lacks` is safe beside it because `Store.Lookup` changes only LRU order. That keeps a read off the node lock, which a tick, a flush, or a new view holds for milliseconds at a time.

### What a `Get` sees right after a write

A node in a key's write set that has reconciled the shard reads its own writes. `Set` and `Delete` apply locally before they return, and `Get` answers from that shard, so it returns the value, or a miss after a `Delete`, at any `WriteAcks`. A replica that has yet to apply the write changes nothing.

Two kinds of node fall outside that. A node outside the write set holds none of the write, so its `Get` reads what the owners hold. A node still pulling the shard asks the read order before its own shard, because that shard may be behind a later `Set`, so it acts like a node outside until the pull ends (`TestADeleteOnAShardStillPullingLeavesTheReadToTheReadOrder`).

`WriteAcks` is what a caller uses to get more. This table counts how often a `Get` right after a write returned the older state. It comes from `TestReadYourWrites` on three real nodes at R=2 over loopback, with 100 trials a cell ([`read-your-writes.log`](runs/p5/read-your-writes.log)). Each cell gives `Set`, then `Delete`.

| Writer and reader | `WriteAcks: 0` | `WriteAcks: 1` | `WriteAcks: 2` |
| --- | --- | --- | --- |
| One node, in the write set | 0, 0 | 0, 0 | 0, 0 |
| One node, outside it | 99, 100 | 0, 0 | 0, 0 |
| The second owner writes, a node outside reads | 98, 97 | 100, 99 | 0, 0 |
| One node outside it, and the first owner refuses the write, over 20 trials | | 20, 20 | |

Each row has a reason.

- **`WriteAcks: 0` from outside the write set.** The write waits for the next flush, within 5ms, and the `Get` leaves first.
- **`WriteAcks: 1` from outside the write set.** Every owner took the write, so no read was stale. That is not a promise. One flush sends to every target, and the `Lookup` follows the `Writes` on the first owner's stream, so the first owner answers after it applies the write. The ack can come from the second owner, though. When the first owner refuses the write, as a draining node does, the `Get` read the older state every time.
- **`WriteAcks: 1` from a node in the write set.** This adds nothing for a reader elsewhere. The node's own apply is the ack, so the call returns before anything leaves.
- **`WriteAcks: 1` from a node still pulling the shard.** This adds nothing for the node's own reads either. Its copy is the ack, its `Get` asks the read order first, and the `Lookup` leaves before the `Writes` do, so the first owner answers with what it held before the write (`TestANodeStillPullingAcksItsOwnWriteAndReadsPastIt`).
- **`WriteAcks` equal to R.** R nodes of the write set hold the write before the call returns, or the call fails. With no node joining those are the owners, so a `Get` on any node reads it. A rollout changes that twice. A joining node is in the write set, so its ack can stand in for an owner's ([`joiner-ack.log`](runs/p5/joiner-ack.log)), and that owner can answer with the older value until the write reaches it. A node that is pulling can also sit at the front of the read order, and it can answer with an older value until the pull ends.

So a caller who reads through the node it wrote through uses `WriteAcks` of at least 1, because it cannot tell whether that node is in the write set. That holds only while no rollout runs. A rollout adds the node still pulling and the first owner that refuses, and both leave that read stale. A caller who reads through any node, or who reads through its own node during a rollout, uses `WriteAcks` equal to R, which narrows a rollout's window and does not close it. Reads carry no session, so nothing more is on offer. [A real Deployment at R=3](#what-a-read-right-after-a-write-sees-on-kubernetes) measures both.

## Join and sync

1. `Open` draws a boot nonce, starts gossip, publishes `Joining`, and blocks until the node has a membership view.
2. Peers add the node to the write set wherever it is `incoming`, so writes reach it during sync and no catch-up phase exists.
3. The node pulls each `incoming` shard from `owners`, then `outgoing`.
4. When every `incoming` shard has reconciled, the node publishes `Serving`, and `Ready` returns nil.

`Open` returns only once this node knows the cluster, so your code can never hold a `Cache` without a view. A node with no view would see only itself, treat itself as the owner of every key, and write to the wrong place. A nil `Seeds` means this node is the first and has nobody to wait for. Otherwise three outcomes end the wait:

| What the seeds do | What `Open` does |
| --- | --- |
| A peer answers | Returns with the full member list, which memberlist delivers in one TCP exchange |
| Seeds list no other address for 3s | Returns as the first node of a new cluster |
| Seeds list peers and none answer | Keeps trying until `ctx` ends, then returns an error and no `Cache` |

Waiting for a view is not waiting for sync. `Open` returns while the node is still `Joining`, so `Set` works during sync and goes to the real write set. Only `Ready` waits for sync. If `Open` returns an error, you choose whether to fail startup, which lets Kubernetes restart the pod, or to run without the cache.

`ReadyTimeout`, 60s by default, makes `Ready` return nil anyway after a stuck sync, so a wedged cache does not block a deploy forever. Set it to `NoReadyTimeout` to let a stalled sync stop the rollout. A zero `Config` has to mean the default, so zero cannot mean "wait forever". A table at `MaxBytes` can refuse what a pull offers, which is one way a sync stalls.

## Drain and handoff

`Shutdown(ctx, quiesce)` runs these steps:

1. Set the phase to `Draining`. `Ready` starts returning `ErrDraining`.
2. Seal every shard under its lock. A sealed shard refuses inbound writes and handoffs, and the refusal carries the phase. The seal is the snapshot, and nothing can arrive after it.
3. Publish `Draining` and start `quiesce`.
4. Push every held shard to the write set. Each receiver checks its own phase and merges under the same shard lock, so its acknowledgement proves it was not draining at that instant, and that it holds everything offered, apart from entries an eviction covers.
5. If a peer refuses, offer further down the rank. Any non-draining member may take a shard, and it passes the shard to the owners later.
6. When the gate opens, flush, call `memberlist.Leave`, and return the report.

`Set` from your own handlers during a drain writes through synchronously to the write set, and returns `ErrNoCarrier` if nobody acknowledges. So does a `Set` after the node has left. You see the failure, so nothing vanishes silently. `Get` keeps working. A draining node asks the owners first, because the read order puts them first, and it falls back to its sealed shard.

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

A drain starts every shard with no acknowledgements, even one that a release had sealed, so the gate counts only what this drain earned. An exchange that goes silent for `StepTimeout` ends every exchange with that peer, so a crashed target costs one timeout and not one per shard. Otherwise a drain of many shards spends its first half waiting, then leaves on one acknowledgement, and that can be the dead target's. A queued write holds the gate until each target applies it, the view drops that target, or one of the answers in [Writes and reads](#writes-and-reads) ends its place. A crash that goes unnoticed past `ctx` therefore ends the drain with `ErrDrainIncomplete`, though another target may hold the write.

One acknowledgement is enough when nothing crashes. It is not enough during a rollout with crashes, even with two copies of every write. A node exits on an ack from a peer that already held the data, the copy count falls to one, and that peer crashes. Waiting for two acknowledgements closes this at R=2, and only for writes made with `WriteAcks: 2` (TLC, one crash). A default async write can still die with its one holder before any handoff starts.

The second half of the budget drops to one acknowledgement on purpose. Without that, one stalled peer holds the gate shut until SIGKILL, and if the stalled drain is the only carrier the data dies with it. A relaxed exit leaves one custodian, which beats none, but TLC confirms it loses the data if that custodian then crashes. The report names every relaxed shard.

Concurrent drains are the normal case, not an edge case. Kubernetes moves on when a new pod is ready, so several pods can drain at once. The gate handles any number, as long as a non-draining member exists.

A cluster of two at R=2 always takes the second half of the budget. Only one carrier exists, and `need` is two until half the budget has gone, so the drain waits, drops to one acknowledgement, and exits with its shards in `ShardsRelaxed`. A release checks that enough targets exist before it seals. A drain does not, and that matches the model: a drain has no choice but to leave, so it waits for a joiner that may yet arrive. Keep a surge pod up, as `maxSurge: 1` does, and this does not happen.

`ctx` ends the drain, and it can do that early. A `ctx` with no deadline gets the 25s budget, because a drain needs a deadline to know its halves, and cancelling such a `ctx` still ends the drain at once. After the gate opens, `Shutdown` takes up to 3s more to leave the cluster: memberlist's leave takes about 600ms at N=5 and 1.6s at N=2 (derived from 8 sends to up to three peers a round at the 200ms gossip interval, and the drains in [the rollout runs](runs/p5) match it). So give `Shutdown` a `ctx` at least 5s shorter than `terminationGracePeriodSeconds`. `quiesce` gets the same `ctx`, and an error from it comes back joined with any `ErrDrainIncomplete`, so `errors.Is` still tells the two apart.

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

A delete stamps the upper half of its millisecond's logical range, at `max(last+1, now) | 1<<15`. A `Set` stamps the lower half unless its clock has already passed a delete. So a delete beats a `Set` of its own millisecond that never saw it, and whatever follows a delete on one clock stamps past it. `Version.After` stays the only comparator, so merge, `Lacks`, the eviction markers, the `Get` fold, and the oracle cannot disagree about which entry won. That matters, because a receiver that keeps a tombstone while `Lacks` calls the value newer asks for that entry on every attempt, which is the shape of the drain that [lost its second acknowledgement](#what-simulation-adds). Before this rule the two stamps tied and the writer's random tag decided. A delete that lost returned nil and changed nothing, and every replica kept the value for its TTL.

I measured two ways to write this rule, on five real processes at R=2 ([`delete-options.log`](runs/p5/delete-options.log), [`delete-measured.log`](runs/p5/delete-measured.log)). In each run, three workers spend 30s doing a `Set` through one pod, a read through that pod until it returns the value, and a `Delete` through another pod at once, while background `Set`s run at the rate shown. About 2 deletes in 5 landed under 1ms after their `Set`. After each delete, the worker reads the key through every pod until none returns it. The table counts deletes some pod still returned 8s later. A delete like that costs its worker the 8s, so runs that undo more deletes make fewer.

| Rule | 200 `Set`s a second | 2,000 `Set`s a second |
| --- | --- | --- |
| The tag settles a tie, as before | 8 of 144 | 9 of 113 |
| A tombstone wins an equal stamp | 3 of 249 | 5 of 229, and 5 of 250 in a second run |
| A delete stamps the upper half | 0 of 332, and 0 of 326 at this PR's code | 0 of 345, and 0 of 340 at this PR's code |

A tombstone that wins an equal stamp fails once the writer ticks in that millisecond, because the `Set` then beats the delete on stamp and no tie exists. All 4 undone `Set`s the probe printed for that rule carried a logical of 1 or 3. It also needs a comparator that knows an entry's kind at every site that now holds only a `Version`. The upper half has neither problem.

The rule has a price, and it is the mirror of what the rule buys. A `Set` in the same millisecond as another node's `Delete` loses, even if the `Set` came second, and it may have been acknowledged. It reads as a miss. With a `Delete` through one pod and a `Set` through another straight after it, the `Set` read as a miss on every pod in 5,177 of 6,568 pairs that took under 1ms ([`delete-measured.log`](runs/p5/delete-measured.log)), against 807 of 2,118 when the tag decided ([`delete-options.log`](runs/p5/delete-options.log)). A forced 3ms gap gave 0 of 5,622, and 0 of 4,965 with the tag deciding, so a tie is the only cause. The 79% under the rule is about twice the 38% under the tag, which is what a tag that gave each side half the ties predicts. For a cache that is the right way round. A miss costs a refetch, and a stale value served for a whole TTL costs a wrong answer. The oracle counts that `Set` as covered and not lost, because the delete is newer in the one order every replica applies. An older delete covers nothing, and the promise stays open for as long as a live node must hold the delete ([`model/README.md`](../model/README.md), difference 15).

The rule stops short in one case. A clock knows nothing of keys, so a node that has stamped or applied a delete of any key stamps past it for the rest of that millisecond on its own clock. A delete stamped by a clock that runs ahead keeps it there until its wall clock passes that millisecond. Its `Set` can then beat another node's delete of the `Set`'s key, and that delete changes nothing, as before. No stamp from a clock that ignores keys can close this. Say node A deletes k1 and node B deletes k2 in one millisecond, node C sees B's delete and writes k1, and node D sees A's delete and writes k2. Each write must stamp past the delete it saw and below the delete it did not, which is a cycle (`TestAWriteThatSawAnyDeleteOfItsMillisecondRanksAmongTheDeletes`). The case needs a delete in the same millisecond on the writer's clock, and every owner that applies a delete or node that reads one takes its stamp, so more deletes give it more chances. The runs below are too small to show a trend. With background deletes at about 520 a second, 2 of 269 deletes stayed undone, and at about 2,300 a second, 7 of 167 ([`delete-measured.log`](runs/p5/delete-measured.log)). The probe's own deletes are enough. In a rollout at R=1 with no background deletes, 1 of 140 stayed undone. Each of the 8 undone `Set`s the probe printed carried a logical above 32,768, which is this case and no other.

Clock skew stays open, because the operator chose last-writer-wins and a stamp is a node's own clock. A stamp moves only the clock that made it and the clock of a node that applies it or reads it, through `Clock.Observe` in `Store.Apply`, `Store.Receive`, and `onFound`. So a `Delete` through a node behind the writer's clock can lose to the `Set` it followed, with no tie involved. It returns nil, and the value stays until its TTL ends. A `Set` through that node loses to the earlier `Set` the same way. `TestWhatOrdersASecondWriteBehindAFasterClock` sends a first write through a clock 1s fast, then a second write through each kind of node, as a `Delete` and as a `Set`, with the same result for both.

| Second write goes through | It lands | Why |
| --- | --- | --- |
| The node that wrote the first | Yes | One clock orders both |
| A node whose `Get` returned the first | Yes | The read moved its clock. A read that returned an older value moves nothing (`TestAReadOfAnOlderValueOrdersNothing`) |
| An owner the first has reached | Yes | Applying the first moved its clock. `WriteAcks` equal to R promises this for every owner only while no node is joining the write set |
| An owner the first has not reached | No | Its clock has not moved |
| A node outside the write set, even after `WriteAcks` equal to R | No | Only owners applied the first |

A caller cannot tell which nodes own a key, so the two rows it can always use are the first two.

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
| Reads | usually one hop | usually one hop | a hit is always local |
| Crash | loses that node's shards | loses nothing unless all R die within the repair window | loses nothing |
| Drain | pushes everything it holds | mostly digests and refs | mostly digests and refs |
| Write fan-out | 1 | 3 | N-1 |

groupcache cannot sit underneath. `golang/groupcache` has only `Get`, filling on a miss through a getter, so it cannot hold a value you push. `Replicas(1)` is the same code path with R=1, and it gains a safe drain that groupcache lacks.

## Membership: gossip for membership, direct TCP for data

Use `hashicorp/memberlist` for membership and phases, and persistent TCP streams between peers for data.

| Option | Verdict | Why |
| --- | --- | --- |
| memberlist gossip | chosen | One dependency and about 100 lines of delegate code. Suspicion and indirect probes stop a CPU-throttled pod being evicted mid-rollout, which is the worst moment for it. |
| Direct connections | rejected | With no coordinator, each node needs N-1 heartbeats and a hand-rolled failure detector, which is hand-rolled gossip without its proofs. |
| EndpointSlice watch | rejected | It needs RBAC, ties the library to Kubernetes, and cannot carry `Joining` or `Draining`. |

Gossip stops being complex once you use a library for it. `Phase` rides in `NodeMeta`, and `UpdateNode` spreads it, so peers drop a draining node from placement in about 0.4s at N=20 ([measured](#how-fast-a-phase-spreads)). Cache data never rides gossip.

memberlist leaves two jobs to this library. A rejoin goroutine resolves seeds every 5s and calls `Join` on up to three unknown addresses, because memberlist forgets dead nodes and a healed partition would stay split. Any one answer merges the two sides, so a pass needs few, and a seed list full of dead addresses stays cheap. `NodeID` adds a boot nonce, because memberlist defaults `Name` to the hostname.

`NodeMeta` is four bytes: a format version, the phase, and the data port. Gossip is a boundary, so a meta that does not parse changes nothing, and the update is counted. Without that check a phase with no rule would panic in `Place` on every node that heard it.

The view merges each member's phase forward, so a stale update cannot revive a draining node. A member memberlist drops keeps its phase for 10 minutes in case a false death brings it back. memberlist calls in with its node lock held, so its callbacks only record the news. One view goroutine then calls `SetView`, which folds a burst of updates into one `Place`.

`Publish` runs under the node's lock, and memberlist can wait on a broadcast for seconds. So `Publish` only records the phase, and a goroutine of its own calls `UpdateNode` or `Leave`.

### How fast a phase spreads

A phase change reached every peer's `Node` in a median of 380ms at N=20, with a p90 of 487ms and a worst of 721ms in 60 trials, against 0.6s derived from three 200ms rounds. That is CI run 42328716833 on 2 cores, as 5 alternating runs of 12 trials per interval, and the five medians at 200ms ran from 358ms to 400ms. In the table, p50 and p90 are medians of the five per-run values, and the worst is the slowest single trial of all 60. The clock starts before `Node.Drain` and stops when each peer's `SetView` returns, so it includes the seal, `Place`, and the view goroutine. To rerun it, use `go run ./internal/peer/livecheck -scenario=spread -nodes=20 -trials=12 -gossip=200ms`.

Gossip rounds limit this, and the machine does not. The time follows the interval, and it fits about 50ms plus 1.6 rounds, while the 20 processes used 0.32 of 2 cores. The derivation runs a third high because it charges a full round per hop, and a node passes news on at its next tick, which is on average half a round away. These runs were on loopback, so treat them as a floor for a real network.

| Gossip interval | Every peer, median of 5 run p50s | Every peer, median of 5 run p90s | Slowest of 60 trials | p50 in rounds |
| --- | --- | --- | --- | --- |
| 100ms | 208ms | 256ms | 429ms | 2.1 |
| 200ms | 380ms | 487ms | 721ms | 1.9 |
| 400ms | 681ms | 800ms | 1,409ms | 1.7 |

memberlist stops sending an update after `RetransmitMult` times `ceil(log10(N+1))` sends per node, and a peer those sends miss hears it at the next push/pull. A node takes part in about two of those every 30s, so that wait averages 15s. With L sends per node, an epidemic misses about e^-L of its peers (derived, from `x = 1 - e^(-Lx)`). At memberlist's default of 4 that is 8 sends at N=20, so about one phase change in 150 misses a peer, and a rollout of 20 pods has several phase changes per pod. I set it to 8.

| `RetransmitMult` | Sends per node at N=20 | Miss rate, derived | Measured |
| --- | --- | --- | --- |
| 1 | 2 | 20% | 47 of 380 observers past 2s, which is 12.4%, or 18.5% corrected |
| 2 | 4 | 2% | 9 of 760 past 2s, which is 1.2%, or 1.8% corrected |
| 4, memberlist's default | 8 | 0.034% | 0 of 1520 observers in 80 trials, and one replacement took 40.2s to be seen. An earlier run had a 16.4s miss in 10 trials |
| 8, this library's | 16 | 1 in 10 million | 0 of 1520 observers in 80 trials, and the slowest replacement took 949ms |

The correction is there because those two rows ran with a 10s push/pull, so a miss could heal before the 2s cutoff counted it. At two push/pulls per interval, e^(-2×2/10) = 67% of misses are still waiting at 2s (derived), so a measured rate divides by 0.67. The model matched at 1 and 2, where misses are common enough to count. At 4 they are too rare to rate from 80 trials, and the stalls above show they happen.

These rows come from CI run 42327321928 on 2 cores, with `livecheck -scenario=spread -nodes=20 -trials=T -retransmit=M`, and `-pushpull=10s` for the first two. The 16.4s miss was in run 42326410765. The median stayed at 380ms to 391ms between 4 and 8, and each process used about 1.4% of a core in both. A miss costs a stale view and not data, and a refusal corrects a writer on its next try.

Crash detection took 5.55s to 6.58s at N=3 over five kills, and 6.25s to 7.50s at N=20 over six, against about 7s derived (measured, CI runs 42330592692, 42333265252, and 42333265453, `livecheck -scenario=converge -nodes=N`). The range spans the first to the last observer of every kill.

## The data stream

Each node dials a peer to send to it, and reads what peers dial in with. A pair of nodes has two TCP connections, each carrying one direction. No connection has two owners, and two nodes that dial each other at once have nothing to settle.

The first frame names who the dialer wants, so a pod on a dead pod's address refuses its mail. It also says where the dialer listens, for as long as its stream lasts. A joiner's first `Pull` usually beats gossip to a peer, and with no address to answer it the joiner sat out a whole `StepTimeout`. Three processes took 2.47s to agree with all of them `Serving` before this and 464ms after it, on CI (runs 42326013458 and 42326410765).

A frame is a 4-byte length and a payload. The encoding is hand written, because every field needs a check at this boundary, and a general decoder would allocate before it could refuse.

### A socket never blocks the node

`Send` runs under the node's lock. It puts the message on the peer's queue and returns, and the link's own goroutine does the encoding and the socket write. A message aliases nothing the node changes, so it can wait in the queue as it is.

A queue holds 32 MiB by the size of what it would encode to. A full queue drops the message, which `Cluster` allows, because the exchange and the outbox cope with any lost message. A slow peer therefore costs its own exchanges a timeout and costs nobody else anything. `MaxListings` exchanges can each have a chunk in flight to one peer. A chunk of 1024 entries weighs about 1.1 MB, so 16 of them pass 16 MiB and the last would be dropped, and 32 MiB leaves about half the queue spare (derived, and `TestAQueueHoldsAChunkFromEveryListingSlotWithRoomToSpare` holds it). Most of what a queue holds aliases the store, so a stalled peer costs less heap than its queue limit.

No store mutation leaves the node's lock in this design. Every frame that changes a store reaches it through `Node.Handle`, and `Shard.Lacks` relies on that: it proves "holds" under a read lock separate from the ack's write lock. The timer that frees expired entries obeys the same rule, because it runs inside `Node.Tick`. A scan of 1M records takes about 25ms, which is too long to hold the node's lock, so a tick sweeps 32 of a table's 1024 shards and carries on from there at the next tick. A whole pass takes 3.2s, each tick holds the lock for under 1ms at 1M records (derived), and a table with nothing expired pays one comparison. A sealed shard stays as it is.

### A peer cannot make a node allocate without bound

| Limit | Value | What it stops |
| --- | --- | --- |
| A frame before the handshake ends | 1 KiB | A stranger making a node read more than a hello |
| A frame | 64 MiB, refused from its length alone | A length that claims more than a listing can need |
| Inbound frames held at once, over all connections | 64 MiB | Every peer holding a full frame at the same moment |
| Items in a list | 16,384, and 2^21 for a listing and what a receiver wants from it, and never more than the bytes left can hold | A short frame that claims a billion items, or asks for a 512-byte answer in 12 bytes, a million times over |
| Sessions a `Pull` can open | 262,144 | A flood of `Pull`s, each of which lasts a `StepTimeout` |
| Connections | 1024 | Strangers holding goroutines |
| The handshake | 2s | A stranger who says nothing |
| One frame on the socket | 5s | A peer that sends half a frame and stops |

A listing is the one message that cannot be split, so it sets the frame limit. A ref takes 34 bytes and its key on the wire, and the store charges 160 bytes and the key for the entry behind it. A listing therefore cannot pass the bytes its table charges, wherever the keys fall. Any table of up to 62 MiB lists in one frame even if every key lands in one shard, and with evenly spread keys a table would need 62 GiB (derived). A full shard of 1024 entries with 64-byte keys lists in 100 KB, and one of 262,144 entries in 25.7 MB (derived, and `TestAFullShardListingFitsAFrame` encodes that one).

A listing past the limit never leaves its sender. `Stats.Oversize` counts it, its exchange times out, and a drain that needed it ends with `ErrDrainIncomplete`. That is a stall and not a false ack. `Set` fails with `ErrTooLarge` past 62 MiB, so that one entry past a full chunk still fits a frame. A flush splits a backlog at 1 MiB or 16,384 writes, so a queue of any size can leave, and a tick splits its offers at 16,384 shards, so a node can hold any number of tables.

Decoding copies what it keeps, because the store keeps what it is given and one small value must not pin a whole frame. A frame at the limit therefore costs up to 180 MB of heap while it is handled (derived: the frame, and 2^21 refs of 56 bytes). The budget means only one such frame exists at a time. A peer that sends one is either a member or on a network with no `SecretKey`, so a pod sized by [the formula below](#size-a-pod-from-maxbytes) can be run out of memory by a member that means harm. See [the trust model](#who-the-cluster-trusts). In normal traffic a frame is at most about one chunk, and the stream adds about 256 KiB of buffers per peer (derived), or 5 MB at N=20.

### Refused at the boundary

The decoder is the one place bytes from the network become typed values. A frame that breaks a rule ends its stream and counts as `BadFrames`, and whatever it meant to say is a lost message. Nothing past it checks again.

| Field | Rule | What happens without it |
| --- | --- | --- |
| A phase | One with a rule | `Place` panics |
| A partition | Below 1024 | `Store.Shard` panics |
| `Held` on `Refs`, `Entries`, and a difference | Not `AnyGeneration` | A peer skips the check that the receiver has not freed the shard |
| A difference | Has its buckets | `list` panics on a nil pointer |
| A verdict | One that message can carry | A sender treats a stray value as a refusal |
| A ref | Its key hashes to its key hash, in this shard | The receiver compares the wrong entry |
| An entry in a transfer | In this shard, and not an eviction | The receiver keeps a record no `Get` can find, or evicts what the eviction never saw |
| A count | Fits the bytes left | One short frame allocates gigabytes |
| An answer to a read | A miss carries no value | A peer passes a value off as a miss |

### Timeouts on a real network

The simulation's timeouts suit a clock it controls. These are the defaults for real sockets.

| Setting | Default | Why |
| --- | --- | --- |
| `StepTimeout` | 2s | One step can cross a full queue, 670ms at a guessed 50 MB/s. A drain on kind moved a median of 38 MB/s on a starved VM, which measures the exchange and not a network ([measured](#what-limits-a-drain)). It can lose a segment, 200ms, or dial through a lost SYN, 1s (Linux defaults, not measured here). A throttled pod can stall for a 100ms CFS period, and the shard rebuild lock takes 7.4ms at 262k entries. If all of those hit one step they sum to 1.98s (derived), which leaves no margin under 2s, and I kept 2s anyway: a queue that full is rare on top of a lost SYN, and 2s is 270 times the lock. A healthy step on loopback took 43µs for a small message and 1.7ms for a sealed 1 MiB chunk, with a worst of 4.6ms (measured, `BenchmarkRoundTrip`, CI run 42328716833). A false timeout costs one shard a retry after `RestAfter`. A crashed target costs a drain one `StepTimeout`, out of a first half of 12.5s at the design's 25s |
| `RestAfter` | 200ms | Long enough that a sealed peer has moved on, and short next to a drain's budget |
| `RetryEvery` | 100ms | TCP loses nothing inside a stream, so a retry only follows a refusal or a broken stream. A refusal usually ends within a few milliseconds, and a repeat is idempotent |
| `WriteTimeout` | 1s | This is what a `WriteAcks` caller waits at most. It fails with an honest error, the write stays queued, and a caller can pick its own bound |
| `FullRetryEvery` | 1s | Only time makes room at a full target. At `RetryEvery`, a full outbox would resend all of its cap ten times a second |
| A read | 5ms to the next node, 1s in all | The hedge sits above a healthy round trip, so it fires for a slow node and not for a normal one. A node that says nothing past 1s has given a caller an honest `ErrNoAnswer` |
| Dial | 2s | Outlasts one lost SYN |
| Handshake | 2s | The same, for a peer that has accepted and gone quiet |
| One frame | 5s | A full frame takes 1.3s at a guessed 50 MB/s, so a peer must fall to a quarter of that to lose its stream |
| memberlist TCP | 2s, not 10s | A push/pull takes milliseconds on a LAN, and a black-holed seed must not hold a rejoin pass past its 5s period |

## Secure traffic between nodes

Security is optional, so a private network can run without it. Every node in a cluster must use the same settings, and a node that differs is refused.

`Config.SecretKey` is 16, 24, or 32 random bytes. It encrypts gossip through memberlist. On the data stream each end proves it holds the key with an HMAC over the hello and a nonce from each side, so an old proof is no use. Every frame after that is sealed with AES-GCM under a key of its own, derived with HKDF from the key and both nonces. The frame counter is the GCM nonce, and the length is associated data, so a changed, repeated, dropped, or reordered frame fails to open and ends the stream.

`Config.TLS` wraps the stream in TLS 1.3 with a certificate you supply, which all nodes share. Go has no pre-shared-key TLS, so the certificate is the shared secret. Set `ServerName` and `RootCAs` pinned to that certificate, because peers are dialed by IP and nothing else can prove the listener. `Open` refuses a config without both. It also refuses `InsecureSkipVerify`, which proves nothing about the listener. With a `SecretKey` that setting adds nothing to frames that are already sealed, and without one anybody on the path can read the traffic, so no config earns it. `Open` also verifies the certificate against `RootCAs` under `ServerName`, because all nodes share it, and a mismatch would otherwise fail every dial. TLS proves the listener to the dialer and says nothing about the dialer, so it hides traffic from a wiretap and does not stop a stranger sending frames. `SecretKey` does that. `Stats.DialFailures`, `Stats.HandshakeFailures`, and `Stats.LastDialError` show a dial that fails for any other reason. The two are independent layers, so a cluster can run either or both, and with both the frames are encrypted twice. Sealing cut 1 MiB frames on loopback from 970 MB/s to 630 MB/s (measured, `BenchmarkRoundTrip`, median of 3, CI run 42328716833), which is still 13 times a guessed 50 MB/s of usable bandwidth, so I kept one rule over saving that.

### Who the cluster trusts

A cluster has one level of trust. A member can do anything, so what matters is who can become one.

| Who | What they can do |
| --- | --- |
| A holder of `SecretKey` | Anything. It is a member. It can send `Acked` for data it never took, which frees a last copy, and it can claim any `NodeID` on the data stream |
| Anyone else, in a cluster with `SecretKey` | Cannot join gossip or finish a handshake. On the path it can drop or delay traffic, which the protocol treats as a lost message. It cannot read, change, repeat, or forge a frame |
| Anyone who can reach the ports of a cluster with no `SecretKey` | The same as a member. TLS alone does not change this. Use it only on a network you trust |
| A client of your application | Only what your application lets it do. It chooses keys and values, and no node takes a stamp or an origin from it |

`Digest` is an XOR of 64-bit hashes, and it is not collision-resistant. FNV-1a is not keyed, and with about 64 entries of known hashes, Gaussian elimination over GF(2) finds a subset with any XOR you want. A matching digest earns an acknowledgement, so a forged match is a false ack. I judged that against each row above, and I kept the digest:

- A holder of the key gains nothing from a forged match, because it can send `Acked` directly. No hash defends against a member.
- A peer without the key never reaches the comparison, because it cannot finish a handshake or change a frame. In a cluster with no key, anyone can send `Acked` too, so the digest again adds nothing to what they can already do.
- A client of your application would need the hashes of its own entries, and each hash covers the entry's stamp and origin. The origin is a 64-bit boot nonce drawn from `crypto/rand`, and with `SecretKey` it crosses the network only in sealed frames.
- That leaves accidents. Two different shards match with a chance of 2^-64 per comparison, taking the hash as uniform. Anti-entropy at N=20 and R=3 makes about 205 comparisons a second per table, so that is about one match in 3 billion years (derived). A rollout adds a few thousand comparisons.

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

`maxUnavailable: 0` is what makes readiness pace the rollout. A pod reports ready only after its sync, so a rollout cannot outrun replication. A higher value lets Kubernetes kill old pods before new ones are ready. Starting the pod takes longer than the sync does, as [what limits a rollout](#what-limits-a-rollout) shows.

`maxSurge` at most R-1 limits how many owners one wave can contain, so a SIGKILL of a whole wave leaves an owner of every partition alive. This holds only if each drain finishes before the next wave starts, and Kubernetes does not wait for that. A Deployment's `status.replicas` counts only pods that are not terminating, so a pod leaves the surge budget the moment it starts to terminate, and this cluster, Kubernetes v1.36.1 with kind's default feature gates, serves no `podReplacementPolicy` field to change that ([`kubernetes-api.log`](runs/p6/kubernetes-api.log)). The trial measured what follows. With every drain held open for 10s, a rollout took a median of 8.0s, against 14.9s with no hold under a higher load, and all 5 old pods were terminating at once against a `maxSurge` of 2 ([`hold.log`](runs/p6/hold.log), [`design.log`](runs/p6/design.log)). With no hold, 5 of 50 pods began to terminate while a pod of an earlier wave was still draining. So `maxSurge` limits what one wave contains and not what can be draining at once. Treat it as a strong default and not a guarantee. The drain gate still holds either way, and the 25 replacements with held drains kept every key.

The grace period must cover the drain. A pod charging about 30 MB at R=1 opened its gate in a median of 656ms on kind, and one at R=3 in 81ms, against 0.9s and under 10ms simulated (`TestDrainMoves`). [What limits a drain](#what-limits-a-drain) has the numbers. The new owner at R=3 then pulls its copy from the other owners, and the drain does not wait for that. At R=2 a pod sent about half, because new owners pull from the other owner as soon as the view spreads. Listing costs about 120ms of CPU at most on top (derived). Over real sockets, five processes holding 60,000 keys of 512 bytes at R=2 with a `SecretKey` drained one in 699ms, phase spread included (measured, one run on loopback, CI run 42328716833, `livecheck -scenario=drain -nodes=5 -keys=60000 -value=512 -secret`). Size `terminationGracePeriodSeconds` to your data, and check `ErrDrainIncomplete` in your logs.

`Shutdown` stops your HTTP server at once, and the Service keeps routing to the pod for a moment longer, so reads and writes through a Service fail during a rollout. A `preStop` sleep removes those failures. If you add one, add its length to `terminationGracePeriodSeconds`, because the grace period covers it too. [What a client sees](#what-a-client-sees-during-a-rollout) has the numbers.

Set the pod's memory limit from [the measured bound](#size-a-pod-from-maxbytes), and not from `MaxBytes`. A process holding one full 30 MB table reached 73 MB of RSS (measured), so a limit equal to `MaxBytes` gets the pod OOM-killed. Pods charging about 30 MB ran through 30 replacements under a limit of 192Mi, about what [the formula](#size-a-pod-from-maxbytes) gives for a table that size, and none restarted ([`size-r3.log`](runs/p6/size-r3.log), [`size-r1.log`](runs/p6/size-r1.log)).

## What a read and a write cost

These are latencies inside one member of a five-process cluster on one host, with 64-byte values. Writes use R=2. Reads use R=1, so each key has one home, and a job can time local and remote reads apart. Each number is the median of 5 alternating rounds of 3s, and [`bench.log`](runs/p5/bench.log) has the ranges. The last column is what all five processes used, out of 2 CPUs.

The numbers are not from CI. They come from a 2-CPU container on a shared machine, and [the run notes](runs/p5/README.md) say why and how to rerun them. The five nodes and the load share those 2 CPUs. It is loopback, so add your network's round trip to every row that crosses a node.

This table predates the change that lets a delete win a read, which adds 17 bytes to each answer and a version check to each remote `Get`. A fresh run of the same job was useless, because other containers took most of the VM, and `BenchmarkSetLocal`, which that change does not touch, doubled ([`bench-contended.log`](runs/p5/bench-contended.log)). So I compared the two builds side by side instead. Over 12 alternating pairs at 16 clients, a remote `Get` ran at 0.96 of the old throughput with a p50 of 1.07 times the old one, a local `Get` at 1.09, and an absent key at 1.06. A default `Set`, the control, read 1.07 with no change at all, and single pairs ranged from 0.70 to 1.83 ([`bench-ab.log`](runs/p5/bench-ab.log)). No row moved by more than the control did, so the table stands. A cost under about 7% would not show on that machine, and a first run of 4 pairs read 0.74 to 0.83 on all four, the control included, which the 12 pairs did not repeat.

| Operation | 1 client p50 | 1 client p99 | 16 clients p50 | 16 clients p99 | Per second, 16 clients | CPUs used, 16 clients |
| --- | --- | --- | --- | --- | --- | --- |
| `Get`, this node owns the key | 0.5µs | 1.1µs | 0.5µs | 2.3µs | 2,410,158 | 1.91 |
| `Get`, another node owns it | 16.1µs | 132.8µs | 91.2µs | 687.6µs | 123,656 | 1.70 |
| `Get` of an absent key | 13.5µs | 105.3µs | 62.0µs | 566.5µs | 169,104 | 1.68 |
| `Set`, no `WriteAcks` | 1.2µs | 5.6µs | 1.0µs | 5.8µs | 600,113 | 1.17 |
| `Set`, `WriteAcks: 1` | 2.90ms | 7.78ms | 3.01ms | 7.96ms | 5,402 | 0.14 |
| `Set`, `WriteAcks: 2` | 5.37ms | 8.21ms | 5.35ms | 8.41ms | 3,184 | 0.13 |

Each row has its own limit.

- **A local `Get`** is mostly JSON. A profile puts 73% of `BenchmarkGetLocal` in `json.Unmarshal` and 20% in `Node.Get` ([`get-profile.log`](runs/p5/get-profile.log)). At 16 clients it used 1.91 of 2 CPUs, so the CPUs stop it.
- **A remote `Get`** is one round trip through two link goroutines. Every op in the job crossed the network, as `Stats.RemoteGets` confirms. With one client each hop waits for the last, so one CPU is enough. At 16 clients the five processes used 1.70 of 2 CPUs, so the machine is near its limit there too, and latency is queueing.
- **An absent key** costs the same trip, because a miss on an owner asks the other nodes. In this job 81% of the reads crossed the network, and the rest had nobody else to ask at R=1.
- **A default `Set`** returns before anything leaves the node, so this row times admission and not replication. The node's lock limits it. A profile puts 68% of `BenchmarkSetLocal` in `Node.write`, which holds that lock, and 23% in `json.Marshal`. At 16 clients the node used 98% of one CPU and stopped there, with the second CPU mostly idle.
- **A `Set` with `WriteAcks`** waits for the 5ms flush ticker and not for the network. Sixteen clients over a 5.03ms cycle gives 3,181 a second, and `WriteAcks: 2` measured 3,184 at 0.13 CPUs. One client gives 199, the same arithmetic. A client that sets again as soon as the last returns locks onto the ticker, so it waits a whole period and not half of one. `WriteAcks: 1` is lower because this node is a target for 40% of keys at R=2 and N=5, and those return at once.

A throwaway change to a 1ms flush shows the ticker is the cause. `WriteAcks: 2` at 16 clients went from 5.46ms to 2.86ms and from 2,881 to 5,938 a second ([`experiments.log`](runs/p5/experiments.log)). It did not reach 1ms, and its p99 stayed near 5ms, so something else limits it below that, and I did not trace what. Flushing a `WriteAcks` write at once could cut this further, at the cost of smaller batches. That change is not in this PR.

A node with a target that has stopped answering keeps its latency. With one peer frozen by SIGSTOP for 6s, a default `Set` of new keys held p50 at 1.6µs and p99 at 6.7µs, and the worst was 135ms. The writes for the frozen peer filled the outbox to `MaxOutboxBytes`, and 1,537,507 writes nobody held failed with `ErrFull` while 195,860 a second succeeded. What the outbox holds at the end of the job varies by run, so only the refusals show that it reached the cap. That is far past the design's reference load, and the same job with no frozen peer still refused 11,389 writes, because it outruns the links. At that rate `ErrFull` is the back-pressure working.

`Roles` allocated on every write, so `Node.write` now uses `AppendWriteSet`. The write set went from 135ns and 4 allocations to 27ns and none (`BenchmarkWriteSet`). `BenchmarkSetLocal` went from 1,826ns to 1,719ns, the medians of 7 alternating runs whose ranges overlap, and from 12 allocations to 10. A remote `Get` still calls `Roles`, where 100ns is under 1% of its round trip.

## Failure behavior

| Failure | What happens | Data outcome |
| --- | --- | --- |
| Crash, OOM kill, eviction | Peers detect it in about 7s typical, 33s worst (derived), and 6.25s to 7.50s at N=20 over six kills ([measured](#how-fast-a-phase-spreads)). New owners pull from survivors | R>=2: only unflushed writes on that node, and a default `Set` held only there because its other targets were full or its outbox was at the cap. R=1: its shards are gone |
| SIGKILL mid-drain | Same as a crash | R>=2: none unless every owner was draining. R=1: unacknowledged shards are gone |
| Drain relaxes to one ack, then that peer crashes | The last copy goes with it. The report warned of the relaxed exit | That shard is lost, even at R=3 |
| Network partition | Both sides declare the other dead, re-replicate, and accept writes. Each finds the other within 5s of healing, and shards merge within a second of that (simulated) | No shard loss. One side's concurrent writes lose under last-writer-wins, and merge tables keep both |
| Minority side of a partition | Re-replicates to R among fewer nodes | Memory grows, about 2.4x on a 5-of-20 side (derived). At `MaxBytes`, TTL-only tables refuse new keys. LRU tables evict, and refuse a new key only when eviction cannot make room for it |
| Rollout faster than sync | Readiness stops it. If `ReadyTimeout` fires or the probe is unwired, drainers still hold, because `Joining` nodes can acknowledge | Stale reads, and no loss while drains finish |
| Every pod replaced with no overlap | Old pods wait out `ctx` with no carrier, and report | All data is lost ([measured](#what-kubernetes-adds)). Do not use `Recreate` |
| Isolated start | DNS is empty for 3s while a cluster exists, so `Open` returns as a first node and the pod goes `Serving` empty. Rejoin merges it within 5s, and it then releases any writes it took to their owners | Reads miss on it until it fills. Its writes stay on it until the merge, so other nodes miss them until then |
| Seeds list peers and none answer | `Open` returns an error when `ctx` ends, and no `Cache` exists | Nothing to lose. The pod restarts or runs without the cache, as you choose |
| False-dead flap | A throttled pod drops out and returns, and its share moves out and back | No loss, about 60 MB moved per flap (derived) |
| A target at `MaxBytes` | A write some node holds drops out of the outbox, and the exchange brings it there when it has room. A write nothing else holds waits in the outbox until `MaxOutboxBytes`, and past that `Set` fails with `ErrFull` | No loss where a node holds the write, which has fewer than R copies until then. Otherwise a queued `Set` lasts until a target has room or its TTL ends, and a drain that ends first counts it in `WritesAbandoned` |
| Bad clock | Past 5s fast, its writes are refused and counted, and its read answers count as misses. A drain that holds such a write takes its budget and ends with `ErrDrainIncomplete`. Under 5s, it wins more conflicts | That pod's writes |
| Slow clock | Past 5s behind, a node refuses every stamp younger than the gap less 5s, so at 6s behind it refuses stamps under 1s old. It misses those keys on reads and refuses them on replication. `StampsRefused` counts the read on this node and the write on the writer, and a `WriteAcks` caller it refused gets `ErrAhead`. Under 5s, its writes and deletes lose to stamps they followed. See [versions and conflicts](#versions-and-conflicts) | No loss where another owner took the write. That copy reaches the slow node by anti-entropy once the stamp is old enough |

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

The model's scope is small. No single run combines the largest values. It has no reads, because a read changes nothing the safety argument rests on. It has no outbox cap either, because the cap only refuses a write before anything holds it, and that write was never acknowledged. Each row in the table states its own bounds. It treats versions as totally ordered, which is last-writer-wins without a merge rule. "Active" in the model means `Joining` or `Serving`. A transfer is one atomic step, because versions only grow, so a delayed transfer acts like an earlier one. An acknowledged write in the model is one a node has stored, so a default `Set` still in the outbox is outside the safety claim. The exit gate's empty-outbox condition covers it in a graceful drain, and that condition is not modeled. The model does not cover network partitions, placement, clocks, TTLs, or the wait in `Open`. Eviction is modeled as a discard of one version, so `NoLoss` means an acknowledged write survives unless an eviction discarded that version or a newer one. The model covers the marker, its spread on the write path, dropping it, and an acknowledgement that rests on it. It covers a delete under a live entry, a handoff that carries it, and an eviction that leaves it as the key's entry. With no TTL in the model, a delete lasts forever there, so `NoDeleteLoss` speaks for a delete's TTL and no longer. The model does not cover the fingerprint table or memory bounds, which Go tests cover. The result that two acks survive one crash is proven for R=2 only, and extending it to larger R is an inference.

## What simulation adds

TLC searches every order of a small model. [`internal/simcluster`](../internal/simcluster) runs the real code over seeded schedules, with far more nodes, keys, and faults, and it reaches what the model abstracts away: a transfer of several messages, late and repeated messages, the outbox, and a shard of many keys. Every delay, drop, and interleaving comes from one seed, so a failure replays exactly.

`TestRollout` replaces every pod while clients write from every phase, and checks `NoLoss` and `NoDeleteLoss` after each step. Each seed draws 2 to 5 pods, R from 1 to 3, and a mix of drops, repeats, reordering, stalls, clock skew, false deaths, short partitions, slow gossip, tiny chunks, a second table, an 800ms TTL, and a 4 KiB outbox. The short TTL puts the timer sweep beside seals and handoffs, and a promise ends when its TTL does. The small outbox makes writes meet the cap in every phase. Every 64 steps the oracle also recomputes each outbox's bytes and fails on any difference from the tracked count.

| Run | Schedules | Steps | Result |
| --- | --- | --- | --- |
| Graceful | 50,000 | 127M | no loss, and every drain left through the gate with `min(R, 2)` acks for every shard |
| One crash at R=2 with `WriteAcks: 2` | 50,000 | 223M | no loss |
| Each wave starts before the last is ready | 50,000 | 91M | no loss, and the same for every drain |
| One crash, with the false acknowledgement below allowed | 50,000 | 229M | no loss |

These are measured, on seeds after 13,000,000, and a run prints the model's witnesses so a pass cannot be empty. Every count in this section was measured at commit `cbfb104`, before `Draw` gained the short TTL and the small outbox. So the commands below now run other schedules under those seeds, and the two new draws have only 5,000 schedules of each run behind them ([`gates.log`](runs/p5/gates.log)). A relaxed exit stays possible by design, and a schedule with no crash fails if one happens, so a fresh seed that relaxes is news. CI runs 5,000 schedules of each. To run more, use `go test ./internal/simcluster -run TestRollout -schedules=50000 -timeout=4h`, which took about 40 minutes on 10 busy cores. Seeds start at 1, so that repeats the same schedules. To run seeds nobody has run, use `go test ./internal/simcluster -run TestRollout -seedbase=13000000 -schedules=50000 -timeout=4h`, which starts after seed 13,000,000. To replay one seed, add `-seed=N -v`.

A pass only means something if the suite can fail. `TestEveryBrokenVariantLosesData` removes one rule at a time and must see the loss TLC saw, and `TestStoredReceiptTraces` replays four of TLC's own traces against the real code.

Simulation also reaches schedules TLC cannot, because TLC's transfer is one atomic step and it has no outbox. None of these is a flaw in the protocol, so the spec did not change.

Two were bugs in the first version of this code. Review found both, not a random seed, because the schedules could not yet reach them. Each then failed in simulation before its fix, and the schedules now reach the first.

- A repeated request for the next chunk let the last chunk overtake one the receiver never merged, which acknowledged a transfer that had not finished and lost data.
- One crashed target held a drain's queue until the drain relaxed to one acknowledgement. That acknowledgement could be the dead target's, which lost a write made with `WriteAcks: 2`.

Fresh seeds found a third, which lost no data and cost a drain its second acknowledgement. A receiver asked for every entry it did not hold byte for byte, so a sealed shard that had gone stale moved whole on every attempt, and one lost message restarted all of it. In one failing drain, 33 attempts of up to 28 messages earned one acknowledgement, where a rate of about 16% an attempt predicts five. Of the 675 keys those attempts asked for, none was older at the receiver. The two owners held something newer or an eviction covered the key, and the other three nodes kept freeing the shard. It is rare. With the old rule, 3,000 schedules forced into the shape that stalled, LRU with 5% drops and tiny exchanges on seeds 1 to 3000, relaxed one drain, and none with either LRU or the drops turned off. With `Shard.Lacks` those 3,000 relax none, and so do 25,000 fresh schedules of that shape at seed base 45000000 (measured). The change is a `Transfer` whose `Max` changes nothing, so the spec did not change. `Broken.ExactRefs` restores the old rule, and `TestADrainOfAStaleShardEarnsItsSecondAck` then fails on the three seeds that found it.

Two are rules the code has had from the start, and removing either loses data in a way TLC cannot show.

- A late acknowledgement must not count toward a later seal, because that is a stored receipt. It loses data with no crash.
- The outbox must not fold a delete into a later write, or no node may hold the delete.

One rule came from real processes, because TLC's versions cannot tie and a simulated oracle sees no read. A delete must beat a `Set` in its own millisecond, or it can return nil and change nothing. `Broken.DeleteStampedAsAWrite` removes that rule, and [versions and conflicts](#versions-and-conflicts) has the measurements.

A receiver that frees a shard after comparing it refuses to acknowledge, so that an acknowledgement is always true when given. This one is a rule and not a fix. Exchanges reach this state about 2 times in 5 schedules, and with the rule removed the receiver gave each of those false acknowledgements and no schedule lost data, because the receiver's own free had earned `need` acknowledgements from other nodes, and the trace matches a model `Transfer` at the moment of the comparison.

`.github/mutate.py` does the same for the rules below the protocol and for the public API. It removes one at a time, such as a check in the decoder or the outbox's cap, and a named test must fail. No CI job runs it, because it takes too long. The 78 mutants at `a3993d6` took 15 minutes on 2 CPUs. The 73 at `82bbc14` took 127 minutes while other containers loaded the VM, so the time follows the load ([`gates.log`](runs/p5/gates.log)).

[`model/README.md`](../model/README.md) names the code behind each spec action and each place the code differs from the spec. [`verify-drain`](../.claude/skills/verify-drain/SKILL.md) runs TLC and these schedules as one check for a change to the drain.

## What real processes add

`synccache-demo rollout` does on real processes what `TestRollout` does in simulation. It starts five processes and writes through them at 400 writes a second. It replaces every process twice, waits on `/readyz` before each step, and drains through SIGTERM and `Cache.Shutdown`. It then reads every acknowledged key through every process through the public `Get`. A key must come back at its acknowledged value or a newer one within 45s, and every drain must leave nothing behind.

| Shape | Rounds | Processes replaced | Writes acknowledged | Keys lost | Keys that lagged | Slowest to catch up |
| --- | --- | --- | --- | --- | --- | --- |
| R=2 | 5 | 50 | 31,580 | 0 | 0 | |
| R=2, `WriteAcks: 2`, `SecretKey` | 5 | 50 | 12,729 | 0 | 0 | |
| R=3, `WriteAcks: 2`, surge 2 | 5 | 50 | 18,929 | 0 | 0 | |
| R=1 | 5 | 50 | 30,324 | 0 | 81 | 2.4s |
| R=1, `WriteAcks: 1` | 5 | 50 | 15,300 | 0 | 78 | 1.7s |
| R=2, drains overlap | 5 | 50 | 18,842 | 0 | 3 | 1.9s |
| R=3, surge 2, drains overlap | 5 | 50 | 20,743 | 0 | 1 | 29.1s |
| R=2, drains overlap, race detector | 2 | 20 | 2,092 | 0 | 0 | |

That is 150,539 acknowledged writes through 370 replacements, with no key lost, no drain relaxed or abandoned, and a median drain of 990ms, of which the leave is about 600ms ([`rollout.log`](runs/p5/rollout.log), 2 CPUs). A key that lagged read older or missing on one or more pods at the first read, and it caught up without help. Writes that failed were never acknowledged, so they promise nothing: the pod hung up during its drain, or a `WriteAcks: 2` write found too few holders.

At R=2 and R=3, a lagged key is a replica that missed a write. A node that enters a partition's owners pulls once, and a writer whose view lags can send past it until gossip arrives. Only anti-entropy brings that replica up to date, so it can serve the older value for up to 30s. An earlier version of the check waited only 15s and failed on one such key, which is how this came to light. Offering shards to a joiner the moment it turned `Serving` did not help, because a node already `Serving` can enter the owners too ([`lag-before.log`](runs/p5/lag-before.log) has the keys, and each one reached every pod). I kept the design as it is, because the promise is eventual consistency, and made a miss on an owner ask the other nodes, so a lagging replica returns the key and not a miss.

At R=1 there is no replica to be behind, and no other owner to ask. When the one owner lacks the fresh value, every pod reads a miss or the older value, so an acknowledged write can be unreadable everywhere for a while. That holds at `WriteAcks: 1` too, which at R=1 is R. It shows up as a miss and not a loss, and the key comes back by itself. The R=1 row lagged in 3 rounds of 5, and 42 of its 81 lagged keys read as a miss on every pod at the first read. The `WriteAcks: 1` row lagged in 4 rounds of 5, and all 78 of its lagged keys did, and the log does not say which node held them. An earlier run lagged in 7 rounds of 12, on the code before the delete rule with a debug endpoint added, while other containers loaded the VM ([`r1-lag.log`](runs/p5/r1-lag.log)). Its writers never delete, so the rule changes nothing it measured. Together that is 271 lagged keys in 22 rounds, and none lost. The earlier run printed who held 12 lagged keys a round, which covers 82 of its 112, and it shows two reasons.

- For 40 keys a `Serving` node that is not an owner held the fresh copy and the owner did not. A drain can hand a shard to any node that acknowledges, and the read order leaves out a `Serving` non-owner, so the key stays out of reach until that node's release reaches the owner.
- For 42 keys no node held the fresh value, because the write was still in an outbox, a non-owner's for 30 and the owner's own for 12. The code keeps a write in a node's own outbox until the next flush, and for as long as its local shard is sealed. The log does not say which of those applied.

The driver cannot say how long one key stayed unreadable, because it reads only after the writers stop, and a key may have gone out of reach well before that. What it times is how long after the writers stopped the last key was current on every pod. That took 1.2s to 2.4s in the lagged R=1 rounds of `rollout.log`, where a round with nothing lagging took 0.7s to 1.1s, and 2.3s to 4.7s in `r1-lag.log`, where such a pass took 1.8s to 6.1s. On that loaded VM a pass alone can outlast the lag, so these runs bound the window only loosely.

I kept the read order, and a miss does not ask every node. Asking every node would close this window, and it would charge each true miss a message to the whole cluster, to help only while a rollout runs at R=1. A caller that cannot accept this should run at R=2. Its four rows above lagged 3 keys over 17 rounds, and none of them read as a miss on every pod.

A `Delete` during a rollout settles in milliseconds ([`delete-measured.log`](runs/p5/delete-measured.log)). The probe replaces every pod while three workers write, delete, and then read each deleted key through every pod, draining ones included, in a loop with a 5ms pause. Over three generations at R=2, the last read that still returned a deleted value came at p50 1.2ms and p90 3.2ms after the delete, the slowest at 34ms, and none of 232 deletes stayed undone. Over two generations at R=1, it came at p50 0.8ms and p90 2.3ms, and the slowest that settled took 105ms. One of 140 stayed undone, a `Set` stamped past a delete of its own millisecond, as [versions and conflicts](#versions-and-conflicts) describes.

## What Kubernetes adds

[`experiments/kind-rollout`](../experiments/kind-rollout) runs `synccache-demo` as a Deployment with [the settings above](#run-it-on-kubernetes), and replaces every pod with `kubectl rollout restart`. A driver inside the cluster reads every key through the Service, which reaches any ready pod, and through each pod by its IP. Before the first rollout it writes 500 keys that nobody touches again, the scale of [the Olric trial](#existing-libraries-do-not-cover-rapid-rotation), so only a handoff can carry them from one set of pods to the next. During each rollout it also rewrites 500 other keys at 100 writes a second, deletes 50 more, and runs [pairs of a `Delete` and a `Set`](#a-delete-and-a-set-through-two-pods) through two pods.

Every number in this section comes from commit `0d49ec8` or `0b829e0`, which build the same binaries on the same base, except two runs that name their commit: the run before the fix, at `081bdcf`, and the gap run, at `d08896e`, whose pods run the same code and whose driver can wait between a pair's writes. All of it ran on Kubernetes v1.36.1 in kind with one control plane and one worker. [The run notes](runs/p6/README.md) tie each one to its log and commit. Treat every time here as an upper bound. The kind nodes shared a 3-CPU VM with other work that took a mean of 2.1 to 2.9 of its CPUs in each run. The VM's CPUs stayed busy through every run, and its load average stood at 11 to 32 before each rollout. The cluster, its pods, and the driver together got a mean of 0.3 to 0.6 of a CPU.

| Run | Rollouts | Pods replaced | Keys found | Keys missing | Reads failed | Deletes that came back | Log |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Control, no rollout | 3 | 0 | 500 | 0 | 0 | 0 of 300 | [`control.log`](runs/p6/control.log) |
| R=3, `WriteAcks: 2`, `maxSurge: 2` | 10 | 50 | 500 | 0 | 0 | 0 of 998 | [`design.log`](runs/p6/design.log) |
| The same, with 3ms between a pair's writes, failing on any pair that loses | 10 | 50 | 500 | 0 | 0 | 0 of 2,054 | [`gap.log`](runs/p6/gap.log) |
| The same, with `WriteAcks: 3` | 5 | 25 | 500 | 0 | 0 | 0 of 498 | [`acks3.log`](runs/p6/acks3.log) |
| R=3, `WriteAcks: 2`, each drain held open 10s | 5 | 25 | 500 | 0 | 0 | 0 of 500 | [`hold.log`](runs/p6/hold.log) |
| R=3, `WriteAcks: 2`, a 5s `preStop` sleep | 5 | 25 | 500 | 0 | 0 | 0 of 500 | [`prestop.log`](runs/p6/prestop.log) |
| R=1, no `WriteAcks`, `maxSurge: 1` | 5 | 25 | 500 | 0 | 0 | 0 of 495 | [`r1.log`](runs/p6/r1.log) |
| R=3, `WriteAcks: 2`, about 30 MB a pod | 3 | 15 | 42,000 | 0 | 0 | 0 of 300 | [`size-r3.log`](runs/p6/size-r3.log) |
| R=1, no `WriteAcks`, about 30 MB a pod | 3 | 15 | 125,000 | 0 | 0 | 0 of 297 | [`size-r1.log`](runs/p6/size-r1.log) |
| `Recreate`, which must lose keys | 1 | 5 | 0 | 500 | 0 | 0 of 12 | [`recreate.log`](runs/p6/recreate.log) |

"Keys found" counts the keys written once, after each rollout and once any lag settled, and "Reads failed" counts those same reads. A read during a rollout can fail, and [what a client sees](#what-a-client-sees-during-a-rollout) counts those. The driver read through the Service and through all five pods, except in the two 30 MB rows, which read through the Service only. The ten-rollout row is 30,000 reads of keys only a handoff could keep. The rewritten keys came back at their acknowledged value or newer, and every delete stayed deleted through its own rollout and each one after it. The pairs are counted on their own, because the design lets either write of a pair lose in the cases it names. In every row but `Recreate` no drain relaxed or abandoned a shard, and in every row no pod restarted.

The `Recreate` row is there to show the driver can fail. It lost all 500 keys written once, and 503 of the 558 rewritten keys. The other 55 were probably written after the new pods came up (inferred). The rows are not a like-for-like match for the Olric table, which ran in one process on localhost, but they ask the same question at the same scale.

### What limits a rollout

Five pods at `maxSurge: 2` took a median of 14.9s to roll, from 7.3s to 19.8s over 10 rollouts, and every old pod had gone a median of 17.0s after the restart ([`design.log`](runs/p6/design.log)). The design's budget is the gap between images, at least 5 minutes, so the slowest rollout used under 10% of it.

Kubernetes limits this and the cache does not. The driver walks each rollout's critical path, from the last pod to go ready back through the ready that let Kubernetes create it, so the parts sum to the rollout.

| Part of the critical path | Share of rollout time |
| --- | --- |
| Kubernetes creates a pod and starts its container | 56.7% |
| The probe sees that the pod is ready | 7.9% |
| `Open` and sync | 16.1% |
| The rest of Kubernetes: a ready pod to the next pod created, the restart to the first pod, and the last ready to `rollout status` | 19.3% |

Each of the 10 rollouts crossed 3 pods in a row, which is 5 pods at 2 a wave rounded up, at a median of 3.7s a pod from created to ready. R=1 at `maxSurge: 1` crossed 5 and took a median of 20.1s ([`r1.log`](runs/p6/r1.log)), so a rollout lasts about as many pod starts as it has waves. At 20 pods and `maxSurge: 2` that is 10 waves, or about 50s on this VM (derived). Most of the time goes to the kubelet and the container runtime on a VM with no CPU to spare, and these runs do not show how long they take on a quiet one.

Data adds to the sync and not much else. With about 30 MB a pod at R=3, `Open` to `Serving` went from a median of 412ms to 1.13s, and a rollout took 13.3s against 14.9s without the data, under a similar load ([`size-r3.log`](runs/p6/size-r3.log)). At R=1 it took 713ms and 13.3s, with one rollout at 16.9s ([`size-r1.log`](runs/p6/size-r1.log)).

### What limits a drain

| Step | The design's estimate | Measured median | Range | Drains | Log |
| --- | --- | --- | --- | --- | --- |
| Gate open, R=3, 500-key table | | 61ms | 12ms to 1.40s | 50 | [`design.log`](runs/p6/design.log) |
| Gate open, R=3, about 30 MB a pod | under 10ms, simulated | 81ms | 14ms to 1.13s | 15 | [`size-r3.log`](runs/p6/size-r3.log) |
| Gate open, R=1, about 30 MB a pod | 0.9s, simulated | 656ms | 232ms to 2.16s | 15 | [`size-r1.log`](runs/p6/size-r1.log) |
| The leave at N=5, R=3 | about 600ms, derived | 851ms | 345ms to 1.36s | 50 | [`design.log`](runs/p6/design.log) |
| The whole drain, R=3, SIGTERM to `Shutdown` returning | 990ms, measured on loopback | 895ms | 398ms to 2.27s | 50 | [`design.log`](runs/p6/design.log) |
| The whole drain, `Recreate`, nobody to hand off to | 25s and up to 3s more | 25.5s | 13.1s to 26.1s | 5 | [`recreate.log`](runs/p6/recreate.log) |

The leave limits a small pod's drain, and the data does not. The gate took 7% of the median drain at R=3, and the leave took the rest. Why the leave runs above its derived 600ms I did not trace. It took 583ms and 506ms in the two 30 MB runs, which wrote 20 keys a second and not 100, and that may be the reason (a guess).

At R=1 the data does count. A surge pod had already taken its share, so a drain sent about 5/6 of the 30 MB it held, which is about 38 MB/s at the median and 12 to 108 MB/s over the range (derived). That is the order of the 50 MB/s the design guessed, and it measures the whole exchange on a starved VM over a virtual network, so it is no measure of your network.

The pod lasted a median of 2.1s more once `Shutdown` returned, while the kubelet removed it, and 3.0s in all. In the `Recreate` run every pod drained at once, so a drain had nobody to hand off to. Four gates gave up at 25.0s, `Shutdown` returned by 26.1s, and the last pod had gone by 27.3s, inside the 30s grace period ([`recreate.log`](runs/p6/recreate.log)). So the budget in [drain and handoff](#drain-and-handoff) holds. The fifth pod left when the first half of the budget ended, at 12.5s, with 220 shards relaxed.

### What a client sees during a rollout

| Run | Reads through the Service during rollouts | Failed | Older | Miss | Writes not acknowledged | Log |
| --- | --- | --- | --- | --- | --- | --- |
| R=3, `WriteAcks: 2` | 4,007 | 187 | 0 | 0 | 220 of 11,165 | [`design.log`](runs/p6/design.log) |
| The same, each drain held open 10s | 3,779 | 0 | 1 | 0 | 0 of 9,064 | [`hold.log`](runs/p6/hold.log) |
| The same, a 5s `preStop` sleep | 2,904 | 0 | 0 | 1 | 0 of 7,473 | [`prestop.log`](runs/p6/prestop.log) |

So 4.7% of reads through the Service failed during a rollout at the design's settings. Of the 378 reads that failed for any reason in that run, 361 were refused connections, and no read missed or came back older. `Shutdown` stops the HTTP server a median of 29ms after SIGTERM, and the Service sends new connections to the pod for a moment longer. That last part is inferred: keeping the listener open for 5s or 10s removed every failure. A failed read or write was never acknowledged, so it loses nothing and a retry works.

A `preStop` sleep costs little. It took a rollout's median to 11.4s, which is inside the noise of these runs, and every old pod had gone 18.8s after the restart and not 17.0s ([`prestop.log`](runs/p6/prestop.log)). Safety does not need it, and a client that retries does not need it either.

### What a read right after a write sees on Kubernetes

The driver reads each key back as soon as its write is acknowledged. This table counts reads that returned the older state, out of those that answered. Read through a pod means that pod's IP, and a Service read can land on any ready pod. The columns come from [`control.log`](runs/p6/control.log), [`design.log`](runs/p6/design.log), and [`acks3.log`](runs/p6/acks3.log), and [the table for three local nodes](#what-a-get-sees-right-after-a-write) has the reasons.

| Written through, read through | `WriteAcks: 2`, no rollout | `WriteAcks: 2`, during rollouts | `WriteAcks: 3`, during rollouts |
| --- | --- | --- | --- |
| `Set`, a pod, the same pod | 0 of 3,261 | 2 of 4,584 | 1 of 2,087 |
| `Set`, a pod, another pod | 4 of 3,261 | 30 of 4,584 | 2 of 2,090 |
| `Set`, the Service, the Service | 2 of 3,316 | 25 of 4,288 | 1 of 1,971 |
| `Delete`, a pod, the same pod | 0 of 75 | 0 of 250 | 0 of 125 |
| `Delete`, a pod, another pod | 1 of 75 | 2 of 250 | 0 of 125 |
| `Delete`, the Service, the Service | 0 of 75 | 2 of 241 | 0 of 122 |

The rule in [what a `Get` sees](#what-a-get-sees-right-after-a-write) holds here, rollout window included. A caller who reads through the pod it wrote through read its write every time with no rollout, and read the older state 2 times in 4,584 during rollouts at `WriteAcks: 2`, which is the window a rollout opens. At R=3 and `WriteAcks: 2`, a read through another pod returned the older state about 0.1% of the time with no rollout and 0.7% during one, because the third owner may not have applied the write when the read reaches it. `WriteAcks: 3` took that to 2 reads in 2,090 during rollouts, so it narrows the window and does not close it, because `WriteAcks` equal to R covers every owner only while no node is joining. These rates depend on how far the third owner lags, so they will differ on a quiet machine.

A delete behaves as a `Set` does. At the end of every rollout the driver read all deleted keys through the Service and each pod, and every read was a miss at the first pass, 27,475 of them through pods in the ten-rollout run. In every R=3 rolling update, the only keys that lagged at the first read were pairs that lost, as the next section counts.

### A `Delete` and a `Set` through two pods

Each round runs two kinds of pair, each through two different pods: 50 of each by default, 200 in the gap run, and 1,000 in the two tie runs. Set then Delete writes a key through one pod and deletes it through another as soon as the `Set` returns. Delete then Set deletes a key that holds a value through one pod and sets it through another as soon as the `Delete` returns. The driver reads every pair's key through every pod straight after, and again once the round settles. A delete that some pod still returns then is undone. A `Set` that every pod misses then was beaten.

Pods on kind share one clock, so two stamps can share a millisecond only when the pair is fast. The tie runs use no `WriteAcks`, so each write returns in well under a millisecond. "Under 1ms" counts pairs whose two calls both finished inside 1ms of sending the first, which bounds how far apart the stamps were. A pair that took longer may still have shared a millisecond.

| Run | Set then Delete pairs, of them under 1ms | Deletes undone | Delete then Set pairs, of them under 1ms | Sets beaten | Log |
| --- | --- | --- | --- | --- | --- |
| Before the fix, no rollout, no `WriteAcks` | 2,281, 871 | 465 | 2,280, 752 | 433 | [`tie-steady-before.log`](runs/p6/tie-steady-before.log), `081bdcf` |
| No rollout, no `WriteAcks` | 2,359, 958 | 57 | 2,379, 925 | 1,035 | [`tie-steady.log`](runs/p6/tie-steady.log), `0d49ec8` |
| During rollouts, no `WriteAcks` | 1,046, 310 | 12 | 1,057, 309 | 355 | [`tie.log`](runs/p6/tie.log), `0d49ec8` |
| During rollouts at R=1, no `WriteAcks` | 250, 38 | 5 | 250, 43 | 52 | [`r1.log`](runs/p6/r1.log), `0b829e0` |
| R=1 at about 30 MB a pod, no `WriteAcks` | 150, 48 | 3 | 150, 49 | 48 | [`size-r1.log`](runs/p6/size-r1.log), `0b829e0` |
| No rollout, `WriteAcks: 2` | 150, 0 | 0 | 150, 0 | 0 | [`control.log`](runs/p6/control.log), `0d49ec8` |
| During rollouts, `WriteAcks: 2` | 498, 0 | 0 | 498, 2 | 2 | [`design.log`](runs/p6/design.log), `0b829e0` |
| The same, in a first run that stopped on a pair | 200, 0 | 0 | 200, 0 | 1 | [`design-first-failed.log`](runs/p6/design-first-failed.log), `0d49ec8` |
| The same, with drains held open 10s | 250, 0 | 0 | 250, 0 | 0 | [`hold.log`](runs/p6/hold.log), `0d49ec8` |
| The same, with a 5s `preStop` sleep | 250, 0 | 0 | 250, 0 | 0 | [`prestop.log`](runs/p6/prestop.log), `0d49ec8` |
| R=3 at about 30 MB a pod, `WriteAcks: 2` | 150, 0 | 0 | 150, 0 | 2 | [`size-r3.log`](runs/p6/size-r3.log), `0b829e0` |
| During rollouts, `WriteAcks: 3` | 248, 0 | 0 | 249, 0 | 0 | [`acks3.log`](runs/p6/acks3.log), `0b829e0` |
| The same, in a first run that stopped on a pair | 50, 0 | 0 | 50, 0 | 1 | [`acks3-first-failed.log`](runs/p6/acks3-first-failed.log), `0d49ec8` |
| During rollouts, `WriteAcks: 2`, 3ms between the two writes | 1,554, 0 | 0 | 1,596, 0 | 0 | [`gap.log`](runs/p6/gap.log), `d08896e` |

The fix did what [versions and conflicts](#versions-and-conflicts) says it does. With no rollout and the same driver, undone deletes fell from 465 of 2,281 pairs to 57 of 2,359, and the loss moved onto the `Set`, from 433 beaten of 2,280 to 1,035 of 2,379. That second number is the price the design states: an acknowledged `Set` in the same millisecond as another node's `Delete` reads as a miss.

The deletes still undone fit the limit the design states, a writer that has stamped or applied another delete in that millisecond (inferred, because the demo cannot show stamps). The two pair loops stamp deletes through the same five pods, so the pod that takes a pair's `Set` has often just stamped one. The rate here, 57 of 2,359, is higher than the 2 of 269 the design measured at about 520 background deletes a second with a different probe, and these runs do not say why.

`WriteAcks` does not order a `Set` behind the `Delete` before it. During rollouts at `WriteAcks: 2`, 5 of 1,348 `Set`s that followed an acknowledged `Delete` through another pod read as a miss on every pod, over five runs, and at `WriteAcks: 3` 1 of 299 did, over two. Only 2 of those 1,348 pairs took under 1ms, so the window cannot show that the ones that lost shared a millisecond. The gap run shows it. It runs the design's settings with 3ms between a pair's two writes, which on one clock puts the second write in a later millisecond, and it fails on any pair that loses. Over ten rollouts it lost 0 of 1,596 `Set`s and left 0 of 1,554 deletes undone, where the rate without a gap predicts about 6 lost `Set`s (derived). So those `Set`s lost a tie inside one millisecond, and the rollout did not cost them. How a pair that took 4ms or more can still share a millisecond is inferred: a `Delete` takes its stamp before it waits for its acknowledgements, and its flush can leave within a millisecond, so a `Set` through a node the delete has not reached can stamp in that same millisecond. That is the README's row for a second write through a node the first has not reached. `WriteAcks` equal to R does not change it, because it covers every owner only while no node is joining, and never a node outside the write set. To keep the `Set`, write both through the same pod.


### The R=1 window on Kubernetes

R=1 cannot follow `maxSurge` at most R-1, because a Deployment needs `maxSurge` or `maxUnavailable` above zero, so this run used `maxSurge: 1`. It kept every key written once, every rewritten key, and every delete outside a pair, and the pair table counts the pairs. The window in [what real processes add](#what-real-processes-add) did not show up for the keys the driver promises: no key written once or rewritten lagged at the first read in 5 rollouts, and every key that did was a pair. During those rollouts a read through the Service never missed in 3,524 and returned the older value 17 times, and 31 reads of all kinds failed with `ErrNoAnswer`, which no R=3 run did ([`r1.log`](runs/p6/r1.log)).

A read right after a default write at R=1 returned the older state far more often, in 236 of 470 reads through the same pod with no rollout under way, because the write waits for the next flush unless that pod owns the key.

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
| Stalled sync | `ReadyTimeout` defaults to 60s, then `Ready` returns nil so a deploy can continue. `NoReadyTimeout` blocks instead. |
| Memory limit | Set per table. See [memory limits](#memory-limits). |
| Value encoding changes between images | A decode failure counts as a miss, and `Stats` counts it. You version your own value types. |
| Security between nodes | An optional shared key encrypts gossip, authenticates both ends of the data stream, and seals its frames. Optional TLS with a shared certificate wraps the stream, and `Open` requires `ServerName` and `RootCAs` for it. Mutual TLS is on the roadmap. |
| A default `Set` nobody can hold | The cap on the outbox decides. See [what a full cluster does](#what-a-full-cluster-does-to-a-write). |
| A `Delete` and a `Set` in one millisecond | The delete wins, because a miss costs less than a stale value. See [versions and conflicts](#versions-and-conflicts). |

## Memory limits

Every table has a TTL, and tombstones rely on it. A write expires at its stamp's time plus the TTL, and no entry stores another expiry. A later write therefore never expires earlier on any clock, so a tombstone lasts as long as everything it beat, and a stale replica cannot bring back a key after its tombstone has gone. An entry that has already expired when it arrives needs no holder, so `apply` accepts it and keeps nothing.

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

An LRU table returns `ErrFull` only when evicting everything it may would still leave no room, which means when delete tombstones, sealed live bytes, and the new entry pass `MaxBytes`. The table checks this first, so a refused write evicts nothing. An entry larger than `MaxBytes` can never fit. Deletes of keys nobody wrote therefore eat an LRU table's budget: with room for 1000 entries of 10-byte keys and 64-byte values, 1351 deletes of absent 13-byte keys let the next new key through and evict all 1000, and 1352 refuse it (`TestDeletesOfAbsentKeysFillAnLRUTableUntilANewKeyIsRefused`). Otherwise a write evicts its least recently used keys until it fits. Each eviction frees at least 160 bytes, so a table past the cap catches up on its next new key, and that key can evict more than its own size. A race can still return evictions with an error, because a seal or a delete can land between an eviction and the retry. Those evictions stand, and the caller replicates them. With room for 1000 entries of 64 bytes, a table took 1400 new keys inside one TTL and kept 1000 of them live (measured).

`Merge` tables cannot use `LRU`, because a tombstone breaks a merge rule's associativity. `Define` rejects that combination. A merge table has no deletes for the same reason, so `Delete` on one fails with `ErrMergeTombstone` at the call.

Nothing frees an expired entry until something looks. A timer sweep does that on every table, a slice at a time, so a table with no `MaxBytes` holds at most one pass, 3.2s, of entries past their TTL. See [a socket never blocks the node](#a-socket-never-blocks-the-node).

### What a full cluster does to a write

The rule is that an LRU table evicts and a TTL-only table returns an error. A write this node holds follows it at the call, because a local store answers at once. A default `Set` from a node outside the write set cannot get that answer at the call, because it has returned before any target has spoken. So when every target is at `MaxBytes` and no node holds the write, this is what happens:

- On an LRU table the target evicts, and the write lands. Only a target past the cliff above refuses.
- On a TTL-only table, or past that cliff, the target answers `WriteFull`. `Set` has already returned nil, and the write waits in the outbox, asked again every second, until a target has room or its TTL ends.
- Once the outbox reaches `MaxOutboxBytes`, the next such `Set` fails with `ErrFull` at the call, which is the TTL-only rule reaching the caller. Nothing already accepted leaves to make room.

A write that reaches its TTL in the outbox is applied as an expired entry, and the target keeps nothing. So `Set` can return nil for a write no node ever held, and that is the promise a default `Set` makes. Use `WriteAcks: 1` when you need to know: the call then returns `ErrNoCarrier` if nobody took the write, and the write stays queued.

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

The garbage collector adds the rest. With the default `GOGC=100`, the heap grows to about twice its live size before each collection. Peak heap in use measured 1.36 to 2.27 times live heap for tables of 16 MiB and up, and process RSS measured about twice live heap plus 10 MB. Small tables reach a higher ratio, because Go does not collect a heap under 4 MB. Tables of 1 to 4 MiB whose values grow large reached 3.15 to 5.25 times live, on a live heap of 2.3 MB to 6.5 MB, and peaked at 23.9 MB. Those are three runs of `TestHeapStaysInsideTheDocumentedBound` on 1 and 2 CPUs ([`heap.log`](runs/p5/heap.log), [`heap-2cpu.log`](runs/p5/heap-2cpu.log), [`heap-earlier.log`](runs/p5/heap-earlier.log)). The 2.3 and the 13 MB below cover every case measured with no help from the outbox term, and the tightest left 1.0 MB. So set:

```text
pod memory limit >= 2.3 x (sum of table bounds + MaxOutboxBytes + your application's live heap) + 13 MB
```

A 30 MB LRU table in an application with 20 MB of its own live heap has a table bound of 41 MB. With the default `MaxOutboxBytes`, which is 16.8 MB, the limit is about 192 MB (derived). If you know your values fill a size class, use the measured 31 MB in place of the bound, which gives about 169 MB (derived). A smaller `MaxOutboxBytes` buys back 2.3 times what it saves, at the cost of `ErrFull` sooner. Setting `GOMEMLIMIT` lets a pod run tighter, because the collector then works harder as the heap nears it. With 31 MB of live heap, `GOMEMLIMIT=48MiB` held RSS at 50 MB with no slowdown. `GOMEMLIMIT=36MiB` doubled the run time, and RSS still reached 44 MB, because the limit is soft. Keep it at 1.6 times live heap or more (measured, one run each).

The outbox usually holds a few milliseconds of writes, and its cap is there for the worst case. A place charges its key, its value, and 640 bytes, and a place measured 590 bytes of heap past its key and value, so a full outbox stays under `MaxOutboxBytes` of heap (`TestOutboxHeapStaysUnderItsCharge`). Moving writes to new targets can pass the cap, but this node keeps no place for a write it holds, and the places of one write share its value, so the heap stays near it. At the design's reference load of 1,000 new keys a second with 1 KB values, one dead target takes at most about 12 MB of the default 16 MiB before gossip declares it dead at 7s (derived).

## Roadmap

- Mutual TLS between nodes, which needs certificate distribution.
- Owner aggregation for high-volume exact counting.
- A second digest level for shards past a few million entries per node.
- A listing in chunks, for a shard whose refs pass the 64 MiB frame limit.

## First implementation step

Build `place` and the reconcile planner as pure functions, with a deterministic in-memory cluster that fakes membership, peers, and the clock. Replay every row of the failure table against it before writing network code.
