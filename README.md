# synccache

synccache is a Go library that keeps shared in-memory state alive while the pods that hold it are replaced. You embed it in your application. Each entry lives on R nodes, and a pod that shuts down hands its data to another node before it exits, so a Kubernetes tier that replaces every pod every 5 to 10 minutes keeps every acknowledged write.

Consistency is eventual. A read is usually a few milliseconds stale, and during a rollout a replica can serve an older value for up to 30s. [`docs/design.md`](docs/design.md) explains the protocol, and [`model/`](model) holds the TLA+ spec it is checked against.

## Use it

Define each table once, as a package variable. `Open` joins the cluster. `Shutdown` hands your data off before the process exits.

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

	// terminationGracePeriodSeconds is 30. Keep 5s for the leave and process exit.
	drain, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	report, err := cache.Shutdown(drain, srv.Shutdown)
	if err != nil {
		slog.Error("abandoned cache data", "shards", report.ShardsAbandoned)
	}
}
```

`limits.Get(ctx, key)` returns the value, whether it was found, and an error. `limits.Set(ctx, key, value)` and `limits.Delete(ctx, key)` return an error. A miss is not an error.

Values cross the network as JSON, so only exported fields survive. A rollout runs two images at once, so keep each value readable by the image before yours. A value that does not decode is a miss, and `Stats().DecodeFailures` counts it.

## Choose what a table promises

| Field | Meaning |
| --- | --- |
| `Replication` | Required. `Replicas(n)` keeps n copies, and `AllNodes` keeps one on every node. |
| `TTL` | Required. Every entry expires, and deletes depend on that. |
| `MaxBytes` | The cap on what the table charges on one node: each entry's key, value, and 160 bytes. Zero means no cap. |
| `Eviction` | `TTLOnly`, the default, refuses new keys at `MaxBytes`. `LRU` evicts. |
| `Merge` | A commutative, associative, idempotent function of two values. Without it, the newest write wins. `Define` panics if you combine it with `LRU`. |
| `WriteAcks` | How many nodes must hold a write before `Set` returns. Zero returns once the write is queued. |

A default `Set` returns before any other node holds the write. A crash in that moment loses it, and a graceful rollout does not. `WriteAcks: 2` survives one crash during a rollout at R=2.

### Read your own writes

A node in a key's write set reads its own `Set` and `Delete` at once, at any `WriteAcks`, once it has reconciled that shard. A `Get` right after a `Delete` there is a miss, even if a replica still holds the old value.

Any other node reads what the owners hold, so a `Get` right after a default write usually returns the older state. `WriteAcks` is what you use to get more. You cannot tell from your code whether a node is in a key's write set, so choose by where you read:

| You read through | Use |
| --- | --- |
| The node you wrote through, while no rollout runs | `WriteAcks` of at least 1 |
| Any node, or the node you wrote through during a rollout | `WriteAcks` equal to R |

A rollout is what this library is for, and it breaks `WriteAcks` of 1 in two ways. A node that has just entered the write set and is still pulling the shard acknowledges the write with its own copy, then sends the `Lookup` before its `Writes` leave, so the owner answers with the older state. And a first owner that refuses the write, as a draining node does, answers the same way, which happened 20 of 20 times below. `WriteAcks` equal to R narrows that window and does not close it, because a joining node's ack can stand in for an owner's ([`joiner-ack.log`](docs/runs/p5/joiner-ack.log)).

On three nodes at R=2, a node outside the write set read the older state 99 and 100 times of 100 right after a default `Set` and `Delete`. `WriteAcks: 1` cut that to 0 of 100 while every owner took the write, and it was 20 of 20 when the first owner refused it. A writer in the write set gets nothing from `WriteAcks: 1` for a reader elsewhere, because its own copy is the acknowledgement, so that reader stayed stale 100 and 99 times of 100. `WriteAcks: 2` was 0 of 100 in every case. [The design](docs/design.md#what-a-get-sees-right-after-a-write) has the table and the reasons.

A rollout at R=1 adds one more case. An acknowledged write can read as a miss on every pod until it reaches the one owner, either because a node the read order leaves out holds the only fresh copy until its release lands, or because the write is still in an outbox. `WriteAcks: 1`, which is R here, does not prevent it. That is a miss and not a loss. Over 22 rounds on real processes, 271 keys did this and none was lost, 78 of them at `WriteAcks: 1`, and the last of them was current on every pod 1.2s to 4.7s after the writers stopped, on a loaded machine. That run cannot time a single key, so [the design](docs/design.md#what-real-processes-add) gives the detail. Use R=2 if a miss during a rollout costs you more than the extra copy.

### What orders a `Delete` and a `Set`

Every replica keeps the write with the later stamp, so a nil from `Delete` means the delete was queued or acknowledged, and not that the value has gone. A stamp is the writing node's clock, moved forward by every stamp that node has applied or read.

- A delete beats a `Set` of its own millisecond that never saw it. So a `Set` in the same millisecond as another node's `Delete` reads as a miss, even if it was acknowledged. A miss costs a refetch, and a stale value served for a whole TTL costs a wrong answer.
- That rule fails if the writer has already seen a delete of any key in that millisecond, because its `Set` stamps past that delete. A delete that loses this way returns nil and changes nothing. On five real processes, 2 of 269 deletes stayed undone at about 520 background deletes a second, 7 of 167 at about 2,300, and 0 of 326 with none. The probe's own deletes are enough during a rollout, which at R=1 left 1 of 140 undone ([`delete-measured.log`](docs/runs/p5/delete-measured.log)).
- A `Delete` through a node behind the writer's clock can lose to the `Set` it followed, with no tie involved, and the value stays until its TTL ends. A `Set` behind a faster clock loses to the earlier `Set` the same way. That is the price of last-writer-wins.

A second write orders after a first only in these cases, for a `Delete` and a `Set` alike:

| Second write goes through | It lands |
| --- | --- |
| The node that wrote the first | Yes |
| A node whose `Get` returned the first | Yes |
| An owner the first has reached, which `WriteAcks` equal to R promises for every owner while no node is joining | Yes |
| An owner the first has not reached | No |
| A node outside the write set, even after `WriteAcks` equal to R | No |

You cannot tell from your code which nodes own a key, so use one of the first two rows when order matters. [The design](docs/design.md#versions-and-conflicts) has the measurements.

### Count across workers

For counting, give each worker its own slot and merge by taking the larger count per slot. `Cache.ID` names the slot.

```go
type Hits map[synccache.NodeID]uint32

var hits = synccache.Define("hits-per-minute", synccache.TableConfig[Hits]{
	Replication: synccache.Replicas(2),
	TTL:         2 * time.Minute,
	Merge:       maxPerSlot,
})
```

## Know what `Open` and `Ready` do

`Open` blocks until this node knows the cluster, and it has three outcomes.

| What the seeds do | What `Open` does |
| --- | --- |
| A peer answers | Returns with the full member list |
| Seeds list no other address for 3s | Returns as the first node of a new cluster |
| Seeds list peers and none answer | Keeps trying until `ctx` ends, then returns `ErrNoPeers` and no `Cache` |

`Set` and `Get` work as soon as `Open` returns. `Ready` returns nil once the node has pulled its share. After `ReadyTimeout`, 60s by default, `Ready` returns nil anyway, so a wedged cache does not block a deploy forever. Set `ReadyTimeout: synccache.NoReadyTimeout` to let a stalled sync stop the rollout instead.

## Run it on Kubernetes

Four settings decide whether a rollout keeps your data.

```yaml
strategy:
  rollingUpdate:
    maxUnavailable: 0   # required
    maxSurge: 2         # at most R-1
terminationGracePeriodSeconds: 30
readinessProbe: { httpGet: { path: /readyz, port: 8080 }, periodSeconds: 1 }
# Headless Service for seeds, with publishNotReadyAddresses: true.
```

- `maxUnavailable: 0` is required. It makes readiness pace the rollout. A higher value lets Kubernetes kill old pods before new ones have synced.
- `maxSurge` at most R-1 limits how many owners of a partition one wave can contain, so a SIGKILL of a whole wave leaves an owner of every partition alive. That holds only if each drain ends before the next wave starts, and Kubernetes does not wait for that. With drains held open for 10s, all 5 pods of a rollout terminated at once at `maxSurge: 2`, and every key survived.
- Readiness paces the rollout. A pod reports ready only after its sync, so a rollout cannot outrun replication. Wire `/readyz` to `Cache.Ready`.
- `terminationGracePeriodSeconds` bounds the drain, because a drain that runs out of time ends in SIGKILL and behaves like a crash. Give `Shutdown` a `ctx` at least 5s shorter than the grace period. `Shutdown` can run up to 3s past `ctx` to leave the cluster.

Never use a `Recreate` strategy or scale to zero. No design without a disk survives every pod dying at once.

`Shutdown` stops your HTTP server at once, and the Service keeps routing to the pod for a moment longer. On kind, 187 of 4,007 reads through a Service failed during rollouts, nearly all with a refused connection. None missed. A 5s `preStop` sleep took that to 0 of 2,904. Add one if you serve reads through a Service, and add its length to `terminationGracePeriodSeconds`.

Ten rollouts of five pods on kind at R=3 and `WriteAcks: 2` kept 500 keys written once before the first of them, read through the Service and every pod after each one. A rollout took a median of 14.9s on a starved VM, and most of that was Kubernetes starting pods. [The design](docs/design.md#what-kubernetes-adds) has the numbers, and [`experiments/kind-rollout`](experiments/kind-rollout) reruns them. On the same cluster, a `Set` through another pod right after an acknowledged `Delete` read as a miss on every pod 5 times in 1,348 at `WriteAcks: 2`, as the table above says it can, and 0 times in 1,596 with 3ms between the two. Write both through the same pod when the order matters.

Set the pod's memory limit from [the bound in the design](docs/design.md#size-a-pod-from-maxbytes) and not from `MaxBytes`. A limit equal to `MaxBytes` gets the pod OOM-killed.

## Secure traffic between nodes

Without a `SecretKey`, anyone who can reach the gossip and data ports is a member of your cluster. Security is off by default, so run without it only on a network you trust. Every node must use the same settings.

`SecretKey` is 16, 24, or 32 random bytes. It encrypts gossip, proves both ends of the data stream hold it, and seals every frame.

`TLS` adds TLS 1.3 under the frames, with one certificate all nodes share. Set `ServerName` and `RootCAs`, pinned to that certificate, because peers are dialed by IP and nothing else can prove the listener.

```go
func secured(key []byte) synccache.Config {
	roots := x509.NewCertPool()
	roots.AddCert(sharedRoots)
	return synccache.Config{
		SecretKey: key,
		TLS: &tls.Config{
			Certificates: []tls.Certificate{sharedCert},
			ServerName:   "cache.internal",
			RootCAs:      roots,
		},
	}
}
```

`Open` refuses a `TLS` config without `ServerName` and `RootCAs`, and it refuses `InsecureSkipVerify`, which proves nothing about the listener. It also checks that the certificate verifies against `RootCAs` under `ServerName`, because every dial would otherwise fail. TLS says nothing about the dialer, so only `SecretKey` keeps strangers out.

## Read what `Shutdown` tells you

`Shutdown` returns a `Report` and an error. `errors.Is(err, ErrDrainIncomplete)` means `ctx` ended first, and `ShardsAbandoned` and `WritesAbandoned` say what stayed behind.

`ShardsRelaxed` lists shards that left on one acknowledgement where the first half of the budget asked for two. `Shutdown` still returns nil for these. One copy remains, so a crash of that peer loses the shard.

A two-node cluster at R=2 always exits this way. The one peer gives one acknowledgement, `min(R, 2)` asks for two, and no third node exists. The drain waits half its budget, drops to one acknowledgement, and exits relaxed. With the design's 25s budget, that is 12.5s per pod. Add a joiner first, as `maxSurge: 1` does, or the wait is normal.

## Watch these in `Stats`

`Cache.Stats` is one node's view, so sum nodes to see a cluster.

| Field | A rise means |
| --- | --- |
| `OutboxRefused` | Writes nobody held failed with `ErrFull`, because the outbox reached `MaxOutboxBytes`. Your targets are full or unreachable. |
| `OutboxBypassed` | Writes this node holds skipped the outbox at the cap. Other owners get them from the next anti-entropy pass, every 30s. |
| `FullTargets` | A write has fewer than R copies until a target at `MaxBytes` has room. `WriteAcks` then fails with `ErrTooFewAcks`. |
| `StampsRefused` | A clock runs over 5s ahead of a peer's. A write every target refused is lost, and a node over 5s behind misses fresh keys. Fix the clock. |
| `DialFailures`, `HandshakeFailures` | A peer is unreachable or misconfigured. `LastDialError` says why. |
| `DecodeFailures` | An image cannot read another image's values. |
| `BadFrames`, `BadHandshakes`, `BadMeta` | A broken or hostile peer is on your network. |

## Know the limits of an LRU table

A delete leaves a tombstone that no eviction can free, and it lasts one TTL. Tombstones therefore eat an LRU table's budget. An LRU table returns `ErrFull` if and only if tombstones, sealed live bytes, and the new entry together pass `MaxBytes`. Until then, a new key evicts whatever it must.

Take a table with room for 1000 entries of 10-byte keys and 64-byte values. After 1351 deletes of absent 13-byte keys, the next new key succeeds and evicts all 1000 entries. After 1352 deletes, it fails with `ErrFull` and evicts nothing (`TestDeletesOfAbsentKeysFillAnLRUTableUntilANewKeyIsRefused`). If your workload deletes keys it never wrote, count tombstones in your `MaxBytes`.

## Try the demo

`cmd/synccache-demo` is a key-value server on this library, and it holds the drivers that test the library on real processes.

```text
go build -o demo ./cmd/synccache-demo
./demo rollout -nodes=5 -rounds=3 -replicas=2
./demo rollout -replicas=3 -write-acks=2 -surge=2 -overlap
./demo bench -nodes=5 -rounds=5
```

`rollout` starts five processes and writes through them while it replaces each one twice, waiting on `/readyz` and draining through SIGTERM. It then reads every acknowledged key through every process and fails if one is missing or stale. `-overlap` starts each wave without waiting for the last to exit, so drains overlap.
