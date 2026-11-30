# Rollout trial on kind

This trial replaces every pod of a real Deployment, again and again, and counts the keys that survive. It runs `synccache-demo` with the rollout settings in [the design](../../docs/design.md#run-it-on-kubernetes), at the 500-key scale of [the Olric trial](../olric-rollout). [What Kubernetes adds](../../docs/design.md#what-kubernetes-adds) has the results, and [the run notes](../../docs/runs/p6/README.md) tie each log to its commit.

## What it does

`driver/` runs inside the cluster as a Job, so it reaches the Service and each pod as a client would. Before the first round it writes 500 keys once and never touches them again. Only a handoff can carry those keys from one generation of pods to the next, as in the Olric trial. For each round it then does the following:

1. Writes and acknowledges 50 keys to delete later.
2. Starts writers on 500 other keys at 100 writes a second, half through the Service and half through a random pod, and reads each key back right after its acknowledgement.
3. Runs `kubectl rollout restart` and `kubectl rollout status`. It deletes the 50 keys during the rollout, and reads through the Service at 50 reads a second. It also sets 50 more keys through one pod and deletes each through another pod as soon as the `Set` returns, and deletes 50 keys that hold a value through one pod and sets each through another as soon as the `Delete` returns. It reads each of those through every pod.
4. Waits for every old pod to go, and reads each pod's exit line from its log.
5. Stops the writers and reads every key through the Service and through each pod. A key that lags is read again until it is current on every route, for up to 45s.

A round fails if any key is lost or still behind, if any deleted key comes back, if any drain relaxed, abandoned data, or left no exit line, if any pod restarted, or if any pod counts the wrong members. A pair whose second write lost is counted apart and does not fail the round, because [the design](../../docs/design.md#versions-and-conflicts) lets a `Delete` and a `Set` in one millisecond go either way in the cases it names. Deleted keys stay on the list, so a key that returns in a later round fails that round. A failed round stops the run, and the cluster stays up.

## Run it

You need Docker, `kind`, `kubectl`, and Go. `run.sh` keeps its kubeconfig out of `~/.kube/config`.

```sh
bash experiments/kind-rollout/run.sh up
bash experiments/kind-rollout/run.sh image
bash experiments/kind-rollout/run.sh trial design
bash experiments/kind-rollout/run.sh down
```

`image` builds the binaries at `HEAD`, copies `kubectl` out of the kind node, and tags the image with the commit, so a pod's image names the code it runs. It refuses to run with uncommitted code. Set `KIND_IMAGE` to use a local node image. Set `DRIVER_ARGS='"-rounds=2"'` to change the driver's flags. `trial` writes the log to `docs/runs/p6/SHAPE.log`, or to `$RUNS`, and samples what shares the machine every 30s into `SHAPE.load.log`.

## The shapes

| Shape | Deployment | Rounds | What it shows |
| --- | --- | --- | --- |
| `design` | R=3, `WriteAcks: 2`, `maxSurge: 2` | 10 | The promise, on the design's settings |
| `control` | The same | 3, with no restart | What reads see with no rollout |
| `recreate` | The same, with a `Recreate` strategy | 1 | That the driver can see a loss. It must lose keys |
| `tie` | R=3, no `WriteAcks`, 1,000 pairs a round | 3 | Whether a `Delete` right after a `Set` through another pod can lose. A `Set` must return fast for the two stamps to share a millisecond, and a shared clock allows nothing wider. |
| `tie-steady` | The same | 3, with no restart | The same with no rollout |
| `gap` | The same as `design`, with 200 pairs a round and 3ms between a pair's two writes | 10 | Whether a pair loses for any reason but a shared millisecond. Every pod reads one clock, so the gap puts the second write in a later millisecond, and this shape fails on any pair that loses |
| `acks3` | R=3, `WriteAcks: 3` | 5 | What a read right after a write sees when `WriteAcks` equals R |
| `hold` | The same as `design`, with each drain held open for 10s | 5 | What Kubernetes does while pods terminate |
| `prestop` | The same as `design`, with a 5s `preStop` sleep | 5 | What a client sees when a pod leaves the Service before it stops listening |
| `r1` | R=1, no `WriteAcks`, `maxSurge: 1` | 5 | The R=1 window |
| `size-r3` | R=3, `WriteAcks: 2`, about 30 MB a pod | 3 | Rollout and drain time with data to move |
| `size-r1` | R=1, no `WriteAcks`, about 30 MB a pod | 3 | The same, where a drain must send all of it |

A shape starts by deleting the last one and waiting for its pods to go, because a draining pod hands its keys to any new pod that shares its label. The driver refuses a cluster that already holds data.

A log's header lists every out-of-memory kill the nodes reported. On a VM shared with other work, a kill of a pod or of the driver says nothing about synccache, so compare those times with the run's and rerun it.
