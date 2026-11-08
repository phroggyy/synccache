# Runs behind this PR's numbers

GitHub Actions refused every job while this PR was built, so these logs come from a kind cluster on one machine and not from CI.

## What ran where

The logs ran on `feat/api` at `44c4eee`, which lets a delete win a tie with a `Set` in its own millisecond. `git diff 44c4eee 85284bf -- '*.go'` changes comments only. The logs ran at four commits. A tag keeps three of them on the remote: `p6-trial-first` is `0d49ec8`, `p6-trial-rerun` is `0b829e0`, and `p6-before-fix` is `081bdcf`. The fourth, `d08896e`, is on this branch. Rebased onto `85284bf`, `0b829e0` became `26932b8`, and `git diff 0b829e0 26932b8 -- cmd experiments internal model` is empty.

- `0d49ec8` ran every shape first.
- `0b829e0` reran the shapes that stopped on a pair, and ran the two 30 MB shapes. It changes only `run.sh` and its README: every shape counts a pair whose second write lost instead of stopping on it, and each log's header gives the driver's flags. `git diff 0d49ec8 0b829e0 -- cmd experiments/kind-rollout/driver` is empty, so the pods and the driver ran the same binaries.
- `d08896e` ran only `gap.log`. It adds the driver's `-pair-gap` flag and the `gap` shape, and `git diff 0b829e0 d08896e -- cmd internal` is empty.
- `081bdcf` is the same driver on the base before the fix, `6ef9802`. `git diff 081bdcf 0d49ec8 -- cmd experiments` is empty. It ran only `tie-steady-before.log`, to show the driver can see the bug the fix removes.

To check that a later commit runs the same code, run `git diff p6-trial-rerun COMMIT -- cmd internal experiments/kind-rollout/driver`. `run.sh image` builds the image from the commit it runs at, tags the image with it, and refuses uncommitted code, so the `image` line of each log names what the pods ran. The trial ran from a clean checkout of each commit.

The cluster is kind v0.32.0 with Kubernetes v1.36.1, one control plane and one worker, inside a 3-CPU, 8 GB OrbStack VM on a 10-core Apple silicon Mac. Each log's header gives the Deployment's strategy, grace period, and arguments as they ran, and from `0b829e0` on the driver's flags too.

| Log | Commit | Shape | Rounds | Load before each rollout | Mean CPUs other work took | Mean CPUs the cluster took |
| --- | --- | --- | --- | --- | --- | --- |
| `design.log` | `0b829e0` | R=3, `WriteAcks: 2`, `maxSurge: 2`, the design's settings | 10 | 19.2 to 29.2 | 2.36 | 0.39 |
| `control.log` | `0d49ec8` | The same, with no restart | 3 | 13.7 to 14.7 | 2.60 | 0.33 |
| `recreate.log` | `0d49ec8` | The same, with a `Recreate` strategy | 1 | 12.3 | 2.41 | 0.54 |
| `hold.log` | `0d49ec8` | `design`, with each drain held open 10s | 5 | 12.8 to 18.3 | 2.40 | 0.54 |
| `prestop.log` | `0d49ec8` | `design`, with a 5s `preStop` sleep | 5 | 19.5 to 24.4 | 2.52 | 0.44 |
| `acks3.log` | `0b829e0` | R=3, `WriteAcks: 3` | 5 | 18.9 to 32.4 | 2.06 | 0.47 |
| `r1.log` | `0b829e0` | R=1, no `WriteAcks`, `maxSurge: 1` | 5 | 16.4 to 22.5 | 2.36 | 0.34 |
| `tie.log` | `0d49ec8` | R=3, no `WriteAcks`, 1,000 pairs a round | 3 | 12.1 to 18.5 | 2.56 | 0.52 |
| `tie-steady.log` | `0d49ec8` | `tie`, with no restart | 3 | 19.0 to 22.2 | 2.41 | 0.44 |
| `tie-steady-before.log` | `081bdcf` | `tie-steady`, on the base before the fix | 3 | 15.2 to 18.5 | 2.45 | 0.46 |
| `size-r3.log` | `0b829e0` | R=3, `WriteAcks: 2`, about 30 MB charged a pod | 3 | 20.0 to 22.7 | 2.49 | 0.41 |
| `size-r1.log` | `0b829e0` | R=1, no `WriteAcks`, about 30 MB charged a pod | 3 | 17.0 to 18.7 | 2.48 | 0.51 |
| `gap.log` | `d08896e` | `design`, with 200 pairs a round, 3ms between a pair's writes, failing on any pair that loses | 10 | 11.3 to 27.2 | 2.12 | 0.48 |
| `design-first-failed.log` | `0d49ec8` | `design`, stopped on a pair | 4 | 13.2 to 24.4 | 2.83 | 0.55 |
| `acks3-first-failed.log` | `0d49ec8` | `acks3`, stopped on a pair | 1 | 17.8 | 2.62 | 0.29 |
| `r1-first-failed.log` | `0d49ec8` | `r1`, stopped on a pair | 1 | 15.6 | 2.91 | 0.28 |

Load is the VM's one-minute average, which the driver reads from `/proc/loadavg` before each rollout. The VM's CPUs were busy for all of every run, and the `BusyCPUs` field of each `round` line reads 3.00. The last two columns average the `docker stats` samples in `SHAPE.load.log`. "Other work" is another project's containers, and for most of these runs a verifier testing the PR below this one. No two shapes saw the same load, so compare a time between shapes only as far as the ranges allow.

`kubernetes-api.log` is what the cluster's API says about terminating pods: `kubectl explain` for the fields `docs/design.md` cites, and the feature gates the API server reported.

`verify-drain.log` is `prove.py` and a clean `check.sh` from `.claude/skills/verify-drain`, run on the tree of this PR, whose `internal/` and `model/` match `85284bf`, the skill's sync commit, and `44c4eee`, which has the same `internal/` and `model/`.

## Why three runs stopped

`design-first-failed.log`, `acks3-first-failed.log`, and `r1-first-failed.log` ran at `0d49ec8`, where a pair whose second write lost failed the round. Each stopped on one: a `Set` that every pod missed after an acknowledged `Delete` through another pod, and at R=1 also deletes left undone. No key written once, rewritten, or deleted on its own was lost in any of them. [The design](../../design.md#versions-and-conflicts) lets a pair lose in the cases it names, so `0b829e0` counts pairs and goes on, and the three shapes were rerun.

## What was cut from these logs

Each log keeps the first 25 of its `LOST`, `UNDONE`, and `BEATEN` lines of each kind, because each says the same thing about another key. The `round` lines and the `pair` lines still give every count. Each `SHAPE.load.log` keeps only the samples inside that run's window, because the sampler ran on into the next shape.

## Read the out-of-memory lines with care

Each log lists `vm oom` lines, and none of them falls inside its run. Compare a line's time with `job started` and `driver ended` in the same log. The kubelet replays old kernel messages when it starts, so a line can carry the time the node started and the process ID of a kill from much earlier. `size-r3` and `size-r1` waited for 1.8 GB of free memory before they started.

An earlier attempt at this trial, at `90fd2de` on the base before the fix, ran out of memory on the VM. The kernel killed pods and CoreDNS, a pod restarted in `prestop`, and the driver in `r1` stopped with no message. That attempt lost no key. Its numbers and those of the attempt at `d1a0372` count for nothing, because they ran on a base that a verifier rejected.
