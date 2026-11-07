# Runs behind this PR's numbers

GitHub Actions refused every job while this PR was built, so these logs come from a kind cluster on one machine and not from CI.

## What ran where

Every `.log` here but `verify-drain.log` ran at commit `d1a03726a43e`, which is on the remote. `run.sh image` builds the image from that commit, tags it with the commit, and refuses uncommitted code, so the `image` line of each log names what the pods ran. The trial ran from a clean checkout of that commit. Later commits change the docs, `.claude/skills/verify-drain`, and two comments in the driver, so `git diff d1a0372 HEAD -- cmd internal experiments/kind-rollout` shows only those comments and `README.md`.

The cluster is kind v0.32.0 with Kubernetes v1.36.1, one control plane and two workers, inside a 3-CPU, 8 GB OrbStack VM on a 10-core Apple silicon Mac. Each log's header gives the Deployment's strategy, grace period, and arguments as they ran.

| Log | Shape | Rounds | Load before each rollout | Mean CPUs other work took | Mean CPUs the cluster took |
| --- | --- | --- | --- | --- | --- |
| `design.log` | R=3, `WriteAcks: 2`, `maxSurge: 2` | 10 | 18.7 to 26.8 | 2.17 | 0.57 |
| `control.log` | The same, with no restart | 3 | 14.2 to 17.1 | 2.60 | 0.38 |
| `recreate.log` | The same, with a `Recreate` strategy | 1 | 13.0 | 2.38 | 0.62 |
| `hold.log` | `design`, with each drain held open 10s | 5 | 15.5 to 19.9 | 2.25 | 0.63 |
| `prestop.log` | `design`, with a 5s `preStop` sleep | 5 | 16.5 to 20.3 | 2.41 | 0.52 |
| `acks3.log` | R=3, `WriteAcks: 3` | 5 | 17.0 to 23.6 | 2.28 | 0.70 |
| `r1.log` | R=1, no `WriteAcks`, `maxSurge: 1` | 5 | 18.2 to 19.3 | 2.44 | 0.41 |
| `size-r3.log` | R=3, `WriteAcks: 2`, 29.1 to 32.6 MB charged a pod | 3 | 16.6 to 24.4 | 2.42 | 0.53 |
| `size-r1.log` | R=1, no `WriteAcks`, 28.7 to 32.1 MB charged a pod | 3 | 19.8 to 23.6 | 2.32 | 0.55 |

Load is the VM's one-minute average, which the driver reads from `/proc/loadavg` before each rollout. The VM's CPUs were busy for all of every run, and the `BusyCPUs` field of each `round` line reads 3.00. The last two columns average the `docker stats` samples in `SHAPE.load.log`. "Other work" is another project's containers, and for most of these runs a verifier testing the PR below this one.

Each shape ran once, in the order of this table, from 19:02 to 19:27 UTC on 2026-11-07, so no two shapes saw the same load. Compare a time between shapes only as far as the ranges allow.

`kubernetes-api.log` is what the cluster's API says about terminating pods. It holds `kubectl explain` for the fields `docs/design.md` cites, and the feature gates the API server reported.

`verify-drain.log` is `prove.py` from `.claude/skills/verify-drain`, run on the tree of this PR. That tree's `internal/` and `model/` match commit `6ef9802`, the sync commit of the skill.

## What was cut from these logs

`recreate.log` keeps the first 25 of its 1,002 `LOST` lines, because each one says the same thing about another key. Its `round` line and its last line still give the count. Each `SHAPE.load.log` keeps only the samples inside that run's window, because the sampler ran on into the next shape.

## Read the out-of-memory lines with care

Each log lists `vm oom` lines, and none of them falls inside its run. Compare a line's time with `job started` and `driver ended` in the same log. The kubelet replays old kernel messages when it starts, so the lines stamped 19:00 and 19:01 report kills from 18:49, which their process IDs show. Those kills ended an earlier attempt at this trial, at commit `90fd2de`. The VM ran out of memory and the kernel killed pods and CoreDNS, so a pod restarted in `prestop`, and the driver in `r1` stopped with no message. That attempt lost no key, and every shape was rerun here. `size-r3` and `size-r1` waited for 1.8 GB of free memory before they started.
