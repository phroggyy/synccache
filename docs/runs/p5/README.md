# Runs behind this PR's numbers

GitHub Actions refused to start any job while this PR was built. Each run ended in seconds with "The job was not started because recent account payments have failed or your spending limit needs to be increased", starting with run 42338123590. So the numbers in `docs/design.md` that this PR added come from the logs in this folder, and not from CI. When Actions runs again, the `rollout` job in `.github/workflows/ci.yml` runs the same commands on 2 cores, and its numbers should replace these.

Every log ran on Go 1.26.4, linux/arm64, in a throwaway Docker container limited to 2 CPUs, inside a 3-CPU OrbStack VM on a 10-core Apple silicon Mac. `nproc` prints 3 there, and the Go runtime sets `GOMAXPROCS` to 2. Another project's containers shared that VM, so treat each number as an upper bound with more spread than a quiet machine gives. Three `docker stats` samples during this round's runs put them at 2.4 to 3.2 CPUs, which is why `bench-contended.log` feeds no number in the design.

## What ran where

`a3993d6` is on the remote, and it is the code of this PR's head. Every commit after it changes docs, Go comments, and the CI race job's timeout, which `git diff --stat a3993d6 HEAD` shows. `82bbc14` is the code before the delete rule, and a log at that commit measures nothing the rule changes, or says so below. `e21ed41` is not on the remote. It was the last commit before an earlier round's commits were put in order, and its logs stayed because this round touched nothing they measure, or because they record a state that has gone.

| Log | Commit | Command |
| --- | --- | --- |
| `rollout.log` | `a3993d6` | The rollout steps of the `rollout` job, with the R=1 round, and one more R=1 round at `WriteAcks: 1` |
| `read-your-writes.log` | `a3993d6` | `go test . -run '^TestReadYourWrites$' -v -count=1` |
| `delete-options.log` | `6ef9802` with `delprobe.patch`, which applies with an offset there, and with `delete-option-a.patch` or the rule itself | `demo delprobe` and `demo mirrorprobe` on three builds: the old tie, a tombstone that wins an equal stamp, and the upper half. Its first section's `exit=` lines give `cut`'s status and prove nothing. The `sweep` lines are the evidence |
| `delete-measured.log` | `a3993d6` with `delprobe.patch` | The same probes on this PR's code, then deletes during rollouts at R=2 and R=1. A probe exits 1 when a delete stays undone, which is what its limit runs report |
| `joiner-ack.log` | `a3993d6` with the test it prints | One node holds a key at R=2 with a joiner in the write set, and `WriteAcks` of 2 returns nil on its own copy and the joiner's ack, with the other owner silent |
| `handshake.log` | `6ef9802` and `a3993d6` | `TestAHandshakeThatFailsSaysWhy` with `-race -count=100`, three times, beside three busy loops in a 2-CPU container |
| `r1-lag.log` | `82bbc14` with `r1-lag.patch`, before the delete rule, which its writers never reach because they do not delete | `demo rollout -rounds=12 -replicas=1 -base-port=24000`. The patch adds a debug endpoint so the driver can print who holds a lagged key. It samples 12 keys a round |
| `get-profile.log` | `82bbc14` | A CPU profile of `BenchmarkGetLocal` with `GOMAXPROCS=1` |
| `bench-ab.log` | `b3961d8` against `82bbc14` | Two runs that alternate the two builds, so both see the same load. The first is 4 passes of `demo bench -rounds=2 -seconds=2 -clients=1,16` with `BenchmarkGetLocal` and `BenchmarkSetLocal`. The second is 12 pairs of `demo bench -rounds=1 -seconds=2 -clients=16`, in an order that alternates so drift cancels |
| `bench-contended.log` | `82bbc14` | `demo bench -rounds=5 -seconds=3 -clients=1,16`, `demo bench -stall -seconds=6`, and `go test . -run '^$' -bench=. -benchtime=1s -count=5`. Kept to show why it is not used: `BenchmarkSetLocal`, which this round did not touch, doubled |
| `gates.log` | Each section names its commit | The result of each CI gate: gofmt, vet, `go test -race ./...`, the simulation, the fuzzer, the mutants, and `model/check.sh` |
| `bench.log` | `e21ed41` | The same commands as `bench-contended.log`, on a quieter VM. The cost table in the design comes from this log, and `bench-ab.log` is what ties it to this code |
| `experiments.log` | `e21ed41` | `BenchmarkSetLocal` before and after `AppendWriteSet`, `demo bench` with `flushEvery` at 5ms and at 1ms, and CPU profiles of `BenchmarkSetLocal` and `BenchmarkGetLocal` |
| `heap.log` | `e21ed41` | `go test ./internal/store -run TestHeapStaysInsideTheDocumentedBound -v`, and `go test ./internal/protocol -run TestOutboxHeapStaysUnderItsCharge -v`, on 1 CPU |
| `heap-2cpu.log` | `e21ed41` | The same heap test with `-count=1` on 2 CPUs |
| `heap-earlier.log` | Before `e21ed41` | The same heap test on 2 CPUs, from before the last renames of the earlier round. It holds the highest ratio any run saw |
| `lag-before.log` | Before `e21ed41` | `demo rollout -rounds=8 -replicas=3 -surge=2 -overlap` on 1 CPU, before a miss on an owner asked the other nodes. Two rounds failed on ports the driver had chosen inside the ephemeral range, which the job's own ports avoid |

The gates of this round ran at `a3993d6`, and `gates.log` holds them. Every later commit changes docs, Go comments, and the CI race job's timeout, none of which a gate runs, so they still stand for this PR's head. The PR description names that head and each gate's result.
