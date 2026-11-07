# Runs behind this PR's numbers

GitHub Actions refused to start any job while this PR was built. Each run ended in seconds with "The job was not started because recent account payments have failed or your spending limit needs to be increased", starting with run 42338123590. So the numbers in `docs/design.md` that this PR added come from the logs in this folder, and not from CI. When Actions runs again, the `rollout` job in `.github/workflows/ci.yml` runs the same commands on 2 cores, and its numbers should replace these.

Every log ran on Go 1.26.4, linux/arm64, in a throwaway Docker container limited to 2 CPUs, inside a 3-CPU OrbStack VM on a 10-core Apple silicon Mac. `nproc` prints 3 there, and the Go runtime sets `GOMAXPROCS` to 2. Another project's containers shared that VM, so treat each number as an upper bound with more spread than a quiet machine gives.

| Log | Command |
| --- | --- |
| `rollout.log` | The rollout steps of the `rollout` job |
| `bench.log` | `demo bench -rounds=5 -seconds=3 -clients=1,16`, `demo bench -stall -seconds=6`, and `go test . -run '^$' -bench=. -benchtime=1s -count=5` |
| `experiments.log` | `BenchmarkSetLocal` before and after `AppendWriteSet`, `demo bench` with `flushEvery` at 5ms and at 1ms, and CPU profiles of `BenchmarkSetLocal` and `BenchmarkGetLocal` |
| `heap.log` | `go test ./internal/store -run TestHeapStaysInsideTheDocumentedBound -v`, and `go test ./internal/protocol -run TestOutboxHeapStaysUnderItsCharge -v`, on 1 CPU |
| `heap-2cpu.log` | The same heap test with `-count=1` on 2 CPUs |
| `heap-earlier.log` | The same heap test on 2 CPUs, from before this PR's last renames. It holds the highest ratio any run saw |
| `lag-before.log` | `demo rollout -rounds=8 -replicas=3 -surge=2 -overlap` on 1 CPU, before a miss on an owner asked the other nodes. Two rounds failed on ports the driver had chosen inside the ephemeral range, which the job's own ports avoid |
| `gates.log` | The result of each CI gate on this code: gofmt, vet, `go test -race ./...`, the simulation, the live scenarios, the mutants, and `model/check.sh` |

The first line of `rollout.log`, `bench.log`, `experiments.log`, and `heap.log` names the commit they ran on, which was the last before these commits were put in order, so it is not on the remote. `gates.log` gives hashes and the command that recomputes them, so you can check that the code at this PR's head is the code that ran.
