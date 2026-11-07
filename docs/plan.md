# synccache v1 plan

This plan builds the library that `docs/design.md` describes, as a stack of PRs.
The audience is a Go team running a high-churn worker tier on Kubernetes.
The rule is that no node exits or frees data on anything but a fresh acknowledgement.
PRs in order are P0, P1, P2, P3, P4, P5, and P6.

## How to read this

One box is one unit of work. Every box names the evidence that checks it. Check a box only when its evidence exists, such as a test run, a log line, or a SHA.

The program runs `skills/poteto-mode/playbooks/autopilot-stack.md`. Nobody merges. Every PR stops verified and green, and the operator lands the stack.

Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

Three adaptations apply, because this is a Go library built from Claude Code. Each PR gets one independent verifier on the Fable model and not ten lanes, because there is no UI to drive. Owners use local git worktrees and not cloud VMs. `/deslop` is unavailable, so each owner removes slop by hand and says so.

## Operator rules

- Nothing reaches `main`. Each PR stacks on the one below it.
- A protocol flaw may be fixed without the operator only when every TLC check passes, a new broken variant shows the old flaw, and the Fable verifier agrees. Log every such change in the PR body under `## Tradeoffs`.
- Stop only on a dead end, meaning a slice cannot pass after real attempts, or on something only the operator can do.
- Keep the design and code in step. A PR that changes behaviour updates `docs/design.md` in the same PR.

## Program checklist

### Arm the program

- [ ] Open P0 with the plan and the decisions.
- [ ] Read `docs/design.md` and this plan before each PR.

### Spawn owners

- [ ] Spawn one owner per PR, in order. P1 after P0, P2 after P1, P3 after P2, P4 after P3, P5 after P4, P6 after P5.
- [ ] Each owner branches from its parent's branch in its own worktree under `../synccache-wt/`.

### PR mechanics, for every PR

- [ ] Open the PR ready with `gh pr create --base <parent branch>`.
- [ ] Use a Conventional Commits title and the sections from **Opening a PR**.
- [ ] Run `gofmt`, `go vet ./...`, and `go test -race ./...` on the committed head before pushing.
- [ ] Run `model/check.sh` when a PR touches the protocol.

### Verdict and handoff, for every PR

- [ ] A Fable verifier, who did not write the code, reruns the gates at the head SHA, runs the live check, and audits the diff against this plan and the design.
- [ ] Only a failing run at the head, a bug a user would hit, or a wrong doc line blocks. Everything else is a follow-up.
- [ ] A fix round gets a fresh owner and a new verdict at the new head.
- [ ] The PR stops verified and green. The next owner starts from that head.

## Set up the plan and decisions (P0)

**Depends on.** None.

**Files.**

- [ ] Edit `docs/design.md`.
- [ ] Create `docs/plan.md`.

**Build.**

- [ ] Record the v1 decisions, memory limits, security, and roadmap.

**You see.**

- [ ] PR open against `main` with no code changes.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run `model/check.sh` and see every check pass, because the spec is unchanged.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] `n/a: docs only`.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] `n/a: docs only`.

## Build the pure core (P1)

**Depends on.** P0.

**Files.**

- [ ] Create `go.mod` as `github.com/phroggyy/synccache`.
- [ ] Create `.github/workflows/ci.yml`.
- [ ] Create `internal/phase/`, `internal/placement/`, and `internal/version/`.

**Build.**

- [ ] `Phase` with one table of transitions and one table of phase rules, forward only.
- [ ] `place`, a pure function from a view to rendezvous rank, with `owners`, `incoming`, `outgoing`, write set, and read order. P=1024.
- [ ] `Version`, a hybrid logical clock with a 5s future cap, and the skew rule.
- [ ] CI runs `gofmt`, `go vet`, `go test -race`, and `model/check.sh` with `tla2tools.jar` v1.8.0 pinned by sha256.

**You see.**

- [ ] A worked R=2 example of owners, incoming, and outgoing reproduces in a test.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Table tests for every phase pair, placement roles, and clock ordering under skew. Run `go test -race ./...`.
- [ ] A property test shows that adding a member moves only partitions it ranks in.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] CI is green at the head on GitHub.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. `place` time at 20 and 100 members. Rule. Under 50ms at 100 members, because it runs on each view change.

## Build the store (P2)

**Depends on.** P1.

**Files.**

- [ ] Create `internal/store/`.

**Build.**

- [ ] `shard` with 64 digest buckets, XOR `Digest`, entries, `sealed`, and the shard lock.
- [ ] `apply` with `lww` and `Merge`, TTL expiry, and tombstones.
- [ ] `MaxBytes` with `ErrFull` for TTL-only tables, and `LRU` eviction as a tombstone write. Reject `Merge` with `LRU`.

**You see.**

- [ ] Two stores that apply the same entries in any order have equal digests.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Property tests show `apply` is idempotent and order-independent, and a sealed shard refuses inbound data. Run `go test -race ./...`.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] CI is green at the head on GitHub.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. `Get` and `apply` latency, and bytes per entry. Rule. Under 400 bytes per 64-byte entry, against about 200 derived in the design.

## Build the protocol on a fake cluster (P3)

**Depends on.** P2.

**Files.**

- [ ] Create `internal/protocol/`.
- [ ] Create `internal/simcluster/`.

**Build.**

- [ ] The reconcile planner as a pure function, and the exchange of digests, bucket diffs, refs, and transfers, with an ack that promises the receiver holds everything offered, or newer.
- [ ] Drain, the exit gate with `need`, sealed release, write re-placement on refusal, and write-through `Set` during a drain.
- [ ] A deterministic in-memory cluster that fakes membership, peers, and the clock.

**You see.**

- [ ] A simulated full rollout with thousands of seeded schedules loses no acknowledged write.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Replay each failure-table row in `docs/design.md` in `simcluster`. Run `go test -race ./...`.
- [ ] Each broken variant in `model/scenarios.tsv` that applies has a matching test that removes the rule and sees the loss, so the tests can fail.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run `model/check.sh` and map each spec action to the code in `model/README.md`.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Simulated drain moves for a 30 MB node. Rule. Report it, and explain any figure over 2x the design's estimate.

## Build membership and transport (P4)

**Depends on.** P3.

**Files.**

- [ ] Create `internal/peer/`.

**Build.**

- [ ] The memberlist delegate carrying `Phase` in `NodeMeta`, boot-nonce identity, and the rejoin goroutine.
- [ ] The TCP data stream with length-prefixed frames, optional TLS, and `SecretKey`.

**You see.**

- [ ] Three real processes on localhost converge on one view, and a killed one is declared dead.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Tests with real sockets cover frames, TLS, a wrong key, and rejoin. Run `go test -race ./...`.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] A local multi-process run shows the phase of a draining node reaching peers.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Phase spread time at 20 local nodes. Rule. Report against the derived 0.6s.

## Build the public API (P5)

**Depends on.** P4.

**Files.**

- [ ] Create `synccache.go`, `table.go`, and `cache.go`.
- [ ] Create `README.md`.
- [ ] Create `cmd/synccache-demo/`.

**Build.**

- [ ] `Define`, `Open(ctx, ...)`, `DNSSeeds`, `Table.Get`, `Table.Set`, `Table.Delete`, `Cache.Ready`, `Cache.Shutdown(ctx, quiesce)`, and `Cache.Stats`.
- [ ] `Open` blocks for a view with the three outcomes in the design.
- [ ] Decide what a default `Set` does when every target is at `MaxBytes` and no node holds it, and bound the outbox by bytes. P3 found this. The design's pod size counts the outbox from this PR on.
- [ ] Sweep expired entries on a timer, under the node's lock. Nothing does this yet, so a table with no `MaxBytes` never frees an expired entry. P4 found this. `Shard.Lacks` relies on every store mutation going through `Node.mu`, so a sweep outside it must first fuse `Lacks` with the empty receive or bump the generation.
- [ ] Keep `Config.Observe` from blocking. It runs under the node's lock, as `Cluster.Send` does.
- [ ] No memberlist or wire type appears on the public API.

**You see.**

- [ ] The usage example in `docs/design.md` compiles as written.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Tests for each `Open` outcome, `WriteAcks`, and `ErrDrainIncomplete`. Run `go test -race ./...`.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] A local rolling replacement of five `synccache-demo` processes keeps every acknowledged key, in repeated runs.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. `Set` and `Get` latency on a local cluster. Rule. Report it with what limits it.

## Prove it on Kubernetes (P6)

**Depends on.** P5.

**Files.**

- [ ] Create `experiments/kind-rollout/`.
- [ ] Create `.claude/skills/verify-drain/SKILL.md`.
- [ ] Edit `docs/design.md`.

**Build.**

- [ ] A kind deployment of `synccache-demo` with the design's rollout settings, and a driver that writes keys, runs repeated `kubectl rollout restart`, and counts them.
- [ ] Follow `skills/create-formal-verification-skill/SKILL.md` to generate the verify skill for the real code. The operator asked for this.
- [ ] Replace labelled guesses in `docs/design.md` with measurements where the trial gives them. Check the Kubernetes terminating-pod claim that is marked unverified.

**You see.**

- [ ] A report of keys found, missing, and failed across repeated rollouts, at the same 500-key scale as the Olric trial.

**Verify, unit.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Run `go test -race ./...` and `model/check.sh`.

**Verify, live.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Ten consecutive rollouts on kind lose no acknowledged key at R=3 with `WriteAcks: 2`.
- [ ] The verify skill catches a scratch change that breaks the seal.

**Verify, perf.** Tests alone are not sufficient verification. A PR is verified only when its unit, live, and perf boxes are all checked.

- [ ] Metric. Rollout time and drain time. Rule. Report both against the design's estimates.
