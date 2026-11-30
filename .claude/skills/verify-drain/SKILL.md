---
name: verify-drain
description: Check a change against synccache's drain rule, that a node frees a shard or exits only on acknowledgements true at that moment, with TLC on model/Drain.tla and seeded schedules of the real Go code. Use when a change touches the seal, a release, a drain, the exit gate, the exchange, the outbox, or model/Drain.tla.
---

# Verify the drain

**The promise.** A node frees a shard or exits only on acknowledgements it earned under its current seal, from peers that were not draining at that instant.

**The harm when it breaks.** The last copy of an acknowledged key leaves the cluster, and no error says so.

## Decide whether a change needs this

Run this skill when your diff touches a file in `covered` at the top of `check.sh`, or a rule in [what each check covers](#what-each-check-covers). `check.sh` prints `[stale]` and the files when the tree differs from the sync commit.

## Run the check

```sh
bash .claude/skills/verify-drain/check.sh          # every stage
bash .claude/skills/verify-drain/check.sh model    # TLC only, which needs java
bash .claude/skills/verify-drain/check.sh code     # the Go stages only
```

A run ends with `verify-drain: every stage passed` or `verify-drain: FAILED`. Each stage prints `[pass]` or `[FAIL]`, and a failure names its log. On a clean tree the `model` stage took about 3 minutes on a 10-core Mac, and the `simulation` stage about 3 minutes in a 2-CPU container on a busy VM ([`verify-drain.log`](../../../docs/runs/p6/verify-drain.log)).

On a machine that cannot exec a fresh test binary, run `model` on the host and `code` in a Linux container with a Go toolchain.

Read every TLC result with the pstack `/statechart` skill. It shows each invariant violation as its shortest path in plain words, and when a check passes it draws a chart of how the system moves between states.

## Read a failure

| What you see | What it means | What to do |
| --- | --- | --- |
| `[UNEXPECTED] name: check got` in the `model` stage | TLC's verdict differs from `model/scenarios.tsv`. `check.sh` lists the steps of the trace under it | Tell the trace in the code's words, using `model/README.md` |
| `seed N: step S at T: nobody holds {...}` in the `simulation` stage | The oracle found an acknowledged key with no live holder, in the real code | Replay it with `go test ./internal/simcluster -run 'TestRollout/graceful' -seed=N -v`, using the subtest the failure names |
| `seed N: ... left with {...}` or `still draining at the end` in the `simulation` stage | A schedule with no crash left through a relaxed or incomplete drain, or never left | Replay it the same way, and read why the acknowledgements never came |
| `no loss in 600 seeds, so the suite cannot see this rule go` | A `Broken` variant stopped losing data, so a pass no longer proves that rule | Find what else now guards the rule, or what stopped the variant from reaching it |
| A named test fails in the `store` or `protocol` stage | One rule fails in isolation | Read the test. Its name states the rule |

## Tell a real bug from a modeling error

A failure in `store`, `protocol`, or `simulation` runs real code, so treat it as a bug in the change. The exceptions are `internal/simcluster/oracle.go` and the schedule itself, and a replay with `-v` shows both.

A TLC failure needs one more step, because TLC checks the spec and not the Go:

1. Write the trace as steps in the code's words, through the table in `model/README.md`.
2. Ask whether the code can take each step. Read the function the table names, and the difference list under it.
3. If the code can take every step, the design has a flaw. Report the trace and stop. A protocol change needs every TLC check to pass, a new `Broken` variant that shows the old flaw, and the verifier's agreement.
4. If the code cannot take a step, the spec is wrong there. Find the rule that stops the step, and write that rule into `model/Drain.tla`.

Never weaken an invariant, a scenario row, or an oracle check to get a pass. A finding stays a finding.

## Change a rule on purpose

1. Change `model/Drain.tla` first. Give the old behaviour a constant, and add a `broken-*` row to `model/scenarios.tsv` that expects `violated`.
2. Add the same field to `protocol.Broken`, and a row to `TestEveryBrokenVariantLosesData` in `internal/simcluster/variants_test.go`.
3. Update the action table and the list of differences in `model/README.md`, and `docs/design.md`.
4. Run `check.sh`. The new `broken-*` row must lose data, and every design row must hold.
5. If `prove.py` no longer finds a line it replaces, point it at the new line.
6. Read the covered code against the spec at the new commit. Only then move the sync commit below forward.

## What each check covers

Sync commit: `85284bf`

The covered code matched this verification at that commit. Move it forward only after you confirm that the verification still describes the code.

| Rule | Code | TLC rows | Go checks |
| --- | --- | --- | --- |
| A sealed shard takes no data and earns no acknowledgement | `Shard.Seal`, `Shard.receive`, `Shard.Compare`, `Shard.apply` | `broken-sealed-holder-acks`, `broken-sealed-holder-writes` | `TestSealedShardRefusesAllInboundData`, `TestCompareRefusesASealAndAFailedAdmit`, `TestRollout` |
| Only acknowledgements earned under this seal count | `Node.seal`, `Node.unseal`, `Node.free`, `Node.endSessions`, `Node.settle` | `stray-*`, `broken-stale-receipt*`, `broken-voided-receipts` | `TestSealEndsExchangesOpenedBeforeIt`, `TestStoredReceiptTraces`, `code: an ack from an earlier seal` |
| A draining node acknowledges nothing | `Node.admitHandoff`, `Node.admitWrite`, the table in `internal/phase/phase.go` | `broken-draining-peers-ack` | `TestReceiverActsOnlyWhileItsPhaseAndSealAllowAnAck`, `TestEveryBrokenVariantLosesData` |
| A drain seals every shard it holds | `Node.Drain`, which calls `Shard.Seal` on every shard | None. A draining node's phase refuses inbound data too, so the model sees no loss | `TestADrainKeepsExpiredEntriesItHasSealed` |
| A drain freezes its snapshot before it hands anything off | `Node.Drain` | `broken-writes-after-snapshot` | `TestEveryBrokenVariantLosesData`, `TestRollout` |
| A node exits only with `need` acknowledgements for every shard, an empty outbox, and quiesce done | `Input.gate`, `Need` in `internal/protocol/plan.go` | `broken-exit-without-ack`, `crash-two-write-acks-*`, `design-crash-*` | `TestEveryBrokenVariantLosesData`, `TestRollout` |
| A handoff carries a delete under a live entry | `Shard.Read`, `Shard.held`, `Shard.shadow` | `broken-handoff-drops-delete` | `TestEveryBrokenVariantLosesData` |
| A delete beats a `Set` in its own millisecond | `Clock.NextDelete` and `Clock.tick` in `internal/version/version.go`, which `Node.write` calls for a delete | None. The spec's versions never tie, which `model/README.md` explains as difference 15 | `TestADeleteBeatsASetInItsOwnMillisecond`, `TestAnAcknowledgedSetADeleteBeatIsCoveredWhileTheDeleteIsHeld` |

## What a pass means

**The `model` stage** searches every order of steps in a small model. Each row of `model/scenarios.tsv` states its bounds, and [what the model proves](../../../docs/design.md#what-the-model-proves) says what the spec leaves out. It has no reads, partitions, TTLs, clocks, or outbox. It checks the spec, so a Go change alone never moves its verdict.

**The `simulation` stage** runs the real code over 1,000 seeded schedules for each subtest of `TestRollout`, with faults the model leaves out. It is a sample and not a proof, and it reaches a rare order only by chance. Add `-schedules=50000 -timeout=4h` to go wider. Go has no verifier for this kind of concurrency, so this is the check on the code itself.

**The join between them** is `model/README.md`, which maps each spec action to a function, and the `Broken` fields, which remove the rule of the same name in both. A reviewer has to read that table, because no tool checks it.

Neither stage sees real sockets, real clocks, or Kubernetes. `experiments/kind-rollout` covers those, and it is not part of this skill.

## Prove the check can fail

`prove.py` breaks the seal on a throwaway copy of the tree and runs `check.sh`. A change that gets through fails the run.

```sh
python3 .claude/skills/verify-drain/prove.py code
python3 .claude/skills/verify-drain/prove.py model
```

The last proof ran on a tree whose covered files match the sync commit, and every change was caught ([`verify-drain.log`](../../../docs/runs/p6/verify-drain.log)). A clean `check.sh code` passed afterwards.

| Change | Stages that failed |
| --- | --- |
| A sealed shard takes inbound data | `store`, `protocol`, `simulation` |
| A sealed shard still acknowledges a matching digest | `store`, `protocol`, `simulation` |
| A release takes custody and leaves the shard unsealed | `protocol`, `simulation` |
| A seal leaves earlier exchanges running | `protocol`, `simulation` |
| A drain seals nothing | `protocol` |
| A delete stamps as a write and can lose its own millisecond | `protocol`, `simulation` |
| The spec lets a sealed node take writes | `model` |
| The spec lets a sealed node acknowledge | `model` |

Only a unit test, `TestADrainKeepsExpiredEntriesItHasSealed` in `internal/protocol/outbox_test.go`, catches a drain that seals nothing. A draining node refuses inbound data through its phase as well as its seal, so removing the seal alone loses nothing the oracle can see. Keep that test, because it is the one check on that line.
