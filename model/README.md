# Model and code

[`Drain.tla`](Drain.tla) is the contract for `internal/protocol`. This file names the code that enforces each action and constant of the spec, so a change to either side has one place to check. It maps by function name, because line numbers drift. [`scenarios.tsv`](scenarios.tsv) lists what TLC must conclude, and `check.sh` fails on any other verdict.

Two tools check the same rules from different sides. TLC searches every interleaving of a small model. `internal/simcluster` runs the real code over thousands of seeded schedules with far more nodes, keys, and faults, and it can see what the model abstracts away.

## Actions

| Spec action | Code | Notes |
| --- | --- | --- |
| `Init` | `protocol.New`, `store.New` | |
| `AcceptsWrite(n, p)` | `Node.admitWrite` for the phase, and the seal check in `Shard.receive` | Both run under one hold of the shard lock |
| `Write(p, holders)` | `Node.write`, `Node.applyLocally`, `Node.onWrites`, `Store.Receive` | `acks` of `Set` is `WriteAcks`. See difference 7 |
| `Delete(p, holders)` | `Node.Delete` into the same path, stamped by `Clock.NextDelete`, then `Shard.merge` keeps it through `Shard.shadow` | See difference 15 |
| `Acks(src, dst, p)` | `dst` side: `Node.admitHandoff`, passed as `admit` to `Shard.Compare` and `Store.Receive`. `src` side: `Node.settle`, which credits an ack only when `n.custody` holds the shard | A draining node has custody of every shard that holds entries, and a release has custody of one |
| `Sent(src, p)` | `Shard.Read`, which returns a key's delete with its live entry through `Shard.held` | |
| `Stored(src, dst, p)` | `Shard.merge`, where `evictions.covers` refuses a live entry and never a delete, and `Shard.lacks`, which gives the same answer from a ref | |
| `Transfer(src, dst, p)` | Sender: `Node.open`, `onCompared`, `nextListing`, `list`, `onWant`, `sendChunk`, `onOutcome`, `settle`. Receiver: `onOffer`, `compare`, `onRefs`, `Shard.Lacks`, `onEntries`, `finish` | The ack is earned in `Shard.Compare` on a digest match and in `Shard.receive` otherwise. See difference 1 |
| `Join(n)` | `protocol.New` publishes `Joining`. `Plan` then emits `PullFrom` for the shards `Node.retarget` found | The spec's `active` is `Joining` or `Serving`, so `Serve` has no action of its own |
| `StartDrain(n)` | `Node.Drain` | Phase first, then `Shard.Seal` on every shard. See differences 4 and 5 |
| `Required(n, p)` and `GateOnSnapshot` | `Node.Drain` builds a `Custody` for each shard that holds entries when it seals | The seal freezes the snapshot, so `Required` needs no stored copy |
| `MayExit(n)` | `Input.gate` and `Need` in `plan.go` | See difference 3 |
| `Release(n, p)` | `spendReceipts` in `receipts.go`, only under `Broken.StrayRelease` | The design has no such action. The file rebuilds it for the tests |
| `ClearAcks(n, p)` | `newCustody` in `Node.seal`, and `delete(n.custody, id)` in `Node.free` and `Node.unseal`, with `Node.endSessions` in all three | Ending the sessions is what stops a late ack. See difference 2 |
| `Seal(n, p)` | `Input.releases` in `plan.go`, then `Release` in `Node.execute`, then `Node.seal` and `Shard.Seal` | Offers go to the write set only, which narrows the spec's any `dst` |
| `Free(n, p)` | `Node.settle`, then `Node.free` and `Shard.Free` | `settle` frees only while not draining, as the spec's `phase[n] = "active"` asks |
| `Unseal(n, p)` | `Node.settle`, then `Node.unseal` and `Shard.Unseal` | Also only while not draining |
| `Evict(n, p)` | `Store.makeRoom`, `Store.evict`, `Shard.evict`, `Shard.retire` | `lru.oldestUnsealed` and the recheck in `Shard.evict` keep the spec's `~Sealed(n, p)` |
| `SpreadEviction(src, dst, p)` | `Node.replicateEviction` and the outbox, then `Node.onWrites`, `Store.Receive`, `Shard.mergeEviction` | |
| `DropMarker(n, p)` | `evictions.add` when its ring wraps | |
| `Exit(n)` | `Input.gate` returns `Exit`, then `Node.exit` | The deadline's `Abandon` is `SIGKILL` handled gracefully, and the spec's `Crash` covers what follows |
| `Crash(n)` | `simcluster.Cluster.Crash` | No code runs in a crash |
| `Next` | `Node.Tick`, `Node.Handle`, `Node.Flush`, `Node.SetView`, `Node.Drain` | One lock per call, so one call is one atomic step. `peer.Peer` drives all but `Drain` on real sockets, and every store mutation still goes through one of these |
| `DrainTransfer` and fairness | `Node.Handle` replans after every message while draining, `Node.Tick` retries a peer after `RestAfter`, and `Node.expireSessions` ends all of a silent peer's exchanges at once | Without that last rule a crashed peer starves the rest of the drain, which the spec's fairness assumes cannot happen. `Broken.ExchangesExpireAlone` shows it |

## Properties and witnesses

| Spec | Code |
| --- | --- |
| `NoLoss` | `oracle.check` in `simcluster/oracle.go`, after every step of every schedule |
| `NoDeleteLoss` | The same check, on a `promiseKey` with `delete` set, for a table that evicts |
| `DrainFinishes` | `Schedule.finish`: a run with no crash fails if a pod leaves with an error or a relaxed shard |
| `NoFullRollout` | `Metrics.GateExits`, asserted by `witness` in `rollout_test.go` |
| `NoRolloutWithRelease` | `Metrics.Releases`, asserted the same way |
| `NoNewerWriteAfterEviction` | `Witnesses.WritesAboveEviction` |
| `NoDeleteUnderEntryAfterRollout` | `Witnesses.BuriedDeletes` |
| No spec property | `Witnesses.WritesCoveredInTheirMillisecond`, because versions in the spec have no milliseconds. See difference 15 |

## Constants

| Constant | Code |
| --- | --- |
| `NodeCount`, `InitialCount` | `Schedule.Pods` and its replacements, from 2 to 5 originals |
| `PartitionCount` | `placement.Partitions`, with the load on `hotPartitions` of them |
| `MaxWrites` | No limit. The load writes until the rollout ends |
| `MaxCrashes` | `Schedule.Crashes` |
| `WriteAcks` | The `acks` argument of `Node.Set` and `Node.Delete` |
| `ExitAcks` | `exitAcks`, carried in `Drain.ExitAcks`, and `min(R, ExitAcks)` in `Need`. `Broken.OneExitAck` sets it to 1 |
| `GateOnSnapshot` | Always on. See `Required` above |
| `SealedRelease` | Always on. `Node.seal` |
| `DrainRefusesInbound` | Always on. `Node.admitHandoff` and `Node.admitWrite`, because `phase.Rule` says so for `Draining` |
| `Eviction`, `Deletes` | `store.Config.Eviction`, and `Node.Delete` |
| `ExitWithoutAck`, `AckWhileDraining`, `WriteDuringDrain`, `PeersNeverAck`, `StrayRelease`, `UpwardOnly`, `VoidReceipts`, `SealedHolderAcks`, `SealedHolderWrites`, `EvictionStampedNow`, `HandoffDropsDelete` | The field of that name in `protocol.Broken`. Each removes one rule, and the zero value is the design |

## Scenario rows

Every row with `violated` for `NoLoss`, `NoDeleteLoss`, or `DrainFinishes` has a test that removes the rule and sees the failure, in `simcluster/variants_test.go`.

`TestEveryBrokenVariantLosesData` searches seeds and names each subtest after its row. The code always seals, so `crash-two-write-acks-one-exit-ack` and `design-crash-one-ack`, which differ only in `SealedRelease`, are one schedule here. `TestPeersThatNeverAckStallTheDrainUntilItsDeadline` covers `broken-peers-never-ack`.

`TestStoredReceiptTraces` replays TLC's own traces for `broken-stale-receipt`, `broken-stale-receipt-two-acks`, `broken-voided-receipts`, and `stray-any-direction-two-acks`, step by step. A search cannot stand in for these. At R=1 it loses through receipts that `UpwardOnly` and `VoidReceipts` allow anyway, so that run never shows the knob doing anything, and at R=2 it does not find a 13-step order inside its budget. The test's controls show each knob changing what a trace can do, and that the design survives all four traces. Two steps of `broken-voided-receipts` commute, and the replay runs them in the other order, because the exit depends on neither.

The rows that must hold are `TestRollout`, with `graceful-*` and `design-*` as its graceful run and `crash-two-write-acks-two-exit-acks` and `design-crash-two-acks` as its crash run. Failure-table rows are `TestFailure*` in `simcluster/failure_test.go`, and "Rollout faster than sync" is the `faster than sync` subtest of `TestRollout`. The row "Seeds list peers and none answer" is about `Open`, so its test is `TestOpenFailsWhenSeedsListPeersAndNoneAnswer` in the root package.

## Where the code differs

1. **A transfer is several steps.** The spec's `Transfer` is atomic, on the argument that a delayed transfer acts like an earlier one. The code's exchange compares, lists, and merges over several messages. That argument holds per key: a key the receiver held when it compared maps to a `Transfer` at the compare, and a key it took in `Store.Receive` maps to a `Transfer` there. Both steps check phase and seal under the shard lock, so each is a legal `Transfer`. A key `Shard.Lacks` leaves out maps to a `Transfer` whose `Max` changes nothing, which the spec's third enabling condition allows: the receiver holds that version or newer, or a marker makes `Stored` drop the entry, and only the ack moves. `finish` then checks phase, seal, and generation as it does for any other ack. Without that rule the code could not take that action, and it sent the whole shard for the receiver to discard. `Broken.ExactRefs` restores the old rule, which loses no data and makes `TestADrainOfAStaleShardEarnsItsSecondAck` relax a drain. The code is stricter than this needs in one place. A receiver that frees a shard between compare and ack refuses, through `store.Generation`, so an ack is always true when given. A false ack there would not lose data, because the receiver's own free earned `need` acks from nodes other than the sealed sender. `TestReceiverRefusesToAckAShardItFreedAfterComparing` pins the rule. The subtest `a false ack after a free` of `TestRollout` removes it with a crash and tiny chunks and finds no loss, and `Witnesses.FreedSinceCompare` shows the schedules reach this state.
2. **An ack can be late.** In the spec an ack lands in the same step as its transfer. In the code it can arrive after the sender unsealed and sealed again, and that would be a stored receipt. `Node.endSessions` ends every exchange on a shard at each seal, free, and unseal, so a late ack finds no session. TLC cannot see this. `Broken.AckAcrossSeals` removes the rule and loses data with no crash.
3. **`need` changes during a drain.** `ExitAcks` is fixed in the spec. `Need` drops to 1 in the second half of the budget. TLC checks both values as separate rows, and `crash-two-write-acks-one-exit-ack` is why a relaxed exit can lose data if its custodian crashes.
4. **Drain discards acks from before it.** The spec's `StartDrain` keeps acks earned under an earlier seal. `Node.Drain` starts every `Custody` empty, which is stricter.
5. **A drain seals shard by shard.** The spec moves a whole node in one step. `Node.Drain` sets the phase first, so `admit` refuses from that moment, and a receive that ran before it lies inside the later seal. One `Node.Drain` is also one simulated step, because `Node` holds its lock throughout.
6. **The outbox is not in the model.** The gate's empty-outbox condition, coalescing, and re-placement on refusal are outside TLC. The oracle counts a live outbox as a holder when no crash is planned, and `TestRollout` covers the rest. The outbox keeps one slot per key and kind, so a delete is never folded into a later write. `Broken.CoalesceAcrossKinds` shows the loss TLC cannot see. A target that answers `WriteNever`, or `WriteFull` for a write some node holds, leaves the outbox, so neither can hold the gate shut. A write the store could never take fails at `Node.write`.
7. **A write lands holder by holder.** The spec's `Write` stores on all holders in one step, and refuses one under a marker. In the code each holder acknowledges alone, and a write under a marker returns nil with nothing stored, which `store.Store.Apply` documents. The oracle's eviction exemption covers that case.
8. **Chunks can repeat.** A transfer past `ChunkEntries` is several `Entries` messages. Each `More` names its chunk, so a repeated one cannot let `Last` overtake a chunk the receiver never merged. Without that rule the code acks a transfer that has not happened, which breaks the spec's atomic `Transfer`, so the rule restores what the spec assumes and changes no ack the spec allows. `Broken.RepeatAdvancesChunks` shows the loss.
9. **A shard holds many keys.** The spec has one version per partition. The gate and the seal work per shard, and `NoLoss` is checked per key.
10. **A stamp can be refused.** `Store.Receive` skips an entry stamped more than 5s ahead and the receiver refuses to ack the batch, though the rest landed. A drain holding such an entry ends with `ErrDrainIncomplete`, which is outside the spec's total order of versions.
11. **The outbox has a cap.** `Node.write` refuses a write the cap has no room for, before anything but this node holds it. A write this node holds has one copy, as if every peer had yet to hear of it, and the exchange still brings it to them. A write nobody holds was never acknowledged, so `NoLoss` has nothing to say about it. Nothing the outbox accepted ever leaves to make room, so the gate's empty-outbox condition means what it did. `Node.replicateEviction` may also meet the cap, and an eviction that stays home is a `SpreadEviction` that never ran, which the spec allows.
12. **Time frees entries.** `Node.Tick` sweeps a slice of each table, and `Shard.sweep` passes over a sealed shard, so nothing frees what a seal froze. The spec has no TTL, and `TestRollout` draws an 800ms TTL to put this beside releases and handoffs. The sweep runs under `Node.mu`, because `Shard.Lacks` proves "holds" under a separate lock from the ack.
13. **Reads are not in the spec.** `Drain.tla` has no read, so TLC says nothing about what a `Get` returns, and whether a delete wins is tested in `protocol/reads_test.go` and `cache_test.go`. A read takes no node lock and cannot acknowledge anything. It does change two things, and the spec has neither. `Store.Lookup` moves a live entry in LRU order, which decides only what `Store.evict` picks, and the spec's `Evict` may take any partition. `Node.onFound` passes a peer's stamp to `Clock.Observe`, and the spec has no clock.
14. **A message can die at the boundary.** `peer.decode` refuses a frame no honest peer sends, a full queue drops a message, and a listing past `peer.MaxFrame` never leaves its sender. Each acts as a lost message, which the spec's `Transfer` can already not take. None can earn an ack. A listing past the limit means that exchange never finishes, so that drain ends with `ErrDrainIncomplete`.
15. **The code picks the order.** The spec's `Write` and `Delete` take the next integer, so two versions never tie. In the code, a delete through one node and a `Set` through another can land in one millisecond with neither having seen the other. `Clock.NextDelete` stamps the delete in the upper half of the millisecond's logical range, so it orders after that `Set` on every replica. `Version.After` stays the only comparator, the order stays total, and `Shard.lacks` still gives the answer `Shard.merge` gives, so `Drain.tla` needs no edit. A `Write` the delete beat was acknowledged and now reads as a miss. The oracle counts the delete as holding the promise, because `NoLoss` says "at its version or newer", and `Witnesses.WritesCoveredInTheirMillisecond` shows that runs reach this state. An older delete holds nothing (`TestAnOlderDeleteCoversNothing`), and the promise stays open while the delete covers it (`TestAnAcknowledgedSetADeleteBeatIsCoveredWhileTheDeleteIsHeld`). `Broken.DeleteStampedAsAWrite` restores the old tie. TLC cannot see that rule, because its versions cannot tie, so `TestADeleteBeatsASetInItsOwnMillisecond` shows the delete losing under it.

The model has no network partition, TTL, or clock, and `simcluster` covers those with `TestFailure*`.
