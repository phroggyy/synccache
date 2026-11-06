---------------------------- MODULE Drain ----------------------------
(* The synccache drain protocol.

   Safety (NoLoss): every write acknowledged to a client is held by at
   least one live node, unless an eviction discarded that version or a newer
   one on purpose. So evicting version v can lose only v and older.
   Safety (NoDeleteLoss): every delete acknowledged to a client is held by at
   least one live node, even under a later live entry. The model has no TTL,
   so this stands for the whole of a delete's TTL.
   Liveness (DrainFinishes): a draining node finishes while enough active
   peers remain.

   Versions are totally ordered and 0 means "holds nothing", which models
   last-writer-wins. A transfer is one atomic step: versions only grow, so
   a delayed transfer acts like an earlier one and a lost transfer acts
   like one never sent. A restarted pod is a new member, so nodes never
   rejoin. SIGKILL at the end of the grace period is a Crash.

   The design's configuration sets SealedRelease, DrainRefusesInbound and
   GateOnSnapshot. A draining node then refuses inbound data and its gate
   covers what it held at the moment it started draining. *)
EXTENDS Integers, FiniteSets

CONSTANTS NodeCount, InitialCount, PartitionCount, MaxWrites, MaxCrashes,
          WriteAcks, ExitAcks,
          ExitWithoutAck, AckWhileDraining, WriteDuringDrain,
          GateOnSnapshot, PeersNeverAck,
          StrayRelease, UpwardOnly, VoidReceipts, SealedRelease,
          SealedHolderAcks, SealedHolderWrites, DrainRefusesInbound,
          Eviction, EvictionStampedNow, Deletes, HandoffDropsDelete

\* data is a node's newest entry, live or a delete. tomb is the newest delete it
\* holds, which is the same version when the delete is the newest entry, and older
\* when a live entry stands above it.
VARIABLES phase, data, snapshot, ack, acked, written, crashes, sealed, released,
          marker, evicted, tomb, deleted

vars == <<phase, data, snapshot, ack, acked, written, crashes, sealed, released,
          marker, evicted, tomb, deleted>>
Nodes == 1..NodeCount
Partitions == 1..PartitionCount
Max(a, b) == IF a > b THEN a ELSE b

Live(n) == phase[n] \in {"active", "draining"}
Sealed(n, p) == p \in sealed[n]
AcceptsWrite(n, p) ==
    /\ \/ phase[n] = "active"
       \/ WriteDuringDrain /\ phase[n] = "draining"
    /\ ~Sealed(n, p) \/ SealedHolderWrites

Init ==
    /\ phase = [n \in Nodes |-> IF n <= InitialCount THEN "active" ELSE "absent"]
    /\ data = [n \in Nodes |-> [p \in Partitions |-> 0]]
    /\ snapshot = data
    /\ ack = [n \in Nodes |-> [m \in Nodes |-> [p \in Partitions |-> 0]]]
    /\ acked = [p \in Partitions |-> 0]
    /\ written = acked
    /\ crashes = 0
    /\ sealed = [n \in Nodes |-> {}]
    /\ released = FALSE
    /\ marker = [n \in Nodes |-> [p \in Partitions |-> 0]]
    /\ evicted = [p \in Partitions |-> 0]
    /\ tomb = [n \in Nodes |-> [p \in Partitions |-> 0]]
    /\ deleted = [p \in Partitions |-> 0]

Write(p, holders) ==
    LET v == written[p] + 1 IN
    /\ written[p] < MaxWrites
    /\ Cardinality(holders) = WriteAcks
    /\ \A n \in holders : AcceptsWrite(n, p) /\ marker[n][p] < v
    /\ written' = [written EXCEPT ![p] = v]
    /\ acked' = [acked EXCEPT ![p] = v]
    /\ data' = [n \in Nodes |->
                  IF n \in holders THEN [data[n] EXCEPT ![p] = v] ELSE data[n]]
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, sealed, phase, snapshot, ack, crashes>>

\* No marker refuses a delete, because an eviction never removes one.
Delete(p, holders) ==
    LET v == written[p] + 1 IN
    /\ Deletes
    /\ written[p] < MaxWrites
    /\ Cardinality(holders) = WriteAcks
    /\ \A n \in holders : AcceptsWrite(n, p)
    /\ written' = [written EXCEPT ![p] = v]
    /\ acked' = [acked EXCEPT ![p] = v]
    /\ deleted' = [deleted EXCEPT ![p] = v]
    /\ data' = [n \in Nodes |->
                  IF n \in holders THEN [data[n] EXCEPT ![p] = v] ELSE data[n]]
    /\ tomb' = [n \in Nodes |->
                  IF n \in holders THEN [tomb[n] EXCEPT ![p] = v] ELSE tomb[n]]
    /\ UNCHANGED <<marker, evicted, released, sealed, phase, snapshot, ack, crashes>>

\* Node ids double as the rendezvous rank of the partition: a lower id ranks
\* higher under every membership view. A draining sender may offer to anyone.
\* An active stray may only earn acks from nodes above it when UpwardOnly holds.
Acks(src, dst, p) ==
    /\ ~PeersNeverAck
    /\ \/ phase[src] = "draining"
       \/ Sealed(src, p)
       \/ StrayRelease /\ phase[src] = "active" /\ (~UpwardOnly \/ dst < src)
    /\ \/ phase[dst] = "active"
       \/ AckWhileDraining /\ phase[dst] = "draining"

\* A delete under a live entry is an entry, so digests and refs include it and it
\* moves with the rest. HandoffDropsDelete is the broken variant: only a node's
\* newest entry moves, so a delete under a live entry stays behind.
Sent(src, p) ==
    IF HandoffDropsDelete /\ tomb[src][p] < data[src][p] THEN 0 ELSE tomb[src][p]

\* A marker refuses only the live entry. The delete under it still lands.
Stored(src, dst, p) ==
    IF data[src][p] > tomb[src][p] /\ marker[dst][p] >= data[src][p]
    THEN Sent(src, p)
    ELSE data[src][p]

Transfer(src, dst, p) ==
    LET v == data[src][p] IN
    /\ src # dst
    /\ Live(src)
    /\ Live(dst)
    /\ ~Sealed(dst, p) \/ SealedHolderAcks
    /\ phase[dst] # "draining" \/ ~DrainRefusesInbound
    /\ v > 0
    /\ \/ data[dst][p] < v
       \/ tomb[dst][p] < Sent(src, p)
       \/ Acks(src, dst, p) /\ ack[src][dst][p] < v
    /\ data' = [data EXCEPT ![dst][p] = Max(@, Stored(src, dst, p))]
    /\ tomb' = [tomb EXCEPT ![dst][p] = Max(@, Sent(src, p))]
    /\ ack' = [n \in Nodes |-> [m \in Nodes |-> [q \in Partitions |->
                 IF q # p THEN ack[n][m][q]
                 ELSE IF n = src /\ m = dst /\ Acks(src, dst, p)
                      THEN Max(ack[n][m][q], v)
                 ELSE IF VoidReceipts /\ n = dst /\ phase[src] = "draining" /\ Acks(src, dst, p)
                      THEN 0
                 ELSE ack[n][m][q]]]]
    /\ UNCHANGED <<deleted, marker, evicted, released, sealed, phase, snapshot, acked, written, crashes>>

Join(n) ==
    /\ phase[n] = "absent"
    /\ phase' = [phase EXCEPT ![n] = "active"]
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, sealed, data, snapshot, ack, acked, written, crashes>>

StartDrain(n) ==
    /\ phase[n] = "active"
    /\ phase' = [phase EXCEPT ![n] = "draining"]
    /\ snapshot' = IF GateOnSnapshot
                      THEN [snapshot EXCEPT ![n] = data[n]]
                      ELSE snapshot
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, sealed, data, ack, acked, written, crashes>>

Required(n, p) == IF GateOnSnapshot THEN snapshot[n][p] ELSE data[n][p]

MayExit(n) ==
    \/ ExitWithoutAck
    \/ \A p \in Partitions :
         \/ Required(n, p) = 0
         \/ Cardinality({m \in Nodes : ack[n][m][p] >= Required(n, p)}) >= ExitAcks

\* VoidReceipts: acking a drainer's handoff discards the acker's own receipts
\* for that partition, because its custodian may be the node now leaving.
\*
\* An active node whose view says it no longer belongs on a partition discards
\* its copy. Views are unreliable, so any active node may believe this.
Release(n, p) ==
    /\ StrayRelease
    /\ phase[n] = "active"
    /\ data[n][p] > 0
    /\ Cardinality({m \in Nodes : ack[n][m][p] >= data[n][p]}) >= ExitAcks
    /\ data' = [data EXCEPT ![n][p] = 0]
    /\ tomb' = [tomb EXCEPT ![n][p] = 0]
    /\ UNCHANGED <<deleted, marker, evicted, released, sealed, phase, snapshot, ack, acked, written, crashes>>

\* The design's release. A holder seals a partition, pushes it with Transfer,
\* frees it once enough targets have acked, or gives up and unseals. Sealing
\* clears old acks, so only acks earned while sealed can free the data. A sealed
\* partition refuses client writes and transfers, so nothing the holder has not
\* pushed can arrive, and no node can rely on it while it is leaving.
ClearAcks(n, p) ==
    [ack EXCEPT ![n] = [m \in Nodes |-> [ack[n][m] EXCEPT ![p] = 0]]]

Seal(n, p) ==
    /\ SealedRelease
    /\ phase[n] = "active"
    /\ data[n][p] > 0
    /\ ~Sealed(n, p)
    /\ sealed' = [sealed EXCEPT ![n] = @ \union {p}]
    /\ ack' = ClearAcks(n, p)
    /\ snapshot' = IF GateOnSnapshot
                      THEN [snapshot EXCEPT ![n][p] = data[n][p]]
                      ELSE snapshot
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, phase, data, acked, written, crashes>>

Free(n, p) ==
    /\ phase[n] = "active"
    /\ Sealed(n, p)
    /\ Cardinality({m \in Nodes : ack[n][m][p] >= Required(n, p)}) >= ExitAcks
    /\ data' = [data EXCEPT ![n][p] = 0]
    /\ tomb' = [tomb EXCEPT ![n][p] = 0]
    /\ sealed' = [sealed EXCEPT ![n] = @ \ {p}]
    /\ ack' = ClearAcks(n, p)
    /\ released' = TRUE
    /\ UNCHANGED <<deleted, marker, evicted, phase, snapshot, acked, written, crashes>>

Unseal(n, p) ==
    /\ phase[n] = "active"
    /\ Sealed(n, p)
    /\ sealed' = [sealed EXCEPT ![n] = @ \ {p}]
    /\ ack' = ClearAcks(n, p)
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, phase, data, snapshot, acked, written, crashes>>

\* LRU eviction. A node discards its live entry and keeps a marker for the victim's
\* version, and evicted records what was discarded on purpose. A delete under the
\* entry becomes the newest entry again, and a delete at the top is never a victim.
\* A marker covers that version and older, so a covered transfer is acked without
\* being stored. Markers are droppable and travel only on the write path, never by
\* anti-entropy.
\* EvictionStampedNow is the broken variant: the marker covers versions the
\* evicting node has never seen.
Evict(n, p) ==
    /\ Eviction
    /\ phase[n] = "active"
    /\ ~Sealed(n, p)
    /\ data[n][p] > tomb[n][p]
    /\ data' = [data EXCEPT ![n][p] = tomb[n][p]]
    /\ marker' = [marker EXCEPT ![n][p] =
                    IF EvictionStampedNow THEN MaxWrites ELSE Max(@, data[n][p])]
    /\ evicted' = [evicted EXCEPT ![p] = Max(@, data[n][p])]
    /\ UNCHANGED <<tomb, deleted, released, sealed, phase, snapshot, ack, acked, written, crashes>>

SpreadEviction(src, dst, p) ==
    /\ Eviction
    /\ src # dst
    /\ Live(src)
    /\ phase[dst] = "active"
    /\ ~Sealed(dst, p)
    /\ marker[src][p] > marker[dst][p]
    /\ marker' = [marker EXCEPT ![dst][p] = marker[src][p]]
    /\ data' = IF tomb[dst][p] < data[dst][p] /\ data[dst][p] <= marker[src][p]
                 THEN [data EXCEPT ![dst][p] = tomb[dst][p]]
                 ELSE data
    /\ UNCHANGED <<tomb, deleted, evicted, released, sealed, phase, snapshot, ack, acked, written, crashes>>

DropMarker(n, p) ==
    /\ marker[n][p] > 0
    /\ marker' = [marker EXCEPT ![n][p] = 0]
    /\ UNCHANGED <<tomb, deleted, data, evicted, released, sealed, phase, snapshot, ack, acked, written, crashes>>

Exit(n) ==
    /\ phase[n] = "draining"
    /\ MayExit(n)
    /\ phase' = [phase EXCEPT ![n] = "gone"]
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, sealed, data, snapshot, ack, acked, written, crashes>>

Crash(n) ==
    /\ Live(n)
    /\ crashes < MaxCrashes
    /\ phase' = [phase EXCEPT ![n] = "crashed"]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<tomb, deleted, marker, evicted, released, sealed, data, snapshot, ack, acked, written>>

Next ==
    \/ \E p \in Partitions, holders \in SUBSET Nodes : Write(p, holders) \/ Delete(p, holders)
    \/ \E src, dst \in Nodes, p \in Partitions : Transfer(src, dst, p)
    \/ \E n \in Nodes, p \in Partitions : Release(n, p)
    \/ \E n \in Nodes, p \in Partitions : Seal(n, p) \/ Free(n, p) \/ Unseal(n, p)
    \/ \E n \in Nodes, p \in Partitions : Evict(n, p) \/ DropMarker(n, p)
    \/ \E src, dst \in Nodes, p \in Partitions : SpreadEviction(src, dst, p)
    \/ \E n \in Nodes : Join(n) \/ StartDrain(n) \/ Exit(n) \/ Crash(n)

DrainTransfer(n) ==
    /\ phase[n] = "draining"
    /\ \E dst \in Nodes, p \in Partitions : Transfer(n, dst, p)

\* Exit has its own fairness because a drainer leaves as soon as its gate opens.
\* Sharing one condition with DrainTransfer would let endless retransfers satisfy
\* it. DrainTransfer is strong because a peer's seal can disable it repeatedly.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A n \in Nodes : SF_vars(DrainTransfer(n)) /\ WF_vars(Exit(n))
    /\ \A n \in Nodes, p \in Partitions : WF_vars(Free(n, p) \/ Unseal(n, p))

NoLoss ==
    \A p \in Partitions :
      \/ acked[p] <= evicted[p]
      \/ \E n \in Nodes : Live(n) /\ data[n][p] >= acked[p]

NoDeleteLoss ==
    \A p \in Partitions :
      \/ deleted[p] = 0
      \/ \E n \in Nodes : Live(n) /\ tomb[n][p] >= deleted[p]

ActivePeers(n) == Cardinality({m \in Nodes \ {n} : phase[m] = "active"})

DrainFinishes ==
    \A n \in Nodes :
      (<>[](ActivePeers(n) >= ExitAcks)) =>
        [](phase[n] = "draining" => <>(phase[n] \in {"gone", "crashed"}))

\* Violated on purpose. A trace to this state proves a pass is not vacuous: every
\* original node left, and at least one of them handed data to a peer first.
NoFullRollout ==
    ~(/\ \A n \in 1..InitialCount : phase[n] = "gone"
      /\ \E n \in 1..InitialCount, m \in Nodes : ack[n][m][1] > 0)

\* Violated on purpose. Proves a release really happens during such a rollout.
NoRolloutWithRelease == ~(released /\ ~NoFullRollout)

\* Violated on purpose. Proves a write newer than an eviction really exists.
NoNewerWriteAfterEviction == ~(evicted[1] > 0 /\ acked[1] > evicted[1])

\* Violated on purpose. Proves a delete under a live entry really outlives every
\* original node, so NoDeleteLoss is not passing for want of a handoff.
NoDeleteUnderEntryAfterRollout ==
    ~(/\ \A n \in 1..InitialCount : phase[n] = "gone"
      /\ \E n \in Nodes : Live(n) /\ 0 < tomb[n][1] /\ tomb[n][1] < data[n][1])
=======================================================================
