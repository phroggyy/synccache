#!/usr/bin/env python3
"""Removes one rule at a time and checks that a named test fails, so a pass means something.
Run it from the repository root with python3 .github/mutate.py. It takes about 5 minutes,
and no CI job runs it. It rewrites and restores source files as it goes."""
import subprocess, sys

P, W, N, C = "internal/protocol/exchange.go", "internal/protocol/writes.go", "internal/protocol/node.go", "internal/peer/codec.go"
WIRE, FRAME, VIEW, META, PEER = "internal/peer/wire.go", "internal/peer/frame.go", "internal/peer/view.go", "internal/peer/meta.go", "internal/peer/peer.go"
PROTO, PEERPKG = "./internal/protocol", "./internal/peer"
M = [
 ("an ack without the Lacks check", P, "if len(want) == 0 {", "if true {", PROTO, "TestReceiverAsksForWhatItLacksAndDoesNotAck"),
 ("a generation that is never checked", P, "err := n.receive(t, id.Part, n.admitHandoff, held, entries)", "err := n.receive(t, id.Part, n.admitHandoff, store.AnyGeneration, entries)", PROTO, "TestAFreeBetweenCompareAndRefsRefusesWhatLacksWouldAck"),
 ("a refusal handled as WriteNever", W, """		case WriteNever:
			n.out.remove(from, s)
			n.stats.WritesNever++
""", """		case WriteNever, WriteRefused:
			n.out.remove(from, s)
			n.stats.WritesNever++
""", PROTO, "TestARefusalFromATargetStillInTheWriteSetKeepsTheWriteQueued", ("""		case WriteRefused:
			if !slices.Contains(n.writeSet(t, partitionOf(r.Key)), from) {
				n.out.remove(from, s)
				n.queueForWriteSet(q, s, false)
			}
""", "")),
 ("a flush with no batches", W, "if size >= maxChunkBytes || len(items) >= MaxBatch {", "if false {", PROTO, "TestAFlushSendsABacklogInBatches|TestAFlushOfManyTinyWritesStaysInsideABatch"),
 ("a flush that ignores the item cap", W, "if size >= maxChunkBytes || len(items) >= MaxBatch {", "if size >= maxChunkBytes {", PROTO, "TestAFlushOfManyTinyWritesStaysInsideABatch"),
 ("no session cap", P, "case len(n.sessions) < maxSessions:", "default:", PROTO, "TestAFloodOfPullsCannotOpenSessionsWithoutEnd"),
 ("no entry cap", W, "case len(e.Key)+len(e.Value) > MaxEntryBytes:", "case false:", PROTO, "TestAnEntryTooLargeForAFrameFailsAtTheCall"),
 ("a phase with no rule decodes", C, "if !p.Valid() {", "if false {", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends|TestNothingOnTheWireCanPanicANode"),
 ("AnyGeneration decodes", C, "if g == store.AnyGeneration {", "if false {", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends|TestAPeerCannotNameTheGenerationThatSkipsTheCheck"),
 ("a partition past the last decodes", C, "if part >= placement.Partitions {", "if false {", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends|TestNothingOnTheWireCanPanicANode"),
 ("a difference with no buckets decodes", C, """		if !c.flag() {
			c.fail("a difference with no buckets")
			return it
		}
""", """		if !c.flag() {
			return it
		}
""", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends|TestNothingOnTheWireCanPanicANode"),
 ("an eviction in a transfer decodes", C, "if c.err == nil && e.Kind == store.Evict {", "if false {", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends"),
 ("a ref from anywhere decodes", C, "if c.err == nil && (placement.KeyHash(r.Key) != r.KeyHash || placement.PartitionOf(r.KeyHash) != id.Part) {", "if false {", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends"),
 ("a count nobody checks", C, "if n > uint64(limit) || n > uint64(len(c.b)/size) {", "if false {", PEERPKG, "TestACountIsCheckedBeforeAnythingIsAllocated|TestAListPastItsLimitIsRefusedBeforeItIsDecoded"),
 ("meta with no phase check", META, "if !m.phase.Valid() || m.dataPort == 0 {", "if m.dataPort == 0 {", PEERPKG, "TestMetaRefusesWhatWouldPanicInPlace|TestAPhaseWithNoRuleNeverReachesAView"),
 ("a view that moves phases back", VIEW, "m.phase = max(m.phase, p)", "m.phase = p", PEERPKG, "TestAViewMergesPhasesForward"),
 ("a length nobody checks", FRAME, "if size == 0 || uint64(size) > uint64(s.limit) {", "if size == 0 {", PEERPKG, "TestALengthPastTheLimitEndsTheStreamBeforeAnyAllocation|TestAStrangerCannotAnnounceMoreThanAHello"),
 ("no inbound budget", WIRE, "if !w.inbound.take(size) {", "if false {", PEERPKG, "TestInboundFramesShareOneBudget"),
 ("an unbounded queue", WIRE, "if l.stopped || (l.bytes > 0 && l.bytes+weight > l.limit) {", "if l.stopped {", PEERPKG, "TestAPeerThatStopsReadingNeverStallsASend"),
 ("a Send that waits for room", WIRE, """	if l.stopped || (l.bytes > 0 && l.bytes+weight > l.limit) {
		return false
	}
""", """	for !l.stopped && l.bytes > 0 && l.bytes+weight > l.limit {
		l.mu.Unlock()
		time.Sleep(time.Millisecond)
		l.mu.Lock()
	}
	if l.stopped {
		return false
	}
""", PEERPKG, "TestAStalledPeerNeverHoldsUpTheNodeLock|TestAPeerThatStopsReadingNeverStallsASend"),
 ("a listener that skips the client proof", WIRE, "if !hmac.Equal(proof, w.secret.proof(clientLabel, h, nonce[:])) {", "if false && len(proof) == 0 {", PEERPKG, "TestARecordedSessionCannotBeReplayed"),
 ("a dialer that skips the server proof", WIRE, "if !hmac.Equal(proof, w.secret.proof(serverLabel, h, serverNonce)) {", "if false && len(proof) == 0 {", PEERPKG, "TestAConnectionThatCannotProveItselfDeliversNothing"),
 ("a listener that takes anyone's mail", WIRE, "if greeting.to != w.self || greeting.keyed != (w.secret != nil) {", "if greeting.keyed != (w.secret != nil) {", PEERPKG, "TestAPodOnADeadPodsAddressRefusesItsMail"),
 ("a listener that takes any security", WIRE, "if greeting.to != w.self || greeting.keyed != (w.secret != nil) {", "if greeting.to != w.self {", PEERPKG, "TestAConnectionThatCannotProveItselfDeliversNothing"),
 ("no address for a dialer gossip has not named", WIRE, "w.callers[caller.from] = caller.addr", "_ = caller.addr", PEERPKG, "TestAPeerAnswersADialerGossipHasNotNamed"),
 ("a link that outlives a caller gossip never named", WIRE, "if _, ok := w.address(caller.from); !ok {", "if false {", PEERPKG, "TestAPeerAnswersADialerGossipHasNotNamed"),
 ("rejoin that never joins", PEER, "joins.Go(func() { p.list.Join([]string{addr}) })", "joins.Go(func() { _ = addr })", PEERPKG, "TestRejoinHealsAPartition|TestSeedsMergeTwoClustersThatNeverMet"),
 ("a Publish that moves back", PEER, "if uint32(next) <= current {", "if false {", PEERPKG, "TestPublishLeavesGossipToItsOwnGoroutine|TestAPhaseReachesPeersAndCannotMoveBack"),
 ("frames sent in the clear with a key", FRAME, "s.scratch = s.aead.Seal(s.scratch[:0], frameNonce(&s.nonce, s.frames), payload, head[:])", "s.scratch = append(s.scratch[:0], payload...)", PEERPKG, "TestPlaintextIsReadableUnlessTheClusterSecuresIt"),
]
survived = 0
for m in M:
    name, path, old, new, pkg, tests = m[:6]
    extra = m[6] if len(m) > 6 else None
    src = open(path).read()
    if src.count(old) != 1 or (extra and src.count(extra[0]) != 1):
        print(f"STALE     {name}: pattern found {src.count(old)} times"); survived += 1; continue
    mutated = src.replace(old, new)
    if extra:
        mutated = mutated.replace(extra[0], extra[1])
    open(path, "w").write(mutated)
    r = subprocess.run(["go", "test", "-count=1", "-timeout=120s", "-run", tests, pkg], capture_output=True, text=True)
    open(path, "w").write(src)
    if r.returncode == 0:
        print(f"SURVIVED  {name}"); survived += 1
    elif "[build failed]" in r.stdout or "[setup failed]" in r.stdout:
        print(f"NO BUILD  {name}\n{r.stdout[-800:]}{r.stderr[-400:]}"); survived += 1
    else:
        print(f"killed    {name}")
    sys.stdout.flush()
print(f"{len(M) - survived} of {len(M)} mutants killed")
sys.exit(1 if survived else 0)
