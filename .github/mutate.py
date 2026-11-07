#!/usr/bin/env python3
"""Removes one rule at a time and checks that a named test fails, so a pass means something.
Run it from the repository root with python3 .github/mutate.py. No CI job runs it, and
docs/design.md says why. It rewrites and restores source files as it goes."""
import subprocess, sys

P, W, N, C = "internal/protocol/exchange.go", "internal/protocol/writes.go", "internal/protocol/node.go", "internal/peer/codec.go"
WIRE, FRAME, VIEW, META, PEER = "internal/peer/wire.go", "internal/peer/frame.go", "internal/peer/view.go", "internal/peer/meta.go", "internal/peer/peer.go"
R, CACHE, TABLE, PUBLIC, STORE, ORACLE = "internal/protocol/reads.go", "cache.go", "table.go", "synccache.go", "internal/store/store.go", "internal/simcluster/oracle.go"
VERSION = "internal/version/version.go"
PROTO, PEERPKG, ROOT = "./internal/protocol", "./internal/peer", "."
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
 ("no address for a dialer gossip has not named", WIRE, "c.addr = h.addr", "_ = h.addr", PEERPKG, "TestAPeerAnswersADialerGossipHasNotNamed"),
 ("a link that outlives a caller gossip never named", WIRE, "if _, ok := w.address(greeting.from); !ok {", "if false {", PEERPKG, "TestAPeerAnswersADialerGossipHasNotNamed"),
 ("a caller's first stream takes its address with it", WIRE, "if c.streams > 0 {", "if false {", PEERPKG, "TestAStreamThatEndsLeavesTheCallersOtherStreamItsAddress"),
 ("a dial failure nobody counts", WIRE, "	count.Add(1)\n", "	_ = count\n", PEERPKG, "TestADialThatFailsSaysWhy|TestAHandshakeThatFailsSaysWhy"),
 ("a miss with a value decodes", C, "case !m.Hit && len(m.Value) != 0:", "case false:", PEERPKG, "TestDecodeRefusesAMissThatCarriesAValue"),
 ("a hit that is a tombstone decodes", C, "case m.Hit && m.Tombstone:", "case false:", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends"),
 ("a version that does not fit its answer decodes", C, "case (m.Hit || m.Tombstone) == (m.Version == version.Version{}):", "case false:", PEERPKG, "TestDecodeRefusesWhatNoHonestPeerSends"),
 ("InsecureSkipVerify taken", PEER, "if t.InsecureSkipVerify {", "if false {", PEERPKG, "TestConfigRefusesWhatCouldNeverWork"),
 ("ServerName without RootCAs taken", PEER, 'if t.ServerName == "" || t.RootCAs == nil {', 'if t.ServerName == "" {', PEERPKG, "TestConfigAsksForRootCAsBeforeItChecksTheCertificate"),
 ("no check of the shared certificate", PEER, "if err := checkOwnCertificate(t); err != nil {", "if err := error(nil); err != nil {", PEERPKG, "TestConfigRefusesWhatCouldNeverWork"),
 ("no outbox cap", W, "if places > 0 && !n.admits(int64(places)*q.charge()) {", "if false {", PROTO, "TestASetNobodyHoldsFailsAtTheCapAndNothingAcceptedIsDropped"),
 ("a held write that fails at the cap", W, "	case !held:\n", "	case true:\n", PROTO, "TestAWriteThisNodeHoldsSkipsAFullOutbox"),
 ("a cap that never gets its bytes back", W, "	o.bytes -= queue[s].charge()\n", "", PROTO, "TestAWriteFitsAgainOnceATargetTakesWhatWasQueued|TestForgettingAWriteGivesItsBytesBack"),
 ("a place that stays charged for its old value", W, "		o.bytes += q.charge() - held.charge()\n", "", PROTO, "TestOneHotKeyHoldsOnePlaceAndNoCrowdOfFinishedWrites"),
 ("a full target asked at the pace of a lost message", W, "q.sendAt = n.now().Add(n.cfg.FullRetryEvery)", "_ = q", PROTO, "TestAFullTargetIsAskedAgainAtItsOwnPace"),
 ("a hot key that keeps every finished write", W, "held.waiters = slices.DeleteFunc(held.waiters, (*Write).finished)", "_ = (*Write).finished", PROTO, "TestOneHotKeyHoldsOnePlaceAndNoCrowdOfFinishedWrites"),
 ("an eviction that passes the cap", W, "if !n.admits(q.charge()) {", "if false {", PROTO, "TestAnEvictionTheCapRefusesStaysHomeAndCosts"),
 ("no sweep on a tick", N, "t.Store.SweepNext(sweepShards)", "_ = t", PROTO, "TestATickFreesExpiredEntriesOfATableWithNoMaxBytes"),
 ("an owner that answers before it has pulled", N, "	_, behind := n.unsynced[id]\n	return !behind\n", "	return true\n", PROTO, "TestAnOwnerStillPullingAsksTheReadOrderEvenForAKeyItHolds"),
 ("a node that left still answers", R, "	if n.Phase() == phase.Gone {\n		return\n	}\n	found :=", "	found :=", PROTO, "TestAPeerAnswersALookupInEveryPhaseButGone"),
 ("a full answer that blocks the stream", R, "	default:\n	}\n}\n\n// onLookup", "	}\n}\n\n// onLookup", PROTO, "TestAnAnswerFindsItsReadAndNoOther"),
 ("a Get past the end of a read order", R, "if len(peers) == 0 {", "if false {", PROTO, "TestAMissWithNobodyElseToAskEndsThere"),
 ("seeds that never count as listed", PEER, "		if p.rejoin() {\n			alone = time.Now()\n		}\n", "		p.rejoin()\n", ROOT, "TestOpenFailsWhenSeedsListPeersAndNoneAnswer"),
 ("Open that keeps its ports on failure", CACHE, "	if err := p.Await(ctx); err != nil {\n		c.closePeer()\n", "	if err := p.Await(ctx); err != nil {\n", ROOT, "TestOpenFailsWhenSeedsListPeersAndNoneAnswer"),
 ("a ctx with no deadline gets no budget", CACHE, "		deadline = time.Now().Add(defaultDrain)\n", "		_ = defaultDrain\n", ROOT, "TestAContextWithNoDeadlineStillDrains"),
 ("a cancelled ctx that does not end the drain", CACHE, "		c.node.Abandon()\n", "", ROOT, "TestAContextCancelledEarlyEndsTheDrainAtOnce"),
 ("Ready that ignores ReadyTimeout", CACHE, "if c.readyTimeout > 0 && time.Since(c.opened) >= c.readyTimeout {", "if false {", ROOT, "TestReadyWaitsForSyncAndAStuckSyncContinuesAfterReadyTimeout"),
 ("a silence that costs a miss the whole timeout", CACHE, "				if misses > 0 {\n					return nil, false, nil\n				}\n", "", ROOT, "TestHedgeTakesASilenceBehindAMissAsAMiss"),
 ("a hedge that waits for its answer", CACHE, "			askNext()\n		case <-limit.C:", "		case <-limit.C:", ROOT, "TestHedgeAsksTheNextNodeAfterASilence"),
 ("a decode failure nobody counts", TABLE, "		c.decodeFailures.Add(1)\n		c.misses.Add(1)\n", "		c.misses.Add(1)\n", ROOT, "TestAValueThatDoesNotDecodeIsAMissAndCounts"),
 ("a place for a write this node holds", W, "if peer == n.cfg.ID && (skipSelf || q.holdsHere(peer)) {", "if peer == n.cfg.ID && skipSelf {", PROTO, "TestReplacingAWriteThisNodeHoldsAddsNoPlaceForThisNode"),
 ("an owner's miss that asks nobody", R, "if e, held := t.Store.Lookup(key); held {", "if e, _ := t.Store.Lookup(key); true {", PROTO, "TestAnOwnersMissAsksTheOtherOwnersAndNotItself"),
 ("a delete on an owner that asks the network", R, "if e, held := t.Store.Lookup(key); held {", "if e, held := t.Store.Lookup(key); held && e.Kind != store.Delete {", PROTO, "TestADeleteEndsAReadOnAnOwnerThatHasReconciled"),
 ("a Lookup that hides a delete", STORE, "if r == nil || s.expired(r.version, s.nowMilli()) {\n		return Entry{}, false", "if r == nil || r.tombstone || s.expired(r.version, s.nowMilli()) {\n		return Entry{}, false", "./internal/store", "TestLookupReportsADeleteAndGetCallsItAMiss"),
 ("a Get that returns a delete as a hit", STORE, "if !held || e.Kind == Delete {", "if !held {", "./internal/store", "TestLookupReportsADeleteAndGetCallsItAMiss"),
 ("an answer that leaves out its delete", R, "Tombstone: deleted, ", "", PROTO, "TestALookupAnswerCarriesTheVersionOfWhatThePeerHolds"),
 ("an answer that leaves out its version", R, "Version: e.Version, ", "", PROTO, "TestALookupAnswerCarriesTheVersionOfWhatThePeerHolds"),
 ("an answer from a node the read never asked", R, "if r == nil || !slices.Contains(r.Peers, from) {", "if r == nil {", PROTO, "TestAnAnswerFromANodeTheReadDidNotAskGoesNowhere"),
 ("an answer stamped too far ahead", R, "if !n.cfg.Clock.Observe(m.Version.Stamp) {", "if false {", PROTO, "TestAnAnswerStampedTooFarAheadIsAMissAndCounts"),
 ("an answer too far ahead nobody counts", R, "		n.reading.ahead.Add(1)\n", "", PROTO, "TestAnAnswerStampedTooFarAheadIsAMissAndCounts"),
 ("an older hit that beats a delete", CACHE, "if f.Version.After(newest.Version) {", "if f.Hit || f.Version.After(newest.Version) {", ROOT, "TestHedgeLetsADeleteBeatAnOlderHit|TestHedgeLetsADeleteBeatASlowReplicasOlderHit|TestAStaleReplicaCannotBringADeleteBackForAThirdNode"),
 ("a delete that beats a newer hit", CACHE, "if f.Version.After(newest.Version) {", "if newest.Version == (version.Version{}) {", ROOT, "TestHedgeLetsANewerHitBeatADelete|TestASetNewerThanADeleteIsAHitForAThirdNode"),
 ("a caller left waiting on a node that has left", N, "	n.giveUpOnWrites()\n", "", PROTO, "TestAWriteStillWaitingWhenTheNodeLeavesGetsAnAnswer"),
 ("a full target nobody counts", W, "				n.stats.FullTargets++\n", "", ROOT, "TestAWriteOnlyOneNodeCanTakeFailsWithTooFewAcksAndCounts"),
 ("Broken on the public API", PUBLIC, "	Log io.Writer\n}", "	Log    io.Writer\n	Broken protocol.Broken\n}", ROOT, "TestThePublicAPINamesNoPrivateType"),
 ("a dead pod's clock that ends a promise", ORACLE, "if pod.Live() && !o.c.now.Add(pod.skew).Before(expires) {", "if !o.c.now.Add(pod.skew).Before(expires) {", "./internal/simcluster", "TestADeadPodsClockEndsNoPromise"),
 ("a delete stamped as a write", W, "		stamp = n.cfg.Clock.NextDelete\n", "", "./internal/simcluster", "TestADeleteBeatsASetInItsOwnMillisecond"),
 ("a delete in the upper half of the wall clock alone", VERSION, "next := max(last+1, uint64(stampAt(c.now()))) | half", "next := max(last+1, uint64(stampAt(c.now()))|half)", "./internal/version", "TestADeleteBeatsAWriteOfItsMillisecondThatNeverSawOne"),
 ("a delete at the top of its millisecond", VERSION, "return c.tick(deleteHalf)", "return c.tick(1<<logicalBits - 1)", "./internal/version", "TestDeletesCostAClockNoMilliseconds"),
 ("a delete that stamps below what its clock has seen", VERSION, "next := max(last+1, uint64(stampAt(c.now()))) | half", "next := uint64(stampAt(c.now())) | half", "./internal/version", "TestWhatFollowsADeleteBeatsIt"),
 ("any delete held covers a write", ORACLE, "	if !p.version.After(stored) {\n		return true\n	}\n	if o.c.opts.Durable > 0 {", "	if !p.version.After(stored) || deleted != (version.Version{}) {\n		return true\n	}\n	if o.c.opts.Durable > 0 {", "./internal/simcluster", "TestAnOlderDeleteCoversNothing"),
 ("rejoin that never joins", PEER, "if n, _ := p.list.Join([]string{addr}); n > 0 {", "if n := len(addr) * 0; n > 0 {", PEERPKG, "TestRejoinHealsAPartition|TestSeedsMergeTwoClustersThatNeverMet"),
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
