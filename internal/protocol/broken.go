package protocol

import (
	"slices"

	"github.com/phroggyy/synccache/internal/store"
)

// Broken removes one rule per field, so a test can watch the loss that rule prevents.
// The zero value is the design, and only tests set it. Each field before the blank line
// has the name of the constant in model/Drain.tla that removes the same rule there. The
// rest are rules TLC cannot see, because its transfer is one atomic step and it has no
// outbox.
type Broken struct {
	ExitWithoutAck     bool
	AckWhileDraining   bool
	WriteDuringDrain   bool
	PeersNeverAck      bool
	StrayRelease       bool
	UpwardOnly         bool
	VoidReceipts       bool
	SealedHolderAcks   bool
	SealedHolderWrites bool
	EvictionStampedNow bool
	HandoffDropsDelete bool
	// OneExitAck is the model's ExitAcks=1.
	OneExitAck bool

	// AckAfterFree acks at a generation a free has ended.
	AckAfterFree bool
	// AckAcrossSeals lets an exchange outlive the seal it started under, so an ack
	// from an earlier seal can free what a later seal holds.
	AckAcrossSeals bool
	// CoalesceAcrossKinds lets the outbox fold a delete into a later write.
	CoalesceAcrossKinds bool
	// RepeatAdvancesChunks lets a repeated More send the next chunk, so Last can overtake
	// a chunk the receiver never merged.
	RepeatAdvancesChunks bool
	// ExchangesExpireAlone keeps a silent peer's other exchanges alive, so each waits for
	// a listing slot and then its own timeout.
	ExchangesExpireAlone bool
	// ExactRefs asks for every entry the receiver does not hold byte for byte, so a sealed
	// shard that has gone stale is sent whole on every attempt.
	ExactRefs bool
	// DeleteStampedAsAWrite stamps a delete as Next stamps a write, so in one millisecond the
	// logical count and then Origin decide, and a delete that loses still returns nil.
	DeleteStampedAsAWrite bool
}

func notHeldExactly(sh *store.Shard, refs []store.Ref) []uint64 {
	var every []int
	for b := range store.Buckets {
		every = append(every, b)
	}
	held := make(map[store.Ref]struct{})
	for _, ref := range sh.Refs(every...) {
		held[ref] = struct{}{}
	}
	var want []uint64
	for _, ref := range refs {
		if _, ok := held[ref]; !ok {
			want = append(want, ref.KeyHash)
		}
	}
	return slices.Compact(want)
}
