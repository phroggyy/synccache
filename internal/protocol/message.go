package protocol

import (
	"cmp"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

type NodeID = placement.NodeID

// ShardID is one (table, partition), the unit of placement, sync, and handoff.
type ShardID struct {
	Table string
	Part  placement.Partition
}

func compareShards(a, b ShardID) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), cmp.Compare(a.Part, b.Part))
}

// Session names one exchange of one shard with one peer. Its sender draws it, and the
// receiver keeps no state for it, so a lost message costs only the sender's timeout.
type Session uint64

// Verdict is a receiver's answer. Acked is the only one that can free data, and it
// means the receiver holds every entry offered, or something newer, or an eviction
// covers it. It never means two digests were equal.
type Verdict uint8

const (
	Acked Verdict = iota + 1
	Differs
	More
	Refused
)

// Message is what crosses the seam. Every reply to a write or an exchange carries the
// responder's phase, so a sender corrects its view from a refusal. A read risks no data,
// so its reply has no need to.
type Message interface{ isMessage() }

// Pull asks a peer to offer these shards to the sender of this message.
type Pull struct{ Shards []ShardID }

// Offer opens an exchange per item. Empty answers a Pull for shards the sender holds
// nothing of, which need no exchange, and on a young cluster that is most of them.
type Offer struct {
	Items []OfferItem
	Empty []ShardID
}

type OfferItem struct {
	Session Session
	Shard   ShardID
	Digest  store.Digest
}

// Compared answers an Offer. Held and Buckets are set when the verdict is Differs.
type Compared struct {
	Phase phase.Phase
	Items []Comparison
}

type Comparison struct {
	Session Session
	Verdict Verdict
	Held    store.Generation
	Buckets *[store.Buckets]store.Digest
}

// Refs lists the sender's entries in the buckets that differ. Naming every bucket in
// one message keeps a shard to one listing, which costs about 290µs at 1M keys.
type Refs struct {
	Session Session
	Shard   ShardID
	Held    store.Generation
	Refs    []store.Ref
}

type Want struct {
	Session   Session
	KeyHashes []uint64
}

// Entries carries one chunk. The sender holds back the next chunk until the receiver
// answers More for this one, so Last cannot overtake a chunk and earn an early ack.
type Entries struct {
	Session Session
	Shard   ShardID
	Held    store.Generation
	Chunk   int
	Entries []store.Entry
	Last    bool
}

// Outcome ends a transfer with Acked or Refused, or asks for the next chunk with More.
// Chunk names the chunk it answers, so a repeated More cannot advance the sender twice.
type Outcome struct {
	Session Session
	Phase   phase.Phase
	Verdict Verdict
	Chunk   int
}

// Writes carries queued writes to one target.
type Writes struct{ Items []WriteItem }

type WriteItem struct {
	Table string
	Entry store.Entry
}

// Written answers Writes in the same order.
type Written struct {
	Phase phase.Phase
	Items []WriteResult
}

type WriteResult struct {
	Table   string
	Key     string
	Kind    store.Kind
	Version version.Version
	Outcome WriteOutcome
}

type WriteOutcome uint8

const (
	Applied WriteOutcome = iota + 1
	// WriteRefused means a sealed shard or a draining node.
	WriteRefused
	// WriteFull means the target is at MaxBytes. Only time changes that.
	WriteFull
	// WriteAhead means the stamp is too far ahead of the target's clock. The design
	// refuses and counts such a write, so it does not wait for that clock to catch up.
	WriteAhead
	// WriteNever means this target cannot take the write at any time. A rollout that
	// changes a table's configuration is how two nodes come to disagree about one.
	WriteNever
)

// Lookup asks a peer for its newest entry of a key. Read names the Get it answers.
type Lookup struct {
	Read  uint64
	Table string
	Key   string
}

// Found answers a Lookup. Hit carries a value and Tombstone none, and both carry the Version a
// read compares them by. With neither set the peer holds nothing, and Version is zero.
type Found struct {
	Read      uint64
	Hit       bool
	Tombstone bool
	Version   version.Version
	Value     []byte
}

func (Pull) isMessage()     {}
func (Offer) isMessage()    {}
func (Compared) isMessage() {}
func (Refs) isMessage()     {}
func (Want) isMessage()     {}
func (Entries) isMessage()  {}
func (Outcome) isMessage()  {}
func (Writes) isMessage()   {}
func (Written) isMessage()  {}
func (Lookup) isMessage()   {}
func (Found) isMessage()    {}
