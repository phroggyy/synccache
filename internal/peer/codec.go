package peer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// Every message starts with one of these. They are wire format, so a new message takes
// a new number and an old one keeps its own.
const (
	tagPull byte = iota + 1
	tagOffer
	tagCompared
	tagRefs
	tagWant
	tagEntries
	tagOutcome
	tagWrites
	tagWritten
	tagLookup
	tagFound
)

// The fewest bytes each item can take on the wire. A count from a peer is checked against
// these before anything is allocated, so a short frame cannot claim a billion items.
const (
	minShard      = 3
	minOfferItem  = 12
	minComparison = 2
	minRef        = 34
	minEntry      = 19
	minWriteItem  = 20
	minResult     = 20
	hashBytes     = 8

	// maxListed caps a listing and what a receiver wants from it, the two lists that cannot be
	// split. A listing at the frame limit holds under 2M refs. Every other list takes
	// protocol.MaxBatch, which an honest sender never passes.
	maxListed = 1 << 21
)

var errMalformed = errors.New("peer: malformed message")

func appendShard(b []byte, id protocol.ShardID) []byte {
	b = appendString(b, id.Table)
	return binary.BigEndian.AppendUint16(b, uint16(id.Part))
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendVersion(b []byte, v version.Version) []byte {
	b = binary.BigEndian.AppendUint64(b, uint64(v.Stamp))
	return binary.BigEndian.AppendUint64(b, v.Origin)
}

func appendEntry(b []byte, e store.Entry) []byte {
	b = appendString(b, e.Key)
	b = binary.AppendUvarint(b, uint64(len(e.Value)))
	b = append(b, e.Value...)
	b = appendVersion(b, e.Version)
	return append(b, byte(e.Kind))
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

// appendMessage encodes m. It checks nothing, because a node's own messages are valid, and
// a test needs it to build the invalid ones decode must refuse.
func appendMessage(b []byte, m protocol.Message) []byte {
	switch m := m.(type) {
	case protocol.Pull:
		b = append(b, tagPull)
		b = binary.AppendUvarint(b, uint64(len(m.Shards)))
		for _, id := range m.Shards {
			b = appendShard(b, id)
		}
	case protocol.Offer:
		b = append(b, tagOffer)
		b = binary.AppendUvarint(b, uint64(len(m.Items)))
		for _, it := range m.Items {
			b = binary.AppendUvarint(b, uint64(it.Session))
			b = appendShard(b, it.Shard)
			b = binary.BigEndian.AppendUint64(b, uint64(it.Digest))
		}
		b = binary.AppendUvarint(b, uint64(len(m.Empty)))
		for _, id := range m.Empty {
			b = appendShard(b, id)
		}
	case protocol.Compared:
		b = append(b, tagCompared, byte(m.Phase))
		b = binary.AppendUvarint(b, uint64(len(m.Items)))
		for _, it := range m.Items {
			b = binary.AppendUvarint(b, uint64(it.Session))
			b = append(b, byte(it.Verdict))
			if it.Verdict != protocol.Differs {
				continue
			}
			b = binary.AppendUvarint(b, uint64(it.Held))
			b = appendBool(b, it.Buckets != nil)
			if it.Buckets != nil {
				for _, d := range it.Buckets {
					b = binary.BigEndian.AppendUint64(b, uint64(d))
				}
			}
		}
	case protocol.Refs:
		b = append(b, tagRefs)
		b = binary.AppendUvarint(b, uint64(m.Session))
		b = appendShard(b, m.Shard)
		b = binary.AppendUvarint(b, uint64(m.Held))
		b = binary.AppendUvarint(b, uint64(len(m.Refs)))
		for _, r := range m.Refs {
			b = binary.BigEndian.AppendUint64(b, r.KeyHash)
			b = binary.BigEndian.AppendUint64(b, r.EntryHash)
			b = appendString(b, r.Key)
			b = appendVersion(b, r.Version)
			b = appendBool(b, r.Tombstone)
		}
	case protocol.Want:
		b = append(b, tagWant)
		b = binary.AppendUvarint(b, uint64(m.Session))
		b = binary.AppendUvarint(b, uint64(len(m.KeyHashes)))
		for _, h := range m.KeyHashes {
			b = binary.BigEndian.AppendUint64(b, h)
		}
	case protocol.Entries:
		b = append(b, tagEntries)
		b = binary.AppendUvarint(b, uint64(m.Session))
		b = appendShard(b, m.Shard)
		b = binary.AppendUvarint(b, uint64(m.Held))
		b = binary.AppendUvarint(b, uint64(m.Chunk))
		b = appendBool(b, m.Last)
		b = binary.AppendUvarint(b, uint64(len(m.Entries)))
		for _, e := range m.Entries {
			b = appendEntry(b, e)
		}
	case protocol.Outcome:
		b = append(b, tagOutcome)
		b = binary.AppendUvarint(b, uint64(m.Session))
		b = append(b, byte(m.Phase), byte(m.Verdict))
		b = binary.AppendUvarint(b, uint64(m.Chunk))
	case protocol.Writes:
		b = append(b, tagWrites)
		b = binary.AppendUvarint(b, uint64(len(m.Items)))
		for _, it := range m.Items {
			b = appendString(b, it.Table)
			b = appendEntry(b, it.Entry)
		}
	case protocol.Written:
		b = append(b, tagWritten, byte(m.Phase))
		b = binary.AppendUvarint(b, uint64(len(m.Items)))
		for _, r := range m.Items {
			b = appendString(b, r.Table)
			b = appendString(b, r.Key)
			b = append(b, byte(r.Kind))
			b = appendVersion(b, r.Version)
			b = append(b, byte(r.Outcome))
		}
	case protocol.Lookup:
		b = append(b, tagLookup)
		b = binary.AppendUvarint(b, m.Read)
		b = appendString(b, m.Table)
		b = appendString(b, m.Key)
	case protocol.Found:
		b = append(b, tagFound)
		b = binary.AppendUvarint(b, m.Read)
		b = appendBool(b, m.Hit)
		b = appendBool(b, m.Tombstone)
		b = appendVersion(b, m.Version)
		b = binary.AppendUvarint(b, uint64(len(m.Value)))
		b = append(b, m.Value...)
	default:
		panic(fmt.Sprintf("peer: no encoding for %T", m))
	}
	return b
}

// weigh is about what appendMessage would take. Send runs under the node's lock, so the
// queue limit is charged this and the copying waits for the link's own goroutine.
func weigh(m protocol.Message) int {
	const item = 48
	n := 32
	switch m := m.(type) {
	case protocol.Pull:
		n += item * len(m.Shards)
	case protocol.Offer:
		n += item * (len(m.Items) + len(m.Empty))
	case protocol.Compared:
		for _, it := range m.Items {
			n += item
			if it.Buckets != nil {
				n += store.Buckets * hashBytes
			}
		}
	case protocol.Refs:
		for _, r := range m.Refs {
			n += item + len(r.Key)
		}
	case protocol.Want:
		n += hashBytes * len(m.KeyHashes)
	case protocol.Entries:
		for _, e := range m.Entries {
			n += item + len(e.Key) + len(e.Value)
		}
	case protocol.Writes:
		for _, it := range m.Items {
			n += item + len(it.Table) + len(it.Entry.Key) + len(it.Entry.Value)
		}
	case protocol.Written:
		for _, r := range m.Items {
			n += item + len(r.Table) + len(r.Key)
		}
	case protocol.Lookup:
		n += item + len(m.Table) + len(m.Key)
	case protocol.Found:
		n += item + len(m.Value)
	}
	return n
}

// cursor reads a frame. The first failure sticks, so a decoder reads straight through and
// checks once at the end. Everything it returns is a copy, because a store keeps what it
// is given and one small value must not pin a whole frame.
type cursor struct {
	b   []byte
	err error
}

func (c *cursor) fail(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf("%w: %s", errMalformed, fmt.Sprintf(format, args...))
	}
	c.b = nil
}

func (c *cursor) take(n int) []byte {
	if n > len(c.b) {
		c.fail("wanted %d bytes and %d remain", n, len(c.b))
		return nil
	}
	out := c.b[:n]
	c.b = c.b[n:]
	return out
}

func (c *cursor) u8() byte {
	if b := c.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (c *cursor) u64() uint64 {
	if b := c.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (c *cursor) uvarint() uint64 {
	v, n := binary.Uvarint(c.b)
	if n <= 0 {
		c.fail("bad varint")
		return 0
	}
	c.b = c.b[n:]
	return v
}

// count reads how many items follow, each at least size bytes long.
func (c *cursor) count(size, limit int) int {
	n := c.uvarint()
	if n > uint64(limit) || n > uint64(len(c.b)/size) {
		c.fail("%d items of at least %d bytes in %d bytes", n, size, len(c.b))
		return 0
	}
	return int(n)
}

func (c *cursor) size() int {
	n := c.uvarint()
	if n > uint64(len(c.b)) {
		c.fail("length %d with %d bytes left", n, len(c.b))
		return 0
	}
	return int(n)
}

func (c *cursor) str() string { return string(c.take(c.size())) }

func (c *cursor) value() []byte {
	n := c.size()
	if n == 0 {
		return nil
	}
	return append(make([]byte, 0, n), c.take(n)...)
}

func (c *cursor) flag() bool {
	switch v := c.u8(); v {
	case 0:
		return false
	case 1:
		return true
	default:
		c.fail("flag %d", v)
		return false
	}
}

func (c *cursor) phase() phase.Phase {
	p := phase.Phase(c.u8())
	if !p.Valid() {
		c.fail("phase %d", p)
	}
	return p
}

func (c *cursor) shard() protocol.ShardID {
	table := c.str()
	b := c.take(2)
	if b == nil {
		return protocol.ShardID{}
	}
	part := binary.BigEndian.Uint16(b)
	if part >= placement.Partitions {
		c.fail("partition %d", part)
	}
	return protocol.ShardID{Table: table, Part: placement.Partition(part)}
}

func (c *cursor) version() version.Version {
	stamp := c.u64()
	return version.Version{Stamp: version.Stamp(stamp), Origin: c.u64()}
}

// generation reads what a receiver handed out when it compared. AnyGeneration is how a
// local write skips the check that a free has not happened since, so no peer may name it.
func (c *cursor) generation() store.Generation {
	g := store.Generation(c.uvarint())
	if g == store.AnyGeneration {
		c.fail("the generation that skips the check")
	}
	return g
}

func (c *cursor) chunk() int {
	n := c.uvarint()
	if n > math.MaxInt32 {
		c.fail("chunk %d", n)
		return 0
	}
	return int(n)
}

func (c *cursor) kind() store.Kind {
	k := store.Kind(c.u8())
	if k > store.Evict {
		c.fail("kind %d", k)
	}
	return k
}

func (c *cursor) entry() store.Entry {
	key := c.str()
	value := c.value()
	v := c.version()
	return store.Entry{Key: key, Value: value, Version: v, Kind: c.kind()}
}

func (c *cursor) shards() []protocol.ShardID {
	n := c.count(minShard, protocol.MaxBatch)
	if n == 0 {
		return nil
	}
	ids := make([]protocol.ShardID, n)
	for i := range ids {
		ids[i] = c.shard()
	}
	return ids
}

func (c *cursor) comparison() protocol.Comparison {
	it := protocol.Comparison{Session: protocol.Session(c.uvarint()), Verdict: protocol.Verdict(c.u8())}
	switch it.Verdict {
	case protocol.Acked, protocol.Refused:
	case protocol.Differs:
		it.Held = c.generation()
		if !c.flag() {
			c.fail("a difference with no buckets")
			return it
		}
		it.Buckets = new([store.Buckets]store.Digest)
		for i := range it.Buckets {
			it.Buckets[i] = store.Digest(c.u64())
		}
	default:
		c.fail("comparison verdict %d", it.Verdict)
	}
	return it
}

// ref reads one ref of the shard id. A key that does not hash to the ref's own key hash,
// or into this shard, cannot be an entry of this shard.
func (c *cursor) ref(id protocol.ShardID) store.Ref {
	r := store.Ref{KeyHash: c.u64(), EntryHash: c.u64(), Key: c.str(), Version: c.version(), Tombstone: c.flag()}
	if c.err == nil && (placement.KeyHash(r.Key) != r.KeyHash || placement.PartitionOf(r.KeyHash) != id.Part) {
		c.fail("ref for %q does not belong to partition %d", r.Key, id.Part)
	}
	return r
}

// exchanged reads one entry of a transfer. A shard listing holds writes and deletes only.
// An eviction has no ref, and in a transfer it would remove what it never saw.
func (c *cursor) exchanged(id protocol.ShardID) store.Entry {
	e := c.entry()
	if c.err == nil && e.Kind == store.Evict {
		c.fail("an eviction in a transfer")
	}
	if c.err == nil && placement.PartitionOf(placement.KeyHash(e.Key)) != id.Part {
		c.fail("entry %q does not belong to partition %d", e.Key, id.Part)
	}
	return e
}

func (c *cursor) outcome() protocol.Outcome {
	m := protocol.Outcome{Session: protocol.Session(c.uvarint()), Phase: c.phase(), Verdict: protocol.Verdict(c.u8())}
	switch m.Verdict {
	case protocol.Acked, protocol.More, protocol.Refused:
	default:
		c.fail("outcome verdict %d", m.Verdict)
	}
	m.Chunk = c.chunk()
	return m
}

func (c *cursor) result() protocol.WriteResult {
	r := protocol.WriteResult{Table: c.str(), Key: c.str(), Kind: c.kind(), Version: c.version(), Outcome: protocol.WriteOutcome(c.u8())}
	if r.Outcome < protocol.Applied || r.Outcome > protocol.WriteNever {
		c.fail("write outcome %d", r.Outcome)
	}
	return r
}

// decode is the boundary. Nothing a peer sends reaches a Node without passing here, so
// the rest of the protocol can trust what it is handed: a phase has a rule, a partition has
// a shard, and a generation can only match the one it names.
func decode(frame []byte) (protocol.Message, error) {
	c := &cursor{b: frame}
	m := c.message()
	if c.err == nil && len(c.b) != 0 {
		c.fail("%d bytes after the message", len(c.b))
	}
	if c.err != nil {
		return nil, c.err
	}
	return m, nil
}

func (c *cursor) message() protocol.Message {
	switch tag := c.u8(); tag {
	case tagPull:
		return protocol.Pull{Shards: c.shards()}
	case tagOffer:
		var m protocol.Offer
		if n := c.count(minOfferItem, protocol.MaxBatch); n > 0 {
			m.Items = make([]protocol.OfferItem, n)
			for i := range m.Items {
				m.Items[i] = protocol.OfferItem{Session: protocol.Session(c.uvarint()), Shard: c.shard(), Digest: store.Digest(c.u64())}
			}
		}
		m.Empty = c.shards()
		return m
	case tagCompared:
		m := protocol.Compared{Phase: c.phase()}
		if n := c.count(minComparison, protocol.MaxBatch); n > 0 {
			m.Items = make([]protocol.Comparison, n)
			for i := range m.Items {
				m.Items[i] = c.comparison()
			}
		}
		return m
	case tagRefs:
		m := protocol.Refs{Session: protocol.Session(c.uvarint()), Shard: c.shard(), Held: c.generation()}
		if n := c.count(minRef, maxListed); n > 0 {
			m.Refs = make([]store.Ref, n)
			for i := range m.Refs {
				m.Refs[i] = c.ref(m.Shard)
			}
		}
		return m
	case tagWant:
		m := protocol.Want{Session: protocol.Session(c.uvarint())}
		if n := c.count(hashBytes, maxListed); n > 0 {
			m.KeyHashes = make([]uint64, n)
			for i := range m.KeyHashes {
				m.KeyHashes[i] = c.u64()
			}
		}
		return m
	case tagEntries:
		m := protocol.Entries{Session: protocol.Session(c.uvarint()), Shard: c.shard(), Held: c.generation(), Chunk: c.chunk(), Last: c.flag()}
		if n := c.count(minEntry, protocol.MaxBatch); n > 0 {
			m.Entries = make([]store.Entry, n)
			for i := range m.Entries {
				m.Entries[i] = c.exchanged(m.Shard)
			}
		}
		return m
	case tagOutcome:
		return c.outcome()
	case tagWrites:
		var m protocol.Writes
		if n := c.count(minWriteItem, protocol.MaxBatch); n > 0 {
			m.Items = make([]protocol.WriteItem, n)
			for i := range m.Items {
				m.Items[i] = protocol.WriteItem{Table: c.str(), Entry: c.entry()}
			}
		}
		return m
	case tagWritten:
		m := protocol.Written{Phase: c.phase()}
		if n := c.count(minResult, protocol.MaxBatch); n > 0 {
			m.Items = make([]protocol.WriteResult, n)
			for i := range m.Items {
				m.Items[i] = c.result()
			}
		}
		return m
	case tagLookup:
		return protocol.Lookup{Read: c.uvarint(), Table: c.str(), Key: c.str()}
	case tagFound:
		m := protocol.Found{Read: c.uvarint(), Hit: c.flag(), Tombstone: c.flag(), Version: c.version(), Value: c.value()}
		switch {
		case !m.Hit && len(m.Value) != 0:
			c.fail("a miss with a value")
		case m.Hit && m.Tombstone:
			c.fail("a hit that is a tombstone")
		case (m.Hit || m.Tombstone) == (m.Version == version.Version{}):
			c.fail("a version that does not fit the answer")
		}
		return m
	default:
		c.fail("tag %d", tag)
		return nil
	}
}
