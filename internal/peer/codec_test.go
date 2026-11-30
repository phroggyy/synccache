package peer

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/phroggyy/synccache/internal/phase"
	"github.com/phroggyy/synccache/internal/placement"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

func keyIn(part placement.Partition, skip int) string {
	for i := 0; ; i++ {
		key := "key-" + strconv.Itoa(i)
		if placement.PartitionOf(placement.KeyHash(key)) != part {
			continue
		}
		if skip == 0 {
			return key
		}
		skip--
	}
}

var (
	shard7  = protocol.ShardID{Table: "t", Part: 7}
	v1      = version.Version{Stamp: 1 << 20, Origin: 3}
	buckets = func() *[store.Buckets]store.Digest {
		var b [store.Buckets]store.Digest
		for i := range b {
			b[i] = store.Digest(i * i)
		}
		return &b
	}()
)

func refOf(key string) store.Ref {
	return store.Ref{KeyHash: placement.KeyHash(key), EntryHash: 11, Key: key, Version: v1}
}

// everyMessage has one of each, with every optional part filled in. A new message without an
// encoding panics here before it can panic in a link's goroutine.
func everyMessage() []protocol.Message {
	key := keyIn(7, 0)
	return []protocol.Message{
		protocol.Pull{Shards: []protocol.ShardID{shard7, {Table: "other", Part: placement.Partitions - 1}}},
		protocol.Offer{
			Items: []protocol.OfferItem{{Session: 9, Shard: shard7, Digest: 1 << 63}},
			Empty: []protocol.ShardID{{Table: "t", Part: 1}},
		},
		protocol.Compared{Phase: phase.Serving, Items: []protocol.Comparison{
			{Session: 1, Verdict: protocol.Acked},
			{Session: 2, Verdict: protocol.Refused},
			{Session: 3, Verdict: protocol.Differs, Held: 4, Buckets: buckets},
		}},
		protocol.Refs{Session: 1 << 40, Shard: shard7, Held: 2, Refs: []store.Ref{
			refOf(key),
			{KeyHash: placement.KeyHash(key), EntryHash: 12, Key: key, Version: v1, Tombstone: true},
		}},
		protocol.Want{Session: 1, KeyHashes: []uint64{1, 1 << 63}},
		protocol.Entries{Session: 1, Shard: shard7, Held: 2, Chunk: 3, Last: true, Entries: []store.Entry{
			{Key: key, Value: []byte("value"), Version: v1},
			{Key: key, Version: v1, Kind: store.Delete},
		}},
		protocol.Outcome{Session: 1, Phase: phase.Draining, Verdict: protocol.More, Chunk: 2},
		protocol.Writes{Items: []protocol.WriteItem{
			{Table: "t", Entry: store.Entry{Key: "a", Value: []byte("b"), Version: v1}},
			{Table: "t", Entry: store.Entry{Key: "a", Version: v1, Kind: store.Evict}},
		}},
		protocol.Written{Phase: phase.Gone, Items: []protocol.WriteResult{
			{Table: "t", Key: "a", Kind: store.Delete, Version: v1, Outcome: protocol.WriteNever},
		}},
		protocol.Lookup{Read: 1 << 40, Table: "t", Key: key},
		protocol.Found{Read: 1 << 40, Hit: true, Version: v1, Value: []byte("value")},
		protocol.Found{Read: 2, Hit: true, Version: v1},
		protocol.Found{Read: 3},
		protocol.Found{Read: 4, Tombstone: true, Version: v1},
	}
}

func TestEveryMessageSurvivesEncoding(t *testing.T) {
	for _, m := range everyMessage() {
		t.Run(fmt.Sprintf("%T", m), func(t *testing.T) {
			got, err := decode(appendMessage(nil, m))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, m) {
				t.Fatalf("got  %+v\nwant %+v", got, m)
			}
		})
	}
}

// These bytes are the wire format, and a rollout runs two images side by side. Change one
// only with a new hello magic.
func TestWireFormatIsPinned(t *testing.T) {
	tests := []struct {
		m    protocol.Message
		want string
	}{
		{protocol.Pull{Shards: []protocol.ShardID{shard7}}, "0101017400" + "07"},
		{protocol.Outcome{Session: 300, Phase: phase.Draining, Verdict: protocol.Acked, Chunk: 2}, "07ac02" + "03" + "01" + "02"},
		{protocol.Want{Session: 1, KeyHashes: []uint64{258}}, "05" + "01" + "01" + "0000000000000102"},
		{protocol.Writes{Items: []protocol.WriteItem{{Table: "t", Entry: store.Entry{Key: "k", Value: []byte("v"), Version: v1, Kind: store.Delete}}}},
			"08" + "01" + "0174" + "016b" + "0176" + "0000000000100000" + "0000000000000003" + "01"},
		{protocol.Lookup{Read: 300, Table: "t", Key: "k"}, "0a" + "ac02" + "0174" + "016b"},
		{protocol.Found{Read: 300, Hit: true, Version: v1, Value: []byte("v")}, "0b" + "ac02" + "01" + "00" + "0000000000100000" + "0000000000000003" + "0176"},
		{protocol.Found{Read: 300, Tombstone: true, Version: v1}, "0b" + "ac02" + "00" + "01" + "0000000000100000" + "0000000000000003" + "00"},
	}
	for _, tt := range tests {
		if got := hex.EncodeToString(appendMessage(nil, tt.m)); got != tt.want {
			t.Errorf("%T: got %s want %s", tt.m, got, tt.want)
		}
	}
}

func TestDecodeRefusesAMissThatCarriesAValue(t *testing.T) {
	for name, m := range map[string]protocol.Found{
		"nothing held": {Read: 1, Value: []byte("v")},
		"a tombstone":  {Read: 1, Tombstone: true, Version: v1, Value: []byte("v")},
	} {
		if _, err := decode(appendMessage(nil, m)); !errors.Is(err, errMalformed) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestDecodeRefusesWhatNoHonestPeerSends(t *testing.T) {
	key := keyIn(7, 0)
	stranger := keyIn(8, 0)
	frame := func(m protocol.Message) []byte { return appendMessage(nil, m) }
	badPart := func(tag byte) []byte {
		b := []byte{tag, 1, 1, 't'}
		return binary.BigEndian.AppendUint16(b, placement.Partitions)
	}
	tests := []struct {
		name  string
		frame []byte
	}{
		{"an empty frame", nil},
		{"an unknown tag", []byte{0xff}},
		{"a byte after the message", append(frame(protocol.Pull{}), 0)},
		{"a compared phase with no rule", frame(protocol.Compared{Phase: 9})},
		{"a compared phase of zero", frame(protocol.Compared{Phase: phase.Unset})},
		{"an outcome phase with no rule", frame(protocol.Outcome{Phase: 9, Verdict: protocol.Acked})},
		{"a written phase with no rule", frame(protocol.Written{Phase: 9})},
		{"refs at the generation that skips the check", frame(protocol.Refs{Shard: shard7, Held: store.AnyGeneration})},
		{"entries at the generation that skips the check", frame(protocol.Entries{Shard: shard7, Held: store.AnyGeneration})},
		{"a difference at the generation that skips the check", frame(protocol.Compared{Phase: phase.Serving, Items: []protocol.Comparison{{Verdict: protocol.Differs, Buckets: buckets}}})},
		{"a difference with no buckets", frame(protocol.Compared{Phase: phase.Serving, Items: []protocol.Comparison{{Verdict: protocol.Differs, Held: 1}}})},
		{"a comparison that says More", frame(protocol.Compared{Phase: phase.Serving, Items: []protocol.Comparison{{Verdict: protocol.More}}})},
		{"an outcome that says Differs", frame(protocol.Outcome{Phase: phase.Serving, Verdict: protocol.Differs})},
		{"an outcome with no verdict", frame(protocol.Outcome{Phase: phase.Serving})},
		{"a write outcome of zero", frame(protocol.Written{Phase: phase.Serving, Items: []protocol.WriteResult{{Table: "t", Key: "k"}}})},
		{"a write outcome past the last", frame(protocol.Written{Phase: phase.Serving, Items: []protocol.WriteResult{{Table: "t", Key: "k", Outcome: protocol.WriteNever + 1}}})},
		{"a kind past the last", frame(protocol.Writes{Items: []protocol.WriteItem{{Table: "t", Entry: store.Entry{Key: "k", Kind: store.Evict + 1}}}})},
		{"a pull past the last partition", badPart(tagPull)},
		{"a ref whose key does not hash to it", frame(protocol.Refs{Shard: shard7, Held: 1, Refs: []store.Ref{{KeyHash: 1, Key: key}}})},
		{"a ref from another shard", frame(protocol.Refs{Shard: shard7, Held: 1, Refs: []store.Ref{refOf(stranger)}})},
		{"an entry from another shard", frame(protocol.Entries{Shard: shard7, Held: 1, Entries: []store.Entry{{Key: stranger}}})},
		{"an eviction in a transfer", frame(protocol.Entries{Shard: shard7, Held: 1, Entries: []store.Entry{{Key: key, Kind: store.Evict}}})},
		{"a chunk past int32", frame(protocol.Outcome{Phase: phase.Serving, Verdict: protocol.More, Chunk: 1 << 40})},
		{"a flag that is neither", []byte{tagEntries, 1, 1, 't', 0, 7, 1, 0, 2, 0}},
		{"a hit that is a tombstone", frame(protocol.Found{Hit: true, Tombstone: true, Version: v1})},
		{"a hit with no version", frame(protocol.Found{Hit: true, Value: []byte("v")})},
		{"a tombstone with no version", frame(protocol.Found{Tombstone: true})},
		{"nothing held at a version", frame(protocol.Found{Version: v1})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if m, err := decode(tt.frame); !errors.Is(err, errMalformed) {
				t.Fatalf("decoded %+v, err %v", m, err)
			}
		})
	}
}

func TestEveryTruncationOfAMessageIsRefused(t *testing.T) {
	for _, m := range everyMessage() {
		whole := appendMessage(nil, m)
		for n := range len(whole) {
			if _, err := decode(whole[:n]); err == nil {
				t.Fatalf("%T: %d of %d bytes decoded", m, n, len(whole))
			}
		}
	}
}

// A count in a short frame is a claim, and it must cost nothing until it is true.
func TestACountIsCheckedBeforeAnythingIsAllocated(t *testing.T) {
	claims := map[string][]byte{
		"shards":      {tagPull},
		"items":       {tagOffer},
		"comparisons": {tagCompared, byte(phase.Serving)},
		"refs":        {tagRefs, 1, 1, 't', 0, 7, 1},
		"hashes":      {tagWant, 1},
		"entries":     {tagEntries, 1, 1, 't', 0, 7, 1, 1, 0},
		"writes":      {tagWrites},
		"results":     {tagWritten, byte(phase.Serving)},
	}
	for name, head := range claims {
		t.Run(name, func(t *testing.T) {
			frame := binary.AppendUvarint(head, 1<<40)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := decode(frame)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, errMalformed) {
				t.Fatalf("err %v", err)
			}
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<10 {
				t.Fatalf("a claim of 2^40 items cost %d bytes", grew)
			}
		})
	}
}

// A list that really is that long costs a node more than its frame, in decoding and then in
// the work each item asks for, and the inbound budget charges only the frame.
func TestAListPastItsLimitIsRefusedBeforeItIsDecoded(t *testing.T) {
	comparisons := binary.AppendUvarint([]byte{tagCompared, byte(phase.Serving)}, protocol.MaxBatch+1)
	comparisons = append(comparisons, bytes.Repeat([]byte{1, byte(protocol.Acked)}, protocol.MaxBatch+1)...)
	wants := binary.AppendUvarint([]byte{tagWant, 1}, maxListed+1)
	wants = append(wants, make([]byte, hashBytes*(maxListed+1))...)
	for name, frame := range map[string][]byte{"comparisons": comparisons, "wants": wants} {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := decode(frame)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, errMalformed) {
				t.Fatalf("err %v", err)
			}
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<10 {
				t.Fatalf("a refused list cost %d bytes", grew)
			}
		})
	}
}

func TestTheLargestHonestListsDecode(t *testing.T) {
	shards := make([]protocol.ShardID, protocol.MaxBatch)
	for i := range shards {
		shards[i] = shard7
	}
	if _, err := decode(appendMessage(nil, protocol.Pull{Shards: shards})); err != nil {
		t.Fatal(err)
	}
}

// The queue limit is charged by weigh, so an estimate far under the real size would let a
// slow peer's backlog grow past it.
func TestWeighIsAtLeastTheEncodedSize(t *testing.T) {
	for _, m := range everyMessage() {
		if got, encoded := weigh(m), len(appendMessage(nil, m)); got < encoded {
			t.Errorf("%T weighs %d and encodes to %d", m, got, encoded)
		}
	}
}

func FuzzDecode(f *testing.F) {
	for _, m := range everyMessage() {
		f.Add(appendMessage(nil, m))
	}
	f.Fuzz(func(t *testing.T, frame []byte) {
		m, err := decode(frame)
		if err != nil {
			return
		}
		again, err := decode(appendMessage(nil, m))
		if err != nil {
			t.Fatalf("%+v does not survive its own encoding: %v", m, err)
		}
		if !reflect.DeepEqual(m, again) {
			t.Fatalf("%+v became %+v", m, again)
		}
		switch m := m.(type) {
		case protocol.Compared:
			for _, it := range m.Items {
				if it.Verdict == protocol.Differs && (it.Buckets == nil || it.Held == store.AnyGeneration) {
					t.Fatalf("%+v", it)
				}
			}
			m.Phase.Rule()
		case protocol.Refs:
			if m.Held == store.AnyGeneration || m.Shard.Part >= placement.Partitions {
				t.Fatalf("%+v", m)
			}
		case protocol.Entries:
			if m.Held == store.AnyGeneration || m.Shard.Part >= placement.Partitions {
				t.Fatalf("%+v", m)
			}
		case protocol.Outcome:
			m.Phase.Rule()
		case protocol.Written:
			m.Phase.Rule()
		case protocol.Found:
			held := m.Hit || m.Tombstone
			if m.Hit && m.Tombstone || !m.Hit && len(m.Value) != 0 || held == (m.Version == version.Version{}) {
				t.Fatalf("%+v", m)
			}
		}
	})
}

func TestMetaRefusesWhatWouldPanicInPlace(t *testing.T) {
	good := meta{phase: phase.Draining, dataPort: 7947}
	got, err := parseMeta(good.encode())
	if err != nil || got != good {
		t.Fatalf("got %+v, err %v", got, err)
	}
	for name, b := range map[string][]byte{
		"no bytes":        nil,
		"short":           {metaVersion, byte(phase.Serving)},
		"long":            {metaVersion, byte(phase.Serving), 1, 2, 3},
		"another version": {metaVersion + 1, byte(phase.Serving), 1, 2},
		"phase of zero":   {metaVersion, byte(phase.Unset), 1, 2},
		"phase 9":         {metaVersion, 9, 1, 2},
		"no data port":    {metaVersion, byte(phase.Serving), 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if m, err := parseMeta(b); err == nil {
				t.Fatalf("parsed %+v", m)
			}
		})
	}
}
