package peer

import (
	"bufio"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

const (
	headerBytes = 4
	bufferBytes = 64 << 10

	// MaxFrame is the most one frame may carry. A shard's listing is the one message that
	// cannot be split, and a ref costs at most what the store charges for its entry, so a
	// listing cannot pass the table's own MaxBytes wherever its keys fall. 64 MiB covers the
	// design's 30 MB table with every key in one shard, and 25.7 MB of refs from a shard of
	// 262,144 entries with 64-byte keys (derived).
	MaxFrame = 64 << 20

	// maxHello bounds what a stranger can make this node read before it proves anything.
	maxHello = 1 << 10
)

var errFrameSize = errors.New("peer: frame size outside the limit")

// stream is one direction of one connection, as length-prefixed frames. A dialer writes and
// a listener reads, so neither end shares a buffer or a frame counter with another goroutine.
// Only the handshake goes both ways, and each end drops the buffer it no longer needs after it.
type stream struct {
	// raw is the TCP socket, and conn is what frames cross, which is TLS when that is on.
	// Frames carry their own lengths, so closing raw loses nothing, and tls.Conn.Close can
	// wait 5s on a peer that has stopped reading.
	raw   net.Conn
	conn  net.Conn
	r     *bufio.Reader
	w     *bufio.Writer
	limit int
	// aead seals every frame when the cluster has a SecretKey. The length goes in as
	// associated data, so a changed length fails too.
	aead   cipher.AEAD
	frames uint64
	nonce  [gcmNonce]byte
	head   [headerBytes]byte
	// scratch holds the last sealed frame, or a small frame just read. Decoding copies what
	// it keeps, so the next frame can reuse it.
	scratch []byte
}

func newStream(raw, conn net.Conn, limit int) *stream {
	return &stream{raw: raw, conn: conn, r: bufio.NewReaderSize(conn, bufferBytes), w: bufio.NewWriterSize(conn, bufferBytes), limit: limit}
}

func (s *stream) writeFrame(payload []byte) error {
	size := len(payload)
	if s.aead != nil {
		size += s.aead.Overhead()
	}
	if size == 0 || size > s.limit {
		return fmt.Errorf("%w: %d bytes", errFrameSize, size)
	}
	var head [headerBytes]byte
	binary.BigEndian.PutUint32(head[:], uint32(size))
	if s.aead != nil {
		s.scratch = s.aead.Seal(s.scratch[:0], frameNonce(&s.nonce, s.frames), payload, head[:])
		s.frames++
		payload = s.scratch
	}
	if _, err := s.w.Write(head[:]); err != nil {
		return err
	}
	_, err := s.w.Write(payload)
	if cap(s.scratch) > bufferBytes {
		s.scratch = nil
	}
	return err
}

// readSize reads a frame's length, and refuses one past the limit before it allocates.
func (s *stream) readSize() (int, error) {
	if _, err := io.ReadFull(s.r, s.head[:]); err != nil {
		return 0, err
	}
	size := binary.BigEndian.Uint32(s.head[:])
	if size == 0 || uint64(size) > uint64(s.limit) {
		return 0, fmt.Errorf("%w: %d bytes", errFrameSize, size)
	}
	return int(size), nil
}

// readBody reads the frame readSize announced. What it returns is good until the next call.
func (s *stream) readBody(size int) ([]byte, error) {
	body := s.scratch
	if size <= bufferBytes {
		if cap(body) < bufferBytes {
			s.scratch = make([]byte, bufferBytes)
			body = s.scratch
		}
		body = body[:size]
	} else {
		body = make([]byte, size)
	}
	if _, err := io.ReadFull(s.r, body); err != nil {
		return nil, err
	}
	if s.aead == nil {
		return body, nil
	}
	plain, err := s.aead.Open(body[:0], frameNonce(&s.nonce, s.frames), body, s.head[:])
	s.frames++
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errMalformed, err)
	}
	return plain, nil
}

func (s *stream) readFrame() ([]byte, error) {
	size, err := s.readSize()
	if err != nil {
		return nil, err
	}
	return s.readBody(size)
}

// budget bounds the bytes of inbound frames held at once, over all connections. A frame cap
// alone would still let every connection hold a full frame, which is far past a pod's memory
// limit at a few dozen peers. A reader that must wait stops reading, and TCP slows its sender.
type budget struct {
	mu     sync.Mutex
	freed  *sync.Cond
	free   int
	closed bool
}

func newBudget(bytes int) *budget {
	b := &budget{free: bytes}
	b.freed = sync.NewCond(&b.mu)
	return b
}

// take waits for n bytes. It takes all of them at once, so two large frames cannot each
// hold half of the budget and wait for each other. It fails once the budget has closed.
func (b *budget) take(n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.free < n && !b.closed {
		b.freed.Wait()
	}
	if b.closed {
		return false
	}
	b.free -= n
	return true
}

func (b *budget) give(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.free += n
	b.freed.Broadcast()
}

func (b *budget) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.freed.Broadcast()
}
