package peer

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/phroggyy/synccache/internal/protocol"
)

const (
	helloMagic   = "SCP1"
	nonceBytes   = 32
	proofBytes   = sha256.Size
	helloKeyed   = 1
	gcmNonce     = 12
	frameKeyInfo = "synccache data stream frames"
	authKeyInfo  = "synccache data stream auth"
	serverLabel  = "server"
	clientLabel  = "client"
)

var errHandshake = errors.New("peer: handshake refused")

// secret is what SecretKey means on the data stream. memberlist uses the key as it is, so
// everything here derives its own key from it, and no key has two jobs.
type secret struct {
	key  []byte
	auth []byte
}

func newSecret(key []byte) (*secret, error) {
	if len(key) == 0 {
		return nil, nil
	}
	auth, err := hkdf.Key(sha256.New, key, nil, authKeyInfo, sha256.Size)
	if err != nil {
		return nil, err
	}
	return &secret{key: key, auth: auth}, nil
}

// proof shows the holder has the key. It covers the whole hello and a nonce from each side,
// so an old proof is no use, and the label stops a server's proof passing for a client's.
func (s *secret) proof(label string, hello, serverNonce []byte) []byte {
	mac := hmac.New(sha256.New, s.auth)
	mac.Write([]byte(label))
	mac.Write(hello)
	mac.Write(serverNonce)
	return mac.Sum(nil)
}

// sealer makes the cipher for one connection. Both nonces go into the key, so each
// connection has a key of its own, and a frame counter can start at zero on every one.
func (s *secret) sealer(hello, serverNonce []byte) (cipher.AEAD, error) {
	salt := sha256.Sum256(append(append([]byte{}, hello...), serverNonce...))
	key, err := hkdf.Key(sha256.New, s.key, salt[:], frameKeyInfo, 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

type hello struct {
	keyed bool
	nonce [nonceBytes]byte
	from  protocol.NodeID
	to    protocol.NodeID
	// addr is where the dialer listens, so a listener can answer it before gossip names it.
	addr string
}

func newHello(from, to protocol.NodeID, addr string, keyed bool) hello {
	h := hello{keyed: keyed, from: from, to: to, addr: addr}
	rand.Read(h.nonce[:])
	return h
}

func (h hello) encode() []byte {
	b := append([]byte{}, helloMagic...)
	b = appendBool(b, h.keyed)
	b = append(b, h.nonce[:]...)
	b = appendString(b, string(h.from))
	b = appendString(b, string(h.to))
	return appendString(b, h.addr)
}

func parseHello(b []byte) (hello, error) {
	c := &cursor{b: b}
	var h hello
	if string(c.take(len(helloMagic))) != helloMagic {
		return h, fmt.Errorf("%w: not a synccache peer", errHandshake)
	}
	h.keyed = c.flag()
	copy(h.nonce[:], c.take(nonceBytes))
	h.from = protocol.NodeID(c.str())
	h.to = protocol.NodeID(c.str())
	h.addr = c.str()
	if c.err != nil || len(c.b) != 0 || h.from == "" {
		return h, fmt.Errorf("%w: bad hello", errHandshake)
	}
	return h, nil
}

// frameNonce numbers frames. A receiver counts for itself, so a repeated, dropped, or
// reordered frame fails to open and ends the stream.
func frameNonce(b *[gcmNonce]byte, count uint64) []byte {
	binary.BigEndian.PutUint64(b[gcmNonce-8:], count)
	return b[:]
}
