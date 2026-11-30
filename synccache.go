// Package synccache is a replicated in-memory cache you embed in your application. Each entry
// lives on R nodes, and a node that shuts down hands its data to another node before it
// exits, so a rollout that replaces every pod keeps every acknowledged write.
//
// Define your tables as package variables, Open them once, and Shutdown when the process
// receives SIGTERM. README.md shows the rules a Kubernetes rollout must follow, and
// docs/design.md explains the protocol and proves what it can.
package synccache

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"time"

	"github.com/phroggyy/synccache/internal/peer"
	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
)

const (
	// DefaultGossipPort and DefaultDataPort are what a zero port means.
	DefaultGossipPort = 7946
	DefaultDataPort   = 7947

	// DefaultReadyTimeout is what a zero ReadyTimeout means.
	DefaultReadyTimeout = 60 * time.Second
	// NoReadyTimeout makes Ready wait for sync however long it takes, so that a stalled sync
	// stops the rollout.
	NoReadyTimeout time.Duration = -1

	// DefaultMaxOutboxBytes is what a zero MaxOutboxBytes means.
	DefaultMaxOutboxBytes = protocol.DefaultMaxOutboxBytes

	dnsTimeout = 2 * time.Second
)

var (
	// ErrFull means a table is at MaxBytes and cannot make room, or that a write nobody holds
	// met a full outbox. The write did not happen.
	ErrFull = store.ErrFull
	// ErrNoCarrier means nobody acknowledged a write inside WriteTimeout. It stays queued
	// unless this node is draining, because a default Set may yet land.
	ErrNoCarrier = protocol.ErrNoCarrier
	// ErrTooFewAcks means some nodes hold a write, but fewer than WriteAcks.
	ErrTooFewAcks = protocol.ErrTooFewAcks
	// ErrTooLarge means a key and its encoded value pass 62 MiB.
	ErrTooLarge = protocol.ErrTooLarge
	// ErrClockAhead means a replica refused a write stamped over 5s ahead of its clock.
	ErrClockAhead = store.ErrAhead
	// ErrMergeTombstone means Delete was called on a merge table.
	ErrMergeTombstone = store.ErrMergeTombstone
	// ErrDrainIncomplete means Shutdown's ctx ended with a shard below its acks or a write
	// still queued. The Report says which.
	ErrDrainIncomplete = protocol.ErrDrainIncomplete
	// ErrNoPeers means Open's ctx ended before this node knew the cluster. Either seeds listed
	// peers and none answered, or ctx ended inside the 3s that seeds must list nobody.
	ErrNoPeers = peer.ErrNoPeers
	// ErrClosed means this node has left the cluster.
	ErrClosed = protocol.ErrClosed
	// ErrNotReady means this node has not finished its first sync.
	ErrNotReady = errors.New("synccache: this node is still syncing")
	// ErrDraining means Shutdown has started.
	ErrDraining = errors.New("synccache: this node is draining")
	// ErrNotOpen means no Cache has opened this table.
	ErrNotOpen = errors.New("synccache: the table is not open")
	// ErrNoAnswer means no node answered a Get inside 1s.
	ErrNoAnswer = errors.New("synccache: no node answered the read")
)

// NodeID names one process for its lifetime. A restart gets a new one.
type NodeID string

// Replication is how many nodes hold each entry of a table.
type Replication int

// AllNodes keeps every entry on every node.
const AllNodes Replication = math.MaxInt32

// Replicas keeps each entry on n nodes.
func Replicas(n int) Replication { return Replication(n) }

// Eviction says what a table does at MaxBytes.
type Eviction uint8

const (
	// TTLOnly refuses new keys with ErrFull until entries expire.
	TTLOnly Eviction = iota
	// LRU evicts the least recently used keys on that node, from every replica.
	LRU
)

// Config says how this process reaches its cluster. The zero value is a single node on the
// default ports. Every node of a cluster must use the same security settings.
type Config struct {
	// Seeds lists gossip addresses as host:port. It is called again every 5s for as long as
	// the process runs, so that a healed partition merges, and it may block on DNS. A nil
	// Seeds means this is the first node and Open does not wait.
	Seeds func() []string
	// Name tells an operator which process this is, such as the pod name. Empty means the
	// hostname.
	Name string
	// BindAddr is the address both ports bind. Empty means every interface.
	BindAddr string
	// AdvertiseAddr is the address peers use. Empty means the first private address.
	AdvertiseAddr string
	// GossipPort is TCP and UDP, and DataPort is TCP. Zero means DefaultGossipPort and
	// DefaultDataPort, and a negative port takes a free one.
	GossipPort int
	DataPort   int
	// SecretKey is 16, 24, or 32 random bytes. It encrypts gossip, proves both ends of the
	// data stream hold it, and seals every frame. Without it, anyone who can reach these
	// ports is a member.
	SecretKey []byte
	// TLS wraps the data stream in TLS 1.3 with one certificate all nodes share. Set
	// Certificates, ServerName, and RootCAs pinned to that certificate. Peers are dialed by
	// IP, so nothing else can prove the listener. Open refuses InsecureSkipVerify, which
	// proves nothing about the listener, and Open checks that the three settings agree. TLS
	// says nothing about the dialer, so it does not stop a stranger sending frames.
	// SecretKey does that.
	TLS *tls.Config
	// ReadyTimeout makes Ready return nil anyway after a stuck sync, so a wedged cache does
	// not block a deploy forever. Zero means DefaultReadyTimeout, and NoReadyTimeout lets a
	// stalled sync stop the rollout.
	ReadyTimeout time.Duration
	// MaxOutboxBytes caps what writes waiting for their targets may add to this node's heap.
	// A write nobody holds fails with ErrFull at the cap. Zero means DefaultMaxOutboxBytes.
	MaxOutboxBytes int64
	// Log gets memberlist's log lines.
	Log io.Writer
}

func portOr(port, fallback int) int {
	switch {
	case port == 0:
		return fallback
	case port < 0:
		return 0
	default:
		return port
	}
}

func (c Config) peer() peer.Config {
	return peer.Config{
		Name:          c.Name,
		BindAddr:      c.BindAddr,
		AdvertiseAddr: c.AdvertiseAddr,
		GossipPort:    portOr(c.GossipPort, DefaultGossipPort),
		DataPort:      portOr(c.DataPort, DefaultDataPort),
		Seeds:         c.Seeds,
		SecretKey:     c.SecretKey,
		TLS:           c.TLS,
		Log:           c.Log,
	}
}

// DNSSeeds resolves name to seeds on every call, which is what a Kubernetes headless Service
// needs, because its addresses change with every pod. Use a Service with
// publishNotReadyAddresses: true, or a starting pod could not see its peers. The name may
// carry a port, and the default is DefaultGossipPort. A name that does not resolve lists
// nobody, because a new Service has no addresses yet.
func DNSSeeds(name string) func() []string {
	host, port, err := net.SplitHostPort(name)
	if err != nil {
		host, port = name, strconv.Itoa(DefaultGossipPort)
	}
	return func() []string {
		ctx, cancel := context.WithTimeout(context.Background(), dnsTimeout)
		defer cancel()
		addrs, err := net.DefaultResolver.LookupHost(ctx, host)
		if err != nil {
			return nil
		}
		seeds := make([]string, len(addrs))
		for i, addr := range addrs {
			seeds[i] = net.JoinHostPort(addr, port)
		}
		return seeds
	}
}
