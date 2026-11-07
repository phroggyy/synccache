package synccache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// TableConfig is what a table promises. A value crosses the network as JSON, so only its
// exported fields survive, and a field with no JSON form fails Set. Keep a value decodable by
// the image before and after yours, because a rollout runs both at once. One that does not
// decode is a miss, and Stats counts it.
type TableConfig[T any] struct {
	// Replication is required. Use Replicas or AllNodes.
	Replication Replication
	// TTL is required, because deletes rely on it. A write expires at its stamp plus TTL.
	TTL time.Duration
	// MaxBytes caps what this table charges on one node: each entry's key, value, and 160
	// bytes. It is not the heap, so size a pod as docs/design.md says. Zero means no cap.
	MaxBytes int64
	// Eviction says what the table does at MaxBytes.
	Eviction Eviction
	// Merge combines two values of one key, and without it the newest write wins. It must be
	// commutative, associative, and idempotent, and it must not change its arguments. It runs
	// under the node's lock, so it must not block. Define rejects Merge with LRU, because an
	// eviction would break those laws. A value that does not decode loses to one that does.
	Merge func(a, b T) T
	// WriteAcks is how many nodes must hold a write before Set and Delete return. Zero means
	// a write returns once it is queued. Two survives one crash during a rollout at R=2. A node
	// that holds the write counts itself, so it takes R for a Get on any node to see it, and
	// during a rollout a replica that missed the write can still serve the older value. A
	// joining node's ack counts too, so R covers every owner only while no node is joining.
	WriteAcks int
}

// Table is one named set of keys, usable once a Cache has opened it.
type Table[T any] struct {
	name  string
	cfg   TableConfig[T]
	cache atomic.Pointer[Cache]
}

// Define declares a table. It panics on a config that could never work, because a table is
// declared once in code and that is the moment to find out.
func Define[T any](name string, cfg TableConfig[T]) *Table[T] {
	t := &Table[T]{name: name, cfg: cfg}
	if err := t.validate(); err != nil {
		panic(fmt.Sprintf("synccache: table %q: %v", name, err))
	}
	return t
}

func (t *Table[T]) validate() error {
	switch r := t.cfg.Replication; {
	case t.name == "":
		return errors.New("a table needs a name")
	case r < 1:
		return errors.New("Replication must be Replicas(n) with n of at least 1, or AllNodes")
	case t.cfg.WriteAcks < 0 || t.cfg.WriteAcks > int(r):
		return fmt.Errorf("WriteAcks of %d cannot be met at R=%d", t.cfg.WriteAcks, r)
	case t.cfg.MaxBytes < 0:
		return errors.New("MaxBytes cannot be negative")
	}
	return t.storeConfig(nil).Validate()
}

func (t *Table[T]) storeConfig(decodeFailed *atomic.Uint64) store.Config {
	cfg := store.Config{TTL: t.cfg.TTL, MaxBytes: t.cfg.MaxBytes, Eviction: store.TTLOnly}
	if t.cfg.Eviction == LRU {
		cfg.Eviction = store.LRU
	}
	if t.cfg.Merge != nil {
		cfg.Merge = mergeBytes(t.cfg.Merge, decodeFailed)
	}
	return cfg
}

// mergeBytes lifts a typed merge to the bytes replicas compare. encoding/json sorts map keys,
// so two replicas that merge to one value hold the same bytes. Two values with no typed merge
// keep the larger, which is still commutative, associative, and idempotent.
func mergeBytes[T any](merge func(a, b T) T, decodeFailed *atomic.Uint64) func(a, b []byte) []byte {
	return func(a, b []byte) []byte {
		var x, y T
		xerr, yerr := json.Unmarshal(a, &x), json.Unmarshal(b, &y)
		switch {
		case xerr != nil && yerr != nil:
			decodeFailed.Add(1)
			return max2(a, b)
		case xerr != nil:
			decodeFailed.Add(1)
			return b
		case yerr != nil:
			decodeFailed.Add(1)
			return a
		}
		merged, err := json.Marshal(merge(x, y))
		if err != nil {
			decodeFailed.Add(1)
			return max2(a, b)
		}
		return merged
	}
}

func max2(a, b []byte) []byte {
	if bytes.Compare(a, b) > 0 {
		return a
	}
	return b
}

func (t *Table[T]) spec(c *Cache, clock *version.Clock) (protocol.Table, error) {
	s, err := store.New(t.storeConfig(&c.decodeFailures), clock)
	return protocol.Table{Name: t.name, R: int(t.cfg.Replication), Store: s}, err
}

// bind ties the table to c. A table belongs to one running Cache, because Get and Set take no
// Cache of their own, and a closed one may hand it on.
func (t *Table[T]) bind(c *Cache) error {
	held := t.cache.Load()
	if held != nil && !held.closed() {
		return fmt.Errorf("synccache: table %q is open in another Cache", t.name)
	}
	if !t.cache.CompareAndSwap(held, c) {
		return fmt.Errorf("synccache: table %q is open in another Cache", t.name)
	}
	return nil
}

func (t *Table[T]) unbind(c *Cache) { t.cache.CompareAndSwap(c, nil) }

func (t *Table[T]) open(ctx context.Context) (*Cache, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := t.cache.Load()
	if c == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotOpen, t.name)
	}
	return c, nil
}

// Get returns a key's value from this node if it owns the key, has reconciled it, and holds a
// value or a delete for it. Otherwise it asks the nodes that hold the key in turn, moving on after
// 5ms. A value ends the read unless a newer delete came first, so a stale replica asked first can
// return a deleted value until repair reaches it. Replicas converge, so a read can be a few
// milliseconds stale, and the README says what a Get sees right after a write. A miss is
// ok == false with a nil error, and so is a value that does not decode. An error means nobody
// could answer: ErrNoAnswer, ctx's error, or ErrClosed.
func (t *Table[T]) Get(ctx context.Context, key string) (value T, ok bool, err error) {
	c, err := t.open(ctx)
	if err != nil {
		return value, false, err
	}
	data, hit, err := c.read(ctx, t.name, key)
	if err != nil {
		return value, false, err
	}
	if !hit {
		c.misses.Add(1)
		return value, false, nil
	}
	if err := json.Unmarshal(data, &value); err != nil {
		var zero T
		c.decodeFailures.Add(1)
		c.misses.Add(1)
		return zero, false, nil
	}
	c.hits.Add(1)
	return value, true, nil
}

// Set writes a value. It encodes value before it returns, so you may change value afterwards.
// With no WriteAcks it returns once the write is queued, which is before any other node holds
// it. A nil error from a node that is draining means a node took the write. ctx ends only the
// wait, and the write stays queued.
//
// A table at MaxBytes on this node returns ErrFull at the call, unless it evicts. A write this
// node does not hold waits in the outbox for a target with room, and it returns ErrFull once
// the outbox is at MaxOutboxBytes.
//
// Stamps order writes, and Delete says what a stamp can and cannot promise. A Set that returned
// nil can still lose to a later stamp. It reads as a miss if another node's Delete in the same
// millisecond beat it.
func (t *Table[T]) Set(ctx context.Context, key string, value T) error {
	c, err := t.open(ctx)
	if err != nil {
		return err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("synccache: encode %q in %s: %w", key, t.name, err)
	}
	return wait(ctx, c.node.Set(t.name, key, data, t.cfg.WriteAcks))
}

// Delete writes a tombstone that lasts one TTL, and every replica applies it unless a newer stamp
// holds the key. So nil means the delete was queued or acknowledged, and not that the value has
// gone.
//
// A delete beats a Set of its own millisecond stamped by a node that had seen no delete of any key
// in that millisecond. Otherwise the later stamp wins, and a clock that runs behind loses. A
// Delete through a node behind the writer's clock can lose to the Set it followed, and the value
// stays until its TTL ends. A Set behind a faster clock loses the same way. A second write orders
// after a first when it goes through the node that wrote the first, through a node whose Get
// returned the first, or through an owner the first has reached. WriteAcks equal to R promises
// that for every owner only while no node is joining the write set. Otherwise only the wall clocks
// order it. docs/design.md has the measurements.
//
// A merge table has no deletes, so it returns ErrMergeTombstone.
func (t *Table[T]) Delete(ctx context.Context, key string) error {
	c, err := t.open(ctx)
	if err != nil {
		return err
	}
	return wait(ctx, c.node.Delete(t.name, key, t.cfg.WriteAcks))
}

func wait(ctx context.Context, w *protocol.Write) error {
	select {
	case <-w.Done():
		return w.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
