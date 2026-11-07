package simcluster

import (
	"fmt"
	"time"

	"github.com/phroggyy/synccache/internal/protocol"
	"github.com/phroggyy/synccache/internal/store"
	"github.com/phroggyy/synccache/internal/version"
)

// promiseKey is the unit the oracle tracks. The model keeps one acked version per
// partition, because a holder of the newest version covers every older one. Here a key
// keeps one per class, because a delete on a table that evicts must survive under later
// writes.
type promiseKey struct {
	table  string
	key    string
	delete bool
}

type promise struct {
	promiseKey
	version version.Version
	// holder is where the last check found it, which is usually still true.
	holder *Pod
}

// oracle is NoLoss and NoDeleteLoss from model/Drain.tla, over real stores.
//
// NoLoss: every acknowledged write is held at its version or newer by a live node,
// unless an eviction discarded that version or a newer one on purpose.
// NoDeleteLoss: on a table that evicts, every acknowledged delete is held by a live
// node, even under a later live entry.
//
// A delete at a newer version holds a write's promise as a later write would. That covers
// a delete in the write's own millisecond that never saw it, which replicas order after
// the write, so the write reads as a miss and is not lost. An older delete holds nothing,
// and the promise stays open, so the delete must itself stay on a live node.
//
// The model counts a write only once a node stores it. The code also acknowledges a
// default Set while it is queued, so unless Durable is set a live node's outbox counts
// as a holder. The exit gate's empty-outbox condition is what keeps that true, and the
// model leaves that condition out.
type oracle struct {
	c               *Cluster
	promises        map[promiseKey]*promise
	list            []*promise
	evicted         map[promiseKey]version.Version
	waiting         []*pendingWrite
	broken          error
	expiredPromises uint64
}

type pendingWrite struct {
	key      promiseKey
	write    *protocol.Write
	acks     int
	reported bool
}

func (o *oracle) init(c *Cluster) {
	o.c = c
	o.promises = make(map[promiseKey]*promise)
	o.evicted = make(map[promiseKey]version.Version)
}

// Broken returns the first broken promise, naming the step it broke at.
func (c *Cluster) Broken() error { return c.oracle.broken }

// Promises counts keys with an acknowledged write.
func (c *Cluster) Promises() int { return len(c.oracle.list) }

func (c *Cluster) ttl(table string) time.Duration {
	for _, spec := range c.opts.Tables {
		if spec.Name == table {
			return spec.Config.TTL
		}
	}
	return 0
}

func (c *Cluster) evicts(table string) bool {
	for _, spec := range c.opts.Tables {
		if spec.Name == table {
			return spec.Config.Eviction == store.LRU
		}
	}
	return false
}

func (o *oracle) watch(key promiseKey, w *protocol.Write, acks int) {
	o.waiting = append(o.waiting, &pendingWrite{key: key, write: w, acks: acks})
	o.settle()
}

func (o *oracle) settle() {
	kept := o.waiting[:0]
	for _, p := range o.waiting {
		select {
		case <-p.write.Done():
			if p.write.Err() == nil {
				o.promised(p)
			}
		default:
			kept = append(kept, p)
		}
	}
	o.waiting = kept
}

func (o *oracle) promised(p *pendingWrite) {
	if p.acks < o.c.opts.Durable {
		return
	}
	v := p.write.Version
	key := p.key
	key.delete = key.delete && o.c.evicts(key.table)
	held := o.promises[key]
	if held == nil {
		held = &promise{promiseKey: key, version: v}
		o.promises[key] = held
		o.list = append(o.list, held)
		return
	}
	if v.After(held.version) {
		held.version = v
	}
}

// driftEvery paces the check of the outbox's accounting, which walks every queue.
const driftEvery = 64

func (o *oracle) check() {
	if len(o.waiting) > 0 {
		o.settle()
	}
	if o.c.steps%driftEvery == 0 {
		for _, pod := range o.c.order {
			if drift := pod.Node.OutboxDrift(); pod.Live() && drift != 0 {
				o.broken = fmt.Errorf("step %d: %s's outbox bytes are off by %d", o.c.steps, pod.ID, drift)
				return
			}
		}
	}
	kept := o.list[:0]
	for i, p := range o.list {
		if p.holder == nil || !o.holds(p.holder, p) {
			p.holder = o.findHolder(p)
		}
		switch {
		case p.holder != nil:
		case o.expired(p):
			o.expiredPromises++
			delete(o.promises, p.promiseKey)
			continue
		case !o.exempt(p):
			o.broken = fmt.Errorf("step %d at %v: nobody holds %+v", o.c.steps, o.c.now.Sub(start), *p)
			o.list = append(kept, o.list[i:]...)
			return
		}
		kept = append(kept, p)
	}
	o.list = kept
}

func (o *oracle) findHolder(p *promise) *Pod {
	for _, pod := range o.c.order {
		if o.holds(pod, p) {
			return pod
		}
	}
	return nil
}

func (o *oracle) exempt(p *promise) bool {
	if p.delete {
		return false
	}
	return !p.version.After(o.evicted[p.promiseKey])
}

// expired asks whether any live pod's clock has passed the promise's TTL, because that node may
// then drop the entry, and a dead one frees nothing. NoLoss and NoDeleteLoss speak for a TTL and
// no longer.
func (o *oracle) expired(p *promise) bool {
	expires := time.UnixMilli(p.version.Stamp.UnixMilli()).Add(o.c.ttl(p.table))
	for _, pod := range o.c.order {
		if pod.Live() && !o.c.now.Add(pod.skew).Before(expires) {
			return true
		}
	}
	return false
}

func (o *oracle) holds(pod *Pod, p *promise) bool {
	if !pod.Live() {
		return false
	}
	newest, deleted := pod.Stores[p.table].Held(p.key)
	stored := newest
	if p.delete {
		stored = deleted
	}
	if !p.version.After(stored) {
		return true
	}
	if o.c.opts.Durable > 0 {
		return false
	}
	queuedWrite := pod.Node.Pending(p.table, p.key, store.Write)
	queuedDelete := pod.Node.Pending(p.table, p.key, store.Delete)
	if p.delete {
		return !p.version.After(queuedDelete)
	}
	return !p.version.After(queuedWrite) || !p.version.After(queuedDelete)
}

// Set writes through a pod, and the oracle holds the cluster to it once it succeeds.
func (c *Cluster) Set(p *Pod, table, key string, value []byte, acks int) *protocol.Write {
	c.log("%s sets %s acks=%d", p.ID, key, acks)
	c.mark(11, p.tag)
	w := p.Node.Set(table, key, value, acks)
	c.oracle.watch(promiseKey{table: table, key: key}, w, acks)
	p.armFlush()
	return w
}

func (c *Cluster) Delete(p *Pod, table, key string, acks int) *protocol.Write {
	c.log("%s deletes %s acks=%d", p.ID, key, acks)
	c.mark(12, p.tag)
	w := p.Node.Delete(table, key, acks)
	c.oracle.watch(promiseKey{table: table, key: key, delete: true}, w, acks)
	p.armFlush()
	return w
}

func (c *Cluster) witnesses() Witnesses {
	w := Witnesses{Expired: c.oracle.expiredPromises}
	for _, pod := range c.order {
		stats := pod.Node.Stats()
		w.FreedSinceCompare += stats.FreedSinceCompare
		w.OutboxRefused += stats.OutboxRefused
		w.OutboxBypassed += stats.OutboxBypassed
	}
	for _, p := range c.oracle.list {
		if v, ok := c.oracle.evicted[p.promiseKey]; ok && p.version.After(v) {
			w.WritesAboveEviction++
		}
		for _, pod := range c.order {
			newest, deleted := pod.Stores[p.table].Held(p.key)
			if pod.Live() && deleted != (version.Version{}) && newest.After(deleted) {
				w.BuriedDeletes++
				break
			}
		}
		if !p.delete && c.deletedInItsMillisecond(p) {
			w.WritesCoveredInTheirMillisecond++
		}
	}
	return w
}

// deletedInItsMillisecond asks whether a live node holds a delete of p's key that is newer than
// p and shares its millisecond.
func (c *Cluster) deletedInItsMillisecond(p *promise) bool {
	for _, pod := range c.order {
		newest, deleted := pod.Stores[p.table].Held(p.key)
		if pod.Live() && newest == deleted && newest.After(p.version) && newest.Stamp.UnixMilli() == p.version.Stamp.UnixMilli() {
			return true
		}
	}
	return false
}

func (c *Cluster) observed(p *Pod, e protocol.Event) {
	switch e.Kind {
	case protocol.Evicted:
		c.Metrics.Evictions++
		key := promiseKey{table: e.Table, key: e.Entry.Key}
		if e.Entry.Version.After(c.oracle.evicted[key]) {
			c.oracle.evicted[key] = e.Entry.Version
		}
	case protocol.Released:
		c.Metrics.Releases++
		c.log("%s releases %v", p.ID, e.Shard)
	case protocol.Exited:
		c.Metrics.Exits++
		c.log("%s exits: %+v", p.ID, *e.Report)
		if e.Report.Err == nil {
			c.Metrics.GateExits++
		}
	}
}
