package store

import "sync"

// lru orders a table's live records across all of its shards. A tombstone is never
// on the list, because evicting one would let the key it deleted come back.
//
// Lock order is shard, then lru. Eviction picks a victim here, drops this lock,
// and only then takes the victim's shard lock. A nil lru is a table that does not
// evict.
type lru struct {
	mu             sync.Mutex
	newest, oldest *record
	bytes          int64 // what the list's records cost
	sealed         int64 // the part of bytes in sealed shards
}

func (l *lru) evictable() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bytes - l.sealed
}

func (l *lru) pin(delta int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed += delta
}

func (l *lru) touch(r *record) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unlink(r)
	l.push(r)
}

func (l *lru) replace(old, next *record) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if old != nil && !old.tombstone {
		l.unlink(old)
	}
	if !next.tombstone {
		l.push(next)
	}
}

func (l *lru) remove(r *record) {
	if l == nil || r.tombstone {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.unlink(r)
}

func (l *lru) oldestUnsealed(s *Store) *record {
	l.mu.Lock()
	defer l.mu.Unlock()
	for r := l.oldest; r != nil; r = r.newer {
		if !s.shardOf(r.keyHash).sealed.Load() {
			return r
		}
	}
	return nil
}

func (l *lru) unlink(r *record) {
	if r.newer != nil {
		r.newer.older = r.older
	} else {
		l.newest = r.older
	}
	if r.older != nil {
		r.older.newer = r.newer
	} else {
		l.oldest = r.newer
	}
	r.newer, r.older = nil, nil
	l.bytes -= r.cost()
}

func (l *lru) push(r *record) {
	r.older = l.newest
	if l.newest != nil {
		l.newest.newer = r
	} else {
		l.oldest = r
	}
	l.newest = r
	l.bytes += r.cost()
}
