package version

import (
	"sync/atomic"
	"time"
)

const MaxAhead = 5 * time.Second

const logicalBits = 16

// Stamp is 48 bits of unix milliseconds over 16 logical bits. One integer means
// a full logical counter carries into the milliseconds and stays ordered.
type Stamp uint64

func stampAt(t time.Time) Stamp { return Stamp(t.UnixMilli()) << logicalBits }

func (s Stamp) UnixMilli() int64 { return int64(s >> logicalBits) }

type Version struct {
	Stamp  Stamp
	Origin uint64
}

func (v Version) After(o Version) bool {
	if v.Stamp != o.Stamp {
		return v.Stamp > o.Stamp
	}
	return v.Origin > o.Origin
}

type Clock struct {
	now  func() time.Time
	last atomic.Uint64
}

func NewClock(now func() time.Time) *Clock { return &Clock{now: now} }

func (c *Clock) Now() time.Time { return c.now() }

func (c *Clock) Next() Stamp {
	for {
		last := c.last.Load()
		next := max(last+1, uint64(stampAt(c.now())))
		if c.last.CompareAndSwap(last, next) {
			return Stamp(next)
		}
	}
}

func (c *Clock) Observe(remote Stamp) (accepted bool) {
	if remote > stampAt(c.now().Add(MaxAhead))|(1<<logicalBits-1) {
		return false
	}
	for {
		last := c.last.Load()
		if uint64(remote) <= last || c.last.CompareAndSwap(last, uint64(remote)) {
			return true
		}
	}
}
