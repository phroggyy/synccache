package version

import (
	"sync/atomic"
	"time"
)

const MaxAhead = 5 * time.Second

const (
	logicalBits = 16
	// deleteHalf is the upper half of a millisecond's logical range. A delete stamps inside
	// it, so it orders after a write of that millisecond that has not seen a delete. A writer
	// reaches it alone only after 1<<15 stamps in one millisecond.
	deleteHalf = 1 << (logicalBits - 1)
)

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

func (c *Clock) Next() Stamp { return c.tick(0) }

// NextDelete stamps a delete. The bit is set on top of the clock's next value and not on the
// wall clock's, because a clock that observed a stamp from a faster node runs ahead of its own
// wall clock. Everything after it still ticks past it, and the bit touches only logical bits, so
// a delete never carries by itself.
func (c *Clock) NextDelete() Stamp { return c.tick(deleteHalf) }

func (c *Clock) tick(half uint64) Stamp {
	for {
		last := c.last.Load()
		next := max(last+1, uint64(stampAt(c.now()))) | half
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
