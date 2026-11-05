// Package version orders writes with a hybrid logical clock.
package version

import (
	"sync/atomic"
	"time"
)

// MaxAhead caps how far past this node's wall clock a stamp may be, so one bad
// clock cannot pin a key.
const MaxAhead = 5 * time.Second

const logicalBits = 16

// Stamp is 48 bits of unix milliseconds over 16 logical bits. One integer means
// a full logical counter carries into the milliseconds and stays ordered.
type Stamp uint64

func stampAt(t time.Time) Stamp { return Stamp(t.UnixMilli()) << logicalBits }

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

// Next returns a stamp above every stamp this clock has issued or observed,
// even when the wall clock steps back.
func (c *Clock) Next() Stamp {
	for {
		last := c.last.Load()
		next := max(last+1, uint64(stampAt(c.now())))
		if c.last.CompareAndSwap(last, next) {
			return Stamp(next)
		}
	}
}

// Observe folds a peer's stamp into the clock, so a write that follows it wins
// whatever the wall clocks say. It returns false and leaves the clock alone for
// a stamp past MaxAhead, and the caller refuses and counts that stamp.
func (c *Clock) Observe(remote Stamp) bool {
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
