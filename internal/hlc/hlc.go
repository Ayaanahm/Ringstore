// Package hlc implements a hybrid logical clock.
//
// A timestamp packs wall-clock milliseconds into the high 48 bits and a
// logical counter into the low 16. Timestamps from one clock always increase,
// and Observe pulls the clock past any timestamp seen from another node, so a
// write that happens after a read of a value always gets a larger timestamp
// even when the two machines' clocks disagree by a few seconds.
package hlc

import (
	"sync"
	"time"
)

// Clock is safe for concurrent use.
type Clock struct {
	mu   sync.Mutex
	last uint64
	now  func() time.Time
}

// New returns a clock reading the system time.
func New() *Clock { return &Clock{now: time.Now} }

// NewWithSource returns a clock that reads time from now, for tests.
func NewWithSource(now func() time.Time) *Clock { return &Clock{now: now} }

func pack(ms uint64, logical uint64) uint64 { return ms<<16 | logical&0xffff }

// Physical returns the wall-clock milliseconds inside a timestamp.
func Physical(ts uint64) uint64 { return ts >> 16 }

// Now returns a timestamp larger than every one returned or observed before.
func (c *Clock) Now() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	wall := pack(uint64(c.now().UnixMilli()), 0)
	if wall > c.last {
		c.last = wall
	} else {
		c.last++
	}
	return c.last
}

// Observe moves the clock past a timestamp received from another node.
func (c *Clock) Observe(ts uint64) {
	c.mu.Lock()
	if ts > c.last {
		c.last = ts
	}
	c.mu.Unlock()
}
