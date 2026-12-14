package hlc

import (
	"testing"
	"time"
)

func TestMonotonicEvenWhenWallClockStands(t *testing.T) {
	fixed := time.UnixMilli(1_700_000_000_000)
	c := NewWithSource(func() time.Time { return fixed })
	prev := c.Now()
	for i := 0; i < 1000; i++ {
		ts := c.Now()
		if ts <= prev {
			t.Fatal("timestamps must strictly increase")
		}
		prev = ts
	}
	if Physical(prev) != uint64(fixed.UnixMilli()) {
		t.Fatal("logical ticks should not change the physical part while it fits")
	}
}

func TestObserveMovesPastRemoteClock(t *testing.T) {
	slow := NewWithSource(func() time.Time { return time.UnixMilli(1_000_000) })
	fast := NewWithSource(func() time.Time { return time.UnixMilli(9_000_000) })
	remote := fast.Now()
	slow.Observe(remote)
	if slow.Now() <= remote {
		t.Fatal("a write after observing a value must be newer than it, even with a slow clock")
	}
}
