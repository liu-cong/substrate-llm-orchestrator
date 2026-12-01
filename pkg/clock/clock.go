// Package clock provides a scalable virtual clock for real-time operation
// (Scale=1.0) and accelerated integration tests (Scale>1.0).
package clock

import (
	"context"
	"fmt"
	"math"
	"time"
)

// VirtualClock scales virtual durations uniformly by Scale (for example,
// Scale=100 runs 10s virtual in 100ms wall clock) while executing real network
// operations. Scale=1.0 runs in real time.
type VirtualClock struct {
	Scale float64
}

// NewVirtualClock validates scale and returns a VirtualClock.
func NewVirtualClock(scale float64) (VirtualClock, error) {
	if scale == 0 {
		scale = 1.0
	}
	if math.IsNaN(scale) || math.IsInf(scale, 0) || scale < 0 {
		return VirtualClock{}, fmt.Errorf("clock: invalid time scale %v", scale)
	}
	return VirtualClock{Scale: scale}, nil
}

// WallDuration converts a virtual duration into the wall-clock sleep duration.
func (c VirtualClock) WallDuration(virtual time.Duration) time.Duration {
	if virtual <= 0 {
		return 0
	}
	return time.Duration(float64(virtual) / c.Scale)
}

// VirtualDuration converts a wall-clock elapsed duration into virtual time.
func (c VirtualClock) VirtualDuration(wall time.Duration) time.Duration {
	if wall <= 0 {
		return 0
	}
	return time.Duration(float64(wall) * c.Scale)
}

// VirtualSeconds converts a wall-clock elapsed duration into virtual seconds.
func (c VirtualClock) VirtualSeconds(wall time.Duration) float64 {
	if wall <= 0 {
		return 0
	}
	return wall.Seconds() * c.Scale
}

// VirtualMs converts a wall-clock elapsed duration into virtual milliseconds.
func (c VirtualClock) VirtualMs(wall time.Duration) float64 {
	return c.VirtualSeconds(wall) * 1000.0
}

// Sleep waits for the wall-clock equivalent of virtual duration or ctx cancel.
func (c VirtualClock) Sleep(ctx context.Context, virtual time.Duration) error {
	wall := c.WallDuration(virtual)
	if wall <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wall)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
