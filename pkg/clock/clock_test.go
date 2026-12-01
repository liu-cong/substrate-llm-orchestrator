package clock

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestNewVirtualClockValidation(t *testing.T) {
	clk, err := NewVirtualClock(0)
	if err != nil || clk.Scale != 1.0 {
		t.Fatalf("NewVirtualClock(0) = (%+v, %v), want scale=1.0", clk, err)
	}

	for _, bad := range []float64{-1.0, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := NewVirtualClock(bad); err == nil {
			t.Errorf("NewVirtualClock(%v) = nil error, want error", bad)
		}
	}
}

func TestVirtualClockConversionsAndSleep(t *testing.T) {
	clk, err := NewVirtualClock(100.0)
	if err != nil {
		t.Fatalf("NewVirtualClock(100): %v", err)
	}

	if got := clk.WallDuration(10 * time.Second); got != 100*time.Millisecond {
		t.Fatalf("WallDuration(10s) = %v, want 100ms", got)
	}
	if got := clk.WallDuration(-time.Second); got != 0 {
		t.Fatalf("WallDuration(-1s) = %v, want 0", got)
	}
	if got := clk.VirtualDuration(50 * time.Millisecond); got != 5*time.Second {
		t.Fatalf("VirtualDuration(50ms) = %v, want 5s", got)
	}
	if got := clk.VirtualSeconds(20 * time.Millisecond); got != 2.0 {
		t.Fatalf("VirtualSeconds(20ms) = %v, want 2.0", got)
	}
	if got := clk.VirtualMs(20 * time.Millisecond); got != 2000.0 {
		t.Fatalf("VirtualMs(20ms) = %v, want 2000.0", got)
	}

	if err := clk.Sleep(context.Background(), 500*time.Millisecond); err != nil {
		t.Fatalf("Sleep(500ms virtual): %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := clk.Sleep(ctx, 10*time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sleep(canceled) = %v, want context.Canceled", err)
	}
}
