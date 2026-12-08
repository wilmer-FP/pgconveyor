package pgconveyor

import (
	"errors"
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	tests := []struct {
		attempt  int
		min, max time.Duration
	}{
		{0, 2500 * time.Millisecond, 5 * time.Second},
		{1, 2500 * time.Millisecond, 5 * time.Second},
		{2, 5 * time.Second, 10 * time.Second},
		{3, 10 * time.Second, 20 * time.Second},
		{10, 1280 * time.Second, 2560 * time.Second},
		{11, 30 * time.Minute, time.Hour},
		{64, 30 * time.Minute, time.Hour},
		{1 << 30, 30 * time.Minute, time.Hour},
	}
	for _, tt := range tests {
		low := backoff(tt.attempt, func() float64 { return 0 })
		high := backoff(tt.attempt, func() float64 { return 0.999999999 })
		if low != tt.min {
			t.Errorf("attempt %d: lowest delay %v, want %v", tt.attempt, low, tt.min)
		}
		if high >= tt.max || high < tt.max-time.Millisecond {
			t.Errorf("attempt %d: highest delay %v, want just under %v", tt.attempt, high, tt.max)
		}
	}
}

func TestDefaultBackoffStaysInRange(t *testing.T) {
	for range 1000 {
		if d := defaultBackoff(3); d < 10*time.Second || d >= 20*time.Second {
			t.Fatalf("defaultBackoff(3) = %v, want [10s, 20s)", d)
		}
	}
}

func TestControlErrorsWrapTheCause(t *testing.T) {
	cause := errors.New("bad image")

	var c *cancelError
	if err := Cancel(cause); !errors.As(err, &c) || !errors.Is(err, cause) || err.Error() != "bad image" {
		t.Fatalf("Cancel(cause) = %v", err)
	}
	var r *retryInError
	if err := RetryIn(time.Minute, cause); !errors.As(err, &r) || r.delay != time.Minute || !errors.Is(err, cause) {
		t.Fatalf("RetryIn(1m, cause) = %v", err)
	}
	if err := RetryIn(-time.Second, nil); !errors.As(err, &r) || r.delay != 0 || err.Error() == "" {
		t.Fatalf("RetryIn(-1s, nil) = %v, want a zero delay and a message", err)
	}
	if Cancel(nil).Error() == "" {
		t.Fatal("Cancel(nil) has no message")
	}
}
