package reliability

import (
	"math"
	"time"
)

const (
	DefaultBackoffBase   = 2 * time.Second
	DefaultBackoffMax    = 5 * time.Minute
	DefaultBackoffJitter = 0.2
)

// BackoffConfig configures capped exponential reconnect/send backoff.
type BackoffConfig struct {
	Base   time.Duration
	Max    time.Duration
	Jitter float64
}

// Delay returns the delay before attempt (1-based). randFloat, when non-nil,
// must return a value in [0,1). Passing nil disables jitter and makes the
// function deterministic.
func (c BackoffConfig) Delay(attempt int, randFloat func() float64) time.Duration {
	if c.Base <= 0 {
		c.Base = DefaultBackoffBase
	}
	if c.Max <= 0 {
		c.Max = DefaultBackoffMax
	}
	if c.Max < c.Base {
		c.Max = c.Base
	}
	if c.Jitter < 0 {
		c.Jitter = 0
	}
	if c.Jitter > 1 {
		c.Jitter = 1
	}
	if attempt < 1 {
		attempt = 1
	}
	d := float64(c.Base)
	if attempt > 31 {
		d = float64(c.Max)
	} else {
		d *= math.Pow(2, float64(attempt-1))
	}
	if d > float64(c.Max) {
		d = float64(c.Max)
	}
	if randFloat != nil && c.Jitter > 0 {
		// Random multiplier in [1-jitter, 1+jitter].
		d *= 1 + c.Jitter*(2*randFloat()-1)
	}
	if d > float64(c.Max) {
		d = float64(c.Max)
	}
	if d < float64(time.Millisecond) {
		d = float64(time.Millisecond)
	}
	return time.Duration(d)
}

func (c BackoffConfig) OrDefault() BackoffConfig {
	if c.Base <= 0 {
		c.Base = DefaultBackoffBase
	}
	if c.Max <= 0 {
		c.Max = DefaultBackoffMax
	}
	if c.Jitter == 0 {
		c.Jitter = DefaultBackoffJitter
	}
	return c
}
