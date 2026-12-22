package reliability

import (
	"context"
	"time"
)

// WaitRetry waits for a retry delay while remaining responsive to
// cancellation. A zero or negative delay only checks cancellation.
func WaitRetry(ctx context.Context, delay time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
