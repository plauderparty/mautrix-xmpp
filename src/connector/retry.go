package connector

import (
	"context"
	"time"
)

// waitRetryContext waits for a retry delay while remaining responsive to
// cancellation. A zero or negative delay only checks cancellation.
func waitRetryContext(ctx context.Context, delay time.Duration) error {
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

func (c *Connector) waitRetry(ctx context.Context, delay time.Duration) error {
	if c != nil && c.retryWait != nil {
		return c.retryWait(ctx, delay)
	}
	return waitRetryContext(ctx, delay)
}

func (c *XMPPClient) waitRetry(ctx context.Context, delay time.Duration) error {
	if c != nil && c.Main != nil {
		return c.Main.waitRetry(ctx, delay)
	}
	return waitRetryContext(ctx, delay)
}

// cleanupRetryDelay computes the capped retry delay for a failed logout
// cleanup attempt. Attempts is one-based.
func cleanupRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	const maxDelay = 5 * time.Minute
	delay := time.Second
	for i := 1; i < attempt && delay < maxDelay; i++ {
		delay *= 2
	}
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func (c *Connector) cleanupRetryDelay(attempt int) time.Duration {
	if c != nil && c.cleanupDelay != nil {
		return c.cleanupDelay(attempt)
	}
	return cleanupRetryDelay(attempt)
}
