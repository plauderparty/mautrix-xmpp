package connector

import (
	"context"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/reliability"
)

func (c *Connector) waitRetry(ctx context.Context, delay time.Duration) error {
	if c != nil && c.retryWait != nil {
		return c.retryWait(ctx, delay)
	}
	return reliability.WaitRetry(ctx, delay)
}

func (c *XMPPClient) waitRetry(ctx context.Context, delay time.Duration) error {
	if c != nil && c.Main != nil {
		return c.Main.waitRetry(ctx, delay)
	}
	return reliability.WaitRetry(ctx, delay)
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
