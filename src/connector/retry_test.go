package connector

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWaitRetryContextHonorsCancellationAndDeadlines(t *testing.T) {
	parallelTest(t)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitRetryContext(canceled, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait error = %v", err)
	}
	if err := waitRetryContext(canceled, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("zero-delay canceled wait error = %v", err)
	}
	expiring, stop := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer stop()
	if err := waitRetryContext(expiring, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expiring wait error = %v", err)
	}
	if err := waitRetryContext(context.Background(), 0); err != nil {
		t.Fatalf("zero delay wait error = %v", err)
	}
}
