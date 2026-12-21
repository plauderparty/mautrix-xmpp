package connector

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	matrixRedactionAttempts   = 3
	matrixRedactionRetryDelay = 150 * time.Millisecond
)

// sendMatrixRedaction redacts one Matrix event, preferring the user's own
// double-puppet intent and falling back to the bridge bot. Both intents use the
// same caller-supplied transaction ID so retries remain idempotent.
func (c *XMPPClient) sendMatrixRedaction(ctx context.Context, roomID id.RoomID, eventID id.EventID, txnID string) error {
	if c == nil || roomID == "" || eventID == "" || txnID == "" {
		return errors.New("Matrix redaction requires room, event and transaction ID")
	}
	var intents []bridgev2.MatrixAPI
	seenMXID := make(map[id.UserID]struct{}, 2)
	addIntent := func(intent bridgev2.MatrixAPI) {
		if intent == nil || intent.GetMXID() == "" {
			return
		}
		if _, ok := seenMXID[intent.GetMXID()]; ok {
			return
		}
		seenMXID[intent.GetMXID()] = struct{}{}
		intents = append(intents, intent)
	}
	if c.UserLogin != nil && c.UserLogin.User != nil {
		addIntent(c.UserLogin.User.DoublePuppet(ctx))
	}
	if c.Main != nil && c.Main.br != nil {
		addIntent(c.Main.br.Bot)
	}
	if len(intents) == 0 {
		return errors.New("no Matrix intent is available to redact the event")
	}
	var lastErr error
	for _, intent := range intents {
		for attempt := 1; attempt <= matrixRedactionAttempts; attempt++ {
			attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			content := &event.Content{Parsed: &event.RedactionEventContent{Redacts: eventID}}
			_, err := intent.SendMessage(attemptCtx, roomID, event.EventRedaction, content,
				&bridgev2.MatrixSendExtra{TransactionID: txnID})
			cancel()
			if err == nil {
				return nil
			}
			lastErr = err
			if attempt == matrixRedactionAttempts || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(matrixRedactionRetryDelay * time.Duration(attempt)):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// If the owner double-puppet intent failed, the bridge bot is tried as
		// a fallback. Servers that grant the bridge power to redact will still
		// remove the failed Matrix event.
	}
	if lastErr == nil {
		lastErr = errors.New("Matrix redaction failed")
	}
	return lastErr
}
