package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/security"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func (e *Engine) handleMUCInvite(ctx context.Context, conn Connection, invite *xmppwire.MUCInvite, stanza *xmppwire.Element) error {
	blocked, err := e.IsBlocked(ctx, invite.Inviter.Bare())
	if err != nil {
		return fmt.Errorf("%w: check XMPP block list: %v", ErrStorage, err)
	}
	if blocked {
		e.log.Debug().Str("from", invite.Inviter.String()).Msg("Dropping MUC invitation from blocked XMPP user")
		acknowledge(conn, stanza)
		return nil
	}
	ev := &messaging.Event{
		Kind:         messaging.EventInvite,
		Account:      e.cfg.Account,
		Chat:         messaging.GroupChat(invite.Room),
		Sender:       invite.Inviter,
		Inviter:      invite.Inviter,
		InviteReason: invite.Reason,
		InviteDirect: invite.Direct,
		Timestamp:    e.cfg.Now().UTC(),
		RawID:        stanza.Attr("id"),
	}
	if invite.Password != "" && e.cfg.InviteBox != nil {
		sealed, err := e.cfg.InviteBox.Seal([]byte(invite.Password), security.InviteAAD(e.cfg.Account.Bare().String(), invite.Room.Bare().String()))
		if err != nil {
			return fmt.Errorf("encrypt MUC invitation password: %w", err)
		}
		ev.InvitePassword = sealed
	}
	ev.RemoteID = assignRemoteID(ev)
	id, inserted, err := e.persistInbound(ctx, ev)
	if err != nil {
		return err
	}
	acknowledge(conn, stanza)
	if !inserted {
		return nil
	}
	if err := e.deliverEvent(ctx, ev); err != nil {
		e.log.Warn().Err(err).Str("inbox_id", id).Msg("Inbound invitation delivery deferred")
		e.scheduleInboxRetry(id, 1, err)
	}
	return nil
}

// InvitePassword decrypts a stored invitation password in the connector. The
// engine only passes sealed ciphertext through the spool.
func InvitePassword(box *security.Box, account, room, sealed string) (string, error) {
	if sealed == "" {
		return "", nil
	}
	if box == nil {
		return "", errors.New("invitation encryption key is unavailable")
	}
	plain, err := box.Open(sealed, security.InviteAAD(account, room))
	if err != nil {
		return "", err
	}
	return string(plain), nil
}
