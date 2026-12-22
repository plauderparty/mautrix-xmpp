package connector

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/store"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

var _ bridgev2.MembershipHandlingNetworkAPI = (*XMPPClient)(nil)

func (c *XMPPClient) handleMUCInvite(ctx context.Context, ev *messaging.Event) error {
	if ev.Chat.Kind != messaging.ChatGroup || ev.Inviter.IsZero() {
		return errors.New("invalid MUC invitation")
	}
	loginID := string(c.UserLogin.ID)
	if err := c.Main.Store.SaveInvite(ctx, store.PendingInvite{
		Login: loginID, Room: ev.Chat.Peer, Inviter: ev.Inviter,
		Password: ev.InvitePassword, RemoteID: ev.RemoteID, Direct: ev.InviteDirect, CreatedAt: ev.Timestamp,
	}); err != nil {
		return err
	}
	key := portalKey(c.UserLogin.ID, ev.Chat)
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return err
	}
	inviterGhost, err := c.Main.br.GetGhostByID(ctx, networkid.UserID(identity.UserID(ev.Inviter)))
	if err != nil {
		return err
	}
	if portal == nil {
		portal, err = c.Main.br.GetPortalByKey(ctx, key)
		if err != nil {
			return err
		}
	}
	if portal.MXID == "" {
		name := ev.Chat.Peer.String()
		roomID, err := inviterGhost.Intent.CreateRoom(ctx, &mautrix.ReqCreateRoom{
			Name: name, Preset: "trusted_private_chat",
		})
		if err != nil {
			return fmt.Errorf("create Matrix invitation room: %w", err)
		}
		portal.MXID = roomID
		if err := portal.Save(ctx); err != nil {
			return err
		}
	}
	// EnsureInvited is idempotent and also repairs a retry after the portal
	// room was saved but the invitation had not yet been delivered.
	if err := inviterGhost.Intent.EnsureInvited(ctx, portal.MXID, c.UserLogin.UserMXID); err != nil {
		return fmt.Errorf("invite Matrix user to XMPP room: %w", err)
	}
	return nil
}

func (c *XMPPClient) HandleMatrixMembership(ctx context.Context, msg *bridgev2.MatrixMembershipChange) (*bridgev2.MatrixMembershipResult, error) {
	if msg == nil || msg.Portal == nil {
		return nil, nil
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil || chat.Kind != messaging.ChatGroup {
		return nil, nil
	}
	pending, err := c.Main.Store.GetInvite(ctx, string(c.UserLogin.ID), chat.Peer)
	if err != nil {
		return nil, err
	}
	switch msg.Type {
	case bridgev2.AcceptInvite, bridgev2.Join:
		if pending == nil {
			return nil, nil
		}
		eng := c.getEngine()
		if eng == nil || !c.loggedIn.Load() {
			return nil, bridgev2.ErrNotLoggedIn
		}
		password, err := engine.InvitePassword(c.Main.box, c.Account.Bare().String(), chat.Peer.Bare().String(), pending.Password)
		if err != nil {
			return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyInvitePasswordFailed, nil))
		}
		joinCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err = eng.JoinMUCWithPassword(joinCtx, chat.Peer, c.MUCNick, password)
		cancel()
		if err != nil {
			return nil, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyInviteJoinFailed, nil))
		}
		if err := c.Main.Store.DeleteInvite(ctx, string(c.UserLogin.ID), chat.Peer); err != nil {
			return nil, err
		}
		return nil, nil
	case bridgev2.RejectInvite:
		if pending == nil {
			return nil, nil
		}
		if eng := c.getEngine(); eng != nil && c.loggedIn.Load() && !pending.Direct {
			// XEP-0249 has no standard decline stanza, so direct invitations
			// are declined only by removing the pending Matrix invitation.
			declineCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := eng.DeclineMUC(declineCtx, chat.Peer, pending.Inviter, "Declined in Matrix")
			cancel()
			if err != nil && !errors.Is(err, engine.ErrNotConnected) {
				return nil, err
			}
		}
		if err := c.Main.Store.DeleteInvite(ctx, string(c.UserLogin.ID), chat.Peer); err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, nil
	}
}
