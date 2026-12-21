package connector

import (
	"context"
	"fmt"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
)

// ownerChatMember represents the Matrix user who owns this XMPP login for
// group chats, where the owner's own ghost is also part of the remote member
// set. Portal member lists must include the owner explicitly: bridgev2 only
// invites members supplied by the connector and does not add the source login
// automatically when a member list is present.
func (c *XMPPClient) ownerChatMember() bridgev2.ChatMember {
	member := bridgev2.ChatMember{
		EventSender: bridgev2.EventSender{
			IsFromMe: true,
			Sender:   c.GetUserID(),
		},
		Membership: event.MembershipJoin,
	}
	if c.UserLogin != nil {
		member.SenderLogin = c.UserLogin.ID
	}
	return member
}

// ownerDirectChatMember represents the Matrix owner in a direct portal. It
// deliberately carries no network sender: bridgev2 resolves IsFromMe to the
// Matrix owner (directly or through double-puppeting) and never invites the
// owner's XMPP self-ghost as a third room member.
func (c *XMPPClient) ownerDirectChatMember() bridgev2.ChatMember {
	member := bridgev2.ChatMember{
		EventSender: bridgev2.EventSender{IsFromMe: true},
		Membership:  event.MembershipJoin,
	}
	if c.UserLogin != nil {
		member.SenderLogin = c.UserLogin.ID
	}
	return member
}

func (c *XMPPClient) directChatMembers(chat messaging.Chat) *bridgev2.ChatMemberList {
	members := &bridgev2.ChatMemberList{
		IsFull:    true,
		MemberMap: bridgev2.ChatMemberMap{},
	}
	members.MemberMap.Set(c.ownerDirectChatMember())
	switch chat.Kind {
	case messaging.ChatPM:
		members.MemberMap.Set(bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{Sender: networkid.UserID(mucPMGhostID(chat))},
			Membership:  event.MembershipJoin,
		})
	case messaging.ChatDirect:
		if !chat.Peer.EqualBare(c.Account) {
			uid := networkid.UserID(identity.UserID(chat.Peer))
			members.MemberMap.Set(bridgev2.ChatMember{
				EventSender: bridgev2.EventSender{Sender: uid},
				Membership:  event.MembershipJoin,
			})
		}
	}
	return members
}

// ensurePortalOwnerInvited repairs portal rooms created by older versions that
// omitted the Matrix owner from the initial member list. It only runs for an
// existing Matrix room, so new portals are still created with the complete
// member list by bridgev2.
func (c *XMPPClient) ensurePortalOwnerInvited(ctx context.Context, portal *bridgev2.Portal) error {
	if portal == nil || portal.MXID == "" || c.Main == nil || c.Main.br == nil ||
		c.Main.br.Matrix == nil || c.Main.br.Bot == nil || c.UserLogin == nil ||
		c.UserLogin.UserMXID == "" {
		return nil
	}
	log := &c.UserLogin.Log
	members, err := c.Main.br.Matrix.GetMembers(ctx, portal.MXID)
	if err != nil {
		// Treat the repair as best-effort when the membership cannot be read:
		// bridgev2's own orphaned-DM cleanup may still remove and recreate the
		// room, and a transient lookup failure should not block start-chat.
		log.Warn().Err(err).
			Stringer("portal_room_id", portal.MXID).
			Msg("Failed to check portal owner membership before inviting")
		return nil
	}
	if member := members[c.UserLogin.UserMXID]; member != nil && member.Membership.IsInviteOrJoin() {
		return nil
	}
	if err := c.Main.br.Bot.EnsureInvited(ctx, portal.MXID, c.UserLogin.UserMXID); err != nil {
		return fmt.Errorf("invite Matrix owner to existing portal: %w", err)
	}
	return nil
}
