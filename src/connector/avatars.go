package connector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/engine"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var (
	_ engine.AvatarSink                     = (*XMPPClient)(nil)
	_ bridgev2.RoomAvatarHandlingNetworkAPI = (*XMPPClient)(nil)
)

func (c *XMPPClient) HandleMUCAvatar(ctx context.Context, room identity.JID, data []byte, mimeType string, remove bool) error {
	chat := messaging.GroupChat(room)
	key := portalKey(c.UserLogin.ID, chat)
	portal, err := c.Main.br.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return err
	}
	if portal == nil || portal.MXID == "" {
		return nil
	}
	avatar := &bridgev2.Avatar{Remove: remove}
	if !remove {
		if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		avatar.ID = networkid.AvatarID(hex.EncodeToString(sum[:]))
		copied := append([]byte(nil), data...)
		avatar.Get = func(context.Context) ([]byte, error) { return copied, nil }
	}
	selfID := c.GetUserID()
	evt := &simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventChatInfoChange, PortalKey: key,
			Timestamp: time.Now().UTC(),
			Sender:    bridgev2.EventSender{Sender: selfID, SenderLogin: c.UserLogin.ID},
			LogContext: func(lc zerolog.Context) zerolog.Context {
				return lc.Str("xmpp_room_avatar", "update").Bool("remove", remove)
			},
		},
		ChatInfoChange: &bridgev2.ChatInfoChange{ChatInfo: &bridgev2.ChatInfo{Avatar: avatar}},
	}
	c.Main.br.QueueRemoteEvent(c.UserLogin, evt)
	return nil
}

func (c *XMPPClient) HandleMatrixRoomAvatar(ctx context.Context, msg *bridgev2.MatrixRoomAvatar) (bool, error) {
	if msg == nil || msg.Portal == nil || msg.Content == nil {
		return false, nil
	}
	chat, err := parsePortalID(msg.Portal.ID)
	if err != nil || chat.Kind != messaging.ChatGroup {
		return false, nil
	}
	eng := c.getEngine()
	if eng == nil || !c.loggedIn.Load() {
		return false, bridgev2.ErrNotLoggedIn
	}
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if msg.Content.URL == "" {
		if err := eng.ClearMUCAvatar(runCtx, chat.Peer); err != nil {
			return false, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyAvatarRemoveFailed, nil))
		}
		return true, nil
	}
	data, err := c.Main.br.Bot.DownloadMedia(ctx, msg.Content.URL, nil)
	if err != nil {
		return false, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyAvatarDownloadFailed, nil))
	}
	mimeType := http.DetectContentType(data)
	if err := xmppwire.ValidateAvatarImage(data, mimeType); err != nil {
		return false, bridgev2.RespError(mautrix.MBadJSON.WithMessage("%s", c.text(ctx, i18n.KeyAvatarInvalid, nil)))
	}
	if err := eng.SetMUCAvatar(runCtx, chat.Peer, data, mimeType); err != nil {
		return false, bridgev2.WrapErrorInStatus(err).WithMessage(c.text(ctx, i18n.KeyAvatarPublishFailed, nil))
	}
	return true, nil
}
