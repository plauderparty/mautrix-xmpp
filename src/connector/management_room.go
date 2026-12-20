package connector

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	bvmatrix "maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/connector/i18n"
)

const managementRoomWelcome = "Hello, I'm your XMPP bridge bot. This room is your management room for connecting your XMPP account(s).\n\n" +
	"Below is the list of commands you can use. You can print it again at any time with `help`."

// managementRoomBot wraps the bridge bot intent so the framework's hardcoded
// management-room welcome can be replaced without patching bridgev2. The
// wrapper forwards every other MatrixAPI call and preserves the optional room
// listing interface used by the framework's unknown-room cleanup.
type managementRoomBot struct {
	bridgev2.MatrixAPI
	conn *Connector
}

func (b *managementRoomBot) SendMessage(ctx context.Context, roomID id.RoomID, eventType event.Type, content *event.Content, extra *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	if eventType == event.EventMessage && b.conn != nil && b.conn.isManagementRoomWelcome(content) {
		lang := b.conn.languageForManagementRoom(ctx, roomID)
		welcomeText := b.conn.textForLanguage(lang, i18n.KeyWelcome, nil)
		welcome := format.RenderMarkdown(welcomeText, true, false)
		resp, err := b.MatrixAPI.SendMessage(ctx, roomID, eventType, &event.Content{Parsed: &welcome}, extra)
		if err != nil {
			return resp, err
		}
		helpBody := b.conn.renderUserHelpForLanguage(lang, roomID, roomID, false)
		helpContent := format.RenderMarkdown(helpBody, true, false)
		helpContent.MsgType = event.MsgNotice
		if _, helpErr := b.MatrixAPI.SendMessage(ctx, roomID, event.EventMessage, &event.Content{Parsed: &helpContent}, nil); helpErr != nil {
			if b.conn.br != nil {
				b.conn.br.Log.Warn().Err(helpErr).Str("room_id", string(roomID)).Msg("Failed to send management room help message")
			}
		}
		return resp, nil
	}
	return b.MatrixAPI.SendMessage(ctx, roomID, eventType, content, extra)
}

// GetJoinedRooms preserves bridgev2.MatrixAPIWithRoomListing for the wrapped
// bot. If the underlying Matrix connector does not support listing rooms,
// returning an empty list keeps the framework's cleanup from deleting rooms.
func (b *managementRoomBot) GetJoinedRooms(ctx context.Context) ([]id.RoomID, error) {
	lister, ok := b.MatrixAPI.(bridgev2.MatrixAPIWithRoomListing)
	if !ok {
		return nil, nil
	}
	return lister.GetJoinedRooms(ctx)
}

func messageContentBody(content *event.Content) string {
	if content == nil {
		return ""
	}
	if message, ok := content.Parsed.(*event.MessageEventContent); ok && message != nil {
		return message.Body
	}
	if content.Raw != nil {
		body, _ := content.Raw["body"].(string)
		return body
	}
	return ""
}

func (c *Connector) isManagementRoomWelcome(content *event.Content) bool {
	body := messageContentBody(content)
	if body == "" {
		return false
	}
	displayName := "XMPP"
	if c != nil && c.br != nil && c.br.Network != nil {
		if name := c.br.Network.GetName().DisplayName; name != "" {
			displayName = name
		}
	}
	return strings.HasPrefix(body, "Hello, I'm a "+displayName+" bridge bot.") &&
		strings.Contains(body, "This room has been marked as your management room.")
}

func (c *Connector) installManagementRoomBot() {
	if c == nil || c.br == nil || c.br.Bot == nil {
		return
	}
	if _, ok := c.br.Bot.(*managementRoomBot); ok {
		return
	}
	c.br.Bot = &managementRoomBot{MatrixAPI: c.br.Bot, conn: c}
}

func (c *Connector) setBotPowerLevel(ctx context.Context, roomID id.RoomID, userID id.UserID, level int) error {
	if c == nil || c.br == nil || c.br.Bot == nil {
		return errors.New("bridge bot is not available")
	}
	bot := c.br.Bot
	if wrapped, ok := bot.(*managementRoomBot); ok {
		bot = wrapped.MatrixAPI
	}
	intent, ok := bot.(*bvmatrix.ASIntent)
	if !ok {
		return errors.New("this Matrix connector does not support setting power levels")
	}
	_, err := intent.Matrix().SetPowerLevel(ctx, roomID, userID, level)
	return err
}

func (c *Connector) commandSetPowerLevel(ce *commands.Event) {
	var level int
	var userID id.UserID
	var err error
	if len(ce.Args) == 1 {
		level, err = strconv.Atoi(ce.Args[0])
		if err != nil {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyInvalidPowerLevel, i18n.Params{"value": singleLineParameter(ce.Args[0])}))
			return
		}
		userID = ce.User.MXID
	} else if len(ce.Args) == 2 {
		userID = id.UserID(ce.Args[0])
		_, _, err := userID.Parse()
		if err != nil {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyInvalidUserID, i18n.Params{"value": singleLineParameter(ce.Args[0])}))
			return
		}
		level, err = strconv.Atoi(ce.Args[1])
		if err != nil {
			ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeyInvalidPowerLevel, i18n.Params{"value": singleLineParameter(ce.Args[1])}))
			return
		}
	} else {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeySetPowerLevelUsage, nil))
		return
	}
	if err = c.setBotPowerLevel(ce.Ctx, ce.RoomID, userID, level); err != nil {
		ce.Reply(c.text(ce.Ctx, ce.User, i18n.KeySetPowerLevelFailed, i18n.Params{"error": err.Error()}))
	}
}
