package engine

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// clientDiscoFeatures lists only extensions implemented on this resource.
// OMEMO is intentionally omitted: it is per-account state and is discovered
// through PEP device lists rather than a permanent client feature.
var clientDiscoFeatures = []string{
	xmppwire.NSDiscoInfo,
	xmppwire.NSChatStates,
	xmppwire.NSReceipts,
	xmppwire.NSMarkers,
	xmppwire.NSReply,
	xmppwire.NSCorrection,
	xmppwire.NSRetract1,
	xmppwire.NSReactions,
	xmppwire.NSStanzaID,
	xmppwire.NSOOB,
	xmppwire.NSMUC,
	xmppwire.NSPing,
}

func (e *Engine) handleDiscoInfoIQ(ctx context.Context, conn Connection, stanza *xmppwire.Element) bool {
	if stanza.Attr("type") != "get" {
		return false
	}
	query := stanza.Child(xmppwire.NSDiscoInfo, "query")
	if query == nil {
		return false
	}
	if node := query.Attr("node"); node != "" {
		// This resource has no addressable disco nodes. XEP-0030 requires
		// item-not-found instead of an empty identity document.
		if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "cancel", "item-not-found")); err != nil {
			e.log.Debug().Err(err).Msg("Failed to answer unknown disco node")
		}
		return true
	}
	result := xmppwire.BuildDiscoInfoResult(stanza, clientDiscoFeatures)
	if err := conn.Send(ctx, result); err != nil {
		e.log.Debug().Err(err).Msg("Failed to answer disco#info request")
	}
	return true
}
