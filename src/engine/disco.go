package engine

import (
	"context"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func clientDiscoFeatures() []string {
	return xmppwire.ClientDiscoFeatures()
}

func (e *Engine) handleDiscoInfoIQ(ctx context.Context, conn Connection, stanza *xmppwire.Element) bool {
	if stanza.Attr("type") != "get" {
		return false
	}
	query := stanza.Child(xmppwire.NSDiscoInfo, "query")
	if query == nil {
		return false
	}
	features := clientDiscoFeatures()
	if node := query.Attr("node"); node != "" {
		// Only the advertised XEP-0115 caps node exists on this resource.
		// XEP-0030 requires item-not-found for every other node instead of an
		// empty identity document.
		if node != xmppwire.ClientCapsNode() {
			if err := conn.Send(ctx, xmppwire.BuildIQError(stanza, "cancel", "item-not-found")); err != nil {
				e.log.Debug().Err(err).Msg("Failed to answer unknown disco node")
			}
			return true
		}
		result := xmppwire.BuildDiscoInfoResultWithNode(stanza, features, node)
		if err := conn.Send(ctx, result); err != nil {
			e.log.Debug().Err(err).Msg("Failed to answer caps disco#info request")
		}
		return true
	}
	result := xmppwire.BuildDiscoInfoResult(stanza, features)
	if err := conn.Send(ctx, result); err != nil {
		e.log.Debug().Err(err).Msg("Failed to answer disco#info request")
	}
	return true
}
