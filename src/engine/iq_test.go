package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

func TestRequestIQFromAcceptsMissingSenderOnlyForOwnAccount(t *testing.T) {
	parallelTest(t)
	tests := []struct {
		name     string
		expected string
		from     string
		wantErr  string
	}{
		{name: "own bare account", expected: account.String(), from: ""},
		{name: "own full account", expected: account.String() + "/phone", from: ""},
		{name: "own explicit sender", expected: account.String(), from: account.String()},
		{name: "remote missing sender", expected: peer.String(), from: "", wantErr: "missing sender"},
		{name: "remote explicit sender", expected: peer.String(), from: peer.String()},
		{name: "wrong explicit sender", expected: peer.String(), from: account.String(), wantErr: "does not match"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := newFakeConn()
			e, _, _, _ := newTestEngine(conn)
			e.mu.Lock()
			e.conn = conn
			e.mu.Unlock()
			conn.onSend = func(req *xmppwire.Element) {
				res := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "result").SetAttr("id", req.Attr("id"))
				if tc.from != "" {
					res.SetAttr("from", tc.from)
				}
				e.handleIQ(res)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			req := xmppwire.New(xmppwire.NSClient, "iq").SetAttr("type", "get").SetAttr("id", "test-iq")
			_, err := e.RequestIQFrom(ctx, req, tc.expected)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("RequestIQFrom() error = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("RequestIQFrom() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
