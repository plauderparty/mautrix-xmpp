package xmppclient

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"mellium.im/xmpp"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/conn"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

var (
	errStreamResumeRejected    = errors.New("XMPP server rejected stream resumption")
	errStreamResumeUnavailable = errors.New("XMPP server did not advertise stream resumption")
)

type resumeOutcome struct {
	resumed    bool
	advertised bool
	serverH    uint64
	streamID   string
}

// resumptionFeature attempts to resume an existing stream before SASL. A
// refusal returns an error so Dial can discard the stale session and start a
// fresh authenticated stream without ever mixing SASL into a half-resumed one.
func resumptionFeature(saved *xmppconn.ResumableSession, outcome *resumeOutcome) xmpp.StreamFeature {
	return xmpp.StreamFeature{
		Name:       xml.Name{Space: xmppwire.NSStreamManagement, Local: "sm"},
		Necessary:  xmpp.Secure,
		Prohibited: xmpp.Authn | xmpp.Ready,
		Parse: func(ctx context.Context, d *xml.Decoder, start *xml.StartElement) (bool, interface{}, error) {
			if err := consumeElement(d, *start); err != nil {
				return false, nil, err
			}
			// When resumption is possible this feature must be selected before
			// SASL. A refusal returns an error and causes a fresh connection,
			// not an authentication attempt on a half-resumed stream.
			if saved != nil && saved.StreamID != "" {
				outcome.advertised = true
			}
			return saved != nil && saved.StreamID != "", nil, nil
		},
		Negotiate: func(ctx context.Context, session *xmpp.Session, _ interface{}) (xmpp.SessionState, io.ReadWriter, error) {
			if saved == nil || saved.StreamID == "" || !saved.ExpiresAt.IsZero() && !time.Now().Before(saved.ExpiresAt) {
				return 0, nil, nil
			}
			w := session.TokenWriter()
			req := xml.StartElement{
				Name: xml.Name{Space: xmppwire.NSStreamManagement, Local: "resume"},
				Attr: []xml.Attr{
					{Name: xml.Name{Local: "previd"}, Value: saved.StreamID},
					{Name: xml.Name{Local: "h"}, Value: strconv.FormatUint(saved.Inbound, 10)},
				},
			}
			if err := w.EncodeToken(req); err != nil {
				_ = w.Close()
				return 0, nil, fmt.Errorf("send stream resume request: %w", err)
			}
			if err := w.EncodeToken(req.End()); err != nil {
				_ = w.Close()
				return 0, nil, fmt.Errorf("finish stream resume request: %w", err)
			}
			if err := w.Close(); err != nil {
				return 0, nil, fmt.Errorf("flush stream resume request: %w", err)
			}
			r := session.TokenReader()
			defer r.Close()
			dec := xml.NewTokenDecoder(r)
			for {
				tok, err := dec.Token()
				if err != nil {
					return 0, nil, fmt.Errorf("read stream resume response: %w", err)
				}
				start, ok := tok.(xml.StartElement)
				if !ok {
					continue
				}
				if start.Name.Space != xmppwire.NSStreamManagement || (start.Name.Local != "resumed" && start.Name.Local != "failed") {
					return 0, nil, fmt.Errorf("unexpected stream resume response %s", start.Name.Local)
				}
				el, err := xmppwire.ParseElement(dec, start)
				if err != nil {
					return 0, nil, err
				}
				if el.Name.Local == "failed" {
					return 0, nil, errStreamResumeRejected
				}
				h, err := strconv.ParseUint(el.Attr("h"), 10, 64)
				if err != nil {
					return 0, nil, fmt.Errorf("stream resume response has invalid counter")
				}
				ackedFloor := saved.Sent - uint64(len(saved.Unacked))
				if h > saved.Sent || h < ackedFloor {
					return 0, nil, fmt.Errorf("%w: stream resume response has an invalid acknowledgement count", errStreamResumeRejected)
				}
				outcome.resumed = true
				outcome.serverH = h
				outcome.streamID = el.Attr("id")
				return xmpp.Ready, nil, nil
			}
		},
	}
}

func consumeElement(d *xml.Decoder, start xml.StartElement) error {
	depth := 1
	for depth > 0 {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch tok.(type) {
		case xml.StartElement:
			depth++
		case xml.EndElement:
			depth--
		}
	}
	return nil
}
