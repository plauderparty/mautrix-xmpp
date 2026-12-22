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

// resumptionFeature resumes an existing stream after TLS and SASL, before
// resource binding as required by XEP-0198 §5. A refusal aborts this
// connection so Dial can discard the stale session and start a fresh
// authenticated stream without ever mixing SASL into a half-resumed one.
func resumptionFeature(saved *xmppconn.ResumableSession, outcome *resumeOutcome) xmpp.StreamFeature {
	return xmpp.StreamFeature{
		Name:       xml.Name{Space: xmppwire.NSStreamManagement, Local: "sm"},
		Necessary:  xmpp.Secure | xmpp.Authn,
		Prohibited: xmpp.Ready,
		Parse: func(ctx context.Context, d *xml.Decoder, start *xml.StartElement) (bool, interface{}, error) {
			if err := skipXMLTokens(d, start); err != nil {
				return false, nil, err
			}
			if saved != nil && saved.StreamID != "" {
				outcome.advertised = true
				return true, nil, nil
			}
			return false, nil, nil
		},
		Negotiate: func(ctx context.Context, session *xmpp.Session, _ interface{}) (xmpp.SessionState, io.ReadWriter, error) {
			if saved == nil || saved.StreamID == "" {
				return 0, nil, nil
			}
			if !saved.ExpiresAt.IsZero() && !time.Now().Before(saved.ExpiresAt) {
				return 0, nil, fmt.Errorf("%w: stored stream session expired", errStreamResumeRejected)
			}
			w := session.TokenWriter()
			req := xml.StartElement{
				Name: xml.Name{Space: xmppwire.NSStreamManagement, Local: "resume"},
				Attr: []xml.Attr{
					{Name: xml.Name{Local: "previd"}, Value: saved.StreamID},
					{Name: xml.Name{Local: "h"}, Value: wireStreamCounter(saved.Inbound)},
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
					return 0, nil, fmt.Errorf("%w: read stream resume response: %v", errStreamResumeRejected, err)
				}
				start, ok := tok.(xml.StartElement)
				if !ok {
					continue
				}
				if start.Name.Space != xmppwire.NSStreamManagement || (start.Name.Local != "resumed" && start.Name.Local != "failed") {
					return 0, nil, fmt.Errorf("%w: unexpected stream resume response %s", errStreamResumeRejected, start.Name.Local)
				}
				el, err := xmppwire.ParseElement(dec, start)
				if err != nil {
					return 0, nil, fmt.Errorf("%w: invalid stream resume response: %v", errStreamResumeRejected, err)
				}
				if el.Name.Local == "failed" {
					return 0, nil, errStreamResumeRejected
				}
				rawH, err := strconv.ParseUint(el.Attr("h"), 10, 32)
				if err != nil {
					return 0, nil, fmt.Errorf("%w: stream resume response has invalid counter", errStreamResumeRejected)
				}
				h, ok := resolveStreamAck(saved.Sent, rawH)
				ackedFloor := saved.Sent - uint64(len(saved.Unacked))
				if !ok || h > saved.Sent || h < ackedFloor {
					return 0, nil, fmt.Errorf("%w: stream resume response has an invalid acknowledgement count", errStreamResumeRejected)
				}
				// XEP-0198 §5: <resumed/> carries the original stream's previd
				// and handled count; the resumed stream keeps that stream id.
				if previd := el.Attr("previd"); previd == "" || previd != saved.StreamID {
					return 0, nil, fmt.Errorf("%w: stream resume response has missing or wrong previous id", errStreamResumeRejected)
				}
				if id := el.Attr("id"); id != "" && id != saved.StreamID {
					return 0, nil, fmt.Errorf("%w: stream resume response changed the stream id", errStreamResumeRejected)
				}
				outcome.resumed = true
				outcome.serverH = h
				return xmpp.Ready, nil, nil
			}
		},
	}
}

// skipXMLTokens consumes one element subtree using the same depth, node,
// attribute and byte bounds as xmpp/wire.ParseElement.
func skipXMLTokens(reader xml.TokenReader, start *xml.StartElement) error {
	depth := 1
	nodes := 0
	attributes := len(start.Attr)
	remaining := xmppwire.MaxElementSize - len(start.Name.Local) - len(start.Name.Space)
	for _, attr := range start.Attr {
		remaining -= len(attr.Name.Local) + len(attr.Name.Space) + len(attr.Value)
	}
	if attributes > xmppwire.MaxAttributes || remaining < 0 {
		return fmt.Errorf("%w: skipped element exceeds safety limits", xmppwire.ErrTooLarge)
	}
	for depth > 0 {
		token, err := reader.Token()
		if err != nil {
			return err
		}
		switch t := token.(type) {
		case xml.StartElement:
			depth++
			nodes++
			attributes += len(t.Attr)
			remaining -= len(t.Name.Local) + len(t.Name.Space)
			for _, attr := range t.Attr {
				remaining -= len(attr.Name.Local) + len(attr.Name.Space) + len(attr.Value)
			}
			if depth > xmppwire.MaxDepth || nodes > xmppwire.MaxNodes || attributes > xmppwire.MaxAttributes || remaining < 0 {
				return fmt.Errorf("%w: skipped element exceeds safety limits", xmppwire.ErrTooLarge)
			}
		case xml.CharData:
			remaining -= len(t)
			if remaining < 0 {
				return fmt.Errorf("%w: skipped element exceeds size limit", xmppwire.ErrTooLarge)
			}
		case xml.EndElement:
			depth--
		}
	}
	return nil
}
