// Package xmppwire parses and builds XMPP XML in a namespace-aware form.
// It intentionally keeps unknown extension elements so that recognition and
// policy decisions happen above the XML layer.
package xmppwire

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
)

// XML safety bounds applied by ParseElement and TokenReader. RFC 6120 §11
// restricts XML features, and independently bounding depth, nodes, attributes
// and bytes prevents entity expansion and memory exhaustion.
const (
	// MaxDepth is the maximum element nesting accepted from a peer.
	MaxDepth = 64
	// MaxNodes bounds elements per complete stanza.
	MaxNodes = 4096
	// MaxAttributes bounds attributes across one stanza tree.
	MaxAttributes = 4096
	// MaxElementSize bounds summed name, text and attribute bytes.
	MaxElementSize = 1 << 20
)

// ErrTooLarge reports a stanza tree exceeding one of the XML safety bounds.
var ErrTooLarge = errors.New("XML element exceeds safety limit")

// ErrRestrictedXML reports an RFC 6120 §11.1 forbidden XML construct such as
// a comment, processing instruction or directive inside a stanza.
var ErrRestrictedXML = errors.New("restricted XML construct")

// Element is a generic XML element with expanded namespace names. It is a
// tree rather than a struct so that XMPP extensions do not require a new
// parser just to be recognized as unsupported content.
type Element struct {
	Name     xml.Name
	Attrs    []xml.Attr
	Children []*Element
	Text     string
	// Parts preserves mixed character and child content in document order.
	// It is populated by ParseElement and left empty for constructed elements.
	Parts []Part
}

// Part is one piece of mixed element content: either text or a child element.
type Part struct {
	Text    string
	Element *Element
}

// Attr returns the first unqualified attribute with local name local.
func (e *Element) Attr(local string) string {
	for _, attr := range e.Attrs {
		if attr.Name.Space == "" && attr.Name.Local == local {
			return attr.Value
		}
	}
	return ""
}

// Child returns the first child in expanded namespace space with local name.
func (e *Element) Child(space, local string) *Element {
	for _, child := range e.Children {
		if child.Name.Space == space && child.Name.Local == local {
			return child
		}
	}
	return nil
}

// ChildrenNamed returns all direct children matching space and local name.
func (e *Element) ChildrenNamed(space, local string) []*Element {
	var out []*Element
	for _, child := range e.Children {
		if child.Name.Space == space && child.Name.Local == local {
			out = append(out, child)
		}
	}
	return out
}

// ParseElement consumes one complete element starting at start. It bounds
// depth and total text/attribute bytes so a malicious peer cannot exhaust
// memory with a tiny stanza.
func ParseElement(dec *xml.Decoder, start xml.StartElement) (*Element, error) {
	state := parseState{remaining: MaxElementSize}
	return parseElement(dec, start, 1, &state)
}

type parseState struct {
	remaining int
	nodes     int
	attrs     int
}

func parseElement(dec *xml.Decoder, start xml.StartElement, depth int, state *parseState) (*Element, error) {
	if depth > MaxDepth {
		return nil, fmt.Errorf("%w: depth exceeds %d", ErrTooLarge, MaxDepth)
	}
	state.nodes++
	if state.nodes > MaxNodes {
		return nil, fmt.Errorf("%w: node count exceeds %d", ErrTooLarge, MaxNodes)
	}
	state.attrs += len(start.Attr)
	if state.attrs > MaxAttributes {
		return nil, fmt.Errorf("%w: attribute count exceeds %d", ErrTooLarge, MaxAttributes)
	}
	if err := spend(&state.remaining, len(start.Name.Local)+len(start.Name.Space)); err != nil {
		return nil, err
	}
	var attrs []xml.Attr
	for _, attr := range start.Attr {
		if err := spend(&state.remaining, len(attr.Name.Local)+len(attr.Name.Space)+len(attr.Value)); err != nil {
			return nil, err
		}
		// Namespace declarations are represented by Name.Space on elements and
		// attributes. Retaining the raw declarations makes re-encoding emit
		// duplicate or synthetic xmlns attributes.
		if attr.Name.Local == "xmlns" || attr.Name.Space == "xmlns" {
			continue
		}
		attrs = append(attrs, attr)
	}
	el := &Element{Name: start.Name, Attrs: attrs}
	var text strings.Builder
	for {
		token, err := dec.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		switch t := token.(type) {
		case xml.StartElement:
			child, err := parseElement(dec, t, depth+1, state)
			if err != nil {
				return nil, err
			}
			el.Children = append(el.Children, child)
			el.Parts = append(el.Parts, Part{Element: child})
		case xml.CharData:
			if err := spend(&state.remaining, len(t)); err != nil {
				return nil, err
			}
			text.Write(t)
			el.Parts = append(el.Parts, Part{Text: string(t)})
		case xml.Comment, xml.ProcInst, xml.Directive:
			// RFC 6120 §11.1 XML restrictions prohibit comments, processing
			// instructions and DTD/directive constructs in XMPP streams.
			return nil, fmt.Errorf("%w: comments, processing instructions and directives are not allowed", ErrRestrictedXML)
		case xml.EndElement:
			el.Text = text.String()
			return el, nil
		}
	}
}

// EstimatedSize returns a conservative accounting of the memory retained by an
// element tree. It is used to bound queues of parsed stanzas.
func (e *Element) EstimatedSize() int {
	if e == nil {
		return 0
	}
	size := 128 + len(e.Name.Local) + len(e.Name.Space) + len(e.Text)
	for _, attr := range e.Attrs {
		size += 32 + len(attr.Name.Local) + len(attr.Name.Space) + len(attr.Value)
	}
	for _, part := range e.Parts {
		size += len(part.Text)
	}
	for _, child := range e.Children {
		size += child.EstimatedSize()
	}
	return size
}

func spend(budget *int, n int) error {
	*budget -= n
	if *budget < 0 {
		return fmt.Errorf("%w: size exceeds %d bytes", ErrTooLarge, MaxElementSize)
	}
	return nil
}

// TokenReader emits the element as XML tokens. It can be passed to Mellium's
// Session.Send without first marshaling to a byte slice.
type TokenReader struct {
	stack []tokenState
}

type tokenState struct {
	element  *Element
	started  bool
	next     int
	textDone bool
}

// NewTokenReader streams root as XML tokens without a full byte-slice copy.
func NewTokenReader(root *Element) *TokenReader {
	return &TokenReader{stack: []tokenState{{element: root}}}
}

// Token implements xml.TokenReader.
func (r *TokenReader) Token() (xml.Token, error) { return r.ReadToken() }

// ReadToken emits the next start, character, end or EOF token.
func (r *TokenReader) ReadToken() (xml.Token, error) {
	if len(r.stack) == 0 {
		return nil, io.EOF
	}
	top := &r.stack[len(r.stack)-1]
	if !top.started {
		top.started = true
		return top.element.start(), nil
	}
	if len(top.element.Parts) > 0 {
		for top.next < len(top.element.Parts) {
			part := top.element.Parts[top.next]
			top.next++
			if part.Element != nil {
				child := part.Element
				r.stack = append(r.stack, tokenState{element: child, started: true})
				return child.start(), nil
			}
			if part.Text != "" {
				return xml.CharData(part.Text), nil
			}
		}
	} else {
		if !top.textDone && top.element.Text != "" {
			top.textDone = true
			return xml.CharData(top.element.Text), nil
		}
		if top.next < len(top.element.Children) {
			child := top.element.Children[top.next]
			top.next++
			r.stack = append(r.stack, tokenState{element: child, started: true})
			return child.start(), nil
		}
	}
	el := top.element
	r.stack = r.stack[:len(r.stack)-1]
	return xml.EndElement{Name: el.Name}, nil
}

func (e *Element) start() xml.StartElement {
	start := xml.StartElement{Name: e.Name, Attr: e.Attrs}
	return start
}

type prependTokenReader struct {
	first xml.Token
	rest  xml.TokenReader
	used  bool
}

func (r *prependTokenReader) Token() (xml.Token, error) {
	if !r.used {
		r.used = true
		return r.first, nil
	}
	return r.rest.Token()
}

// ParseElementReader parses an element whose start tag has already been
// consumed by the caller. It prepends the start tag so that the namespace
// decoder sees a complete element rather than a bare closing tag.
func ParseElementReader(reader xml.TokenReader, start xml.StartElement) (*Element, error) {
	dec := xml.NewTokenDecoder(&prependTokenReader{first: start, rest: reader})
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return ParseElement(dec, start)
}
