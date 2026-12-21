// Package formatting models the small common subset of Matrix HTML and XMPP
// rich messages that can be translated without losing meaning. It performs no
// network I/O and never returns unsanitized input as markup.
package formatting

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// Safety limits for parsed and restored formatted documents.
const (
	MaxSourceBytes = 128 << 10
	MaxOutputBytes = 96 << 10
	MaxNodes       = 2000
	MaxDepth       = 32
	MaxLinks       = 50
	MaxLinkLength  = 2048
)

// Style is a bitmask of inline formatting inherited through nested elements.
type Style uint8

// Inline styles supported by the neutral formatter.
const (
	Bold Style = 1 << iota
	Italic
	Underline
	Strike
	Code
)

// BlockKind identifies one bounded block-level construct.
type BlockKind uint8

// Supported block-level constructs.
const (
	Paragraph BlockKind = iota
	Quote
	CodeBlock
)

// Span is a run of text with one uniform style and optional safe link.
type Span struct {
	Text  string `json:"text"`
	Style Style  `json:"style,omitempty"`
	Link  string `json:"link,omitempty"`
}

// Block is a sequence of styled spans of one kind.
type Block struct {
	Kind  BlockKind `json:"kind"`
	Spans []Span    `json:"spans"`
}

// Document is the protocol-neutral formatting tree persisted with a message.
type Document struct {
	Blocks []Block `json:"blocks"`
}

// Validate enforces the same bounds for documents restored from durable
// outbound payloads as for newly parsed ones.
func (d *Document) Validate() error {
	if d == nil {
		return nil
	}
	if len(d.Blocks) > MaxNodes {
		return errors.New("formatted message has too many blocks")
	}
	nodes, links, size := 0, 0, 0
	for _, block := range d.Blocks {
		if block.Kind > CodeBlock {
			return errors.New("formatted message has an unknown block kind")
		}
		for _, span := range block.Spans {
			nodes++
			size += len(span.Text)
			if nodes > MaxNodes || size > MaxOutputBytes {
				return errors.New("formatted message exceeds safety limits")
			}
			if span.Link != "" {
				links++
				if links > MaxLinks || len(span.Link) > MaxLinkLength || !safeLink(span.Link) {
					return errors.New("formatted message has an invalid link")
				}
			}
			if !utf8.ValidString(span.Text) {
				return errors.New("formatted message is not valid UTF-8")
			}
		}
	}
	return nil
}

func safeLink(raw string) bool {
	if raw == "" || len(raw) > MaxLinkLength {
		return false
	}
	for _, r := range raw {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.User != nil {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "https", "http":
		return u.Host != "" && u.Opaque == ""
	case "mailto":
		return u.Host != "" || u.Opaque != "" || u.Path != ""
	default:
		return false
	}
}

// Parse parses a Matrix formatted_body or XEP-0071 XHTML-IM content. Only a
// small allowlist of HTML elements is interpreted; unknown inline elements
// retain their text and unknown block elements become ordinary paragraphs.
// Script, style, media and embedded content are dropped with their contents.
// The result is bounded and always safe to render through the neutral model.
// Parsing follows the restricted XHTML-IM subset in XEP-0071 §4.
func Parse(input string) (*Document, error) {
	if strings.TrimSpace(input) == "" {
		return &Document{}, nil
	}
	if len(input) > MaxSourceBytes {
		return nil, errors.New("formatted message is too large")
	}
	context := &html.Node{Type: html.ElementNode, Data: "div", DataAtom: atom.Div}
	nodes, err := html.ParseFragment(strings.NewReader(input), context)
	if err != nil {
		return nil, fmt.Errorf("parse formatted message: %w", err)
	}
	p := parser{doc: &Document{}, cur: Block{Kind: Paragraph}}
	for _, node := range nodes {
		if err := p.walk(node, 0, Style(0), ""); err != nil {
			return nil, err
		}
	}
	p.flushBlock()
	if err := p.doc.Validate(); err != nil {
		return nil, err
	}
	return p.doc, nil
}

type parser struct {
	doc        *Document
	cur        Block
	nodes      int
	links      int
	quoteDepth int
}

func (p *parser) flushBlock() {
	if len(p.cur.Spans) == 0 && p.cur.Kind != CodeBlock {
		return
	}
	// A line break terminates a paragraph. Empty trailing paragraphs are not
	// meaningful in either protocol and are omitted.
	trimBlockEdges(&p.cur)
	if len(p.cur.Spans) > 0 || p.cur.Kind == CodeBlock {
		p.doc.Blocks = append(p.doc.Blocks, p.cur)
	}
	p.cur = Block{Kind: Paragraph}
	if p.quoteDepth > 0 {
		p.cur.Kind = Quote
	}
}

func (p *parser) appendText(text string, style Style, link string, preserve bool) error {
	if text == "" {
		return nil
	}
	if !preserve {
		text = collapseWhitespace(text)
		if text == "" {
			return nil
		}
	}
	if len(p.doc.Blocks) > MaxNodes {
		return errors.New("formatted message has too many blocks")
	}
	p.cur.Spans = append(p.cur.Spans, Span{Text: text, Style: style, Link: link})
	p.nodes++
	if p.nodes > MaxNodes {
		return errors.New("formatted message has too many nodes")
	}
	return nil
}

func (p *parser) walk(n *html.Node, depth int, style Style, link string) error {
	if depth > MaxDepth {
		return errors.New("formatted message is nested too deeply")
	}
	switch n.Type {
	case html.TextNode:
		preserve := p.cur.Kind == CodeBlock
		return p.appendText(n.Data, style, link, preserve)
	case html.ElementNode:
		name := strings.ToLower(n.Data)
		switch name {
		case "script", "style", "template", "iframe", "object", "embed", "svg", "math", "img", "video", "audio", "source", "picture", "form", "input", "button":
			return nil
		case "br":
			p.flushBlock()
			return nil
		case "p", "div", "section", "article", "li", "h1", "h2", "h3", "h4", "h5", "h6":
			if len(p.cur.Spans) > 0 || p.cur.Kind == CodeBlock {
				p.flushBlock()
			}
			err := p.walkChildren(n, depth+1, style, link)
			p.flushBlock()
			return err
		case "ul", "ol":
			if len(p.cur.Spans) > 0 || p.cur.Kind == CodeBlock {
				p.flushBlock()
			}
			err := p.walkChildren(n, depth+1, style, link)
			p.flushBlock()
			return err
		case "hr":
			p.flushBlock()
			return nil
		case "blockquote":
			p.flushBlock()
			p.quoteDepth++
			p.cur.Kind = Quote
			err := p.walkChildren(n, depth+1, style, link)
			p.flushBlock()
			p.quoteDepth--
			if p.quoteDepth > 0 {
				p.cur.Kind = Quote
			} else {
				p.cur.Kind = Paragraph
			}
			return err
		case "pre":
			p.flushBlock()
			p.cur.Kind = CodeBlock
			codeStyle := style | Code
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				if c.Type == html.TextNode {
					if err := p.appendText(c.Data, codeStyle, link, true); err != nil {
						return err
					}
				} else {
					if err := p.walk(c, depth+1, codeStyle, link); err != nil {
						return err
					}
				}
			}
			p.flushBlock()
			return nil
		case "strong", "b":
			return p.walkChildren(n, depth+1, style|Bold, link)
		case "em", "i":
			return p.walkChildren(n, depth+1, style|Italic, link)
		case "u", "ins":
			return p.walkChildren(n, depth+1, style|Underline, link)
		case "del", "s", "strike":
			return p.walkChildren(n, depth+1, style|Strike, link)
		case "code", "kbd", "samp":
			return p.walkChildren(n, depth+1, style|Code, link)
		case "a":
			target := link
			if href := attr(n, "href"); href != "" && safeLink(href) && p.links < MaxLinks {
				p.links++
				target = href
			}
			if target != "" {
				return p.walkChildren(n, depth+1, style, target)
			}
			return p.walkChildren(n, depth+1, style, link)
		default:
			return p.walkChildren(n, depth+1, style, link)
		}
	default:
		return nil
	}
}

func (p *parser) walkChildren(n *html.Node, depth int, style Style, link string) error {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if err := p.walk(c, depth, style, link); err != nil {
			return err
		}
	}
	return nil
}

func attr(n *html.Node, name string) string {
	for _, a := range n.Attr {
		if strings.EqualFold(a.Key, name) {
			return strings.TrimSpace(a.Val)
		}
	}
	return ""
}

func collapseWhitespace(in string) string {
	var b strings.Builder
	b.Grow(len(in))
	inSpace := false
	for _, r := range in {
		if unicode.IsSpace(r) {
			if !inSpace {
				b.WriteByte(' ')
			}
			inSpace = true
			continue
		}
		inSpace = false
		b.WriteRune(r)
	}
	return b.String()
}

func trimBlockEdges(b *Block) {
	if b.Kind == CodeBlock || len(b.Spans) == 0 {
		return
	}
	first := b.Spans[0]
	first.Text = strings.TrimLeft(first.Text, " ")
	if first.Text == "" {
		b.Spans = b.Spans[1:]
	} else {
		b.Spans[0] = first
	}
	if len(b.Spans) == 0 {
		return
	}
	last := b.Spans[len(b.Spans)-1]
	last.Text = strings.TrimRight(last.Text, " ")
	if last.Text == "" {
		b.Spans = b.Spans[:len(b.Spans)-1]
	} else {
		b.Spans[len(b.Spans)-1] = last
	}
}

// PlainText returns a complete readable fallback without introducing markup
// syntax that a non-formatting client could display literally. The caller must
// already have validated the document size.
func PlainText(doc *Document) string {
	if doc == nil {
		return ""
	}
	var b strings.Builder
	for i, block := range doc.Blocks {
		if i > 0 {
			b.WriteByte('\n')
		}
		text := spansText(block.Spans)
		if block.Kind == Quote {
			lines := strings.Split(text, "\n")
			for j, line := range lines {
				if j > 0 {
					b.WriteByte('\n')
				}
				b.WriteString("> ")
				b.WriteString(line)
			}
		} else {
			b.WriteString(text)
		}
	}
	return b.String()
}

func spansText(spans []Span) string {
	var b strings.Builder
	for _, span := range spans {
		b.WriteString(span.Text)
	}
	return b.String()
}

// StripPlainTextPrefix removes prefix from the plain-text rendering of doc
// while preserving the formatting of the remaining content. It is used to
// discard XEP-0461/XEP-0428 reply fallback quotes after the reply target has
// been resolved. prefix is compared against the same plain-text rendering as
// PlainText; if it does not align with the document, the original document is
// returned unchanged.
func StripPlainTextPrefix(doc *Document, prefix string) *Document {
	if doc == nil || len(doc.Blocks) == 0 || prefix == "" {
		return doc
	}
	prefix = strings.ReplaceAll(prefix, "\r\n", "\n")
	// Work on a shallow copy of the block slice so the input document is not
	// mutated if the caller still needs it for fallback handling.
	blocks := append([]Block(nil), doc.Blocks...)
	for len(prefix) > 0 && len(blocks) > 0 {
		rendered := blockPlainText(blocks[0])
		switch {
		case strings.HasPrefix(prefix, rendered):
			rest := prefix[len(rendered):]
			if rest == "" {
				blocks = blocks[1:]
				prefix = ""
				continue
			}
			if strings.HasPrefix(rest, "\n") {
				blocks = blocks[1:]
				prefix = strings.TrimLeft(rest, "\n")
				continue
			}
			return doc
		case strings.HasPrefix(rendered, prefix):
			trimmed, ok := stripPrefixFromBlock(blocks[0], prefix)
			if !ok {
				return doc
			}
			blocks[0] = trimmed
			prefix = ""
		default:
			return doc
		}
	}
	if prefix != "" {
		return doc
	}
	if len(blocks) == 0 {
		return &Document{}
	}
	return &Document{Blocks: blocks}
}

func blockPlainText(block Block) string {
	text := spansText(block.Spans)
	if block.Kind != Quote {
		return text
	}
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = "> " + line
	}
	return strings.Join(lines, "\n")
}

func stripPrefixFromBlock(block Block, prefix string) (Block, bool) {
	if block.Kind == Quote {
		// Partial quote blocks are uncommon; only whole leading quote blocks
		// are removed to avoid corrupting the quoted styling.
		return block, false
	}
	out := block
	out.Spans = append([]Span(nil), block.Spans...)
	for len(prefix) > 0 && len(out.Spans) > 0 {
		span := out.Spans[0]
		if span.Text == "" {
			out.Spans = out.Spans[1:]
			continue
		}
		if strings.HasPrefix(prefix, span.Text) {
			prefix = prefix[len(span.Text):]
			out.Spans = out.Spans[1:]
			continue
		}
		if strings.HasPrefix(span.Text, prefix) {
			span.Text = span.Text[len(prefix):]
			prefix = ""
			if span.Text == "" {
				out.Spans = out.Spans[1:]
			} else {
				out.Spans[0] = span
			}
			break
		}
		return block, false
	}
	if prefix != "" {
		return block, false
	}
	if len(out.Spans) == 0 && block.Kind != CodeBlock {
		return Block{}, false
	}
	return out, true
}

// RenderHTML renders a restricted Matrix formatted_body fragment. All text
// and attribute values are escaped and links are revalidated.
func RenderHTML(doc *Document) string {
	if doc == nil || len(doc.Blocks) == 0 {
		return ""
	}
	var b strings.Builder
	for _, block := range doc.Blocks {
		if b.Len() > 0 {
			b.WriteString("<br>")
		}
		switch block.Kind {
		case Quote:
			b.WriteString("<blockquote>")
		case CodeBlock:
			b.WriteString("<pre><code>")
		}
		for _, span := range block.Spans {
			if block.Kind == CodeBlock {
				span.Style &^= Code
			}
			renderHTMLSpan(&b, span)
		}
		switch block.Kind {
		case Quote:
			b.WriteString("</blockquote>")
		case CodeBlock:
			b.WriteString("</code></pre>")
		}
	}
	if b.Len() > MaxOutputBytes {
		return ""
	}
	return b.String()
}

func renderHTMLSpan(b *strings.Builder, span Span) {
	inner := html.EscapeString(span.Text)
	if span.Style&Code != 0 {
		inner = "<code>" + inner + "</code>"
	}
	if span.Style&Strike != 0 {
		inner = "<del>" + inner + "</del>"
	}
	if span.Style&Underline != 0 {
		inner = "<u>" + inner + "</u>"
	}
	if span.Style&Italic != 0 {
		inner = "<em>" + inner + "</em>"
	}
	if span.Style&Bold != 0 {
		inner = "<strong>" + inner + "</strong>"
	}
	if span.Link != "" && safeLink(span.Link) {
		inner = `<a href="` + html.EscapeString(span.Link) + `">` + inner + "</a>"
	}
	b.WriteString(inner)
}

// RenderXHTML renders the body contents of an XEP-0071 XHTML-IM message.
// The caller wraps the result in the protocol's html/body elements.
// RenderXHTML escapes all text and attributes, emits no untrusted markup and
// returns an empty string if the bounded output would overflow.
func RenderXHTML(doc *Document) string {
	if doc == nil || len(doc.Blocks) == 0 {
		return ""
	}
	var b strings.Builder
	for _, block := range doc.Blocks {
		switch block.Kind {
		case Quote:
			// XHTML 1.0 blockquote requires block-level content; wrap the
			// quoted spans in a paragraph for strict XEP-0071 clients.
			b.WriteString("<blockquote><p>")
		case CodeBlock:
			b.WriteString("<pre><code>")
		default:
			b.WriteString("<p>")
		}
		for i, span := range block.Spans {
			if i > 0 && block.Kind == CodeBlock && !strings.HasSuffix(block.Spans[i-1].Text, "\n") {
				b.WriteByte('\n')
			}
			if block.Kind == CodeBlock {
				span.Style &^= Code
			}
			renderXHTMLSpan(&b, span)
		}
		switch block.Kind {
		case Quote:
			b.WriteString("</p></blockquote>")
		case CodeBlock:
			b.WriteString("</code></pre>")
		default:
			b.WriteString("</p>")
		}
	}
	if b.Len() > MaxOutputBytes {
		return ""
	}
	return b.String()
}

func renderXHTMLSpan(b *strings.Builder, span Span) {
	inner := html.EscapeString(span.Text)
	if span.Style&Code != 0 {
		inner = "<code>" + inner + "</code>"
	}
	if span.Style&Strike != 0 {
		inner = "<span style=\"text-decoration:line-through\">" + inner + "</span>"
	}
	if span.Style&Underline != 0 {
		inner = "<span style=\"text-decoration:underline\">" + inner + "</span>"
	}
	if span.Style&Italic != 0 {
		inner = "<em>" + inner + "</em>"
	}
	if span.Style&Bold != 0 {
		inner = "<strong>" + inner + "</strong>"
	}
	if span.Link != "" && safeLink(span.Link) {
		inner = `<a href="` + html.EscapeString(span.Link) + `">` + inner + "</a>"
	}
	b.WriteString(inner)
}
