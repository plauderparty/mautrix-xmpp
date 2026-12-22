package formatting

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// XEP-0393 Message Styling uses a small fixed set of block and span
// directives. Parsing is deliberately independent from Markdown: only the
// rules in XEP-0393 §6 are accepted, and the result still passes through the
// same bounded formatting model as Matrix/XHTML input.

const maxStylingDepth = 16

// ParseStyling parses an XEP-0393 message body. A nil document means the body
// contains no styling directives and should be treated as plain text. Invalid
// or over-limit input returns an error; callers must then keep the complete
// plain body rather than dropping the message.
func ParseStyling(body string) (*Document, error) {
	if body == "" {
		return nil, nil
	}
	if len(body) > MaxSourceBytes {
		return nil, errors.New("styled message is too large")
	}
	if !utf8.ValidString(body) {
		return nil, errors.New("styled message is not valid UTF-8")
	}
	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "\r", "\n")
	doc := &Document{}
	p := stylingParser{doc: doc}
	if err := p.parseLines(strings.Split(body, "\n"), 0, false); err != nil {
		return nil, err
	}
	if err := doc.Validate(); err != nil {
		return nil, err
	}
	if !hasStyling(doc) {
		return nil, nil
	}
	return doc, nil
}

type stylingParser struct {
	doc *Document
}

func (p *stylingParser) parseLines(lines []string, depth int, quoted bool) error {
	if depth > maxStylingDepth {
		return errors.New("styled message is nested too deeply")
	}
	for i := 0; i < len(lines); {
		line := lines[i]
		// Preformatted blocks start with a line beginning with three
		// backticks. The opening line may carry a language hint, which
		// XEP-0393 ignores. A closing fence is a line containing only the
		// three backticks; an unclosed block ends with its parent block.
		if strings.HasPrefix(line, "```") {
			i++
			var content []string
			for i < len(lines) && strings.TrimSpace(lines[i]) != "```" {
				content = append(content, lines[i])
				i++
			}
			if i < len(lines) {
				i++
			}
			text := strings.Join(content, "\n")
			blocks := []Block{{Kind: CodeBlock, Spans: []Span{{Text: text, Style: Code}}}}
			p.appendBlocks(blocks, quoted)
			continue
		}
		if strings.HasPrefix(line, ">") {
			var quotedLines []string
			for i < len(lines) && strings.HasPrefix(lines[i], ">") {
				inner := lines[i][1:]
				if inner != "" && (inner[0] == ' ' || inner[0] == '\t') {
					inner = inner[1:]
				}
				quotedLines = append(quotedLines, inner)
				i++
			}
			child := stylingParser{doc: &Document{}}
			if err := child.parseLines(quotedLines, depth+1, false); err != nil {
				return err
			}
			p.appendBlocks(child.doc.Blocks, true)
			continue
		}
		spans, err := parseStylingSpans(line, 0, depth)
		if err != nil {
			return err
		}
		p.appendBlocks([]Block{{Kind: Paragraph, Spans: spans}}, quoted)
		i++
	}
	return nil
}

// appendBlocks flattens quoted child blocks because the common formatting
// model has no separate nesting level for blockquotes. Inline styles and
// preformatted spans remain intact, while every block becomes a quote block.
func (p *stylingParser) appendBlocks(blocks []Block, quoted bool) {
	if !quoted {
		p.doc.Blocks = append(p.doc.Blocks, blocks...)
		return
	}
	for _, block := range blocks {
		block.Kind = Quote
		p.doc.Blocks = append(p.doc.Blocks, block)
	}
}

func hasStyling(doc *Document) bool {
	if doc == nil {
		return false
	}
	for _, block := range doc.Blocks {
		if block.Kind != Paragraph {
			return true
		}
		for _, span := range block.Spans {
			if span.Style != 0 || span.Link != "" {
				return true
			}
		}
	}
	return false
}

func parseStylingSpans(line string, base Style, depth int) ([]Span, error) {
	if depth > maxStylingDepth {
		return nil, errors.New("styled message is nested too deeply")
	}
	runes := []rune(line)
	var spans []Span
	add := func(text string, style Style) {
		if text == "" {
			return
		}
		if n := len(spans); n > 0 && spans[n-1].Style == style && spans[n-1].Link == "" {
			spans[n-1].Text += text
			return
		}
		spans = append(spans, Span{Text: text, Style: style})
	}
	for i := 0; i < len(runes); {
		directive, style, ok := stylingDirective(runes[i])
		if !ok || !canOpenStyling(runes, i, directive) {
			add(string(runes[i]), base)
			i++
			continue
		}
		closeIndex := findStylingClose(runes, i, directive)
		if closeIndex < 0 {
			add(string(runes[i]), base)
			i++
			continue
		}
		content := string(runes[i+1 : closeIndex])
		if directive == '`' {
			// A preformatted span may only contain one plain span.
			add(content, base|style)
			i = closeIndex + 1
			continue
		}
		child, err := parseStylingSpans(content, base|style, depth+1)
		if err != nil {
			return nil, err
		}
		for _, span := range child {
			add(span.Text, span.Style)
		}
		i = closeIndex + 1
	}
	if len(spans) == 0 {
		spans = append(spans, Span{Text: line, Style: base})
	}
	return spans, nil
}

func stylingDirective(r rune) (rune, Style, bool) {
	switch r {
	case '*':
		return r, Bold, true
	case '_':
		return r, Italic, true
	case '~':
		return r, Strike, true
	case '`':
		return r, Code, true
	default:
		return 0, 0, false
	}
}

func canOpenStyling(runes []rune, i int, directive rune) bool {
	if i+1 >= len(runes) || unicode.IsSpace(runes[i+1]) {
		return false
	}
	if i == 0 {
		return true
	}
	if !unicode.IsSpace(runes[i-1]) {
		return false
	}
	// A directive after another opening directive is handled recursively by
	// parseStylingSpans, where the nested content starts at index zero. At
	// this level only whitespace (or the block start) can precede an opener.
	_ = directive
	return true
}

func findStylingClose(runes []rune, start int, directive rune) int {
	for i := start + 1; i < len(runes); i++ {
		if runes[i] == directive && !unicode.IsSpace(runes[i-1]) {
			return i
		}
		// A preformatted span contains no nested directives. Skipping it when
		// looking for an outer closer avoids treating a delimiter inside inline
		// code as the end of the surrounding span.
		if directive != '`' && runes[i] == '`' && canOpenStyling(runes, i, '`') {
			if end := findStylingClose(runes, i, '`'); end > i {
				i = end
			}
		}
	}
	return -1
}

// RenderStyling renders a formatting document into an XEP-0393 body. The
// boolean is false when the document uses constructs that the syntax cannot
// represent (links, underline, or ambiguous literal directive characters) or
// when a round-trip parse would not preserve the same text and inline styles.
// Callers must then keep the complete plain body and mark it unstyled.
func RenderStyling(doc *Document) (string, bool) {
	if doc == nil || len(doc.Blocks) == 0 || doc.Validate() != nil {
		return "", false
	}
	for _, block := range doc.Blocks {
		if block.Kind > CodeBlock {
			return "", false
		}
		for _, span := range block.Spans {
			if span.Link != "" || span.Style&Underline != 0 {
				return "", false
			}
			if block.Kind == CodeBlock && span.Style&^Code != 0 {
				return "", false
			}
			if span.Style&^(Bold|Italic|Strike|Code) != 0 {
				return "", false
			}
		}
	}
	var lines []string
	for _, block := range doc.Blocks {
		switch block.Kind {
		case CodeBlock:
			lines = append(lines, "```")
			lines = append(lines, strings.Split(spansText(block.Spans), "\n")...)
			lines = append(lines, "```")
		case Quote:
			for _, line := range renderStylingLines(block.Spans) {
				lines = append(lines, "> "+renderStylingLine(line))
			}
		default:
			for _, line := range renderStylingLines(block.Spans) {
				lines = append(lines, renderStylingLine(line))
			}
		}
	}
	out := strings.Join(lines, "\n")
	if len(out) > MaxOutputBytes {
		return "", false
	}
	parsed, err := ParseStyling(out)
	if err != nil || parsed == nil || !stylingEquivalent(doc, parsed) {
		return "", false
	}
	return out, true
}

func renderStylingLines(spans []Span) [][]Span {
	var lines [][]Span
	var current []Span
	for _, span := range spans {
		parts := strings.Split(span.Text, "\n")
		for i, part := range parts {
			if i > 0 {
				lines = append(lines, current)
				current = nil
			}
			if part != "" {
				current = append(current, Span{Text: part, Style: span.Style})
			}
		}
	}
	lines = append(lines, current)
	return lines
}

func renderStylingLine(line []Span) string {
	var b strings.Builder
	for _, span := range line {
		renderStylingSpan(&b, span)
	}
	return b.String()
}

func renderStylingSpan(b *strings.Builder, span Span) {
	if span.Text == "" {
		return
	}
	if span.Style == 0 {
		b.WriteString(span.Text)
		return
	}
	runes := []rune(span.Text)
	start, end := 0, len(runes)
	for start < end && unicode.IsSpace(runes[start]) {
		start++
	}
	for end > start && unicode.IsSpace(runes[end-1]) {
		end--
	}
	b.WriteString(string(runes[:start]))
	if start < end {
		styled := string(runes[start:end])
		// Inline code is the innermost delimiter because a preformatted span
		// cannot contain nested styling. The remaining directives nest in a
		// stable order that the parser can recover exactly.
		if span.Style&Code != 0 {
			styled = "`" + styled + "`"
		}
		if span.Style&Strike != 0 {
			styled = "~" + styled + "~"
		}
		if span.Style&Italic != 0 {
			styled = "_" + styled + "_"
		}
		if span.Style&Bold != 0 {
			styled = "*" + styled + "*"
		}
		b.WriteString(styled)
	}
	b.WriteString(string(runes[end:]))
}

// stylingEquivalent compares the semantic content of two documents. Styling
// on whitespace is ignored because XEP-0393 cannot place a directive directly
// against leading or trailing whitespace.
func stylingEquivalent(a, b *Document) bool {
	if a == nil || b == nil {
		return a == b
	}
	if len(a.Blocks) != len(b.Blocks) {
		return false
	}
	for i := range a.Blocks {
		if a.Blocks[i].Kind != b.Blocks[i].Kind {
			return false
		}
		ar := stylingRunes(a.Blocks[i], a.Blocks[i].Kind == CodeBlock)
		br := stylingRunes(b.Blocks[i], b.Blocks[i].Kind == CodeBlock)
		if len(ar) != len(br) {
			return false
		}
		for j := range ar {
			if ar[j] != br[j] {
				return false
			}
		}
	}
	return true
}

type stylingRune struct {
	r     rune
	style Style
}

func stylingRunes(block Block, code bool) []stylingRune {
	var out []stylingRune
	for _, span := range block.Spans {
		style := span.Style
		if code {
			style = 0
		}
		for _, r := range span.Text {
			runeStyle := style
			if unicode.IsSpace(r) {
				runeStyle = 0
			}
			out = append(out, stylingRune{r: r, style: runeStyle})
		}
	}
	return out
}
