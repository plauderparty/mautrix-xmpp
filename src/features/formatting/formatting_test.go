package formatting

import (
	"strings"
	"testing"
)

func TestParseMatrixFormattingAndDangerousInput(t *testing.T) {
	doc, err := Parse(`<p><strong>Hello</strong> <a href="https://example.org/a?b=1&amp;c=2">world</a></p>` +
		`<script>alert(1)</script><img src="https://tracker.example/p"><p><a href="javascript:alert(1)">label</a></p>`)
	if err != nil {
		t.Fatal(err)
	}
	if got := PlainText(doc); got != "Hello world\nlabel" {
		t.Fatalf("plain text = %q", got)
	}
	if len(doc.Blocks) < 2 || doc.Blocks[0].Spans[0].Style&Bold == 0 {
		t.Fatalf("bold formatting lost: %#v", doc.Blocks)
	}
	var linked Span
	for _, span := range doc.Blocks[0].Spans {
		if span.Link != "" {
			linked = span
		}
	}
	if linked.Link != "https://example.org/a?b=1&c=2" || linked.Text != "world" {
		t.Fatalf("link = %#v", linked)
	}
	if len(doc.Blocks) > 1 && doc.Blocks[1].Spans[0].Link != "" {
		t.Fatal("dangerous link retained")
	}
	html := RenderHTML(doc)
	if strings.Contains(html, "javascript:") || strings.Contains(html, "<script") || strings.Contains(html, "<img") {
		t.Fatalf("unsafe HTML rendered: %s", html)
	}
	if !strings.Contains(html, `<strong>Hello</strong>`) {
		t.Fatalf("bold formatting not rendered: %s", html)
	}
	if !strings.Contains(html, `<a href="https://example.org/a?b=1&amp;c=2">world</a>`) {
		t.Fatalf("safe link not rendered correctly: %s", html)
	}
}

func TestParseXHTMLAndPlainRoundTrip(t *testing.T) {
	doc, err := Parse(`<p>plain <em>italic</em> <code>a &lt; b</code></p><blockquote>quoted</blockquote><pre><code>line 1
line 2</code></pre>`)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Blocks) != 3 {
		t.Fatalf("blocks = %#v", doc.Blocks)
	}
	if doc.Blocks[0].Spans[1].Style&Italic == 0 || doc.Blocks[0].Spans[3].Text != "a < b" {
		t.Fatalf("inline conversion failed: %#v", doc.Blocks[0])
	}
	if doc.Blocks[1].Kind != Quote || doc.Blocks[2].Kind != CodeBlock {
		t.Fatalf("block kinds = %#v", doc.Blocks)
	}
	if !strings.Contains(RenderXHTML(doc), "<pre><code>line 1\nline 2</code></pre>") {
		t.Fatalf("code block lost whitespace: %s", RenderXHTML(doc))
	}
	// Literal markup-like text is text, not a formatting instruction.
	literal, err := Parse("**not bold** &lt;not a tag&gt;")
	if err != nil {
		t.Fatal(err)
	}
	if literal.Blocks[0].Spans[0].Style != 0 || PlainText(literal) != "**not bold** <not a tag>" {
		t.Fatalf("literal text was interpreted: %#v", literal)
	}
}

func TestFormattingBoundsAndLinks(t *testing.T) {
	if _, err := Parse(strings.Repeat("a", MaxSourceBytes+1)); err == nil {
		t.Fatal("oversized source accepted")
	}
	if _, err := Parse(`<a href="data:text/html,boom">x</a>`); err != nil {
		t.Fatal(err)
	} else if strings.Contains(RenderHTML(mustParse(t, `<a href="data:text/html,boom">x</a>`)), "href=") {
		t.Fatal("data link accepted")
	}
	if !safeLink("mailto:user@example.org") || !safeLink("https://example.org/x") || safeLink("//example.org/x") {
		t.Fatal("link scheme policy is wrong")
	}
}

func mustParse(t *testing.T, input string) *Document {
	t.Helper()
	doc, err := Parse(input)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestListItemsRemainSeparate(t *testing.T) {
	doc, err := Parse(`<ul><li>one</li><li>two</li></ul><h2>heading</h2>body`)
	if err != nil {
		t.Fatal(err)
	}
	if got := PlainText(doc); got != "one\ntwo\nheading\nbody" {
		t.Fatalf("list/heading collapsed: %q", got)
	}
}

func TestStripPlainTextPrefixRemovesLeadingQuoteBlocks(t *testing.T) {
	doc, err := Parse(`<blockquote><p>Anna wrote: hi</p></blockquote><p><strong>reply</strong></p>`)
	if err != nil {
		t.Fatal(err)
	}
	stripped := StripPlainTextPrefix(doc, "> Anna wrote: hi\n")
	if stripped == nil || len(stripped.Blocks) != 1 {
		t.Fatalf("stripped blocks = %#v", stripped)
	}
	if got := PlainText(stripped); got != "reply" {
		t.Fatalf("stripped text = %q", got)
	}
	if stripped.Blocks[0].Spans[0].Style&Bold == 0 {
		t.Fatalf("reply formatting lost: %#v", stripped.Blocks[0])
	}
	if got := PlainText(doc); got != "> Anna wrote: hi\nreply" {
		t.Fatalf("input document was mutated: %q", got)
	}
}

func TestStripPlainTextPrefixRemovesLeadingParagraphText(t *testing.T) {
	doc, err := Parse(`<p>&gt; old text</p><p><em>new</em></p>`)
	if err != nil {
		t.Fatal(err)
	}
	stripped := StripPlainTextPrefix(doc, "> old text\n")
	if got := PlainText(stripped); got != "new" {
		t.Fatalf("stripped text = %q", got)
	}
	if stripped.Blocks[0].Spans[0].Style&Italic == 0 {
		t.Fatalf("italics lost: %#v", stripped.Blocks[0])
	}
}

func TestStripPlainTextPrefixConsumesBlankLineSeparator(t *testing.T) {
	doc := mustParse(t, `<blockquote>quoted</blockquote><p>reply</p>`)
	stripped := StripPlainTextPrefix(doc, "> quoted\n\n")
	if got := PlainText(stripped); got != "reply" {
		t.Fatalf("stripped text = %q", got)
	}
}

func TestStripPlainTextPrefixRejectsMismatchedPrefix(t *testing.T) {
	doc := mustParse(t, `<blockquote>quoted</blockquote><p>reply</p>`)
	for _, prefix := range []string{"> different\n", "not a quote", "reply"} {
		if got := StripPlainTextPrefix(doc, prefix); got != doc {
			t.Fatalf("mismatched prefix %q changed document: %#v", prefix, got)
		}
	}
}
