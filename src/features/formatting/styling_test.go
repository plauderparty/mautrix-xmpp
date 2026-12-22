package formatting

import (
	"strings"
	"testing"
)

func TestParseStylingSpans(t *testing.T) {
	doc, err := ParseStyling("*strong* _emphasis_ ~strike~ `code`")
	if err != nil || doc == nil || len(doc.Blocks) != 1 {
		t.Fatalf("doc = %#v, err = %v", doc, err)
	}
	want := []struct {
		text  string
		style Style
	}{
		{"strong", Bold},
		{" ", 0},
		{"emphasis", Italic},
		{" ", 0},
		{"strike", Strike},
		{" ", 0},
		{"code", Code},
	}
	if len(doc.Blocks[0].Spans) != len(want) {
		t.Fatalf("spans = %#v", doc.Blocks[0].Spans)
	}
	for i, expected := range want {
		got := doc.Blocks[0].Spans[i]
		if got.Text != expected.text || got.Style != expected.style {
			t.Fatalf("span %d = %#v, want %#v", i, got, expected)
		}
	}
}

func TestParseStylingFollowsXEP0393Boundaries(t *testing.T) {
	plain := []string{
		"not strong*",
		"*not strong",
		"*not *strong",
		"**",
		"***",
		"****",
	}
	for _, body := range plain {
		doc, err := ParseStyling(body)
		if err != nil {
			t.Fatalf("ParseStyling(%q): %v", body, err)
		}
		if doc != nil {
			t.Fatalf("ParseStyling(%q) styled literal text: %#v", body, doc)
		}
	}
	doc, err := ParseStyling("* plain *strong*")
	if err != nil || doc == nil {
		t.Fatalf("doc = %#v, err = %v", doc, err)
	}
	if got := PlainText(doc); got != "* plain strong" {
		t.Fatalf("plain text = %q", got)
	}
	foundBold := false
	for _, span := range doc.Blocks[0].Spans {
		if span.Text == "strong" && span.Style&Bold != 0 {
			foundBold = true
		}
	}
	if !foundBold {
		t.Fatalf("strong span not parsed: %#v", doc.Blocks[0].Spans)
	}
}

func TestParseStylingCodeIsNotRecursivelyStyled(t *testing.T) {
	doc, err := ParseStyling("This is `*literal*` code")
	if err != nil || doc == nil {
		t.Fatalf("doc=%#v err=%v", doc, err)
	}
	if len(doc.Blocks[0].Spans) != 3 {
		t.Fatalf("spans = %#v", doc.Blocks[0].Spans)
	}
	code := doc.Blocks[0].Spans[1]
	if code.Style != Code || code.Text != "*literal*" {
		t.Fatalf("code span = %#v", code)
	}
}

func TestParseStylingPreformattedLanguageAndUnclosedBlock(t *testing.T) {
	doc, err := ParseStyling("```go\nfmt.Println(1)\n```\n> quoted\n>nested")
	if err != nil || doc == nil || len(doc.Blocks) != 3 {
		t.Fatalf("doc=%#v err=%v", doc, err)
	}
	if doc.Blocks[0].Kind != CodeBlock || doc.Blocks[0].Spans[0].Text != "fmt.Println(1)" {
		t.Fatalf("code block = %#v", doc.Blocks[0])
	}
	if doc.Blocks[1].Kind != Quote || doc.Blocks[1].Spans[0].Text != "quoted" {
		t.Fatalf("quote whitespace = %#v", doc.Blocks[1])
	}
	if doc.Blocks[2].Kind != Quote || doc.Blocks[2].Spans[0].Text != "nested" {
		t.Fatalf("quote without whitespace = %#v", doc.Blocks[2])
	}

	unclosed, err := ParseStyling("before\n```\nline 1\nline 2")
	if err != nil || unclosed == nil || unclosed.Blocks[1].Kind != CodeBlock || unclosed.Blocks[1].Spans[0].Text != "line 1\nline 2" {
		t.Fatalf("unclosed code block = %#v, %v", unclosed, err)
	}
}

func TestParseStylingNestedAndBlocks(t *testing.T) {
	doc, err := ParseStyling("This is *`bold code`*.\n> quoted _line_\n> second\n```\nline 1\nline 2\n```")
	if err != nil || doc == nil {
		t.Fatalf("doc = %#v, err = %v", doc, err)
	}
	if len(doc.Blocks) != 4 {
		t.Fatalf("blocks = %#v", doc.Blocks)
	}
	if doc.Blocks[0].Spans[1].Style&(Bold|Code) != Bold|Code {
		t.Fatalf("nested bold code style = %#v", doc.Blocks[0].Spans)
	}
	if doc.Blocks[1].Kind != Quote || doc.Blocks[1].Spans[0].Text != "quoted " || doc.Blocks[1].Spans[1].Style&Italic == 0 {
		t.Fatalf("quote block = %#v", doc.Blocks[1])
	}
	if doc.Blocks[2].Kind != Quote || PlainText(&Document{Blocks: doc.Blocks[2:3]}) != "> second" {
		t.Fatalf("second quote block = %#v", doc.Blocks[2])
	}
	if doc.Blocks[3].Kind != CodeBlock || doc.Blocks[3].Spans[0].Text != "line 1\nline 2" {
		t.Fatalf("code block = %#v", doc.Blocks[3])
	}
}

func TestRenderStylingRoundTripsRepresentableFormatting(t *testing.T) {
	cases := []struct {
		html string
		body string
	}{
		{`<p><strong>Hello</strong> world</p>`, `*Hello* world`},
		{`<p>plain <em>italic</em> and <code>code</code></p>`, `plain _italic_ and ` + "`code`"},
		{`<blockquote>quoted</blockquote><p><strong>reply</strong></p>`, "> quoted\n*reply*"},
		{`<pre><code>line 1
line 2</code></pre>`, "```\nline 1\nline 2\n```"},
	}
	for _, tc := range cases {
		doc, err := Parse(tc.html)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := RenderStyling(doc)
		if !ok || got != tc.body {
			t.Fatalf("RenderStyling(%q) = %q, %v; want %q", tc.html, got, ok, tc.body)
		}
		parsed, err := ParseStyling(got)
		if err != nil || parsed == nil || !stylingEquivalent(doc, parsed) {
			t.Fatalf("round trip failed for %q: %#v, %v", tc.html, parsed, err)
		}
	}
}

func TestRenderStylingRejectsUnrepresentableFormatting(t *testing.T) {
	for _, html := range []string{
		`<p><a href="https://example.org">link</a></p>`,
		`<p><u>underline</u></p>`,
		`<p><strong>*literal*</strong></p>`,
		`<p>x<strong>y</strong></p>`,
	} {
		doc, err := Parse(html)
		if err != nil {
			t.Fatal(err)
		}
		if body, ok := RenderStyling(doc); ok {
			t.Fatalf("RenderStyling(%q) unexpectedly succeeded with %q", html, body)
		}
	}
}

func TestParseStylingBounds(t *testing.T) {
	if _, err := ParseStyling(strings.Repeat("a", MaxSourceBytes+1)); err == nil {
		t.Fatal("oversized styled body accepted")
	}
	if _, err := ParseStyling(strings.Repeat("*", 10000)); err != nil {
		t.Fatalf("many unmatched directives should remain plain: %v", err)
	}
}
