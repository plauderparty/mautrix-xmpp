package connector

import (
	"strings"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
)

// decisionNoticeContent renders the connector's Markdown copy into a Matrix
// notice with an HTML body. Raw HTML is disabled so interpolated values can
// never become markup. Values that come from a contact must still be wrapped
// with markdownCode before they reach a template.
func decisionNoticeContent(body string) *event.MessageEventContent {
	content := format.RenderMarkdown(body, true, false)
	content.MsgType = event.MsgNotice
	return &content
}

// markdownCode formats an arbitrary value as an inline code span. The fence is
// longer than any backtick run in the value, and line breaks are collapsed so
// contact-controlled labels cannot escape the span or alter the surrounding
// message structure.
func markdownCode(value string) string {
	value = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ", "\t", " ").Replace(value)
	if value == "" {
		value = " "
	}
	longest := 0
	run := 0
	for _, r := range value {
		if r == '`' {
			run++
			if run > longest {
				longest = run
			}
			continue
		}
		run = 0
	}
	fence := strings.Repeat("`", longest+1)
	return fence + " " + value + " " + fence
}
