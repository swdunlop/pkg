package view

import (
	"strings"
	"testing"

	html "github.com/swdunlop/html-go"
)

func TestRenderMarkdown_StructuresAndXSSSafety(t *testing.T) {
	input := strings.Join([]string{
		"# Findings",
		"",
		"See **host1** and `proc(1)` with *emphasis* and [docs](https://example.com) plus [bad](javascript:alert(1)).",
		"",
		"- item one",
		"- <script>alert(1)</script>",
		"",
		"| Host | Score |",
		"| --- | --- |",
		"| ws01 | 95 |",
		"",
		"```datalog",
		"risk(H) :- alert(H).",
		"```",
	}, "\n")

	out := string(html.Append(nil, RenderMarkdown(input)))

	for _, want := range []string{
		"<h3 class='md-heading'>Findings</h3>",
		"<strong>host1</strong>",
		"<code>proc(1)</code>",
		"<em>emphasis</em>",
		"href='https://example.com'",
		"<table class='md-table'>",
		"<td>ws01</td>",
		"class='dl-pred'",
		"copy-code",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in rendered markdown:\n%s", want, out)
		}
	}

	if strings.Contains(out, "<script>") {
		t.Fatalf("raw HTML script tag leaked unescaped:\n%s", out)
	}
	if strings.Contains(out, "javascript:") && strings.Contains(out, "href='javascript:") {
		t.Fatalf("javascript: URL must not be rendered as an anchor href:\n%s", out)
	}
}
