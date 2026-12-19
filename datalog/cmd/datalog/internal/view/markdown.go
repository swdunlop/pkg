package view

import (
	"strings"

	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// RenderMarkdown converts common LLM Markdown (fenced code blocks with Datalog
// highlighting, pipe tables, headings, lists, blockquotes, bold/italic/code,
// and http(s) links) into safe html.Content. All text passes through html.Text
// so raw HTML in model output is never interpreted.
func RenderMarkdown(src string) html.Content {
	lines := strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n")
	var blocks []html.Content

	for i := 0; i < len(lines); {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			i++
			continue
		}

		// Fenced code block: ```lang
		if strings.HasPrefix(trimmed, "```") {
			lang := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(trimmed, "```")))
			i++
			var codeLines []string
			for i < len(lines) && !strings.HasPrefix(strings.TrimSpace(lines[i]), "```") {
				codeLines = append(codeLines, lines[i])
				i++
			}
			if i < len(lines) {
				i++ // consume closing fence
			}
			codeText := strings.Join(codeLines, "\n")
			var body html.Content
			if lang == "datalog" || lang == "dl" {
				body = HighlightDatalog(codeText)
			} else {
				body = html.Text(codeText)
			}
			blocks = append(blocks, tag.New("div.md-code-wrap",
				tag.New("button.copy-code[type=button][title=Copy code]", html.Text("Copy")),
				tag.New("pre.md-code", tag.New("code", body)),
			))
			continue
		}

		// ATX headings (# .. ####)
		if level, rest, ok := parseHeading(trimmed); ok {
			tagName := "h4"
			switch level {
			case 1:
				tagName = "h3"
			case 2:
				tagName = "h4"
			case 3:
				tagName = "h5"
			default:
				tagName = "h6"
			}
			blocks = append(blocks, tag.New(tagName+".md-heading", renderInline(rest)...))
			i++
			continue
		}

		// Pipe table: header row + separator row (|---|---|)
		if strings.Contains(trimmed, "|") && i+1 < len(lines) && isTableSeparator(lines[i+1]) {
			headers := splitTableRow(trimmed)
			i += 2
			var rows [][]string
			for i < len(lines) {
				rowLine := strings.TrimSpace(lines[i])
				if rowLine == "" || !strings.Contains(rowLine, "|") {
					break
				}
				rows = append(rows, splitTableRow(rowLine))
				i++
			}
			thCells := make([]html.Content, len(headers))
			for j, h := range headers {
				thCells[j] = tag.New("th", renderInline(h)...)
			}
			trRows := make([]html.Content, len(rows))
			for rIdx, row := range rows {
				cells := make([]html.Content, len(headers))
				for cIdx := range headers {
					val := ""
					if cIdx < len(row) {
						val = row[cIdx]
					}
					cells[cIdx] = tag.New("td", renderInline(val)...)
				}
				trRows[rIdx] = tag.New("tr", cells...)
			}
			blocks = append(blocks, tag.New("table.md-table",
				tag.New("thead", tag.New("tr", thCells...)),
				tag.New("tbody", trRows...),
			))
			continue
		}

		// Blockquote (> ...)
		if strings.HasPrefix(trimmed, ">") {
			var qLines []string
			for i < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[i]), ">") {
				q := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(lines[i]), ">"))
				qLines = append(qLines, q)
				i++
			}
			blocks = append(blocks, tag.New("blockquote.md-quote", renderInline(strings.Join(qLines, "\n"))...))
			continue
		}

		// Unordered list (- item or * item)
		if isUnorderedItem(trimmed) {
			var items []html.Content
			for i < len(lines) && isUnorderedItem(strings.TrimSpace(lines[i])) {
				itemText := strings.TrimSpace(strings.TrimSpace(lines[i])[2:])
				items = append(items, tag.New("li", renderInline(itemText)...))
				i++
			}
			blocks = append(blocks, tag.New("ul.md-list", items...))
			continue
		}

		// Ordered list (1. item)
		if rest, ok := trimOrderedPrefix(trimmed); ok {
			var items []html.Content
			items = append(items, tag.New("li", renderInline(rest)...))
			i++
			for i < len(lines) {
				if nextRest, ok := trimOrderedPrefix(strings.TrimSpace(lines[i])); ok {
					items = append(items, tag.New("li", renderInline(nextRest)...))
					i++
					continue
				}
				break
			}
			blocks = append(blocks, tag.New("ol.md-list", items...))
			continue
		}

		// Paragraph: collect contiguous non-special lines.
		var para []string
		for i < len(lines) {
			cur := strings.TrimSpace(lines[i])
			if cur == "" || strings.HasPrefix(cur, "```") || strings.HasPrefix(cur, ">") ||
				isUnorderedItem(cur) {
				break
			}
			if _, _, ok := parseHeading(cur); ok {
				break
			}
			if _, ok := trimOrderedPrefix(cur); ok {
				break
			}
			if strings.Contains(cur, "|") && i+1 < len(lines) && isTableSeparator(lines[i+1]) {
				break
			}
			para = append(para, lines[i])
			i++
		}
		blocks = append(blocks, tag.New("p.md-p", renderInlineLines(para)...))
	}

	if len(blocks) == 0 {
		return html.Text(src)
	}
	return tag.New("div.md", blocks...)
}

func parseHeading(s string) (int, string, bool) {
	level := 0
	for level < len(s) && level < 6 && s[level] == '#' {
		level++
	}
	if level == 0 || level >= len(s) || s[level] != ' ' {
		return 0, "", false
	}
	return level, strings.TrimSpace(s[level+1:]), true
}

func isUnorderedItem(s string) bool {
	return (strings.HasPrefix(s, "- ") || strings.HasPrefix(s, "* ")) && len(s) > 2
}

func trimOrderedPrefix(s string) (string, bool) {
	j := 0
	for j < len(s) && s[j] >= '0' && s[j] <= '9' {
		j++
	}
	if j == 0 || j+1 >= len(s) || s[j] != '.' || s[j+1] != ' ' {
		return "", false
	}
	return strings.TrimSpace(s[j+2:]), true
}

func isTableSeparator(s string) bool {
	s = strings.TrimSpace(s)
	if !strings.Contains(s, "-") || !strings.Contains(s, "|") {
		return false
	}
	for _, r := range s {
		if r != '|' && r != '-' && r != ':' && r != ' ' && r != '\t' {
			return false
		}
	}
	return true
}

func splitTableRow(s string) []string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "|")
	s = strings.TrimSuffix(s, "|")
	parts := strings.Split(s, "|")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func renderInlineLines(lines []string) []html.Content {
	var out []html.Content
	for i, l := range lines {
		if i > 0 {
			out = append(out, tag.New("br"))
		}
		out = append(out, renderInline(l)...)
	}
	return out
}

func renderInline(s string) []html.Content {
	var out []html.Content
	var plain strings.Builder
	flush := func() {
		if plain.Len() > 0 {
			out = append(out, html.Text(plain.String()))
			plain.Reset()
		}
	}

	for i := 0; i < len(s); {
		// Inline code: `...`
		if s[i] == '`' {
			if end := strings.IndexByte(s[i+1:], '`'); end >= 0 {
				flush()
				out = append(out, tag.New("code", html.Text(s[i+1:i+1+end])))
				i += end + 2
				continue
			}
		}
		// Bold: **...**
		if i+1 < len(s) && s[i] == '*' && s[i+1] == '*' {
			if end := strings.Index(s[i+2:], "**"); end > 0 {
				flush()
				out = append(out, tag.New("strong", renderInline(s[i+2:i+2+end])...))
				i += end + 4
				continue
			}
		}
		// Italic: *...*
		if s[i] == '*' && (i+1 >= len(s) || s[i+1] != ' ') {
			if end := strings.IndexByte(s[i+1:], '*'); end > 0 && s[i+end] != ' ' {
				flush()
				out = append(out, tag.New("em", renderInline(s[i+1:i+1+end])...))
				i += end + 2
				continue
			}
		}
		// Link: [label](https://...)
		if s[i] == '[' {
			if closeBracket := strings.IndexByte(s[i+1:], ']'); closeBracket > 0 {
				after := i + 1 + closeBracket + 1
				if after < len(s) && s[after] == '(' {
					if closeParen := strings.IndexByte(s[after+1:], ')'); closeParen > 0 {
						label := s[i+1 : i+1+closeBracket]
						href := strings.TrimSpace(s[after+1 : after+1+closeParen])
						if strings.HasPrefix(href, "http://") || strings.HasPrefix(href, "https://") {
							flush()
							out = append(out, tag.New("a[target=_blank][rel=noopener noreferrer]").
								Set("href", href).
								Add(html.Text(label)))
							i = after + 1 + closeParen + 1
							continue
						}
					}
				}
			}
		}
		plain.WriteByte(s[i])
		i++
	}
	flush()
	return out
}
