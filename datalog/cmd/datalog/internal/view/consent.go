package view

import (
	"net/url"

	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// This file renders consent diff cards (doc/features/workbench-v2.md
// design decision 5): the transcript entry a kit conversation's gated
// write blocks on, showing what the agent wants to change as a line diff
// with Approve/Deny buttons. It reuses the permission entry's CSS
// vocabulary (.permission-line, .permission-options, .permission-option)
// so a consent card and an ACP permission request read as the same kind
// of thing — a turn waiting on the human.

// DiffLine is one rendered diff row. Kind is " " (context), "-" (removed),
// "+" (added), or "..." (collapsed unchanged context marker).
type DiffLine struct {
	Kind string
	Text string
}

// ConsentOption is one Approve/Deny button on a consent card, posting the
// same /answer endpoint permission buttons use; Tab anchors a late click's
// error to the right transcript (see permissionEntry).
type ConsentOption struct {
	RequestID string
	OptionID  string
	Label     string
	Reject    bool
	Tab       string
}

func renderDiffPre(diff []DiffLine) html.Content {
	rows := make(html.Group, 0, len(diff))
	for _, ln := range diff {
		class := "diff-line"
		prefix := "  "
		switch ln.Kind {
		case "-":
			class += " del"
			prefix = "- "
		case "+":
			class += " add"
			prefix = "+ "
		case "...":
			class += " hunk"
			prefix = ""
		}
		rows = append(rows, tag.New("div."+class, html.Text(prefix+ln.Text)))
	}
	return tag.New("pre.consent-diff", rows)
}

// CollapsedDiff renders a diff inside a collapsed <details> archive so
// resolved consent cards keep an auditable record without cluttering scrollback.
func CollapsedDiff(summary string, diff []DiffLine) html.Content {
	return tag.New("details.consent-diff-archive",
		tag.New("summary", html.Text(summary)),
		renderDiffPre(diff),
	)
}

// ConsentCard renders the blocked write: the action line, optional browser
// link, line diff, and double-click-guarded Approve/Deny buttons.
func ConsentCard(action string, diff []DiffLine, options []ConsentOption) html.Content {
	return ConsentCardWithLink(action, nil, diff, options)
}

func ConsentCardWithLink(action string, link html.Content, diff []DiffLine, options []ConsentOption) html.Content {
	buttons := make(html.Group, 0, len(options))
	for _, opt := range options {
		class := "permission-option"
		if opt.Reject {
			class += " reject"
		} else {
			class += " allow"
		}
		buttons = append(buttons, tag.New("button."+class).
			Set("data-on:click", "evt.currentTarget.closest('.permission-options')?.querySelectorAll('button').forEach(b => b.disabled = true); @post('/answer?requestID="+url.QueryEscape(opt.RequestID)+
				"&optionID="+url.QueryEscape(opt.OptionID)+"&tab="+url.QueryEscape(opt.Tab)+"')").
			Add(html.Text(opt.Label)))
	}

	parts := html.Group{
		tag.New("p.permission-line",
			html.Text("agent is waiting for approval: "+action)),
	}
	if link != nil {
		parts = append(parts, link)
	}
	parts = append(parts,
		renderDiffPre(diff),
		tag.New("div.permission-options", buttons),
	)
	return parts
}
