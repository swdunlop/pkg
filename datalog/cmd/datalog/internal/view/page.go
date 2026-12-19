package view

import (
	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// Page is the full-page shell for the workbench — doctype, head, and a
// two-half body (doc/features/workbench-v2.md design decision 2:
// conversations left, browser right), implementing html.Content per
// doc/notes/datastar.md Appendix A.8's layout-as-struct idiom. Fragment
// responses (the SSE action/subscription endpoints) never construct a
// Page; they emit fragment-scoped html.Content directly.
type Page struct {
	Title string

	// Header is the optional compact top bar (workspace summary, persistent
	// reload/load status, global Stop button for non-agent jobs, SSE health).
	Header html.Content

	// Left is the conversation half (ConversationPane): rail, transcript,
	// composer. Right is the read-only browser half (Browser): the
	// Data | Schema | Rules | Facts tab set.
	Left  html.Content
	Right html.Content
}

// HeaderInfo carries the static workspace context rendered in WorkbenchHeader.
type HeaderInfo struct {
	Workspace string // short label for -c / --rules / -d
	Agent     string // e.g. "kit: claude-..." / "acp" / "solo (no agent)"
	Watching  string // e.g. "watching disk" / "read-only rules" / ""
}

// WorkbenchHeader renders the slim top status bar shared across both halves:
// workspace identity, live reload/load status (#workbench-status), global Stop
// control for non-agent jobs ($busy in load/reload/query), and SSE disconnect
// badge (#sse-status).
func WorkbenchHeader(info HeaderInfo, status html.Content) html.Content {
	meta := tag.New("div.wb-meta",
		tag.New("button#rail-toggle[type=button][title=Toggle conversations rail][aria-label=Toggle conversations rail]", html.Text("☰")),
		tag.New("strong.wb-brand", html.Text("Datalog")),
	)
	if info.Workspace != "" {
		meta = meta.Add(tag.New("span.wb-workspace", html.Text(info.Workspace)))
	}
	if info.Agent != "" {
		meta = meta.Add(tag.New("span.wb-badge", html.Text(info.Agent)))
	}
	if info.Watching != "" {
		meta = meta.Add(tag.New("span.wb-watch", html.Text(info.Watching)))
	}

	// Non-agent jobs (load, reload, query) expose a global Stop control here so
	// runaway startup loads, vim reloads, or ? queries can always be cancelled.
	jobCtrl := tag.New("div#job-control").
		Set("data-show", "$busy && $busy !== 'agent'").
		Add(
			tag.New("span.wb-job-label").
				Set("aria-busy", "true").
				Set("data-spinner", "small").
				Set("data-text", "$busy === 'load' ? 'loading…' : $busy === 'reload' ? 're-evaluating…' : $busy === 'query' ? 'running query…' : $busy"),
			tag.New("button#job-stop[type=button][title=Stop running job]").
				Set("data-on:click", "@post('/cancel')").
				Add(html.Text("Stop")),
		)

	sseBadge := tag.New("span#sse-status[hidden][role=status]")

	return tag.New("header#workbench-bar",
		meta,
		tag.New("div.wb-status-group", status, jobCtrl, sseBadge),
	)
}

// WorkbenchStatus renders the #workbench-status fragment inside WorkbenchHeader
// (and pushed over SSE on startup load completion or fsnotify reloads).
// level is "", "info", "warn", or "error".
func WorkbenchStatus(msg, level string) html.Content {
	el := tag.New("div#workbench-status[role=status][aria-live=polite]")
	if level != "" {
		el = el.Class(level)
	}
	if msg != "" {
		el = el.Add(html.Text(msg))
	}
	return el
}

// emptyCSS hides the shared error/status/toast divs when they render with
// no content. Rendered with NO whitespace between the divs' open/close tags
// at the call site (see tags.go's ErrorList/StatusDiv) — the :empty
// pseudo-class is whitespace-sensitive, so a stray newline or space between
// tags defeats the rule (doc/notes/datastar.md §3).
const emptyCSS = `#toast:empty,#workbench-status:empty,.errors:empty,.status:empty,#why-output:empty{display:none}`

func (p Page) AppendHTML(buf []byte) []byte {
	buf = append(buf, "<!doctype html>\n"...)
	doc := tag.New("html[lang=en]",
		head(p),
		body(p),
	)
	return doc.AppendHTML(buf)
}

func head(p Page) html.Content {
	title := p.Title
	if title == "" {
		title = "Datalog Workbench"
	}
	return tag.New("head",
		tag.New("meta[charset=utf-8]"),
		tag.New("meta[name=viewport][content=width=device-width, initial-scale=1]"),
		tag.New("link[rel=icon]").Set("href", "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect width='16' height='16' rx='3' fill='%232e3440'/%3E%3Ctext x='8' y='12' text-anchor='middle' font-family='monospace' font-size='11' fill='%2388c0d0'%3E%3F%3C/text%3E%3C/svg%3E"),
		tag.New("title", html.Text(title)),
		oatTag,
		workbenchTag,
		tag.New("style", html.HTML(emptyCSS)),
		datastarTag,
		workbenchJSTag,
	)
}

func body(p Page) html.Content {
	b := tag.New("body").
		Set("data-signals", `{busy: '', busyConv: '', busyConvName: '', awaitingApproval: false, awaitingConv: ''}`).
		Add(
			tag.New("div#toast"),
			// The page's one long-lived /events subscription
			// (doc/notes/datastar.md §8) is page-scoped: predicate lists, busy
			// signals, transcript appends, and rail refreshes all ride this one
			// connection regardless of which half they morph.
			tag.New("div#events-sub").Set("data-init", "@get('/events', {openWhenHidden: true, requestCancellation: 'disabled'})"),
		)
	if p.Header != nil {
		b = b.Add(p.Header)
	}
	return b.Add(tag.New("main#workbench",
		p.Left,
		tag.New("div#workbench-splitter[role=separator][aria-orientation=vertical][title=Drag to resize panes]"),
		p.Right,
	))
}

// Toast renders the #toast fragment: a system-level surface per
// doc/notes/datastar.md §4 (toast vs in-form errors) — used for conditions
// that aren't the user's fault to fix in a form. isError adds an "error"
// class so the two states can be styled differently; rendered with no
// whitespace between the outer div's tags so page.go's `#toast:empty` CSS
// rule still applies once a subsequent empty Toast (if ever needed) clears
// it.
func Toast(msg string, isError bool) html.Content {
	t := tag.New("div#toast")
	if isError {
		t = t.Class("error")
	}
	return t.Add(html.Text(msg))
}

var (
	// oatTag links the self-hosted oat.css base (view.OatCSS, served by
	// serve.go's GET /oat.css handler).
	oatTag = tag.New("link[rel=stylesheet][href=/oat.css]")

	// workbenchTag links the workbench's chrome layer (view.WorkbenchCSS),
	// linked AFTER oat so its unlayered rules also win the source-order
	// tiebreak against any of oat's own unlayered rules.
	workbenchTag = tag.New("link[rel=stylesheet][href=/workbench.css]")

	// datastarTag loads the self-hosted Datastar bundle served by serve.go's
	// GET /datastar.js handler so the workbench runs without internet access.
	datastarTag = tag.New("script[type=module][src=/datastar.js]")

	// workbenchJSTag loads the small vanilla-JS helper bundle (transcript
	// auto-scroll and SSE disconnect visibility).
	workbenchJSTag = tag.New("script[defer][src=/workbench.js]")
)
