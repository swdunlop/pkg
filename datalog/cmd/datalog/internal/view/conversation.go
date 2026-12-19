package view

import (
	"encoding/json"

	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// This file renders the page's left half (doc/features/workbench-v2.md
// design decision 2): a narrow conversation rail beside the active
// conversation's transcript and composer.
//
// Signal vocabulary (page-wide, declared here since the composer is the one
// writer and every face of the turn state reads them):
//
//   - $busy — the page-wide busy mutex serve.go's publishBusy fans out
//     ("agent" while any conversation's turn runs; "run"/"apply" etc. for
//     other long jobs).
//   - $busyConv / $busyConvName — WHICH conversation owns the running turn
//     (id and display name), published beside $busy by the send handler.
//     The composer of the running conversation shows its activity line and
//     a Stop face; every OTHER conversation's composer disables with a
//     "turn running in <name>" note (design decision 6's global one-turn
//     gate, made visible).
//   - $prompt — the composer's textarea binding.

// RailItem is one conversation in the rail, newest-first (design decision
// 2: mode badge, auto-derived title, delete with confirm).
type RailItem struct {
	ID     string
	Title  string // session name, first-message fallback, or "untitled"
	Mode   string // "query" | "rules" | "facts"
	Active bool
}

// ConversationPane renders the left half: the rail beside the active
// conversation's transcript and composer. transcript and composer may be
// the EmptyState pair when no conversation is selected.
func ConversationPane(rail, transcript, composer html.Content) html.Content {
	return ConversationPaneWithHeader(rail, nil, transcript, composer)
}

// ConversationPaneWithHeader renders the left half with an optional active-
// conversation header bar above the transcript (title, mode badge, and subtle
// ? / ! syntax hint so solo querying is discoverable even when the rail is
// collapsed).
func ConversationPaneWithHeader(rail, header, transcript, composer html.Content) html.Content {
	return ConversationPaneWithPrompt(rail, header, transcript, composer, "")
}

// ConversationPaneWithPrompt is [ConversationPaneWithHeader] with an optional
// initial value pre-filled into the $prompt Datastar signal (used by /?q=...
// deep links without auto-submitting).
func ConversationPaneWithPrompt(rail, header, transcript, composer html.Content, initialPrompt string) html.Content {
	main := tag.New("div#conv-main")
	if header != nil {
		main = main.Add(header)
	}
	main = main.Add(
		transcript,
		tag.New("button#scroll-latest[type=button][hidden]", html.Text("↓ Latest")),
		composer,
	)
	signals := `{prompt: ''}`
	if initialPrompt != "" {
		if raw, err := json.Marshal(struct {
			Prompt string `json:"prompt"`
		}{Prompt: initialPrompt}); err == nil {
			signals = string(raw)
		}
	}
	return tag.New("section#conversations").
		Set("data-signals", signals).
		Add(rail, main)
}

// ConversationHeader renders the slim active-conversation header inside
// #conv-main: conversation title, mode badge, and a subtle command hint.
func ConversationHeader(convID, title, mode string) html.Content {
	if title == "" {
		title = "untitled"
	}
	return tag.New("div.conv-header").
		Set("data-conv-id", convID).
		Add(
			tag.New("span.conv-header-title", html.Text(title)),
			tag.New("span.badge.mode-"+mode, html.Text(mode)),
		)
}

// Rail renders the conversation rail: the New Conversation control (an
// inline mode picker — one plain form, three submit buttons, since
// creating a conversation is a real navigation to /c/{id}, not a Datastar
// patch; doc/notes/datastar.md §7) above the conversation list.
func Rail(items []RailItem) html.Content {
	return tag.New("nav#conv-rail",
		tag.New("form#conv-new[method=post][action=/conversations]",
			tag.New("span.conv-new-label", html.Text("New conversation")),
			tag.New("div.conv-new-modes",
				newConvButton("query", "Query"),
				newConvButton("rules", "Rules"),
				newConvButton("facts", "Facts"),
			),
		),
		tag.New("ul#conv-list", html.Map(items, railItem)),
	)
}

// newConvButton is one mode's submit button in the New Conversation form;
// the button itself carries the mode (name=mode value=<mode>), so the form
// needs no hidden input and no JS.
func newConvButton(mode, label string) html.Content {
	return tag.New("button.conv-new-mode").
		Set("name", "mode").
		Set("value", mode).
		Add(html.Text(label))
}

func railItem(it RailItem) html.Content {
	li := tag.New("li.conv-item").Set("data-conv-id", it.ID)
	if it.Active {
		li = li.Class("active")
	}
	title := it.Title
	if title == "" {
		title = "untitled"
	}
	confirmMsg := "Delete conversation '" + jsSingleQuoteEscape(title) + "'?"
	del := tag.New("form.conv-delete[method=post]").
		Set("action", "/c/"+it.ID+"/delete").
		Set("onsubmit", "return confirm('"+confirmMsg+"')").
		Add(tag.New("button[title=Delete conversation]").
			Set("aria-label", "Delete conversation "+title).
			Add(html.Text("✕")))
	link := tag.New("a.conv-link").Set("href", "/c/"+it.ID)
	if it.Active {
		link = link.Set("aria-current", "page")
	}
	return li.Add(
		link.Add(
			tag.New("span.conv-title", html.Text(title)),
			tag.New("span.badge.mode-"+it.Mode, html.Text(it.Mode)),
		),
		del,
	)
}

func Transcript(convID string, history ...html.Content) html.Content {
	return tag.New("div.transcript[role=log][aria-live=polite]").Set("id", logID(convID)).Add(history...)
}

// logID/LogSelector name one conversation's transcript log element —
// shared with console.go's consoleAppend so the append target and the
// rendered div always agree.
func logID(convID string) string   { return "log-" + convID }
func LogSelector(id string) string { return "#log-" + id }

// EmptyState renders the transcript area when no conversation is selected:
// a hint pointing at the rail's mode picker.
func EmptyState() html.Content {
	return tag.New("div.transcript.empty#conv-empty",
		tag.New("p.text-light", html.Text("No conversation selected — start one from the rail: Query to investigate (or run local ? queries without an agent), Rules to author rules, Facts to map JSONL into facts.")),
	)
}

// Composer renders the active conversation's input with the default
// agent-enabled placeholder (kept for tests).
func Composer(convID string) html.Content {
	return ComposerFor(convID, "", true)
}

// ComposerFor renders the active conversation's input with a mode- and
// agent-aware placeholder so solo users immediately see `?` / `!` syntax.
func ComposerFor(convID, mode string, hasAgent bool) html.Content {
	return ComposerWithPrompt(convID, mode, hasAgent, "")
}

// ComposerWithPrompt is [ComposerFor] with an optional initial prompt text
// pre-filled into the textarea (matching the $prompt Datastar signal).
func ComposerWithPrompt(convID, mode string, hasAgent bool, initialPrompt string) html.Content {
	own := "($busy === 'agent' || $busy === 'query') && $busyConv === '" + convID + "'"
	placeholder := "Ask the agent or type ? predicate(X, Y)?…"
	switch {
	case !hasAgent && mode == "facts":
		placeholder = "? query or ! expr against selected Data row (no agent configured)"
	case !hasAgent:
		placeholder = "? predicate(X, Y)? to query (no agent configured)"
	case mode == "facts":
		placeholder = "Ask the agent, ? query, or ! expr against selected Data row…"
	}
	ta := tag.New("textarea#prompt[rows=2]").
		Set("placeholder", placeholder).
		Set("aria-label", "Prompt or Datalog query").
		Set("data-conv-id", convID).
		Set("spellcheck", "false").
		Set("data-bind:prompt").
		Set("data-on:keydown", "evt.key === 'Enter' && !evt.shiftKey && !evt.isComposing && (evt.preventDefault(), !$busy && @post('/c/"+convID+"/send'))")
	if initialPrompt != "" {
		ta = ta.Add(html.Text(initialPrompt))
	}
	return tag.New("div#composer",
		activityLine(convID),
		turnElsewhereNote(convID),
		tag.New("div.prompt-box",
			ta,
			tag.New("button#send").
				Set("data-attr:disabled", "Boolean($busy) && !("+own+")").
				Set("data-attr:title", own+" ? 'stop the running job' : 'send'").
				Set("data-attr:aria-label", own+" ? 'Stop running job' : 'Send'").
				Set("data-text", own+" ? '■' : '↑'").
				Set("data-on:click", own+" ? @post('/cancel') : @post('/c/"+convID+"/send')").
				Add(html.Text("↑")),
		),
	)
}

// activityLine is the turn-level activity indicator, pinned between the
// transcript and the composer while THIS conversation's turn or ? query runs.
// When a consent card or permission prompt is waiting for the operator's click,
// it switches from "agent turn running…" to "waiting for your approval…" so an
// off-screen prompt cannot masquerade as a stuck LLM.
func activityLine(convID string) html.Content {
	own := "($busy === 'agent' || $busy === 'query') && $busyConv === '" + convID + "'"
	awaiting := "$awaitingApproval && $awaitingConv === '" + convID + "'"
	return tag.New("div.agent-activity").
		Set("data-show", own).
		Set("data-class:awaiting", awaiting).
		Set("aria-busy", "true").
		Set("data-spinner", "small").
		Set("data-text", awaiting+" ? 'waiting for your approval…' : ($busy === 'query' ? 'running query…' : 'agent turn running…')").
		Add(html.Text("agent turn running…"))
}

// turnElsewhereNote renders the global one-turn gate's visible face
// (design decision 6: "the composer disabled with a 'turn running in
// <conversation>' note"): shown when a turn runs in a DIFFERENT
// conversation than this composer's, escalating to an approval notice if that
// conversation is waiting for consent.
func turnElsewhereNote(convID string) html.Content {
	elsewhere := "($busy === 'agent' || $busy === 'query') && $busyConv !== '" + convID + "'"
	awaitingElsewhere := "$awaitingApproval && $awaitingConv !== '" + convID + "'"
	return tag.New("p.turn-elsewhere.text-light").
		Set("data-show", elsewhere).
		Set("data-text", "("+awaitingElsewhere+" ? 'waiting for your approval in ' : 'turn running in ') + ($busyConvName || 'another conversation')")
}
