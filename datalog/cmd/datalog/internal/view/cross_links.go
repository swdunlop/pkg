package view

import (
	"fmt"

	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// This file is the one place cross-links into the browser are built
// (doc/features/workbench-v2.md phase 4, design decision 2: "the
// conversation is the index into the browser"). Every surface that names a
// predicate or a rule group — the Schema and Rules tabs, the why? tree,
// transcript query results and CRUD tool entries — renders its link through
// FactsLink or RulesLink, so navigation behavior can never drift between
// surfaces. Names spliced into the click expressions are datalog
// identifiers ([a-zA-Z0-9_]), the same splice-safety argument WhyButton's
// doc comment makes.

// FactsLink renders a predicate/arity as a deep link into the Facts tab:
// the click flips the client-local $_browserTab, loads the predicate's
// first facts page into its (always-present) container, and scrolls that
// container into view. The scroll runs before the fragment lands — the
// empty container already sits at the predicate's row, so the viewport is
// right even while the page loads. A predicate absent from the current
// evaluation simply has no container; the patch and scroll are then no-ops
// and the reader still lands on the Facts tab.
func FactsLink(name string, arity int, label string) html.Content {
	return tag.New("a.pred-link[href=#][role=button]").
		Set("data-on:click__prevent", fmt.Sprintf(
			"$_browserTab = 'facts'; @get('/facts/%s/%d'); requestAnimationFrame(() => document.getElementById('%s')?.scrollIntoView({block: 'nearest'}))",
			name, arity, factsContainerID(name, arity))).
		Add(html.Text(label))
}

// RulesLink renders a rule group as a deep link into the Rules tab: the
// click flips $_browserTab and loads the group's detail pane.
func RulesLink(head string, arity int, label string) html.Content {
	return tag.New("a.pred-link[href=#][role=button]").
		Set("data-on:click__prevent", fmt.Sprintf(
			"$_browserTab = 'rules'; @get('/rules/%s/%d')", head, arity)).
		Add(html.Text(label))
}

// SchemaLink renders a link that flips to the Schema tab.
func SchemaLink(label string) html.Content {
	return tag.New("a.pred-link[href=#][role=button]").
		Set("data-on:click__prevent", "$_browserTab = 'schema'").
		Add(html.Text(label))
}

// DataFileLink renders a source filename as a deep link into the Data tab,
// selecting and loading that file's first chunk.
func DataFileLink(file string) html.Content {
	return tag.New("a.pred-link[href=#][role=button]").
		Set("data-on:click__prevent", fmt.Sprintf(
			"$_browserTab = 'data'; $dataFile = '%s'; @get('/data/%s?filter=' + encodeURIComponent($_dataFilter || ''))",
			jsSingleQuoteEscape(file), pathEscape(file))).
		Add(html.Text(file))
}

func jsSingleQuoteEscape(s string) string {
	var b []byte
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '\'':
			b = append(b, '\\', s[i])
		default:
			b = append(b, s[i])
		}
	}
	return string(b)
}
