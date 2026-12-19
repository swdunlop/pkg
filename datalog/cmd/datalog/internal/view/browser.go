package view

import (
	html "github.com/swdunlop/html-go"
	"github.com/swdunlop/html-go/tag"
)

// Browser renders the page's right half (doc/features/workbench-v2.md
// design decision 2): a read-only browser with four tabs —
// Data | Schema | Rules | Facts — selected by the client-local
// $_browserTab signal (underscore-prefixed so it never travels in POST
// signal payloads; doc/notes/datastar.md's chrome-state convention).
//
// The Schema and Rules panel contents are built by package main (phase 3's
// structural renderings read engine state) and carry their own stable ids
// (#schema-panel, #rules-panel) so publishSessionChanged can re-patch them
// after agent CRUD or an fsnotify reload without a page load. baseFacts and
// derivedFacts are likewise package main's initial #predicates-{base,derived}
// fragments (renderPredicates), so the Facts tab — loading tell included —
// is present on first paint rather than only after /events connects (see
// FactBrowser's doc comment).
func Browser(schema, rules, baseFacts, derivedFacts html.Content) html.Content {
	return tag.New("section#browser").
		Set("data-signals", `{_browserTab: 'data'}`).
		Add(
			browserTabBar(),
			browserPanel("data", DataBrowser()),
			browserPanel("schema", schema),
			browserPanel("rules", rules),
			browserPanel("facts", factsPanel(baseFacts, derivedFacts)),
		)
}

func browserTabBar() html.Content {
	return tag.New("div#browser-tabs[role=tablist][aria-label=Browser panels]",
		browserTabButton("data", "Data"),
		browserTabButton("schema", "Schema"),
		browserTabButton("rules", "Rules"),
		browserTabButton("facts", "Facts"),
	)
}

func browserTabButton(tabName, label string) html.Content {
	return tag.New("button.browser-tab[type=button][role=tab]").
		Set("id", "tab-"+tabName).
		Set("aria-controls", "browser-"+tabName).
		Set("data-tab", tabName).
		Set("data-on:click", "$_browserTab = '"+tabName+"'").
		Set("data-class:active", "$_browserTab === '"+tabName+"'").
		Set("data-attr:aria-selected", "$_browserTab === '"+tabName+"' ? 'true' : 'false'").
		Add(html.Text(label))
}

func browserPanel(tabName string, content html.Content) html.Content {
	return tag.New("div.browser-panel[role=tabpanel]").
		Set("id", "browser-"+tabName).
		Set("aria-labelledby", "tab-"+tabName).
		Set("data-show", "$_browserTab === '"+tabName+"'").
		Add(content)
}

// factsPanel is the Facts tab: a quick filter bar, the why? output surface,
// and the Base and Derived Fact Browser panes.
func factsPanel(baseFacts, derivedFacts html.Content) html.Content {
	filterBar := tag.New("div.facts-filter-bar",
		tag.New("input#facts-filter[type=search][placeholder=Filter predicates…][aria-label=Filter predicates]"),
		tag.New("label.facts-hide-empty",
			tag.New("input#facts-hide-empty[type=checkbox]"),
			html.Text(" Hide empty"),
		),
	)
	return html.Group{
		filterBar,
		tag.New("div#why-output"),
		FactBrowser("base", "Base Facts", baseFacts),
		FactBrowser("derived", "Derived Facts", derivedFacts),
	}
}

// WhyOutput renders the #why-output fragment the Facts tab's why? buttons
// patch (fact_browser.go's handleWhy): a WhyTree (why_tree.go's structural
// derivation rendering) on success, wrapped with a close control. When content
// is nil, an empty #why-output is emitted (hidden via `#why-output:empty`).
func WhyOutput(content html.Content) html.Content {
	if content == nil {
		return tag.New("div#why-output")
	}
	return tag.New("div#why-output").Add(
		tag.New("div.why-toolbar",
			tag.New("button.why-toggle-all[type=button][data-toggle-details=#why-output]", html.Text("Collapse all")),
			tag.New("button.why-close[type=button][title=Close explanation][aria-label=Close explanation]").
				Set("onclick", "document.getElementById('why-output').replaceChildren()").
				Add(html.Text("✕")),
		),
		content,
	)
}

// WhyError is the failed why? rendering.
func WhyError(msg string) html.Content {
	return tag.New("ul.errors", tag.New("li", html.Text(msg)))
}
