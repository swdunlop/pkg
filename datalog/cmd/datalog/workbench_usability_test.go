package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	html "github.com/swdunlop/html-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/cmd/datalog/internal/view"
)

func TestWave1_PerKindBusyDoesNotClobberAgent(t *testing.T) {
	wb, closeFn, err := newWorkbench(t.TempDir(), "", nil, "", "", agentConfig{}, 0, 5*time.Second, true)
	if err != nil {
		t.Fatalf("newWorkbench: %v", err)
	}
	defer closeFn()

	wb.startBusy("agent", "conv-1", "Investigation")
	wb.startBusy(reloadJobKey, "", "")
	if key, cid, _ := wb.currentBusy(); key != "agent" || cid != "conv-1" {
		t.Fatalf("reload should not overshadow agent; got key=%q cid=%q", key, cid)
	}

	wb.endBusy(reloadJobKey)
	if key, cid, _ := wb.currentBusy(); key != "agent" || cid != "conv-1" {
		t.Fatalf("ending reload clobbered agent busy state; got key=%q cid=%q", key, cid)
	}

	wb.endBusy("agent")
	if key, _, _ := wb.currentBusy(); key != "" {
		t.Fatalf("expected idle after ending agent, got key=%q", key)
	}
}

func TestWave1_SoloQueryConversationPersistsAndAutoTitles(t *testing.T) {
	dir := t.TempDir()
	rulesDir := filepath.Join(dir, "rules")
	if err := os.MkdirAll(rulesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rulesDir, "edge_2.dl"), []byte("edge(\"a\", \"b\").\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	wb, closeFn, err := newWorkbench(dir, "", nil, rulesDir, "", agentConfig{}, 0, 5*time.Second, true)
	if err != nil {
		t.Fatalf("newWorkbench: %v", err)
	}
	defer closeFn()

	info, err := wb.conversations.Create(conversationMode("query"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	wb.runComposerCommand(info.ID, conversationMode("query"), "query", "edge(X, Y)?")

	// Auto-title should name the solo query conversation.
	updated, err := wb.conversations.Get(info.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !strings.Contains(updated.Name, "edge(X, Y)") {
		t.Fatalf("expected solo conversation to auto-title from ? query, got %q", updated.Name)
	}

	// Simulate server restart by clearing in-memory consoleLog and reseeding.
	wb.console.Clear(info.ID)
	wb.seedTranscript(updated)
	entries := wb.console.Render(info.ID)
	if len(entries) == 0 {
		t.Fatalf("expected solo ? query conversation to rehydrate after restart (MessageCount=%d)", updated.MessageCount)
	}
	rendered := string(html.Append(nil, html.Group(entries)))
	if !strings.Contains(rendered, "edge(X, Y)") || !strings.Contains(rendered, "<table>") {
		t.Fatalf("expected rehydrated query table, got:\n%s", rendered)
	}
}

func TestWave1_LatticeInRuleStoreAndRuleGroupUsesFilter(t *testing.T) {
	dir := t.TempDir()
	rulesDir := filepath.Join(dir, "rules")
	if err := os.MkdirAll(rulesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Base facts + lattice predicate with comparison and builtin in body.
	if err := os.WriteFile(filepath.Join(rulesDir, "edge_3.dl"), []byte("edge(\"a\", \"b\", 5).\nedge(\"b\", \"c\", 3).\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	distRule := ".lattice dist(node, min(cost)).\ndist(X, D) :- edge(\"a\", X, D), D > 0, @starts_with(X, \"b\").\ndist(Y, D2) :- dist(X, D1), edge(X, Y, W), D2 is D1 + W.\n"
	if err := os.WriteFile(filepath.Join(rulesDir, "dist_2.dl"), []byte(distRule), 0o644); err != nil {
		t.Fatal(err)
	}

	wb, closeFn, err := newWorkbench(dir, "", nil, rulesDir, "", agentConfig{}, 0, 5*time.Second, true)
	if err != nil {
		t.Fatalf("newWorkbench: %v", err)
	}
	defer closeFn()

	wb.h.mu.Lock()
	g := wb.h.rules.Groups[groupKey{Head: "dist", Arity: 2}]
	if g == nil || len(g.Lattices) != 1 {
		wb.h.mu.Unlock()
		t.Fatalf("expected dist/2 group to retain 1 LatticeDecl, got %+v", g)
	}
	uses := wb.ruleGroupUses(g)
	wb.h.mu.Unlock()

	for _, u := range uses {
		if u.Head == ">" || u.Head == "is" || strings.HasPrefix(u.Head, "@") {
			t.Fatalf("ruleGroupUses leaked non-predicate atom %s/%d", u.Head, u.Arity)
		}
	}

	// GET /rules/dist/2 should show the .lattice directive and lattice badge.
	req := httptest.NewRequest(http.MethodGet, "/rules/dist/2", nil)
	req.SetPathValue("head", "dist")
	req.SetPathValue("arity", "2")
	rec := httptest.NewRecorder()
	wb.handleRuleGroup(rec, req)
	body := rec.Body.String()
	if !strings.Contains(body, ".lattice") || !strings.Contains(body, "lattice") {
		t.Fatalf("expected Rules detail to display .lattice directive, got:\n%s", body)
	}

	// Agent CRUD put_rule_group should trial-compile with lattices AND trigger
	// background re-evaluation so derived facts are populated (not stuck at 0).
	_, err = wb.h.putRuleGroup(putRuleGroupInput{
		Head: "reach", Arity: 1, Revision: 0,
		Text: "reach(X) :- dist(X, _).\n",
	})
	if err != nil {
		t.Fatalf("putRuleGroup: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		wb.h.mu.Lock()
		hasDerived := wb.h.sess.derivedDB != nil
		wb.h.mu.Unlock()
		if hasDerived {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	wb.h.mu.Lock()
	defer wb.h.mu.Unlock()
	if wb.h.sess.derivedDB == nil {
		t.Fatal("expected agent put_rule_group to trigger automatic re-evaluation")
	}
}

func TestWave1_ReloadErrorAndUnknownFactCountDisplay(t *testing.T) {
	wb, closeFn, err := newWorkbench(t.TempDir(), "", nil, "", "", agentConfig{}, 0, 5*time.Second, true)
	if err != nil {
		t.Fatalf("newWorkbench: %v", err)
	}
	defer closeFn()

	wb.recordReload(reloadStatus{Time: time.Now(), Err: "syntax error on line 3"})
	statusHTML := string(html.Append(nil, wb.renderStatusBar()))
	if !strings.Contains(statusHTML, "reload failed") || !strings.Contains(statusHTML, "syntax error on line 3") {
		t.Fatalf("expected #workbench-status to render reload error, got:\n%s", statusHTML)
	}

	predHTML := string(html.Append(nil, view.Predicates("base", []view.PredicateEntry{
		{Name: "events", Arity: 3, Facts: -1},
		{Name: "procs", Arity: 2, Facts: 1200, Estimated: true},
	}, false)))
	if strings.Contains(predHTML, "-1 facts") {
		t.Fatalf("Predicates must never render '-1 facts', got:\n%s", predHTML)
	}
	if !strings.Contains(predHTML, "count unknown") || !strings.Contains(predHTML, "~1200 facts") {
		t.Fatalf("expected unknown/estimated count labels, got:\n%s", predHTML)
	}
}

func TestWave3_ToolPrefixNormalizationDiffFoldingAndAccessibility(t *testing.T) {
	for raw, want := range map[string]string{
		"mcp__datalog__query":          "query",
		"datalog__put_rule_group":      "put_rule_group",
		"datalog:explain":              "explain",
		"datalog/sample_facts":         "sample_facts",
		"datalog.get_rule_group":       "get_rule_group",
		"list_predicates":              "list_predicates",
	} {
		if got := normalizeMCPToolName(raw); got != want {
			t.Fatalf("normalizeMCPToolName(%q) = %q, want %q", raw, got, want)
		}
	}

	// Long unchanged prefix/suffix should fold into a hunk marker.
	oldLines := strings.Repeat("same\n", 12) + "old_line\n" + strings.Repeat("tail\n", 10)
	newLines := strings.Repeat("same\n", 12) + "new_line\n" + strings.Repeat("tail\n", 10)
	folded := foldDiffContext(diffLines(oldLines, newLines), 2)
	sawHunk := false
	for _, ln := range folded {
		if ln.Kind == "..." && strings.Contains(ln.Text, "unchanged lines") {
			sawHunk = true
		}
	}
	if !sawHunk {
		t.Fatalf("expected foldDiffContext to collapse long unchanged runs, got %d lines", len(folded))
	}

	// Cross-links must be keyboard-focusable (href + role=button).
	for name, node := range map[string]html.Content{
		"FactsLink":    view.FactsLink("edge", 2, "edge"),
		"RulesLink":    view.RulesLink("reach", 2, "reach/2"),
		"SchemaLink":   view.SchemaLink("schema"),
		"DataFileLink": view.DataFileLink("logs/events.jsonl"),
	} {
		out := string(html.Append(nil, node))
		if !strings.Contains(out, "href='#'") || !strings.Contains(out, "role='button'") {
			t.Fatalf("%s must be keyboard-focusable with href and role=button, got:\n%s", name, out)
		}
	}

	// renderFactRow must keep column count aligned even when showWhy is true
	// for a row whose terms cannot round-trip (datalog.ID) and prov is nil,
	// and must truncate long UTF-8 strings safely by runes.
	longUTF8 := strings.Repeat("é", 150)
	cells := renderFactRow("risk", 2, []datalog.Constant{datalog.ID(42), datalog.String(longUTF8)}, true, nil)
	if len(cells) != 3 {
		t.Fatalf("expected 3 cells (2 terms + trailing why slot), got %d", len(cells))
	}
	cellHTML := string(html.Append(nil, cells[1]))
	if !strings.Contains(cellHTML, "composite-detail") || !strings.Contains(cellHTML, "…") {
		t.Fatalf("expected long scalar string to collapse into <details>, got:\n%s", cellHTML)
	}
}
