package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestConversationIDTraversalRejected(t *testing.T) {
	dir := t.TempDir()
	victim := filepath.Join(dir, "victim.jsonl")
	if err := os.WriteFile(victim, []byte(`{"type":"session"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sessionsDir := filepath.Join(dir, "sessions")
	cm, err := newConversationManager(sessionsDir)
	if err != nil {
		t.Fatal(err)
	}

	for _, bad := range []string{"", "..", "../victim", `..\victim`, "a/b", "foo.bar"} {
		if validConversationID(bad) {
			t.Errorf("validConversationID(%q) = true, want false", bad)
		}
		if err := cm.Delete(bad); err == nil {
			t.Errorf("cm.Delete(%q) succeeded, want error", bad)
		}
		if _, err := cm.Get(bad); err == nil {
			t.Errorf("cm.Get(%q) succeeded, want error", bad)
		}
	}

	// Verify HTTP handler returns 400 on percent-encoded traversal and leaves victim untouched.
	wb := &workbench{conversations: cm}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /c/{id}/delete", wb.handleConversationDelete)
	req := httptest.NewRequest(http.MethodPost, "/c/..%2Fvictim/delete", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST /c/..%%2Fvictim/delete status = %d, want 400", rec.Code)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("victim.jsonl was deleted or corrupted: %v", err)
	}
}

func TestParquetConfinedToDataDir(t *testing.T) {
	outer := t.TempDir()
	dataDir := filepath.Join(outer, "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(outer, "secret.parquet")
	if err := os.WriteFile(secret, []byte("not-parquet"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(dataDir, "link.parquet")); err != nil {
		t.Fatal(err)
	}

	for name, yamlCfg := range map[string]string{
		"parent_traversal": "tables:\n  - file: ../secret.parquet\n    predicates: [{name: p, columns: [a]}]\n",
		"absolute_path":    "tables:\n  - file: " + secret + "\n    predicates: [{name: p, columns: [a]}]\n",
		"escaping_symlink": "tables:\n  - file: link.parquet\n    predicates: [{name: p, columns: [a]}]\n",
	} {
		if _, _, err := loadParquetData(context.Background(), []byte(yamlCfg), "cfg.yaml", dataDir); err == nil {
			t.Errorf("%s: expected confinement error, got nil", name)
		}
	}
}

func TestExplainFactAggregatePremisesDoNotSelfLoop(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "item", Terms: []datalog.Constant{datalog.String("a")}})
	_ = b.AddFact(datalog.Fact{Name: "item", Terms: []datalog.Constant{datalog.String("b")}})

	s := &session{provenanceEnabled: true, dataDB: b.Build()}
	if _, err := s.setRules(`total(N) :- N = count : item(X).`); err != nil {
		t.Fatal(err)
	}
	h := &mcpHandlers{sess: s, timeout: 5 * time.Second}

	out, err := h.explainFact(context.Background(), explainFactInput{Fact: `total(2)`})
	if err != nil {
		t.Fatalf("explain_fact: %v", err)
	}
	if !out.Exists || out.Kind != "derived" || !out.Aggregate || out.GroupCount != 2 {
		t.Fatalf("unexpected explain_fact output: %+v", out)
	}
	if len(out.Premises) != 2 {
		t.Fatalf("premises = %+v, want 2 item premises", out.Premises)
	}
	for _, p := range out.Premises {
		if strings.HasPrefix(p.Fact, "total(") {
			t.Fatalf("aggregate explain_fact self-looped with premise %q", p.Fact)
		}
		if !p.Base || !strings.HasPrefix(p.Fact, "item(") {
			t.Errorf("unexpected premise %+v, want base item(...)", p)
		}
	}
}

func TestMCPQueryAllowsDestructuringPatternsAndPreservesNegatedAnon(t *testing.T) {
	b := memory.NewBuilder()
	comp, err := datalog.ParseJSON([]byte(`{"user":"alice"}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddFact(datalog.Fact{Name: "ev", Terms: []datalog.Constant{comp}})
	s := &session{dataDB: b.Build()}
	h := &mcpHandlers{sess: s, timeout: 5 * time.Second}

	// Destructuring pattern {user: U} desugars to multi-occurrence ?0 — must succeed!
	qout, err := h.query(context.Background(), queryInput{Query: `ev({user: U})?`})
	if err != nil {
		t.Fatalf("destructuring pattern query rejected: %v", err)
	}
	if len(qout.Rows) != 1 || qout.Rows[0][0] != "alice" {
		t.Fatalf("unexpected pattern query rows: %+v", qout.Rows)
	}

	// exampleNamedQuery must keep negated anonymous wildcards intact and respect Expr vars.
	stmt, err := syntax.ParseStatement(`p(_, X), Y is A + 1, not q(X, _)?`)
	if err != nil {
		t.Fatal(err)
	}
	got := exampleNamedQuery(stmt.(*syntax.Query))
	if !strings.Contains(got, "not q(X, ?)") {
		t.Errorf("exampleNamedQuery rewrote negated wildcard into unsafe var: %q", got)
	}
	if strings.Contains(got, "p(A, X)") {
		t.Errorf("exampleNamedQuery collided with Expr var A: %q", got)
	}
}

func TestDescribeAndPredicateDepsResolveNamedColumnAtoms(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "autorun",
		Terms: []datalog.TermDeclaration{
			{Name: "entity_key", Type: datalog.TermString},
			{Name: "autorun_kind", Type: datalog.TermString},
			{Name: "norm_path", Type: datalog.TermString},
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "autorun",
		Terms: []datalog.Constant{
			datalog.String("k1"), datalog.String("active_setup"), datalog.String("p1"),
		},
	})

	s := &session{dataDB: b.Build()}
	if _, err := s.setRules(`hit(K) :- autorun(entity_key: K, autorun_kind: "active_setup").`); err != nil {
		t.Fatal(err)
	}
	desc, err := s.describe("autorun")
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if len(desc.Arities) != 1 || desc.Arities[0].Arity != 3 {
		t.Fatalf("describe arities = %+v, want only arity 3 (no phantom arity 0)", desc.Arities)
	}
	if len(desc.Arities[0].ConsumedBy) != 1 {
		t.Fatalf("describe ConsumedBy = %+v, want 1 rule", desc.Arities[0].ConsumedBy)
	}

	h := &mcpHandlers{sess: s, schemaRev: newSchemaRevisions(s.authoringCfg)}
	deps, err := h.predicateDeps(predicateDepsInput{Predicate: "autorun", Arity: 3})
	if err != nil {
		t.Fatalf("predicate_deps: %v", err)
	}
	if len(deps.DependedOnBy) != 1 || deps.DependedOnBy[0].Head != "hit" {
		t.Fatalf("predicate_deps DependedOnBy = %+v, want [hit/1]", deps.DependedOnBy)
	}
}

func TestRuleStoreRejectsIncludeInManagedGroupAndEscapingExtraInclude(t *testing.T) {
	outer := t.TempDir()
	if err := os.WriteFile(filepath.Join(outer, "outside.dl"), []byte(`leak("x").`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Managed group file with .include must be rejected.
	d1 := filepath.Join(outer, "store1")
	if err := os.MkdirAll(d1, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(d1, "foo_1.dl"), ".include \"../outside.dl\".\nfoo(\"a\").\n")
	if _, err := loadRuleStore(d1); err == nil {
		t.Error("expected loadRuleStore to reject .include inside managed group file")
	}

	// 2. Extra .dl file with escaping .include must be rejected by os.Root + LoadFS.
	d2 := filepath.Join(outer, "store2")
	if err := os.MkdirAll(d2, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(d2, "technique.dl"), ".include \"../outside.dl\".\n")
	if _, err := loadRuleStore(d2); err == nil {
		t.Error("expected loadRuleStore to reject escaping .include in extra .dl file")
	}
}
