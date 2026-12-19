package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestReplWhyBriefAndLoadInclude(t *testing.T) {
	dir := t.TempDir()
	refPath := filepath.Join(dir, "ref.dl")
	mainPath := filepath.Join(dir, "main.dl")

	if err := os.WriteFile(refPath, []byte(`
seed("ws01").
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mainPath, []byte(`
.include "ref.dl".
%% Workstation flagged from seed.
alert(H) :- seed(H).
`), 0o644); err != nil {
		t.Fatal(err)
	}

	r := newREPL()
	defer r.close()
	var buf bytes.Buffer
	r.out = &buf

	if err := cmdLoad(r, mainPath); err != nil {
		t.Fatalf(".load with .include failed: %v", err)
	}

	buf.Reset()
	if err := cmdWhy(r, `--brief alert("ws01")`); err != nil {
		t.Fatalf(".why --brief failed: %v", err)
	}
	got := buf.String()
	if !strings.Contains(got, "Workstation flagged from seed.") {
		t.Fatalf("expected %% doc in .why --brief output:\n%s", got)
	}
	if strings.Contains(got, "rule: alert(") {
		t.Fatalf("expected .why --brief to omit raw rule line:\n%s", got)
	}
}

func TestSessionNamedArgsAndMCPNarrativeExplain(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "proc",
		Terms: []datalog.TermDeclaration{
			{Name: "pid", Type: datalog.TermInteger},
			{Name: "name", Type: datalog.TermString},
			{Name: "path", Type: datalog.TermString},
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "proc",
		Terms: []datalog.Constant{
			datalog.Integer(42),
			datalog.String("evil.exe"),
			datalog.String(`c:\temp\evil.exe`),
		},
	})

	s := &session{
		provenanceEnabled: true,
		dataDB:            b.Build(),
	}

	if _, err := s.setRules(`
%% Process executing out of temp directory.
temp_proc(Pid, Name) :- proc(pid: Pid, name: Name, path: Path), @ci_starts_with(Path, "C:\\TEMP\\").
`); err != nil {
		t.Fatalf("setRules with named args failed: %v", err)
	}

	h := &mcpHandlers{sess: s}

	// Named-column query directly through MCP query handler.
	qout, err := h.query(context.Background(), queryInput{Query: `proc(pid: P, name: "evil.exe")?`})
	if err != nil {
		t.Fatalf("named-arg query failed: %v", err)
	}
	if len(qout.Vars) != 1 || qout.Vars[0] != "P" || len(qout.Rows) != 1 || qout.Rows[0][0] != int64(42) {
		t.Fatalf("unexpected query result: vars=%v rows=%v", qout.Vars, qout.Rows)
	}

	// MCP explain with Narrative: true.
	out, err := h.explain(context.Background(), explainInput{
		Fact:      `temp_proc(42, "evil.exe")`,
		Narrative: true,
	})
	if err != nil {
		t.Fatalf("mcp explain narrative failed: %v", err)
	}
	if strings.Contains(out.Tree, "rule: temp_proc(") {
		t.Fatalf("expected narrative MCP explain to omit rule line:\n%s", out.Tree)
	}
	if !strings.Contains(out.Tree, "Process executing out of temp directory.") {
		t.Fatalf("expected doc comment in narrative MCP explain:\n%s", out.Tree)
	}
}

func TestExampleNamedQueryMoreThanEightAnonVars(t *testing.T) {
	stmt, err := syntax.ParseStatement(`service(K, _, _, _, _, _, _, _, _, _, _)?`)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	q := stmt.(*syntax.Query)
	got := exampleNamedQuery(q)
	if strings.Contains(got, "?") && !strings.HasSuffix(got, "?") {
		t.Fatalf("exampleNamedQuery left anonymous '?' in suggestion: %q", got)
	}
	if strings.Contains(got, "?8") || strings.Contains(got, "?9") {
		t.Fatalf("exampleNamedQuery left ?8/?9 in suggestion: %q", got)
	}
	// Suggestion must itself parse as a valid query with no anonymous variables.
	reParsed, err := syntax.ParseStatement(got)
	if err != nil {
		t.Fatalf("exampleNamedQuery produced unparseable query %q: %v", got, err)
	}
	if err := rejectAnonQueryVars(reParsed.(*syntax.Query)); err != nil {
		t.Fatalf("exampleNamedQuery suggestion %q still rejected: %v", got, err)
	}
	// Must not reuse K.
	if strings.Count(got, ", K,") > 0 {
		t.Fatalf("exampleNamedQuery collided with existing var K: %q", got)
	}
}

func TestQueryStatsDoesNotDuplicateRuleStratum(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("k1")}})
	s := &session{provenanceEnabled: true, dataDB: b.Build()}
	if _, err := s.setRules(`hit(K) :- seed(K).`); err != nil {
		t.Fatalf("setRules: %v", err)
	}
	h := &mcpHandlers{sess: s}
	qout, err := h.query(context.Background(), queryInput{Query: `hit(K)?`})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	hitCount := 0
	for _, st := range qout.Stats {
		if st.RuleCount == 0 && st.AggCount == 0 {
			t.Errorf("unexpected empty 0-rule/0-agg stratum in query stats: %+v", st)
		}
		for _, p := range st.Predicates {
			if p == "hit" {
				hitCount++
			}
		}
	}
	if hitCount != 1 {
		t.Errorf("stratum 'hit' appeared %d times in query stats, want 1: %+v", hitCount, qout.Stats)
	}
}
