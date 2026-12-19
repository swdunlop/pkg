package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

type nullableAutorunRow struct {
	EntityKey   string  `parquet:"entity_key"`
	AutorunKind string  `parquet:"autorun_kind"`
	NormPath    *string `parquet:"norm_path,optional"`
	ExeName     *string `parquet:"exe_name,optional"`
	Priority    int64   `parquet:"priority"`
}

func TestMCPTypeChecksConsistentWithEngineDeclarations(t *testing.T) {
	dir := t.TempDir()
	rulesDir := filepath.Join(dir, "rules")
	if err := os.MkdirAll(rulesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	strPtr := func(s string) *string { return &s }
	rows := []nullableAutorunRow{
		{EntityKey: "k1", AutorunKind: "logon_script", NormPath: nil, ExeName: strPtr("evil.bat"), Priority: 1},
		{EntityKey: "k2", AutorunKind: "logon_script", NormPath: strPtr(`c:\ok.bat`), ExeName: strPtr("ok.bat"), Priority: 2},
	}
	if err := parquet.WriteFile(filepath.Join(dir, "autorun.parquet"), rows); err != nil {
		t.Fatalf("write parquet: %v", err)
	}

	cfgPath := filepath.Join(dir, "windows.yaml")
	if err := os.WriteFile(cfgPath, []byte(`tables:
  - file: autorun.parquet
    predicates:
      - name: autorun_program
        columns: [entity_key, autorun_kind, norm_path, exe_name, priority]
`), 0o644); err != nil {
		t.Fatal(err)
	}

	h, closeFn, err := newMCPHandlers(dir, cfgPath, nil, rulesDir, 30*time.Second, defaultMaxFacts, false, true)
	if err != nil {
		t.Fatalf("newMCPHandlers: %v", err)
	}
	defer closeFn()

	// 1. Null literal in a string-typed column must succeed in put_rule_group and query.
	h.mu.Lock()
	_, err = h.putRuleGroup(putRuleGroupInput{
		Head:  "attack_hit",
		Arity: 4,
		Text: `attack_hit("T1037.001", Key, "bare_name", Exe) :-
    autorun_program(entity_key: Key, autorun_kind: "logon_script", norm_path: null, exe_name: Exe),
    Exe != null.`,
	})
	h.mu.Unlock()
	if err != nil {
		t.Fatalf("putRuleGroup with norm_path: null failed: %v", err)
	}

	qOut, err := h.query(context.Background(), queryInput{Query: `attack_hit(Tech, Key, Kind, Exe)?`})
	if err != nil {
		t.Fatalf("query attack_hit: %v", err)
	}
	if qOut.Total != 1 || qOut.Rows[0][1] != "k1" || qOut.Rows[0][3] != "evil.bat" {
		t.Fatalf("unexpected query output: %+v", qOut)
	}

	// 2. Non-null type mismatch (string in int64 column priority) must be
	// rejected by BOTH put_rule_group AND query, matching seminaive.WithDeclarations.
	h.mu.Lock()
	_, err = h.putRuleGroup(putRuleGroupInput{
		Head:  "bad_type",
		Arity: 1,
		Text:  `bad_type(Key) :- autorun_program(entity_key: Key, priority: "not_an_int").`,
	})
	h.mu.Unlock()
	if err == nil || !strings.Contains(err.Error(), "expected integer") {
		t.Errorf("putRuleGroup with wrong type = %v, want 'expected integer' error", err)
	}

	_, err = h.query(context.Background(), queryInput{Query: `autorun_program(entity_key: Key, priority: "not_an_int")?`})
	if err == nil || !strings.Contains(err.Error(), "expected integer") {
		t.Errorf("query with wrong type = %v, want 'expected integer' error", err)
	}
}
