package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

type testAutostartRow struct {
	Entry string `parquet:"entry"`
	Path  string `parquet:"path"`
}

func writeAutostartParquet(t *testing.T, dir string, rows []testAutostartRow) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := parquet.WriteFile(filepath.Join(dir, "autostart.parquet"), rows); err != nil {
		t.Fatalf("write parquet: %v", err)
	}
}

func TestDataSourceListParsingAndValidation(t *testing.T) {
	var l dataSourceList
	if err := l.Set("planted=/tmp/a"); err != nil {
		t.Fatalf("Set planted: %v", err)
	}
	if err := l.Set("clean=/tmp/b"); err != nil {
		t.Fatalf("Set clean: %v", err)
	}
	if err := l.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if len(l) != 2 || l[0].Name != "planted" || l[0].Path != "/tmp/a" || l[1].Name != "clean" || l[1].Path != "/tmp/b" {
		t.Fatalf("unexpected specs: %+v", l)
	}

	// Duplicate host name must fail validation.
	dup := dataSourceList{{Name: "a", Path: "/x"}, {Name: "a", Path: "/y"}}
	if err := dup.validate(); err == nil || !strings.Contains(err.Error(), "duplicate host name") {
		t.Errorf("duplicate host validation = %v, want duplicate error", err)
	}

	// Multiple unnamed hosts must fail validation.
	unnamed := dataSourceList{{Path: "/x"}, {Path: "/y"}}
	if err := unnamed.validate(); err == nil || !strings.Contains(err.Error(), "named hosts") {
		t.Errorf("unnamed multi-host validation = %v, want named hosts error", err)
	}

	// Real directory containing '=' on disk stays an unnamed path.
	eqDir := filepath.Join(t.TempDir(), "host=literal")
	if err := os.MkdirAll(eqDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var lit dataSourceList
	if err := lit.Set(eqDir); err != nil {
		t.Fatalf("Set literal dir with '=': %v", err)
	}
	if lit[0].Name != "" || lit[0].Path != eqDir {
		t.Errorf("expected unnamed literal dir, got %+v", lit[0])
	}
}

func TestMultiHostParquetMCPWorkflow(t *testing.T) {
	root := t.TempDir()
	plantedDir := filepath.Join(root, "planted")
	cleanDir := filepath.Join(root, "clean")
	rulesDir := filepath.Join(root, "rules")
	if err := os.MkdirAll(rulesDir, 0o755); err != nil {
		t.Fatal(err)
	}

	writeAutostartParquet(t, plantedDir, []testAutostartRow{
		{Entry: "OneDrive", Path: `C:\Users\alice\AppData\Local\Microsoft\OneDrive\OneDrive.exe`},
		{Entry: "Updater", Path: `C:\Users\Public\evil_implant.exe`},
	})
	writeAutostartParquet(t, cleanDir, []testAutostartRow{
		{Entry: "OneDrive", Path: `C:\Users\alice\AppData\Local\Microsoft\OneDrive\OneDrive.exe`},
	})

	cfgPath := filepath.Join(root, "windows.yaml")
	cfgYAML := `tables:
  - file: autostart.parquet
    predicates:
      - name: autostart
        columns: [entry, path]
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	sources := dataSourceList{
		{Name: "planted", Path: plantedDir},
		{Name: "clean", Path: cleanDir},
	}
	h, closeFn, err := newMultiHostMCPHandlers(sources, cfgPath, nil, rulesDir, 30*time.Second, defaultMaxFacts, false, true)
	if err != nil {
		t.Fatalf("newMultiHostMCPHandlers: %v", err)
	}
	defer closeFn()

	ctx := context.Background()

	// 1. list_predicates discovers both hosts and per-host fact counts.
	h.mu.Lock()
	lp, err := h.listPredicates(listPredicatesInput{})
	h.mu.Unlock()
	if err != nil {
		t.Fatalf("listPredicates: %v", err)
	}
	if !slices.Equal(lp.Hosts, []string{"planted", "clean"}) {
		t.Fatalf("Hosts = %v, want [planted clean]", lp.Hosts)
	}
	if len(lp.Predicates) != 1 || lp.Predicates[0].Name != "autostart" || lp.Predicates[0].Facts != 3 {
		t.Fatalf("Predicates = %+v, want [autostart/2 facts=3]", lp.Predicates)
	}
	if lp.Predicates[0].ByHost["planted"] != 2 || lp.Predicates[0].ByHost["clean"] != 1 {
		t.Errorf("autostart ByHost = %v, want planted:2 clean:1", lp.Predicates[0].ByHost)
	}

	// 2. Save a detection rule once via put_rule_group: applies to BOTH hosts!
	h.mu.Lock()
	putOut, err := h.putRuleGroup(putRuleGroupInput{
		Head:  "suspicious_autostart",
		Arity: 2,
		Text:  `suspicious_autostart(Entry, Path) :- autostart(entry: Entry, path: Path), @ci_contains(Path, "\\users\\public\\").`,
	})
	h.mu.Unlock()
	if err != nil {
		t.Fatalf("putRuleGroup: %v", err)
	}
	if putOut.IsStale || putOut.Revision != 1 {
		t.Fatalf("putRuleGroup unexpected output: %+v", putOut)
	}

	// 3. Query without host -> runs on planted AND clean, tagging rows with
	// "host" and showing planted:1, clean:0 in by_host!
	qOut, err := h.query(ctx, queryInput{Query: `suspicious_autostart(Entry, Path)?`})
	if err != nil {
		t.Fatalf("query all hosts: %v", err)
	}
	if !slices.Equal(qOut.Vars, []string{"host", "Entry", "Path"}) {
		t.Fatalf("Vars = %v, want [host Entry Path]", qOut.Vars)
	}
	if qOut.Total != 1 || len(qOut.Rows) != 1 {
		t.Fatalf("Total=%d Rows=%v, want 1 row", qOut.Total, qOut.Rows)
	}
	if qOut.Rows[0][0] != "planted" || qOut.Rows[0][1] != "Updater" {
		t.Errorf("Rows[0] = %v, want [planted Updater ...]", qOut.Rows[0])
	}
	if qOut.ByHost["planted"] != 1 || qOut.ByHost["clean"] != 0 {
		t.Errorf("ByHost = %v, want planted:1 clean:0", qOut.ByHost)
	}

	// 4. Query narrowed to host="clean" -> 0 rows, no "host" column.
	cleanOut, err := h.query(ctx, queryInput{Query: `suspicious_autostart(Entry, Path)?`, Host: "clean"})
	if err != nil {
		t.Fatalf("query clean: %v", err)
	}
	if !slices.Equal(cleanOut.Vars, []string{"Entry", "Path"}) {
		t.Errorf("clean Vars = %v, want [Entry Path]", cleanOut.Vars)
	}
	if cleanOut.Total != 0 || cleanOut.ByHost["clean"] != 0 {
		t.Errorf("clean Total=%d ByHost=%v, want 0", cleanOut.Total, cleanOut.ByHost)
	}

	// 5. Unknown host returns clear error naming available hosts.
	if _, err := h.query(ctx, queryInput{Query: `autostart(E, P)?`, Host: "bogus"}); err == nil || !strings.Contains(err.Error(), "planted, clean") {
		t.Errorf("unknown host error = %v, want error listing available hosts", err)
	}

	// 6. sample_facts across all hosts tags host column and returns by_host.
	sfOut, err := h.sampleFactsContext(ctx, sampleFactsInput{Predicate: "autostart", Arity: 2, Limit: 10})
	if err != nil {
		t.Fatalf("sampleFacts all hosts: %v", err)
	}
	if !sfOut.HostColumn || sfOut.Total != 3 || len(sfOut.Facts) != 3 {
		t.Fatalf("sampleFacts = %+v, want HostColumn=true Total=3 len=3", sfOut)
	}
	if sfOut.ByHost["planted"] != 2 || sfOut.ByHost["clean"] != 1 {
		t.Errorf("sampleFacts ByHost = %v, want planted:2 clean:1", sfOut.ByHost)
	}

	// 7. explain & explain_fact find the planted fact automatically and report Host="planted".
	expOut, err := h.explain(ctx, explainInput{Fact: `suspicious_autostart("Updater", "C:\\Users\\Public\\evil_implant.exe")`})
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	if expOut.Host != "planted" || !strings.Contains(expOut.Tree, "evil_implant.exe") {
		t.Errorf("explain = %+v, want Host=planted with derivation tree", expOut)
	}
	efOut, err := h.explainFact(ctx, explainFactInput{Fact: `suspicious_autostart("Updater", "C:\\Users\\Public\\evil_implant.exe")`})
	if err != nil {
		t.Fatalf("explainFact: %v", err)
	}
	if !efOut.Exists || efOut.Host != "planted" || efOut.Kind != "derived" {
		t.Errorf("explainFact = %+v, want Exists=true Host=planted Kind=derived", efOut)
	}
	// On clean host specifically, that fact does not exist.
	efClean, err := h.explainFact(ctx, explainFactInput{
		Fact: `suspicious_autostart("Updater", "C:\\Users\\Public\\evil_implant.exe")`,
		Host: "clean",
	})
	if err != nil {
		t.Fatalf("explainFact clean: %v", err)
	}
	if efClean.Exists {
		t.Errorf("explainFact on clean host unexpectedly returned Exists=true")
	}
}

func TestMultiHostQueryFairTruncationAndWorkbenchDeferredLoad(t *testing.T) {
	root := t.TempDir()
	plantedDir := filepath.Join(root, "planted")
	cleanDir := filepath.Join(root, "clean")

	var plantedRows []testAutostartRow
	for i := range 10 {
		plantedRows = append(plantedRows, testAutostartRow{Entry: fmt.Sprintf("p%d", i), Path: "x"})
	}
	cleanRows := []testAutostartRow{
		{Entry: "c0", Path: "x"},
		{Entry: "c1", Path: "x"},
	}
	writeAutostartParquet(t, plantedDir, plantedRows)
	writeAutostartParquet(t, cleanDir, cleanRows)

	cfgPath := filepath.Join(root, "windows.yaml")
	if err := os.WriteFile(cfgPath, []byte(`tables:
  - file: autostart.parquet
    predicates:
      - name: autostart
        columns: [entry, path]
`), 0o644); err != nil {
		t.Fatal(err)
	}

	sources := dataSourceList{
		{Name: "planted", Path: plantedDir},
		{Name: "clean", Path: cleanDir},
	}
	// Exercise newMultiHostWorkbenchAsync deferred schema loading across both hosts.
	wb, closeFn, loadDone, err := newMultiHostWorkbenchAsync(sources, cfgPath, nil, "", "tok", agentConfig{}, defaultMaxFacts, defaultEvalTimeout, true)
	if err != nil {
		t.Fatalf("newMultiHostWorkbenchAsync: %v", err)
	}
	defer closeFn()
	<-loadDone

	qOut, err := wb.h.query(context.Background(), queryInput{
		Query: `autostart(Entry, Path)?`,
		Limit: 4,
	})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if qOut.Total != 12 || !qOut.Truncated || len(qOut.Rows) != 4 {
		t.Fatalf("Total=%d Truncated=%v len(Rows)=%d, want 12/true/4", qOut.Total, qOut.Truncated, len(qOut.Rows))
	}
	if qOut.ByHost["planted"] != 10 || qOut.ByHost["clean"] != 2 {
		t.Errorf("ByHost = %v, want planted:10 clean:2", qOut.ByHost)
	}
	// Fair quota: both planted (2) and clean (2) must appear in the 4 returned rows!
	seenHosts := map[string]int{}
	for _, r := range qOut.Rows {
		seenHosts[r[0].(string)]++
	}
	if seenHosts["planted"] != 2 || seenHosts["clean"] != 2 {
		t.Errorf("returned rows per host = %v, want planted:2 clean:2", seenHosts)
	}
}
