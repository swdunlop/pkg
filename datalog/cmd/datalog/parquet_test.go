package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/jsonfacts"
	"swdunlop.dev/pkg/datalog/syntax"
)

type cliProcRow struct {
	PID      int64  `parquet:"pid"`
	Name     string `parquet:"name"`
	FilePath string `parquet:"file_path"`
	Inode    uint64 `parquet:"inode"`
}

func TestSessionParquetEndToEnd(t *testing.T) {
	dir := t.TempDir()
	pqPath := filepath.Join(dir, "processes.parquet")
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[cliProcRow](f)
	if _, err := w.Write([]cliProcRow{
		{PID: 100, Name: "sshd", FilePath: "/usr/sbin/sshd", Inode: 10},
		{PID: 200, Name: "implant", FilePath: "/tmp/implant", Inode: 18446744073709551615},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfgPath := filepath.Join(dir, "parquet.yaml")
	cfgYAML := `tables:
  - file: processes.parquet
    predicates:
      - name: process
        use: Running host processes.
        columns: [pid, name, file_path, inode]
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	sess := &session{provenanceEnabled: true}
	sess.setDataSource(cfgPath, dir)
	if err := sess.loadData(); err != nil {
		t.Fatalf("loadData: %v", err)
	}
	if sess.dataCloser != nil {
		defer sess.dataCloser.Close()
	}

	if _, _, err := sess.loadProgram(`
		suspect(Name, Path, Inode) :- process(?, Name, Path, Inode), @starts_with(Path, "/tmp/").
	`); err != nil {
		t.Fatalf("loadProgram: %v", err)
	}

	// Run a query via session.runQuery.
	rs, err := syntax.ParseAll(`suspect(Name, Path, Inode)?`)
	if err != nil {
		t.Fatal(err)
	}
	rows, vars, _, err := sess.runQuery(context.Background(), &rs.Queries[0])
	if err != nil {
		t.Fatalf("runQuery: %v", err)
	}
	if len(vars) != 3 || len(rows) != 1 {
		t.Fatalf("vars=%v rows=%v, want 1 row", vars, rows)
	}
	if rows[0][0] != datalog.String("implant") || rows[0][2] != datalog.Uint(18446744073709551615) {
		t.Fatalf("unexpected row: %v", rows[0])
	}

	// Verify MCP handlers (list_predicates, describe, sample_facts) work cleanly
	// over CountedDatabase without panicking or failing type assertions.
	h := &mcpHandlers{sess: sess}
	if _, _, err := sess.evaluate(context.Background()); err != nil {
		t.Fatal(err)
	}
	lp, err := h.listPredicates(listPredicatesInput{})
	if err != nil {
		t.Fatalf("listPredicates: %v", err)
	}
	foundProc := false
	for _, p := range lp.Predicates {
		if p.Name == "process" && p.Arity == 4 && p.Facts == 2 {
			foundProc = true
		}
	}
	if !foundProc {
		t.Fatalf("process/4 count=2 not found in listPredicates: %+v", lp.Predicates)
	}

	desc, err := sess.describe("process")
	if err != nil {
		t.Fatalf("describe(process): %v", err)
	}
	if len(desc.Arities) != 1 || desc.Arities[0].FactCount != 2 {
		t.Fatalf("describe(process) = %+v", desc)
	}

	sf, err := h.sampleFacts(sampleFactsInput{Predicate: "process", Arity: 4, Limit: 1})
	if err != nil {
		t.Fatalf("sampleFacts: %v", err)
	}
	if len(sf.Facts) != 1 || sf.Total != 2 || !sf.Truncated {
		t.Fatalf("sampleFacts = %+v", sf)
	}

	// Verify get_config surfaces the Parquet tables configuration.
	h.configPath = cfgPath
	gc, err := h.getConfig(getConfigInput{})
	if err != nil {
		t.Fatalf("getConfig: %v", err)
	}
	if len(gc.Tables) != 1 || gc.Tables[0].File != "processes.parquet" {
		t.Fatalf("getConfig.Tables = %+v, want 1 table processes.parquet", gc.Tables)
	}

	// Verify all 6 JSONL schema CRUD tools refuse to clobber a Parquet config.
	if _, err := h.putSource(putSourceInput{File: "x.jsonl"}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("putSource err = %v, want errParquetSchemaReadOnly", err)
	}
	if _, err := h.deleteSource(deleteSourceInput{File: "x.jsonl", Revision: 1}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("deleteSource err = %v, want errParquetSchemaReadOnly", err)
	}
	if _, err := h.putMatcher(putMatcherInput{Matcher: jsonfacts.Matcher{Predicate: "process"}}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("putMatcher err = %v, want errParquetSchemaReadOnly", err)
	}
	if _, err := h.deleteMatcher(deleteMatcherInput{Predicate: "process", Revision: 1}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("deleteMatcher err = %v, want errParquetSchemaReadOnly", err)
	}
	if _, err := h.putDeclaration(putDeclarationInput{Declaration: datalog.Declaration{Name: "process"}}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("putDeclaration err = %v, want errParquetSchemaReadOnly", err)
	}
	if _, err := h.deleteDeclaration(deleteDeclarationInput{Name: "process", Arity: 4, Revision: 1}); !errors.Is(err, errParquetSchemaReadOnly) {
		t.Errorf("deleteDeclaration err = %v, want errParquetSchemaReadOnly", err)
	}
	afterBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterBytes) != cfgYAML {
		t.Errorf("Parquet config file on disk was modified:\n%s", afterBytes)
	}
}

type cliUnnestRow struct {
	ID   int64    `parquet:"id"`
	Tags []string `parquet:"tags,list"`
}

func TestParquetREPLListAndDescribeUnknownCounts(t *testing.T) {
	dir := t.TempDir()

	// Write one non-empty file with a LIST column and one 0-row file with a LIST column.
	writeFile := func(name string, rows []cliUnnestRow) {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[cliUnnestRow](f)
		if len(rows) > 0 {
			if _, err := w.Write(rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	writeFile("items.parquet", []cliUnnestRow{
		{ID: 1, Tags: []string{"a", "b", "c"}},
		{ID: 2, Tags: []string{"d"}},
	})
	writeFile("empty.parquet", nil)

	cfgPath := filepath.Join(dir, "parquet.yaml")
	cfgYAML := `tables:
  - file: items.parquet
    predicates:
      - name: item
        columns: [id]
      - name: item_tag
        columns: [id, tags]
        unnest: tags
  - file: empty.parquet
    predicates:
      - name: empty_tag
        columns: [id, tags]
        unnest: tags
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	r := &repl{
		session: &session{provenanceEnabled: true},
		out:     &out,
	}
	r.setDataSource(cfgPath, dir)
	if err := r.loadData(); err != nil {
		t.Fatalf("loadData: %v", err)
	}
	if r.dataCloser != nil {
		defer r.dataCloser.Close()
	}

	if err := cmdList(r, ""); err != nil {
		t.Fatalf("cmdList: %v", err)
	}
	listOut := out.String()
	// item/1 is exact (2 facts), item_tag/2 is unnested (~2 rows est., NOT scanned to 4),
	// and empty_tag/2 is exact (0 facts, NOT dropped!).
	if !strings.Contains(listOut, "item/1  (2 facts)") {
		t.Errorf(".list missing exact item/1 count:\n%s", listOut)
	}
	if !strings.Contains(listOut, "item_tag/2  (~2 rows est.)") {
		t.Errorf(".list should show estimated count without scanning unnest:\n%s", listOut)
	}
	if !strings.Contains(listOut, "empty_tag/2  (0 facts)") {
		t.Errorf(".list dropped or miscounted 0-row unnested empty_tag/2:\n%s", listOut)
	}

	out.Reset()
	if err := cmdDescribe(r, "item_tag"); err != nil {
		t.Fatalf("cmdDescribe: %v", err)
	}
	descOut := out.String()
	if strings.Contains(descOut, "-1 facts") {
		t.Errorf(".describe printed literal -1 facts:\n%s", descOut)
	}
	if !strings.Contains(descOut, "item_tag/2  (~2 rows est.)") {
		t.Errorf(".describe missing estimated row count:\n%s", descOut)
	}
}
