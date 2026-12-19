package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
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
}
