package parquetedb_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
)

// TestBloomFilterSurvivesPriorQueryContextCancel is a regression test for a
// bug where parquet-go's FileColumnChunk.BloomFilterFrom cached the first
// query's short-lived ctxReaderAt inside the FileColumnChunk, causing every
// subsequent query through that Bloom filter to fail with "context canceled".
func TestBloomFilterSurvivesPriorQueryContextCancel(t *testing.T) {
	type row struct {
		Key  string `parquet:"key"`
		Kind string `parquet:"kind"`
	}

	dir := t.TempDir()
	p := filepath.Join(dir, "autoruns.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[row](f,
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "kind")),
		parquet.PageBufferSize(128), // produce multiple pages so ColumnIndex + OffsetIndex pruning runs too
	)
	rows := []row{
		{Key: "k1", Kind: "active_setup"},
		{Key: "k2", Kind: "run_key"},
		{Key: "k3", Kind: "active_setup"},
	}
	for i := range 200 {
		rows = append(rows, row{Key: "pad", Kind: "other_" + string(rune('a'+i%26))})
	}
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File: "autoruns.parquet",
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "autorun",
				Columns: []string{"key", "kind"},
			}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	queryOnce := func(kind string) int {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel() // cancels right after this query returns, mirroring MCP/REPL evalContext
		n := 0
		for _, err := range db.Query(ctx, "autorun", nil, datalog.String(kind)) {
			if err != nil {
				t.Fatalf("query(%q) failed: %v", kind, err)
			}
			n++
		}
		return n
	}

	if got := queryOnce("active_setup"); got != 2 {
		t.Fatalf("first query got %d rows, want 2", got)
	}
	// Prior query's ctx is now canceled; a second query (same or different constant)
	// through the same Bloom filter must succeed.
	if got := queryOnce("active_setup"); got != 2 {
		t.Fatalf("second query got %d rows, want 2", got)
	}
	if got := queryOnce("run_key"); got != 1 {
		t.Fatalf("third query got %d rows, want 1", got)
	}
	if got := queryOnce("absent_kind"); got != 0 {
		t.Fatalf("fourth query got %d rows, want 0", got)
	}
}
