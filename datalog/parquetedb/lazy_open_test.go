package parquetedb_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
	"swdunlop.dev/pkg/datalog/parquetedb/s3sim"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

type kvRow struct {
	Key string `parquet:"key"`
	Val int64  `parquet:"val"`
}

func writeKVTable(t *testing.T, path string, rows []kvRow) {
	t.Helper()
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestOpenSourcesParallelOpening(t *testing.T) {
	dir := t.TempDir()
	const numTables = 8
	var cfg parquetedb.Config
	for i := range numTables {
		fname := fmt.Sprintf("t%d.parquet", i)
		writeKVTable(t, filepath.Join(dir, fname), []kvRow{
			{Key: fmt.Sprintf("k%d", i), Val: int64(i)},
		})
		cfg.Tables = append(cfg.Tables, parquetedb.TableSpec{
			File: fname,
			Predicates: []parquetedb.PredicateSpec{
				{Name: fmt.Sprintf("tbl_%d", i), Columns: []string{"key", "val"}},
			},
		})
	}

	// Track peak concurrency inside opener to verify OpenSources opens multiple
	// tables concurrently rather than sequentially.
	var inflight atomic.Int32
	var maxInflight atomic.Int32
	opener := func(ctx context.Context, name string) (rangereader.Source, error) {
		cur := inflight.Add(1)
		for {
			prev := maxInflight.Load()
			if cur <= prev || maxInflight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inflight.Add(-1)
		time.Sleep(15 * time.Millisecond)

		f, err := os.Open(filepath.Join(dir, filepath.Base(name)))
		if err != nil {
			return nil, err
		}
		return s3sim.NewFile(f, s3sim.Config{})
	}

	db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{
		MaxFileConcurrency: numTables,
	})
	if err != nil {
		t.Fatalf("OpenSources: %v", err)
	}
	defer db.Close()

	if peak := maxInflight.Load(); peak < 2 {
		t.Errorf("expected parallel opens across %d tables, peak concurrency was %d", numTables, peak)
	}
}

func TestOpenSourcesLazyTablesZeroGetsUntilQuery(t *testing.T) {
	dir := t.TempDir()
	const numTables = 6
	var cfg parquetedb.Config
	for i := range numTables {
		fname := fmt.Sprintf("t%d.parquet", i)
		writeKVTable(t, filepath.Join(dir, fname), []kvRow{
			{Key: fmt.Sprintf("k%d", i), Val: int64(i * 10)},
		})
		cfg.Tables = append(cfg.Tables, parquetedb.TableSpec{
			File: fname,
			Predicates: []parquetedb.PredicateSpec{
				{Name: fmt.Sprintf("tbl_%d", i), Columns: []string{"key", "val"}},
			},
		})
	}

	var mu sync.Mutex
	opened := map[string]*s3sim.ReaderAt{}
	opener := func(ctx context.Context, name string) (rangereader.Source, error) {
		f, err := os.Open(filepath.Join(dir, filepath.Base(name)))
		if err != nil {
			return nil, err
		}
		r, err := s3sim.NewFile(f, s3sim.Config{})
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		mu.Lock()
		opened[name] = r
		mu.Unlock()
		return r, nil
	}

	db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{
		LazyTables: true,
	})
	if err != nil {
		t.Fatalf("OpenSources LazyTables: %v", err)
	}
	defer db.Close()

	// Before any query: 0 files opened, 0 GETs!
	mu.Lock()
	openedBefore := len(opened)
	mu.Unlock()
	if openedBefore != 0 {
		t.Fatalf("expected 0 files opened on LazyTables OpenSources, got %d", openedBefore)
	}

	// Declarations must still expose all predicates and named columns so
	// named-column Datalog rules compile without touching Parquet.
	declCount := 0
	for d := range db.Declarations() {
		declCount++
		if len(d.Terms) != 2 || d.Terms[0].Name != "key" || d.Terms[1].Name != "val" {
			t.Errorf("unexpected declaration for %s: %+v", d.Name, d.Terms)
		}
	}
	if declCount != numTables {
		t.Fatalf("declCount = %d, want %d", declCount, numTables)
	}

	// Run a named-column query touching ONLY tbl_2 via Engine.Query (which
	// slices ruleset to query dependencies). Only t2.parquet should be opened!
	rs, err := syntax.ParseAll(`
other_derived(K) :- tbl_0(key: K, val: ?).
target_derived(K, V) :- tbl_2(key: K, val: V).
`)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := syntax.ParseStatement(`target_derived(K, V)?`)
	if err != nil {
		t.Fatal(err)
	}

	qr, err := seminaive.New(seminaive.WithProvenance()).Query(context.Background(), rs, *stmt.(*syntax.Query), db)
	if err != nil {
		t.Fatalf("Engine.Query: %v", err)
	}
	if len(qr.Rows) != 1 || qr.Rows[0][0] != datalog.String("k2") || qr.Rows[0][1] != datalog.Integer(20) {
		t.Fatalf("Rows = %v, want [[k2 20]]", qr.Rows)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(opened) != 1 {
		t.Fatalf("expected exactly 1 file opened after 1-table query, got %d: %v", len(opened), opened)
	}
	r, ok := opened["t2.parquet"]
	if !ok {
		t.Fatalf("expected t2.parquet to be opened, got %v", opened)
	}
	if stats := r.Stats(); stats.Gets != 1 {
		t.Errorf("t2.parquet GETs = %d, want 1", stats.Gets)
	}
}

func TestOpenSourcesLazyTablesConcurrentQueries(t *testing.T) {
	dir := t.TempDir()
	fname := "shared.parquet"
	writeKVTable(t, filepath.Join(dir, fname), []kvRow{
		{Key: "a", Val: 1},
		{Key: "b", Val: 2},
	})
	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: fname,
				Predicates: []parquetedb.PredicateSpec{
					{Name: "kv", Columns: []string{"key", "val"}},
				},
			},
		},
	}

	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{
		LazyTables: true,
	})
	if err != nil {
		t.Fatalf("OpenLocal LazyTables: %v", err)
	}
	defer db.Close()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			count := 0
			for _, err := range db.Query(context.Background(), "kv", datalog.Variable("K"), datalog.Variable("V")) {
				if err != nil {
					t.Errorf("concurrent query error: %v", err)
					return
				}
				count++
			}
			if count != 2 {
				t.Errorf("concurrent query count = %d, want 2", count)
			}
		}()
	}
	wg.Wait()
}
