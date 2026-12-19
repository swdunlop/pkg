package parquetedb_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

type jsonEventRow struct {
	ID      int64   `parquet:"id"`
	Payload *string `parquet:"payload,json,optional"`
}

type unnestRow struct {
	ID   int64    `parquet:"id"`
	Tags []string `parquet:"tags,list"`
}

func TestParquetJSONLogicalTypeDecodingAndDestructuring(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Write a Parquet file with a logical=JSON column holding objects, arrays,
	// escaped JSON strings, integers, booleans, JSON null, and SQL NULL.
	rows := []jsonEventRow{
		{ID: 1, Payload: strPtr(`{"b": 2, "a": {"cmd": "C:\\Users\\Public\\svchosts.exe", "pid": 8176}}`)},
		{ID: 2, Payload: strPtr(`"C:\\Users\\Public\\Libraries\\.x\\svchosts.exe -n 1"`)},
		{ID: 3, Payload: strPtr(`26100`)},
		{ID: 4, Payload: strPtr(`["msv1_0", "kerberos"]`)},
		{ID: 5, Payload: strPtr(`true`)},
		{ID: 6, Payload: strPtr(`null`)},
		{ID: 7, Payload: nil},
	}
	pqPath := filepath.Join(dir, "json_events.parquet")
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[jsonEventRow](f,
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "payload")),
	)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File:       "json_events.parquet",
				Predicates: []parquetedb.PredicateSpec{{Name: "ev"}},
			},
		},
	}
	db, err := parquetedb.OpenLocal(ctx, cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer db.Close()

	// 1. Verify decoded types for all 7 rows.
	got := map[int64]datalog.Constant{}
	for row, err := range db.Facts(ctx, "ev", 2) {
		if err != nil {
			t.Fatal(err)
		}
		got[int64(row[0].(datalog.Integer))] = row[1]
	}
	if _, ok := got[1].(*datalog.Composite); !ok {
		t.Fatalf("row 1: got %T, want *datalog.Composite", got[1])
	}
	if s, ok := got[2].(datalog.String); !ok || string(s) != `C:\Users\Public\Libraries\.x\svchosts.exe -n 1` {
		t.Fatalf("row 2: got %T(%v), want unescaped Windows path string", got[2], got[2])
	}
	if n, ok := got[3].(datalog.Integer); !ok || n != 26100 {
		t.Fatalf("row 3: got %T(%v), want Integer(26100)", got[3], got[3])
	}
	if _, ok := got[4].(*datalog.Composite); !ok {
		t.Fatalf("row 4: got %T, want *datalog.Composite array", got[4])
	}
	if b, ok := got[5].(datalog.Bool); !ok || !bool(b) {
		t.Fatalf("row 5: got %T(%v), want Bool(true)", got[5], got[5])
	}
	if _, ok := got[6].(datalog.Null); !ok {
		t.Fatalf("row 6: got %T(%v), want Null", got[6], got[6])
	}
	if _, ok := got[7].(datalog.Null); !ok {
		t.Fatalf("row 7: got %T(%v), want Null", got[7], got[7])
	}

	// 2. Verify Datalog destructuring patterns, @json_each, and @contains on
	// unescaped JSON strings, AND pushdown bound matching on canonical Composite
	// (despite non-canonical {"b":2,"a":...} byte layout in Parquet + Bloom filter!).
	wantComp, err := datalog.ParseComposite([]byte(`{"a":{"cmd":"C:\\Users\\Public\\svchosts.exe","pid":8176},"b":2}`))
	if err != nil {
		t.Fatal(err)
	}
	var compMatches int
	for row, err := range db.QueryPushdown(ctx, datalog.PushdownQuery{
		Predicate: "ev", Arity: 2,
		Bound: []datalog.BoundTerm{{Position: 1, Values: []datalog.Constant{wantComp}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		if row[0] != datalog.Integer(1) {
			t.Errorf("unexpected row matching composite: %v", row)
		}
		compMatches++
	}
	if compMatches != 1 {
		t.Fatalf("composite pushdown bound matched %d rows, want 1", compMatches)
	}

	rs, err := syntax.ParseAll(`
		nested_cmd(Id, Cmd, Pid) :- ev(Id, {a: {cmd: Cmd, pid: Pid}}).
		autorun_hit(Id) :- ev(Id, Val), @contains(Val, "C:\\Users\\Public\\Libraries\\.x\\svchosts.exe").
		arr_elem(Id, E) :- ev(Id, Arr), @json_each(Arr, E).
		exact_num(Id) :- ev(Id, 26100).
	`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(ctx, db)
	if err != nil {
		t.Fatal(err)
	}

	checkCount := func(pred string, arity, want int) {
		t.Helper()
		var n int
		for _, err := range out.Facts(ctx, pred, arity) {
			if err != nil {
				t.Fatal(err)
			}
			n++
		}
		if n != want {
			t.Errorf("%s/%d: got %d facts, want %d", pred, arity, n, want)
		}
	}
	checkCount("nested_cmd", 3, 1)
	checkCount("autorun_hit", 1, 1)
	checkCount("arr_elem", 2, 2)
	checkCount("exact_num", 1, 1)
}

func TestFactCountManifestAndEmptyUnnest(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Write a 0-row Parquet file with a LIST column (mirrors rejects.parquet).
	emptyPath := filepath.Join(dir, "empty.parquet")
	ef, err := os.Create(emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	ew := parquet.NewGenericWriter[unnestRow](ef)
	if err := ew.Close(); err != nil {
		t.Fatal(err)
	}
	_ = ef.Close()

	// Write two partition files to test Manifest-backed FactCount on lazy partitions.
	for _, host := range []string{"h1", "h2"} {
		hDir := filepath.Join(dir, host)
		if err := os.MkdirAll(hDir, 0o755); err != nil {
			t.Fatal(err)
		}
		pf, err := os.Create(filepath.Join(hDir, "items.parquet"))
		if err != nil {
			t.Fatal(err)
		}
		pw := parquet.NewGenericWriter[unnestRow](pf)
		if _, err := pw.Write([]unnestRow{
			{ID: 1, Tags: []string{"a", "b"}},
			{ID: 2, Tags: []string{"c"}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}
		_ = pf.Close()
	}

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: "empty.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "empty_plain", Columns: []string{"id"}},
					{Name: "empty_unnest", Columns: []string{"id", "tags"}, Unnest: "tags"},
					{Name: "empty_omit", Columns: []string{"id"}, OmitNull: true},
				},
			},
			{
				PartitionColumn: "host",
				PartitionGlob:   "{host}/items.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "item", Columns: []string{"id"}},
					{Name: "item_tag", Columns: []string{"id", "tags"}, Unnest: "tags"},
				},
			},
		},
	}

	db, err := parquetedb.OpenLocal(ctx, cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := db.FactCount("empty_plain", 1); got != 0 {
		t.Errorf("empty_plain FactCount = %d, want 0", got)
	}
	if got := db.FactCount("empty_unnest", 2); got != 0 {
		t.Errorf("empty_unnest FactCount = %d, want 0", got)
	}
	if got := db.FactCount("empty_omit", 1); got != 0 {
		t.Errorf("empty_omit FactCount = %d, want 0", got)
	}
	// Lazy partition without manifest: item/2 is unknown (-1).
	if got := db.FactCount("item", 2); got != -1 {
		t.Errorf("lazy item FactCount without manifest = %d, want -1", got)
	}

	manifest, err := db.ExportManifest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	// Re-open lazily WITH Manifest: item/2 should report exact count 4 without opening h2!
	mdb, err := parquetedb.OpenLocal(ctx, cfg, dir, parquetedb.Options{Manifest: manifest})
	if err != nil {
		t.Fatal(err)
	}
	defer mdb.Close()
	if got := mdb.FactCount("item", 2); got != 4 {
		t.Errorf("manifest-backed item FactCount = %d, want 4", got)
	}
	// Non-empty unnest remains -1 even with manifest.
	if got := mdb.FactCount("item_tag", 3); got != -1 {
		t.Errorf("non-empty item_tag FactCount = %d, want -1", got)
	}
}

// TestWindowsSilverRealWorld runs real-world DFIR queries against Magpie's
// Windows 11 silver Parquet artifacts when samples/windows-silver is present
// locally, verifying JSON destructuring, wide wildcard joins, unnest, Bloom
// pruning, and pushdown-vs-memory equivalence.
func TestWindowsSilverRealWorld(t *testing.T) {
	candidates := []string{
		filepath.Join("..", "samples", "windows-silver"),
	}
	if envDir := os.Getenv("DATALOG_WINDOWS_SILVER_DIR"); envDir != "" {
		candidates = append([]string{envDir}, candidates...)
	}
	var sampleDir string
	for _, c := range candidates {
		if info, err := os.Stat(filepath.Join(c, "processes.parquet")); err == nil && !info.IsDir() {
			sampleDir = c
			break
		}
	}
	if sampleDir == "" {
		t.Skip("samples/windows-silver not present")
	}

	ctx := context.Background()
	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{File: "processes.parquet", Predicates: []parquetedb.PredicateSpec{{Name: "process"}}},
			{File: "files.parquet", Predicates: []parquetedb.PredicateSpec{{Name: "file"}}},
			{File: "autoruns.parquet", Predicates: []parquetedb.PredicateSpec{{Name: "autorun"}}},
			{File: "amcache.parquet", Predicates: []parquetedb.PredicateSpec{{Name: "amcache"}}},
			{File: "scheduled_tasks.parquet", Predicates: []parquetedb.PredicateSpec{{Name: "scheduled_task"}}},
			{
				File: "events.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "event", Columns: []string{"time", "log_file", "record_id", "provider", "event_id", "level", "channel", "hostname", "user_sid", "pid", "tid"}},
					{Name: "event_detail", Columns: []string{"log_file", "record_id", "event_data", "user_data", "message"}},
				},
			},
			{
				File: "rejects.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "reject", Columns: []string{"table_name", "line", "reason", "raw"}},
					{Name: "reject_col", Columns: []string{"table_name", "line", "columns"}, Unnest: "columns"},
				},
			},
		},
	}
	pqDB, err := parquetedb.OpenLocal(ctx, cfg, sampleDir, parquetedb.Options{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer pqDB.Close()

	if got := pqDB.FactCount("reject_col", 3); got != 0 {
		t.Errorf("reject_col FactCount = %d, want 0", got)
	}

	// Materialize into memory.Database for exact pushdown equivalence check.
	var mb memory.Builder
	for pa := range pqDB.PredicateCounts() {
		for row, err := range pqDB.Facts(ctx, pa.Name, pa.Arity) {
			if err != nil {
				t.Fatal(err)
			}
			mb.AddFact(datalog.Fact{Name: pa.Name, Terms: row})
		}
	}
	memDB := mb.Build()

	rules := `
		% 1. Cross-artifact autorun match (requires decoded unescaped JSON autorun.value!)
		public_file(Path) :- file(Path, ?, ?, ?), @starts_with(Path, "C:\\Users\\Public\\").
		public_autorun(Path, Name, Val) :-
			public_file(Path),
			autorun(?, ?, Name, ?, ?, Val, ?),
			@contains(Val, Path).

		% 2. JSON destructuring directly on Security 4720 EventData!
		created_user(Time, User) :-
			event(Time, "Security.evtx", RecId, ?, 4720, ?, ?, ?, ?, ?, ?),
			event_detail("Security.evtx", RecId, {"TargetUserName": User}, ?, ?).

		% 3. JSON destructuring on scheduled_tasks.actions!
		task_exec(Path, Cmd) :-
			scheduled_task(Path, ?, ?, ?, ?, {"Exec": {"Command": Cmd}}, ?).

		% 4. Wide self-join with 17 '?' wildcards (must compile & run directly!)
		parent_edge(P, C) :- process(C, P, ?, ?, ?, ?, ?, ?, ?, ?, ?).
		ancestor(A, D) :- parent_edge(A, D).
		ancestor(A, D) :- parent_edge(A, M), ancestor(M, D).
		suspect_ancestry(AncPid, AncName, SusPid, SusName) :-
			process(SusPid, ?, SusName, ?, SusPath, ?, ?, ?, ?, ?, ?),
			@contains(SusPath, "Users\\Public"),
			ancestor(AncPid, SusPid),
			process(AncPid, ?, AncName, ?, ?, ?, ?, ?, ?, ?, ?).

		% 5. Case-insensitive join between lowercase amcache.file_path and mixed-case files.path via @lower!
		amcache_on_disk(FilePath, Sha1) :-
			amcache(AmPath, ?, Sha1, ?, ?, ?, ?, ?, ?, ?),
			file(FilePath, ?, ?, ?),
			@lower(FilePath, AmPath).
	`
	rs, err := syntax.ParseAll(rules)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	pqOut, err := tr.Transform(ctx, pqDB)
	if err != nil {
		t.Fatalf("parquet Transform: %v", err)
	}
	memOut, err := tr.Transform(ctx, memDB)
	if err != nil {
		t.Fatalf("memory Transform: %v", err)
	}

	collect := func(db datalog.Database, pred string, arity int) []string {
		var out []string
		for row, err := range db.Facts(ctx, pred, arity) {
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%v", row))
		}
		sort.Strings(out)
		return out
	}

	checks := []struct {
		pred    string
		arity   int
		minRows int
	}{
		{"public_autorun", 3, 1},
		{"created_user", 2, 1},
		{"task_exec", 2, 1},
		{"suspect_ancestry", 4, 1},
		{"amcache_on_disk", 2, 1},
	}
	for _, c := range checks {
		gotPQ := collect(pqOut, c.pred, c.arity)
		gotMem := collect(memOut, c.pred, c.arity)
		if len(gotPQ) < c.minRows {
			t.Errorf("%s/%d: got %d rows, want >= %d", c.pred, c.arity, len(gotPQ), c.minRows)
		}
		if len(gotPQ) != len(gotMem) {
			t.Errorf("%s/%d: parquet=%d rows != memory=%d rows", c.pred, c.arity, len(gotPQ), len(gotMem))
			continue
		}
		for i := range gotPQ {
			if gotPQ[i] != gotMem[i] {
				t.Errorf("%s/%d row %d mismatch:\n  pq:  %s\n  mem: %s", c.pred, c.arity, i, gotPQ[i], gotMem[i])
			}
		}
	}
}
