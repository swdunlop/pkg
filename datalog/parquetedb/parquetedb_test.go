package parquetedb_test

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
	"swdunlop.dev/pkg/datalog/parquetedb/internal/s3sim"
)

type processRow struct {
	PID        int64   `parquet:"pid"`
	ParentPID  int64   `parquet:"parent_pid"`
	Name       string  `parquet:"name"`
	FilePath   string  `parquet:"file_path"`
	FileSHA256 *string `parquet:"file_sha256,optional"`
	Inode      uint64  `parquet:"inode"`
	IsRoot     bool    `parquet:"is_root"`
	StartedAt  int64   `parquet:"started_at,timestamp(millisecond)"`
}

type groupRow struct {
	GroupName string   `parquet:"group_name"`
	Members   []string `parquet:"members,list"`
}

type fileRow struct {
	Path    string `parquet:"path"`
	Size    int64  `parquet:"size"`
	Mtime   int64  `parquet:"mtime,timestamp(microsecond)"`
	SHA256  string `parquet:"sha256"`
	Owner   string `parquet:"owner,dict"`
	Perm    uint32 `parquet:"perm"`
	ExtraA  string `parquet:"extra_a"`
	ExtraB  string `parquet:"extra_b"`
	ExtraC  string `parquet:"extra_c"`
	ExtraD  string `parquet:"extra_d"`
}

func strPtr(s string) *string { return &s }

func writeParquetFile[T any](t *testing.T, path string, rows []T, opts ...parquet.WriterOption) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[T](f, opts...)
	if _, err := w.Write(rows); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func simOpener(dir string, cfg s3sim.Config) (parquetedb.SourceOpener, map[string]*s3sim.ReaderAt) {
	sims := map[string]*s3sim.ReaderAt{}
	opener := func(ctx context.Context, rel string) (rangereader.RangeSource, io.Closer, error) {
		full := filepath.Join(dir, rel)
		f, err := os.Open(full)
		if err != nil {
			return nil, nil, err
		}
		sim, err := s3sim.NewFile(f, cfg)
		if err != nil {
			_ = f.Close()
			return nil, nil, err
		}
		sims[rel] = sim
		return sim, f, nil
	}
	return opener, sims
}

func TestSmallTableSingleGetTypesOmitNullAndUnnest(t *testing.T) {
	dir := t.TempDir()
	const bigInode uint64 = math.MaxInt64 + 77
	t0 := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 6, 15, 10, 0, 0, 250_000_000, time.UTC)

	writeParquetFile(t, filepath.Join(dir, "processes.parquet"), []processRow{
		{PID: 100, ParentPID: 1, Name: "sshd", FilePath: "/usr/sbin/sshd", FileSHA256: strPtr("aaa111"), Inode: 42, IsRoot: true, StartedAt: t0.UnixMilli()},
		{PID: 200, ParentPID: 100, Name: "beacon", FilePath: "/tmp/beacon", FileSHA256: nil, Inode: bigInode, IsRoot: false, StartedAt: t1.UnixMilli()},
	})
	writeParquetFile(t, filepath.Join(dir, "groups.parquet"), []groupRow{
		{GroupName: "wheel", Members: []string{"alice", "bob"}},
		{GroupName: "empty", Members: nil},
		{GroupName: "ops", Members: []string{"carol"}},
	})

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: "processes.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "process", Columns: []string{"pid", "parent_pid", "name", "file_path", "inode", "is_root", "started_at"}},
					{Name: "process_hash", Columns: []string{"pid", "file_sha256"}, OmitNull: true},
				},
			},
			{
				File: "groups.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "group_member", Columns: []string{"group_name", "members"}, Unnest: "members"},
				},
			},
		},
	}

	opener, sims := simOpener(dir, s3sim.Config{})
	db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Check automatic declarations and types.
	declMap := map[string]datalog.Declaration{}
	for d := range db.Declarations() {
		declMap[d.Name] = d
	}
	pd := declMap["process"]
	if len(pd.Terms) != 7 || pd.Terms[4].Type != datalog.TermUint || pd.Terms[5].Type != datalog.TermBool || pd.Terms[6].Type != datalog.TermString {
		t.Fatalf("unexpected process declaration: %+v", pd)
	}

	// Check CountedDatabase (exact for process, -1 for omit_null / unnest).
	if got := db.FactCount("process", 7); got != 2 {
		t.Fatalf("FactCount(process/7) = %d, want 2", got)
	}
	if got := db.FactCount("process_hash", 2); got != -1 {
		t.Fatalf("FactCount(process_hash/2) = %d, want -1", got)
	}

	// Query process rows and verify Uint64 + fixed-width UTC timestamp ordering.
	var rows [][]datalog.Constant
	for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "process",
		Arity:     7,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}
	if rows[1][4] != datalog.Uint(bigInode) {
		t.Fatalf("inode = %T(%v), want Uint(%d)", rows[1][4], rows[1][4], bigInode)
	}
	ts0 := string(rows[0][6].(datalog.String))
	ts1 := string(rows[1][6].(datalog.String))
	if ts0 != "2026-06-15T10:00:00.000Z" || ts1 != "2026-06-15T10:00:00.250Z" || !(ts0 < ts1) {
		t.Fatalf("timestamps not fixed-width chronological RFC3339: %q vs %q", ts0, ts1)
	}

	// Query process_hash: omit_null must skip PID 200.
	var hashes [][]datalog.Constant
	for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "process_hash",
		Arity:     2,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, row)
	}
	if len(hashes) != 1 || hashes[0][0] != datalog.Integer(100) || hashes[0][1] != datalog.String("aaa111") {
		t.Fatalf("process_hash = %v, want [[100 aaa111]]", hashes)
	}

	// Small table S3 contract: 1 GET, 1 Wave, 0 OverlapBytes!
	st := sims["processes.parquet"].Stats()
	if st.Gets != 1 || st.Waves != 1 || st.OverlapBytes != 0 {
		t.Fatalf("processes.parquet S3 stats = %+v, want Gets=1 Waves=1 Overlap=0", st)
	}

	// Query group_member with unnest + pushdown on member="bob".
	var members [][]datalog.Constant
	for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "group_member",
		Arity:     2,
		Bound:     []datalog.BoundTerm{{Position: 1, Values: []datalog.Constant{datalog.String("bob")}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, row)
	}
	if len(members) != 1 || members[0][0] != datalog.String("wheel") || members[0][1] != datalog.String("bob") {
		t.Fatalf("group_member(bob) = %v, want [[wheel bob]]", members)
	}
}

func TestMultiRowGroupPruningAndS3Budgets(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "files.parquet")

	// Build 100,000 sorted rows across 20 row groups (5,000 rows/RG), with
	// Page Indexes, Bloom filters on sha256, and dictionary encoding on owner,
	// plus 4 wide payload columns (extra_a..d) to test column projection!
	const (
		numRGs    = 20
		rowsPerRG = 5000
		totalRows = numRGs * rowsPerRG
	)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[fileRow](f,
		parquet.PageBufferSize(16<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "sha256")),
	)
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pad := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" // 64B payload per extra col
	batch := make([]fileRow, rowsPerRG)
	for rg := range numRGs {
		owner := fmt.Sprintf("user_%02d", rg) // distinct low-cardinality owner per RG
		for j := range rowsPerRG {
			id := rg*rowsPerRG + j
			prefix := "/var/data"
			if rg == 17 {
				prefix = "/tmp/suspect"
			}
			batch[j] = fileRow{
				Path:   fmt.Sprintf("%s/rg%02d/file_%06d.bin", prefix, rg, id),
				Size:   int64(id * 10),
				Mtime:  baseTime.Add(time.Duration(id) * time.Second).UnixMicro(),
				SHA256: fmt.Sprintf("hash_%06d_%02d", id, rg),
				Owner:  owner,
				Perm:   0o644,
				ExtraA: pad + fmt.Sprintf("a%06d", id),
				ExtraB: pad + fmt.Sprintf("b%06d", id),
				ExtraC: pad + fmt.Sprintf("c%06d", id),
				ExtraD: pad + fmt.Sprintf("d%06d", id),
			}
		}
		if _, err := w.Write(batch); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	info, _ := f.Stat()
	_ = f.Close()
	fileSize := info.Size()

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: "files.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "file_wide", Columns: []string{"path", "size", "mtime", "sha256", "owner", "perm", "extra_a", "extra_b", "extra_c", "extra_d"}},
					{Name: "file_meta", Columns: []string{"path", "sha256"}},
				},
			},
		},
	}

	// 1. Point lookup on sorted `path` with narrow projection: verify tight S3 budget.
	t.Run("point_lookup_sorted_path", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{TTFB: 25 * time.Millisecond})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		targetPath := "/tmp/suspect/rg17/file_087500.bin"
		var got [][]datalog.Constant
		for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     2,
			Bound:     []datalog.BoundTerm{{Position: 0, Values: []datalog.Constant{datalog.String(targetPath)}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, row)
		}
		if len(got) != 1 || got[0][1] != datalog.String("hash_087500_17") {
			t.Fatalf("point lookup = %v", got)
		}

		st := sims["files.parquet"].Stats()
		t.Logf("point lookup stats (fileSize=%d): %+v", fileSize, st)
		if st.OverlapBytes != 0 {
			t.Fatalf("OverlapBytes = %d, want 0", st.OverlapBytes)
		}
		if st.Waves > 3 {
			t.Fatalf("Waves = %d, want <= 3", st.Waves)
		}
		if st.Gets > 5 {
			t.Fatalf("Gets = %d, want <= 5", st.Gets)
		}
		if st.SimulatedDuration >= 100*time.Millisecond {
			t.Fatalf("SimulatedDuration = %v, want < 100ms", st.SimulatedDuration)
		}
		if st.BytesRead >= fileSize/5 {
			t.Fatalf("BytesRead = %d (fileSize=%d), expected heavy pruning", st.BytesRead, fileSize)
		}
	})

	// 2. Prefix pushdown (@starts_with "/tmp/suspect/") touches only RG 17.
	t.Run("prefix_pushdown", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     2,
			Ranges:    []datalog.RangeTerm{{Position: 0, Prefix: "/tmp/suspect/"}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != rowsPerRG {
			t.Fatalf("prefix count = %d, want %d", count, rowsPerRG)
		}
		st := sims["files.parquet"].Stats()
		if st.OverlapBytes != 0 || st.Waves > 3 || st.BytesRead >= fileSize/4 {
			t.Fatalf("prefix pushdown did not prune cleanly: %+v (fileSize=%d)", st, fileSize)
		}
	})

	// 3. Bloom filter pruning on unsorted `sha256` (absent key drops all RGs without Wave 3!).
	t.Run("bloom_filter_miss", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     2,
			Bound:     []datalog.BoundTerm{{Position: 1, Values: []datalog.Constant{datalog.String("hash_does_not_exist")}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != 0 {
			t.Fatalf("bloom miss count = %d, want 0", count)
		}
		st := sims["files.parquet"].Stats()
		t.Logf("bloom miss stats (fileSize=%d): %+v", fileSize, st)
		if st.OverlapBytes != 0 || st.Waves > 2 || st.BytesRead >= fileSize/4 {
			t.Fatalf("bloom miss did not prune cleanly: %+v (fileSize=%d)", st, fileSize)
		}
	})

	// 4. Dictionary-page pruning on low-cardinality `owner` (single RG matches).
	t.Run("dictionary_pruning", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_wide",
			Arity:     10,
			Projected: []bool{true, false, false, false, true, false, false, false, false, false},
			Bound:     []datalog.BoundTerm{{Position: 4, Values: []datalog.Constant{datalog.String("user_05")}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != rowsPerRG {
			t.Fatalf("owner count = %d, want %d", count, rowsPerRG)
		}
		st := sims["files.parquet"].Stats()
		t.Logf("dict + col projection stats (fileSize=%d): %+v", fileSize, st)
		if st.OverlapBytes != 0 || st.BytesRead >= fileSize/5 {
			t.Fatalf("dict + projection did not prune: %+v (fileSize=%d)", st, fileSize)
		}
	})

	// 5. Column projection test: reading 2 of 10 columns reads far fewer bytes than all 10.
	t.Run("column_projection_bytes", func(t *testing.T) {
		openerNarrow, simsNarrow := simOpener(dir, s3sim.Config{})
		dbNarrow, err := parquetedb.OpenSources(context.Background(), cfg, openerNarrow, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer dbNarrow.Close()
		for _, err := range dbNarrow.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_wide",
			Arity:     10,
			Projected: []bool{true, true, false, false, false, false, false, false, false, false},
		}) {
			if err != nil {
				t.Fatal(err)
			}
		}

		openerFull, simsFull := simOpener(dir, s3sim.Config{})
		dbFull, err := parquetedb.OpenSources(context.Background(), cfg, openerFull, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer dbFull.Close()
		for _, err := range dbFull.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_wide",
			Arity:     10,
		}) {
			if err != nil {
				t.Fatal(err)
			}
		}

		narrowBytes := simsNarrow["files.parquet"].Stats().BytesRead
		fullBytes := simsFull["files.parquet"].Stats().BytesRead
		t.Logf("column projection: narrow=%d bytes vs full=%d bytes", narrowBytes, fullBytes)
		if narrowBytes >= fullBytes/2 {
			t.Fatalf("expected narrowBytes (%d) << fullBytes (%d)", narrowBytes, fullBytes)
		}
	})
}

func TestPartitionedMultiHostFleetPruning(t *testing.T) {
	dir := t.TempDir()
	for _, host := range []string{"ws01", "ws02", "ws03"} {
		writeParquetFile(t, filepath.Join(dir, "hosts", host, "processes.parquet"), []processRow{
			{PID: 10, ParentPID: 1, Name: "init", FilePath: "/sbin/init", Inode: 1, IsRoot: true, StartedAt: 1000},
			{PID: 20, ParentPID: 10, Name: "agent_" + host, FilePath: "/tmp/" + host, Inode: 2, IsRoot: false, StartedAt: 2000},
		})
	}

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				PartitionColumn: "host",
				Partitions: []parquetedb.PartitionEntry{
					{Key: "ws01", File: "hosts/ws01/processes.parquet"},
					{Key: "ws02", File: "hosts/ws02/processes.parquet"},
					{Key: "ws03", File: "hosts/ws03/processes.parquet"},
				},
				Predicates: []parquetedb.PredicateSpec{
					{Name: "host_proc", Columns: []string{"pid", "name", "file_path"}},
				},
			},
		},
	}

	opener, sims := simOpener(dir, s3sim.Config{})
	db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{LazyFooters: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Only ws01 (first partition) was opened for schema discovery; ws02 and ws03 untouched.
	if _, opened := sims["hosts/ws02/processes.parquet"]; opened {
		t.Fatal("ws02 should not be opened eagerly")
	}
	if _, opened := sims["hosts/ws03/processes.parquet"]; opened {
		t.Fatal("ws03 should not be opened eagerly")
	}

	// Query bound to host = "ws02": must open ws02 and NEVER touch ws03!
	var got [][]datalog.Constant
	for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "host_proc",
		Arity:     4,
		Bound:     []datalog.BoundTerm{{Position: 0, Values: []datalog.Constant{datalog.String("ws02")}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if len(got) != 2 || got[0][0] != datalog.String("ws02") || got[1][2] != datalog.String("agent_ws02") {
		t.Fatalf("host_proc(ws02) = %v", got)
	}
	if _, opened := sims["hosts/ws03/processes.parquet"]; opened {
		t.Fatal("ws03 should never have been opened when host=ws02 was bound!")
	}
}
