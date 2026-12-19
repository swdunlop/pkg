package parquetedb_test

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/parquetedb/internal/s3sim"
)

func TestInRangeBloomFilterPruningAndBatchProbe(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "files.parquet")

	const numRGs, rowsPerRG = 20, 5000
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[fileRow](f,
		parquet.PageBufferSize(16<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "sha256")),
	)
	pad := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
	batch := make([]fileRow, rowsPerRG)
	for rg := range numRGs {
		for j := range rowsPerRG {
			id := rg*rowsPerRG + j
			batch[j] = fileRow{
				Path:   fmt.Sprintf("/data/rg%02d/file_%06d.bin", rg, id),
				Size:   int64(id),
				Mtime:  int64(id) * 1000,
				SHA256: fmt.Sprintf("hash_%06d_%02d", id, rg),
				Owner:  fmt.Sprintf("user_%02d", rg),
				Perm:   0o644,
				ExtraA: pad, ExtraB: pad, ExtraC: pad, ExtraD: pad,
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
					{Name: "file_meta", Columns: []string{"path", "sha256"}},
				},
			},
		},
	}

	// 1. In-range Bloom filter miss: "hash_052500_99" lies strictly inside RG 10's
	// [hash_050000_10, hash_054999_10] min/max, so Wave 1 does NOT prune RG 10,
	// and Wave 2's Bloom filter MUST prune RG 10 before Wave 3!
	t.Run("in_range_bloom_miss", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{TTFB: 25 * time.Millisecond})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     2,
			Bound:     []datalog.BoundTerm{{Position: 1, Values: []datalog.Constant{datalog.String("hash_052500_99")}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != 0 {
			t.Fatalf("count = %d, want 0", count)
		}
		st := sims["files.parquet"].Stats()
		t.Logf("in-range bloom miss stats (fileSize=%d): %+v", fileSize, st)
		if st.OverlapBytes != 0 {
			t.Fatalf("OverlapBytes = %d, want 0", st.OverlapBytes)
		}
		if st.Waves > 2 {
			t.Fatalf("Waves = %d, want <= 2 (Wave 2 Bloom filter should drop RG before Wave 3)", st.Waves)
		}
		if st.BytesRead >= fileSize/20 {
			t.Fatalf("BytesRead = %d (fileSize=%d), expected tiny bloom read only", st.BytesRead, fileSize)
		}
	})

	// 2. 500-key batch probe across sorted paths (clustered in RG 3 and RG 14).
	t.Run("batch_500_keys_sorted_path", func(t *testing.T) {
		opener, sims := simOpener(dir, s3sim.Config{TTFB: 25 * time.Millisecond})
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		keys := make([]datalog.Constant, 0, 500)
		for i := range 250 {
			keys = append(keys, datalog.String(fmt.Sprintf("/data/rg03/file_%06d.bin", 3*rowsPerRG+i*4)))
			keys = append(keys, datalog.String(fmt.Sprintf("/data/rg14/file_%06d.bin", 14*rowsPerRG+i*4)))
		}

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     2,
			Bound:     []datalog.BoundTerm{{Position: 0, Values: keys}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != 500 {
			t.Fatalf("batch 500-key count = %d, want 500", count)
		}
		st := sims["files.parquet"].Stats()
		t.Logf("500-key batch stats (fileSize=%d): %+v", fileSize, st)
		if st.OverlapBytes != 0 {
			t.Fatalf("OverlapBytes = %d, want 0", st.OverlapBytes)
		}
		if st.Waves > 3 {
			t.Fatalf("Waves = %d, want <= 3", st.Waves)
		}
		if st.Gets > 10 {
			t.Fatalf("Gets = %d, want <= 10", st.Gets)
		}
	})
}

func TestManifestPruningSkipsColdFootersAndOpenZip(t *testing.T) {
	dir := t.TempDir()
	// Create 3 host files with disjoint PID ranges: [100..199], [200..299], [300..399].
	for hi, host := range []string{"ws01", "ws02", "ws03"} {
		basePID := int64((hi + 1) * 100)
		writeParquetFile(t, filepath.Join(dir, "hosts", host, "processes.parquet"), []processRow{
			{PID: basePID, ParentPID: 1, Name: "proc_" + host, FilePath: "/bin/" + host, Inode: uint64(basePID)},
			{PID: basePID + 1, ParentPID: basePID, Name: "child_" + host, FilePath: "/tmp/" + host, Inode: uint64(basePID + 1)},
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

	// Build & serialize Manifest once.
	initDB, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := initDB.ExportManifest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = initDB.Close()

	var buf bytes.Buffer
	if err := manifest.WriteManifest(&buf); err != nil {
		t.Fatal(err)
	}
	loadedManifest, err := parquetedb.ReadManifest(&buf)
	if err != nil {
		t.Fatal(err)
	}

	// Re-open with LazyFooters + Manifest, and query by PID=201 (WITHOUT binding host!).
	// Manifest must prune ws03 completely so ws03's footer is NEVER opened!
	opener, sims := simOpener(dir, s3sim.Config{})
	db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{
		LazyFooters: true,
		Manifest:    loadedManifest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var got [][]datalog.Constant
	for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "host_proc",
		Arity:     4,
		Bound:     []datalog.BoundTerm{{Position: 1, Values: []datalog.Constant{datalog.Integer(201)}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if len(got) != 1 || got[0][0] != datalog.String("ws02") || got[0][2] != datalog.String("child_ws02") {
		t.Fatalf("manifest query got %v", got)
	}
	if _, opened := sims["hosts/ws03/processes.parquet"]; opened {
		t.Fatal("ws03 footer should have been pruned by Manifest before opening!")
	}

	// Verify OpenZip (with Store method for zero-copy SectionReader).
	zipPath := filepath.Join(dir, "fleet.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(zf)
	for _, host := range []string{"ws01", "ws02", "ws03"} {
		rel := "hosts/" + host + "/processes.parquet"
		raw, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil {
			t.Fatal(err)
		}
		hdr := &zip.FileHeader{Name: rel, Method: zip.Store}
		ew, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ew.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	_ = zf.Close()

	globCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				PartitionColumn: "host",
				PartitionGlob:   "hosts/{host}/processes.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "host_proc", Columns: []string{"pid", "name", "file_path"}},
				},
			},
		},
	}
	zipDB, err := parquetedb.OpenZip(context.Background(), globCfg, zipPath, parquetedb.Options{LazyFooters: true})
	if err != nil {
		t.Fatalf("OpenZip: %v", err)
	}
	defer zipDB.Close()

	var zipRows [][]datalog.Constant
	for row, err := range zipDB.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "host_proc",
		Arity:     4,
		Bound:     []datalog.BoundTerm{{Position: 0, Values: []datalog.Constant{datalog.String("ws03")}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		zipRows = append(zipRows, row)
	}
	if len(zipRows) != 2 || zipRows[0][0] != datalog.String("ws03") {
		t.Fatalf("OpenZip query got %v", zipRows)
	}
}
