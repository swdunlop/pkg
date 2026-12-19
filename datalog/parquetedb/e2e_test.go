package parquetedb_test

import (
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
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

// TestEndToEndMultiStratumPushdownOverS3Sim runs a realistic multi-stratum DFIR
// intrusion-detection ruleset where Stratum 1 finds suspect /tmp/ process paths
// in a tiny processes.parquet table and Stratum 2 probes a large 100k-row
// files.parquet table—verifying via s3sim.Stats that files.parquet is never
// full-scanned and meets tight S3 GET/wave/overlap budgets.
func TestEndToEndMultiStratumPushdownOverS3Sim(t *testing.T) {
	dir := t.TempDir()

	// Small processes table (<= 64 KiB -> 1 GET, 1 wave).
	writeParquetFile(t, filepath.Join(dir, "processes.parquet"), []processRow{
		{PID: 1, ParentPID: 0, Name: "systemd", FilePath: "/sbin/init", Inode: 1, IsRoot: true, StartedAt: 1000},
		{PID: 400, ParentPID: 1, Name: "sshd", FilePath: "/usr/sbin/sshd", Inode: 2, IsRoot: true, StartedAt: 2000},
		{PID: 999, ParentPID: 400, Name: "implant", FilePath: "/tmp/suspect/rg17/file_087500.bin", Inode: 999, IsRoot: false, StartedAt: 3000},
	})

	// Large sorted files table (100k rows across 20 row groups, ~35 MB).
	filesPath := filepath.Join(dir, "files.parquet")
	f, err := os.Create(filesPath)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[fileRow](f,
		parquet.PageBufferSize(16<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "sha256")),
	)
	const numRGs, rowsPerRG = 20, 5000
	pad := "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
	batch := make([]fileRow, rowsPerRG)
	for rg := range numRGs {
		for j := range rowsPerRG {
			id := rg*rowsPerRG + j
			prefix := "/var/data"
			if rg == 17 {
				prefix = "/tmp/suspect"
			}
			batch[j] = fileRow{
				Path:   fmt.Sprintf("%s/rg%02d/file_%06d.bin", prefix, rg, id),
				Size:   int64(id * 10),
				Mtime:  int64(id) * 1_000_000,
				SHA256: fmt.Sprintf("hash_%06d_%02d", id, rg),
				Owner:  fmt.Sprintf("user_%02d", rg),
				Perm:   0o755,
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
	filesSize := info.Size()

	// Unused huge table: should never even be queried by Transform.
	writeParquetFile(t, filepath.Join(dir, "unused.parquet"), []processRow{
		{PID: 1, Name: "unused", FilePath: "/unused"},
	})

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: "processes.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "process", Columns: []string{"pid", "parent_pid", "file_path", "name"}},
				},
			},
			{
				File: "files.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "files", Columns: []string{"path", "size", "sha256"}},
				},
			},
			{
				File: "unused.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "unused", Columns: []string{"pid", "name"}},
				},
			},
		},
	}

	opener, sims := simOpener(dir, s3sim.Config{TTFB: 25 * time.Millisecond})
	edb, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()

	rulesSrc := `
		%% Suspect processes running out of /tmp/.
		implant_path(Path) :- process(?, ?, Path, ?), @starts_with(Path, "/tmp/").

		%% Resolve on-disk hash for any suspect process path.
		implant_on_disk(Path, Sha256) :- implant_path(Path), files(Path, ?, Sha256).
	`
	rs, err := syntax.ParseAll(rulesSrc)
	if err != nil {
		t.Fatal(err)
	}
	var decls []datalog.Declaration
	for d := range edb.Declarations() {
		decls = append(decls, d)
	}

	tr, err := seminaive.New(
		seminaive.WithDeclarations(decls),
		seminaive.WithProvenance(),
	).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}
	prov, ok := seminaive.ProvenanceOf(out)
	if !ok {
		t.Fatal("expected Provenance on output database")
	}

	// Verify exact derived fact.
	var got [][]datalog.Constant
	for row, _ := range out.Facts(context.Background(), "implant_on_disk", 2) {
		got = append(got, row)
	}
	if len(got) != 1 || got[0][0] != datalog.String("/tmp/suspect/rg17/file_087500.bin") || got[0][1] != datalog.String("hash_087500_17") {
		t.Fatalf("implant_on_disk = %v", got)
	}

	// Verify provenance tree explains the full derivation down to both Parquet EDB facts!
	tree, ok := prov.ExplainTree(datalog.Fact{
		Name:  "implant_on_disk",
		Terms: []datalog.Constant{datalog.String("/tmp/suspect/rg17/file_087500.bin"), datalog.String("hash_087500_17")},
	})
	if !ok || tree.Base || len(tree.Body) != 2 {
		t.Fatalf("unexpected ExplainTree: ok=%v %+v", ok, tree)
	}

	// Verify S3 budgets on both tables!
	procStats := sims["processes.parquet"].Stats()
	if procStats.Gets != 1 || procStats.Waves != 1 || procStats.OverlapBytes != 0 {
		t.Fatalf("processes.parquet S3 stats = %+v, want Gets=1 Waves=1 Overlap=0", procStats)
	}

	filesStats := sims["files.parquet"].Stats()
	t.Logf("E2E Stratum 2 files.parquet S3 stats (fileSize=%d): %+v", filesSize, filesStats)
	if filesStats.OverlapBytes != 0 {
		t.Fatalf("files.parquet OverlapBytes = %d, want 0", filesStats.OverlapBytes)
	}
	if filesStats.Waves > 3 {
		t.Fatalf("files.parquet Waves = %d, want <= 3", filesStats.Waves)
	}
	if filesStats.Gets > 5 {
		t.Fatalf("files.parquet Gets = %d, want <= 5", filesStats.Gets)
	}
	if filesStats.BytesRead >= filesSize/10 {
		t.Fatalf("files.parquet BytesRead = %d (fileSize=%d), expected < 10%% of file", filesStats.BytesRead, filesSize)
	}
	if filesStats.SimulatedDuration >= 100*time.Millisecond {
		t.Fatalf("files.parquet SimulatedDuration = %v, want < 100ms", filesStats.SimulatedDuration)
	}
}
