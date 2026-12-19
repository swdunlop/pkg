package parquetedb_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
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

// scaleFileRow models an 11-column forensic filesystem inventory table (~3M rows).
type scaleFileRow struct {
	Path      string `parquet:"path"`
	Dir       string `parquet:"dir,dict"`
	Ext       string `parquet:"ext,dict"`
	Size      int64  `parquet:"size"`
	Inode     uint64 `parquet:"inode"`
	Mtime     int64  `parquet:"mtime,timestamp(microsecond)"`
	SHA256    string `parquet:"sha256"`
	Owner     string `parquet:"owner,dict"`
	Group     string `parquet:"group_name,dict"`
	Mode      uint32 `parquet:"mode"`
	Signature string `parquet:"signature"`
}

func fastHexHash(n int) string {
	var buf [8]byte
	for i := range 8 {
		buf[i] = byte(n >> (i * 8))
	}
	sum := sha256.Sum256(buf[:])
	return hex.EncodeToString(sum[:])
}

// build3MFilesParquet generates a realistic 3,000,000-row sorted files.parquet
// across 30 row groups (100k rows/RG), Snappy-compressed, with Page Indexes,
// Bloom filters on pseudo-random sha256, and dictionary encoding on low-card
// columns (dir, ext, owner, group_name).
func build3MFilesParquet(tb testing.TB, path string) int64 {
	tb.Helper()
	const (
		numRGs    = 30
		rowsPerRG = 100_000
	)
	f, err := os.Create(path)
	if err != nil {
		tb.Fatal(err)
	}
	w := parquet.NewGenericWriter[scaleFileRow](f,
		parquet.Compression(&parquet.Snappy),
		parquet.PageBufferSize(64<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(10, "sha256")),
	)

	exts := []string{".so", ".py", ".go", ".log", ".json", ".conf", ".bin", ".txt"}
	groups := []string{"root", "wheel", "staff", "daemon", "adm"}
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]scaleFileRow, rowsPerRG)

	for rg := range numRGs {
		owner := fmt.Sprintf("svc_%02d", rg)
		rootDir := fmt.Sprintf("/opt/app_%02d", rg)
		if rg == 22 {
			rootDir = "/tmp/staging"
		}
		for j := range rowsPerRG {
			id := rg*rowsPerRG + j
			ext := exts[id%len(exts)]
			sub := fmt.Sprintf("%s/d%03d", rootDir, j/1000)
			batch[j] = scaleFileRow{
				Path:      fmt.Sprintf("%s/f_%07d%s", sub, id, ext),
				Dir:       sub,
				Ext:       ext,
				Size:      int64(4096 + (id*17)%1_000_000),
				Inode:     uint64(10_000_000) + uint64(id),
				Mtime:     baseTime.Add(time.Duration(id) * time.Second).UnixMicro(),
				SHA256:    fastHexHash(id), // pseudo-random: RG min/max spans [000..fff] in EVERY RG!
				Owner:     owner,
				Group:     groups[id%len(groups)],
				Mode:      0o644,
				Signature: fmt.Sprintf("sig-payload-metadata-entry-%07d-verified-ok", id),
			}
		}
		if _, err := w.Write(batch); err != nil {
			tb.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			tb.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatal(err)
	}
	info, err := f.Stat()
	if err != nil {
		tb.Fatal(err)
	}
	_ = f.Close()
	return info.Size()
}

func threadSafeSimOpener(dir string, cfg s3sim.Config) (parquetedb.SourceOpener, func() map[string]s3sim.Stats) {
	var mu sync.Mutex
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
		mu.Lock()
		sims[rel] = sim
		mu.Unlock()
		return sim, f, nil
	}
	snapshot := func() map[string]s3sim.Stats {
		mu.Lock()
		defer mu.Unlock()
		out := make(map[string]s3sim.Stats, len(sims))
		for k, v := range sims {
			out[k] = v.Stats()
		}
		return out
	}
	return opener, snapshot
}

// TestS3ScaleReport benchmarks challenging 3M-row single-file and 100-host
// fleet workloads through s3sim and prints detailed S3 physics & wall timings.
// Skipped under `go test -short`.
func TestS3ScaleReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 3M-row scale report in -short mode")
	}

	dir := t.TempDir()
	filesPath := filepath.Join(dir, "files.parquet")

	genStart := time.Now()
	fileSize := build3MFilesParquet(t, filesPath)
	t.Logf("Generated 3,000,000-row files.parquet: %.1f MB (30 RGs x 100k rows, 11 cols, Snappy + Bloom + PageIndex) in %v",
		float64(fileSize)/(1<<20), time.Since(genStart).Round(time.Millisecond))

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{
			{
				File: "files.parquet",
				Predicates: []parquetedb.PredicateSpec{
					{Name: "file_meta", Columns: []string{"path", "size", "mtime", "sha256"}},
					{Name: "file_wide", Columns: []string{"path", "dir", "ext", "size", "inode", "mtime", "sha256", "owner", "group_name", "mode", "signature"}},
				},
			},
		},
	}

	simCfg := s3sim.Config{
		TTFB:           25 * time.Millisecond,
		BytesPerSecond: 80 * 1024 * 1024,
		MaxConcurrency: 16,
	}

	logStats := func(name string, rows int, wall time.Duration, st s3sim.Stats) {
		pct := 100.0 * float64(st.BytesRead) / float64(fileSize)
		t.Logf("%-38s | rows=%-7d | wall=%-9v | gets=%-4d | waves=%-2d | read=%7.2f MB (%5.2f%%) | ovlp=%d | tiny=%-2d | simS3=%v",
			name, rows, wall.Round(100*time.Microsecond), st.Gets, st.Waves,
			float64(st.BytesRead)/(1<<20), pct, st.OverlapBytes, st.TinyReads,
			st.SimulatedDuration.Round(100*time.Microsecond))
	}

	// 1A. Point lookup on sorted path (3M rows)
	t.Run("1A_3M_point_lookup_sorted_path", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		targetID := 22*100_000 + 54_321
		targetPath := fmt.Sprintf("/tmp/staging/d%03d/f_%07d%s", 54_321/1000, targetID, ".py")
		wantHash := fastHexHash(targetID)

		var got [][]datalog.Constant
		for row, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, false, true},
			Bound:     []datalog.BoundTerm{{Position: 0, Values: []datalog.Constant{datalog.String(targetPath)}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, row)
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1A 3M point lookup (sorted path)", len(got), wall, st)

		if len(got) != 1 || got[0][3] != datalog.String(wantHash) {
			t.Fatalf("unexpected result: %v", got)
		}
		if st.OverlapBytes != 0 {
			t.Fatalf("OverlapBytes = %d, want 0", st.OverlapBytes)
		}
	})

	// 1B. 500-key CLUSTERED batch probe (within RG 22)
	t.Run("1B_3M_500key_clustered_probe", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		exts := []string{".so", ".py", ".go", ".log", ".json", ".conf", ".bin", ".txt"}
		keys := make([]datalog.Constant, 500)
		for i := range 500 {
			j := 10_000 + i*10
			id := 22*100_000 + j
			keys[i] = datalog.String(fmt.Sprintf("/tmp/staging/d%03d/f_%07d%s", j/1000, id, exts[id%len(exts)]))
		}

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, false, true},
			Bound:     []datalog.BoundTerm{{Position: 0, Values: keys}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1B 3M 500-key clustered (1 RG)", count, wall, st)
		if count != 500 || st.OverlapBytes != 0 {
			t.Fatalf("count=%d overlap=%d", count, st.OverlapBytes)
		}
	})

	// 1C. 500-key SCATTERED batch probe across ALL 30 row groups!
	t.Run("1C_3M_500key_scattered_30RGs", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		exts := []string{".so", ".py", ".go", ".log", ".json", ".conf", ".bin", ".txt"}
		keys := make([]datalog.Constant, 500)
		for i := range 500 {
			rg := i % 30
			j := (i * 599) % 100_000
			id := rg*100_000 + j
			rootDir := fmt.Sprintf("/opt/app_%02d", rg)
			if rg == 22 {
				rootDir = "/tmp/staging"
			}
			keys[i] = datalog.String(fmt.Sprintf("%s/d%03d/f_%07d%s", rootDir, j/1000, id, exts[id%len(exts)]))
		}

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, false, true},
			Bound:     []datalog.BoundTerm{{Position: 0, Values: keys}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1C 3M 500-key scattered (30 RGs)", count, wall, st)
		if count != 500 || st.OverlapBytes != 0 {
			t.Fatalf("count=%d overlap=%d", count, st.OverlapBytes)
		}
	})

	// 1D. Unsorted pseudo-random SHA256 IOC hunt (HIT & MISS — RG min/max cannot prune ANY of 30 RGs!)
	t.Run("1D_3M_unsorted_sha256_bloom_hit", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		targetHash := fastHexHash(1_777_777)
		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, false, true},
			Bound:     []datalog.BoundTerm{{Position: 3, Values: []datalog.Constant{datalog.String(targetHash)}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1D 3M random SHA256 Bloom HIT", count, wall, st)
		if count != 1 || st.OverlapBytes != 0 {
			t.Fatalf("count=%d overlap=%d", count, st.OverlapBytes)
		}
	})

	t.Run("1E_3M_unsorted_sha256_bloom_miss", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		missingHash := fastHexHash(99_999_999)
		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, false, true},
			Bound:     []datalog.BoundTerm{{Position: 3, Values: []datalog.Constant{datalog.String(missingHash)}}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1E 3M random SHA256 Bloom MISS", count, wall, st)
		if count != 0 || st.OverlapBytes != 0 {
			t.Fatalf("count=%d overlap=%d", count, st.OverlapBytes)
		}
	})

	// 1F. Time-window range scan (5-minute window = 300 rows out of 3M!)
	t.Run("1F_3M_time_window_300rows", func(t *testing.T) {
		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		db, err := parquetedb.OpenSources(context.Background(), cfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		tMin := baseTime.Add(1_500_000 * time.Second).UTC().Format("2006-01-02T15:04:05.000000Z")
		tMax := baseTime.Add(1_500_299 * time.Second).UTC().Format("2006-01-02T15:04:05.000000Z")

		count := 0
		for _, err := range db.QueryPushdown(context.Background(), datalog.PushdownQuery{
			Predicate: "file_meta",
			Arity:     4,
			Projected: []bool{true, false, true, true},
			Ranges: []datalog.RangeTerm{{
				Position:     2,
				Min:          datalog.String(tMin),
				MinInclusive: true,
				Max:          datalog.String(tMax),
				MaxInclusive: true,
			}},
		}) {
			if err != nil {
				t.Fatal(err)
			}
			count++
		}
		wall := time.Since(start)
		st := snap()["files.parquet"]
		logStats("1F 3M 5-min time window (300 rows)", count, wall, st)
		if count != 300 || st.OverlapBytes != 0 {
			t.Fatalf("count=%d overlap=%d", count, st.OverlapBytes)
		}
	})

	// 1G. Multi-stratum Datalog recursive process tree -> 3M files.parquet + aggregate + Provenance!
	t.Run("1G_3M_4stratum_datalog_pipeline", func(t *testing.T) {
		// Create a small 500-row processes.parquet with a 4-hop process ancestry chain
		// leading to 3 suspect /tmp/staging binaries.
		procs := make([]processRow, 500)
		for i := range 500 {
			procs[i] = processRow{
				PID:       int64(i + 1),
				ParentPID: int64(i / 2),
				Name:      fmt.Sprintf("worker_%d", i),
				FilePath:  fmt.Sprintf("/usr/bin/worker_%d", i),
			}
		}
		exts := []string{".so", ".py", ".go", ".log", ".json", ".conf", ".bin", ".txt"}
		// Plant 3 descendant implants under PID 10 -> 100 -> 200 -> {401,402,403}.
		procs[9] = processRow{PID: 10, ParentPID: 1, Name: "sshd", FilePath: "/usr/sbin/sshd"}
		procs[99] = processRow{PID: 100, ParentPID: 10, Name: "bash", FilePath: "/bin/bash"}
		procs[199] = processRow{PID: 200, ParentPID: 100, Name: "curl", FilePath: "/usr/bin/curl"}
		for k := range 3 {
			j := 20_000 + k*5000
			id := 22*100_000 + j
			procs[400+k] = processRow{
				PID:       int64(401 + k),
				ParentPID: 200,
				Name:      fmt.Sprintf("beacon_%d", k),
				FilePath:  fmt.Sprintf("/tmp/staging/d%03d/f_%07d%s", j/1000, id, exts[id%len(exts)]),
			}
		}
		writeParquetFile(t, filepath.Join(dir, "processes.parquet"), procs)

		pipeCfg := parquetedb.Config{
			Tables: []parquetedb.TableSpec{
				{
					File: "processes.parquet",
					Predicates: []parquetedb.PredicateSpec{
						{Name: "process", Columns: []string{"pid", "parent_pid", "name", "file_path"}},
					},
				},
				{
					File: "files.parquet",
					Predicates: []parquetedb.PredicateSpec{
						{Name: "files", Columns: []string{"path", "owner", "sha256"}},
					},
				},
			},
		}

		opener, snap := threadSafeSimOpener(dir, simCfg)
		start := time.Now()
		edb, err := parquetedb.OpenSources(context.Background(), pipeCfg, opener, parquetedb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer edb.Close()

		rs, err := syntax.ParseAll(`
			% Stratum 1 (recursive): all descendants of sshd
			sshd_desc(Pid) :- process(Pid, ?, "sshd", ?).
			sshd_desc(Child) :- sshd_desc(Parent), process(Child, Parent, ?, ?).

			% Stratum 2: suspect paths run by sshd descendants out of /tmp/
			suspect_path(Path) :- sshd_desc(Pid), process(Pid, ?, ?, Path), @starts_with(Path, "/tmp/").

			% Stratum 3: probe 3M-row files.parquet ONLY for derived suspect paths
			suspect_file(Path, Owner, Sha) :- suspect_path(Path), files(Path, Owner, Sha).

			% Stratum 4: aggregate count per owner
			owner_hits(Owner, N) :- N = count : suspect_file(?, Owner, ?).
		`)
		if err != nil {
			t.Fatal(err)
		}

		prov := seminaive.NewProvenance()
		tr, err := seminaive.New(seminaive.WithProvenance(prov)).Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		out, err := tr.Transform(context.Background(), edb)
		if err != nil {
			t.Fatal(err)
		}
		wall := time.Since(start)

		hits := 0
		for row, _ := range out.Facts(context.Background(), "owner_hits", 2) {
			if row[0] == datalog.String("svc_22") && row[1] == datalog.Integer(3) {
				hits++
			}
		}
		if hits != 1 {
			t.Fatalf("expected owner_hits(svc_22, 3)")
		}
		stAll := snap()
		logStats("1G 3M 4-stratum Datalog (files.pq)", 3, wall, stAll["files.parquet"])
		t.Logf("   processes.parquet stats: %+v", stAll["processes.parquet"])
		if stAll["files.parquet"].OverlapBytes != 0 {
			t.Fatalf("OverlapBytes = %d", stAll["files.parquet"].OverlapBytes)
		}
	})

	// 2. 100-host partitioned fleet (100 hosts x 10k rows = 1,000,000 rows)
	t.Run("2_100host_1M_fleet_multi_stratum", func(t *testing.T) {
		fleetDir := t.TempDir()
		const numHosts, rowsPerHost = 100, 10_000
		var procParts, fileParts []parquetedb.PartitionEntry

		for h := range numHosts {
			host := fmt.Sprintf("host-%03d", h)
			procRel := filepath.Join("hosts", host, "processes.parquet")
			fileRel := filepath.Join("hosts", host, "files.parquet")
			procParts = append(procParts, parquetedb.PartitionEntry{Key: host, File: procRel})
			fileParts = append(fileParts, parquetedb.PartitionEntry{Key: host, File: fileRel})

			procs := []processRow{
				{PID: 1, ParentPID: 0, Name: "systemd", FilePath: "/sbin/init"},
				{PID: 100, ParentPID: 1, Name: "sshd", FilePath: "/usr/sbin/sshd"},
			}
			// Only 3 hosts out of 100 have a /tmp/ implant!
			if h == 7 || h == 42 || h == 99 {
				procs = append(procs, processRow{
					PID:       777,
					ParentPID: 100,
					Name:      "implant",
					FilePath:  fmt.Sprintf("/tmp/drop/file_%05d.bin", 5000+h),
				})
			}
			writeParquetFile(t, filepath.Join(fleetDir, procRel), procs)

			fRows := make([]scaleFileRow, rowsPerHost)
			for j := range rowsPerHost {
				id := h*rowsPerHost + j
				p := fmt.Sprintf("/var/lib/file_%05d.bin", j)
				if j >= 5000 && j < 5200 {
					p = fmt.Sprintf("/tmp/drop/file_%05d.bin", j)
				}
				fRows[j] = scaleFileRow{
					Path:   p,
					Dir:    filepath.Dir(p),
					Ext:    ".bin",
					Size:   int64(1024 + j),
					Inode:  uint64(id),
					Mtime:  int64(id) * 1000,
					SHA256: fastHexHash(id),
					Owner:  "root",
					Group:  "root",
					Mode:   0o755,
				}
			}
			writeParquetFile(t, filepath.Join(fleetDir, fileRel), fRows,
				parquet.Compression(&parquet.Snappy),
				parquet.PageBufferSize(32<<10),
			)
		}

		fleetCfg := parquetedb.Config{
			Tables: []parquetedb.TableSpec{
				{
					PartitionColumn: "host",
					Partitions:      procParts,
					Predicates: []parquetedb.PredicateSpec{
						{Name: "proc", Columns: []string{"pid", "name", "file_path"}},
					},
				},
				{
					PartitionColumn: "host",
					Partitions:      fileParts,
					Predicates: []parquetedb.PredicateSpec{
						{Name: "files", Columns: []string{"path", "sha256"}},
					},
				},
			},
		}

		opener, snap := threadSafeSimOpener(fleetDir, simCfg)
		start := time.Now()
		edb, err := parquetedb.OpenSources(context.Background(), fleetCfg, opener, parquetedb.Options{
			LazyFooters:        true,
			MaxFileConcurrency: 32,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer edb.Close()

		rs, err := syntax.ParseAll(`
			suspect(Host, Path) :- proc(Host, ?, ?, Path), @starts_with(Path, "/tmp/").
			suspect_hash(Host, Path, Sha) :- suspect(Host, Path), files(Host, Path, Sha).
		`)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		out, err := tr.Transform(context.Background(), edb)
		if err != nil {
			t.Fatal(err)
		}
		wall := time.Since(start)

		var found []string
		for row, _ := range out.Facts(context.Background(), "suspect_hash", 3) {
			found = append(found, string(row[0].(datalog.String)))
		}
		if len(found) != 3 {
			t.Fatalf("found %d suspect_hash rows (%v), want 3", len(found), found)
		}

		// Count how many of the 100 files.parquet partitions were actually opened!
		stAll := snap()
		filesOpened := 0
		var filesGets, filesBytes, filesOverlap int64
		for k, st := range stAll {
			if filepath.Base(k) == "files.parquet" {
				filesOpened++
				filesGets += st.Gets
				filesBytes += st.BytesRead
				filesOverlap += st.OverlapBytes
			}
		}
		t.Logf("2 100-host fleet (1M rows) | wall=%v | files.parquet opened=%d/100 (1 schema + 3 matched!) | totalFilesGets=%d | filesRead=%.2f MB | overlap=%d",
			wall.Round(time.Millisecond), filesOpened, filesGets, float64(filesBytes)/(1<<20), filesOverlap)

		// host-000 opened at startup for schema discovery + hosts 007, 042, 099 = 4 of 100!
		if filesOpened > 4 {
			t.Fatalf("expected <= 4 files.parquet opened (1 schema + 3 matched), got %d", filesOpened)
		}
		if filesOverlap != 0 {
			t.Fatalf("OverlapBytes = %d, want 0", filesOverlap)
		}
	})
}
