package parquetedb_test

import (
	"archive/zip"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb"
)

func TestPhase3SchemaDriftMultiFile(t *testing.T) {
	dir := t.TempDir()

	// File 1: (id, name, note)
	type rowV1 struct {
		ID   int64   `parquet:"id"`
		Name string  `parquet:"name"`
		Note *string `parquet:"note,optional"`
	}
	// File 2: columns reordered + extra column + missing optional "note"!
	type rowV2 struct {
		Extra int64  `parquet:"extra"`
		Name  string `parquet:"name"`
		ID    int64  `parquet:"id"`
	}
	// File 3: incompatible type for "id" (string instead of int64)!
	type rowBad struct {
		ID   string `parquet:"id"`
		Name string `parquet:"name"`
	}

	note := "hello"
	p1 := filepath.Join(dir, "h1.parquet")
	p2 := filepath.Join(dir, "h2.parquet")
	p3 := filepath.Join(dir, "h3.parquet")
	if err := parquet.WriteFile(p1, []rowV1{{ID: 1, Name: "alpha", Note: &note}}); err != nil {
		t.Fatal(err)
	}
	if err := parquet.WriteFile(p2, []rowV2{{Extra: 99, Name: "beta", ID: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := parquet.WriteFile(p3, []rowBad{{ID: "not-an-int", Name: "gamma"}}); err != nil {
		t.Fatal(err)
	}

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			PartitionColumn: "host",
			Partitions: []parquetedb.PartitionEntry{
				{Key: "h1", File: "h1.parquet"},
				{Key: "h2", File: "h2.parquet"},
			},
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "item",
				Columns: []string{"id", "name", "note"},
			}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer db.Close()

	got := map[string][]datalog.Constant{}
	for row, err := range db.Facts(context.Background(), "item", 4) {
		if err != nil {
			t.Fatalf("Facts: %v", err)
		}
		got[string(row[0].(datalog.String))] = row
	}
	if len(got) != 2 {
		t.Fatalf("got %d rows, want 2: %v", len(got), got)
	}
	if got["h2"][1] != datalog.Integer(2) || got["h2"][2] != datalog.String("beta") || got["h2"][3] != (datalog.Null{}) {
		t.Fatalf("drifted h2 row = %v, want [h2, 2, beta, null]", got["h2"])
	}

	// Incompatible type drift must error loudly.
	badCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			PartitionColumn: "host",
			Partitions: []parquetedb.PartitionEntry{
				{Key: "h1", File: "h1.parquet"},
				{Key: "h3", File: "h3.parquet"},
			},
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "item",
				Columns: []string{"id", "name"},
			}},
		}},
	}
	badDB, err := parquetedb.OpenLocal(context.Background(), badCfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer badDB.Close()
	var sawErr error
	for _, err := range badDB.Facts(context.Background(), "item", 3) {
		if err != nil {
			sawErr = err
			break
		}
	}
	if sawErr == nil || !strings.Contains(sawErr.Error(), "schema drift") {
		t.Fatalf("expected schema drift error, got %v", sawErr)
	}
}

func TestPhase3ManifestBooleanBoundsAndEstimateRows(t *testing.T) {
	dir := t.TempDir()
	type boolRow struct {
		ID   int64 `parquet:"id"`
		Flag bool  `parquet:"flag"`
	}
	// Write 2 row groups: RG0 has only true, RG1 has only false.
	p := filepath.Join(dir, "flags.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[boolRow](f)
	if _, err := w.Write([]boolRow{{ID: 1, Flag: true}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]boolRow{{ID: 2, Flag: false}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File: "flags.parquet",
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "flags",
				Columns: []string{"id", "flag"},
			}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := db.ExportManifest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	// Re-open with manifest and query Flag == false (must NOT false-prune!).
	db2, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{Manifest: manifest})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var ids []int64
	for row, err := range db2.Query(context.Background(), "flags", datalog.Variable("ID"), datalog.Bool(false)) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, int64(row[0].(datalog.Integer)))
	}
	if len(ids) != 1 || ids[0] != 2 {
		t.Fatalf("flags(ID, false) = %v, want [2]", ids)
	}
}

func TestPhase3BloomNegZeroAndBytesNoFalsePruning(t *testing.T) {
	dir := t.TempDir()
	type fbRow struct {
		Score float64 `parquet:"score"`
		Raw   []byte  `parquet:"raw"`
	}
	negZero := math.Copysign(0, -1)
	nonUTF8 := []byte{0xff, 0xfe, 0x01, 0x02}
	p := filepath.Join(dir, "fb.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[fbRow](f,
		parquet.BloomFilters(
			parquet.SplitBlockFilter(10, "score"),
			parquet.SplitBlockFilter(10, "raw"),
		),
	)
	if _, err := w.Write([]fbRow{{Score: negZero, Raw: nonUTF8}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File: "fb.parquet",
			Predicates: []parquetedb.PredicateSpec{{
				Name:    "fb",
				Columns: []string{"score", "raw"},
			}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Querying +0.0 must match row stored as -0.0 despite Bloom filter.
	count := 0
	for _, err := range db.Query(context.Background(), "fb", datalog.Float(0.0), datalog.Variable("R")) {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("query +0.0 against -0.0 Bloom row returned %d rows, want 1", count)
	}

	// Querying hex-encoded non-UTF8 bytes must match despite Bloom/PageIndex.
	count = 0
	for _, err := range db.Query(context.Background(), "fb", datalog.Variable("S"), datalog.String("fffe0102")) {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("query hex-encoded bytes returned %d rows, want 1", count)
	}
}

func TestPhase3RepeatedListValidationAndNullElements(t *testing.T) {
	dir := t.TempDir()
	type listRow struct {
		ID   int64     `parquet:"id"`
		Tags []*string `parquet:"tags,list"`
	}
	a, b := "a", "b"
	p := filepath.Join(dir, "lists.parquet")
	if err := parquet.WriteFile(p, []listRow{
		{ID: 1, Tags: []*string{&a, nil, &b}},
		{ID: 2, Tags: nil},
		{ID: 3, Tags: []*string{}},
	}); err != nil {
		t.Fatal(err)
	}

	// Repeated column without Unnest must be rejected cleanly.
	noUnnest := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "lists.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "bad", Columns: []string{"id", "tags"}}},
		}},
	}
	if _, err := parquetedb.OpenLocal(context.Background(), noUnnest, dir, parquetedb.Options{}); err == nil {
		t.Fatal("expected error opening repeated column without Unnest")
	}

	// Missing Unnest column with empty Columns must be rejected cleanly.
	badUnnest := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "lists.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "bad2", Unnest: "nonexistent"}},
		}},
	}
	if _, err := parquetedb.OpenLocal(context.Background(), badUnnest, dir, parquetedb.Options{}); err == nil {
		t.Fatal("expected error for missing Unnest column when Columns is empty")
	}

	// With Unnest (OmitNull: false), null element inside non-null list emits Null{},
	// while null/empty lists emit 0 rows.
	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File: "lists.parquet",
			Predicates: []parquetedb.PredicateSpec{
				{Name: "tag_all", Columns: []string{"id", "tags"}, Unnest: "tags"},
				{Name: "tag_nonnull", Columns: []string{"id", "tags"}, Unnest: "tags", OmitNull: true},
			},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var allVals []datalog.Constant
	for row, err := range db.Facts(context.Background(), "tag_all", 2) {
		if err != nil {
			t.Fatal(err)
		}
		allVals = append(allVals, row[1])
	}
	if len(allVals) != 3 || allVals[0] != datalog.String("a") || allVals[1] != (datalog.Null{}) || allVals[2] != datalog.String("b") {
		t.Fatalf("tag_all = %v, want [a, null, b]", allVals)
	}

	var nonNull []datalog.Constant
	for row, err := range db.Facts(context.Background(), "tag_nonnull", 2) {
		if err != nil {
			t.Fatal(err)
		}
		nonNull = append(nonNull, row[1])
	}
	if len(nonNull) != 2 || nonNull[0] != datalog.String("a") || nonNull[1] != datalog.String("b") {
		t.Fatalf("tag_nonnull = %v, want [a, b]", nonNull)
	}
}

func TestPhase3GlobEmptyPrefixZipLimitCloseAndUnsupportedTypes(t *testing.T) {
	dir := t.TempDir()
	type simpleRow struct {
		ID int64 `parquet:"id"`
	}
	for _, host := range []string{"ws01", "ws02"} {
		hdir := filepath.Join(dir, host)
		if err := os.MkdirAll(hdir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := parquet.WriteFile(filepath.Join(hdir, "data.parquet"), []simpleRow{{ID: 1}}); err != nil {
			t.Fatal(err)
		}
	}

	// Empty prefix glob "{host}/data.parquet" must NOT leave leading "/" on key!
	cfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			PartitionColumn: "host",
			PartitionGlob:   "{host}/data.parquet",
			Predicates:      []parquetedb.PredicateSpec{{Name: "d", Columns: []string{"id"}}},
		}},
	}
	db, err := parquetedb.OpenLocal(context.Background(), cfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for row, err := range db.Facts(context.Background(), "d", 2) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, string(row[0].(datalog.String)))
	}
	if len(keys) != 2 || keys[0] != "ws01" || keys[1] != "ws02" {
		t.Fatalf("glob keys = %v, want [ws01 ws02]", keys)
	}

	// Concurrent query + idempotent Close + ErrClosed after Close.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, _ = range db.Facts(context.Background(), "d", 2) {
		}
	}()
	if err := db.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close (idempotent): %v", err)
	}
	wg.Wait()

	var afterErr error
	for _, err := range db.Facts(context.Background(), "d", 2) {
		afterErr = err
	}
	if !errors.Is(afterErr, parquetedb.ErrClosed) {
		t.Fatalf("query after Close err = %v, want ErrClosed", afterErr)
	}

	// OpenZip enforces MaxZipEntryBytes on deflated entries.
	zipPath := filepath.Join(dir, "tiny.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(zf)
	w, err := zw.CreateHeader(&zip.FileHeader{Name: "data.parquet", Method: zip.Deflate})
	if err != nil {
		t.Fatal(err)
	}
	rawParquet, err := os.ReadFile(filepath.Join(dir, "ws01", "data.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(rawParquet); err != nil {
		t.Fatal(err)
	}
	_ = zw.Close()
	_ = zf.Close()

	zCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "data.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "d", Columns: []string{"id"}}},
		}},
	}
	if _, err := parquetedb.OpenZip(context.Background(), zCfg, zipPath, parquetedb.Options{MaxZipEntryBytes: 16}); err == nil || !strings.Contains(err.Error(), "MaxZipEntryBytes") {
		t.Fatalf("expected MaxZipEntryBytes error, got %v", err)
	}

	// Unsupported Parquet DECIMAL and TIMESTAMP_NTZ must error loudly instead of corrupting data.
	decPath := filepath.Join(dir, "dec.parquet")
	decSchema := parquet.NewSchema("root", parquet.Group{
		"amount": parquet.Decimal(2, 10, parquet.Int64Type),
	})
	df, _ := os.Create(decPath)
	dw := parquet.NewWriter(df, decSchema)
	_ = dw.Close()
	_ = df.Close()
	decCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "dec.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "dec", Columns: []string{"amount"}}},
		}},
	}
	if _, err := parquetedb.OpenLocal(context.Background(), decCfg, dir, parquetedb.Options{}); err == nil || !strings.Contains(err.Error(), "DECIMAL") {
		t.Fatalf("expected DECIMAL unsupported error, got %v", err)
	}

	ntzPath := filepath.Join(dir, "ntz.parquet")
	ntzSchema := parquet.NewSchema("root", parquet.Group{
		"local_ts": parquet.TimestampAdjusted(parquet.Millisecond, false),
	})
	nf, _ := os.Create(ntzPath)
	nw := parquet.NewWriter(nf, ntzSchema)
	_ = nw.Close()
	_ = nf.Close()
	ntzCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "ntz.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "ntz", Columns: []string{"local_ts"}}},
		}},
	}
	if _, err := parquetedb.OpenLocal(context.Background(), ntzCfg, dir, parquetedb.Options{}); err == nil || !strings.Contains(err.Error(), "non-UTC") {
		t.Fatalf("expected non-UTC TIMESTAMP error, got %v", err)
	}

	// UUID logical type decodes cleanly to canonical lowercase hyphenated UUID string.
	uuidPath := filepath.Join(dir, "uuid.parquet")
	uuidSchema := parquet.NewSchema("root", parquet.Group{
		"uid": parquet.UUID(),
	})
	uf, _ := os.Create(uuidPath)
	uw := parquet.NewWriter(uf, uuidSchema)
	rawUUID := [16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10}
	if _, err := uw.WriteRows([]parquet.Row{{parquet.FixedLenByteArrayValue(rawUUID[:])}}); err != nil {
		t.Fatal(err)
	}
	_ = uw.Close()
	_ = uf.Close()
	uCfg := parquetedb.Config{
		Tables: []parquetedb.TableSpec{{
			File:       "uuid.parquet",
			Predicates: []parquetedb.PredicateSpec{{Name: "u", Columns: []string{"uid"}}},
		}},
	}
	udb, err := parquetedb.OpenLocal(context.Background(), uCfg, dir, parquetedb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer udb.Close()
	wantUUID := "01234567-89ab-cdef-fedc-ba9876543210"
	gotUUIDs := 0
	for row, err := range udb.Query(context.Background(), "u", datalog.String(wantUUID)) {
		if err != nil {
			t.Fatal(err)
		}
		if row[0] != datalog.String(wantUUID) {
			t.Fatalf("UUID row = %v, want %q", row[0], wantUUID)
		}
		gotUUIDs++
	}
	if gotUUIDs != 1 {
		t.Fatalf("UUID query returned %d rows, want 1", gotUUIDs)
	}
}
