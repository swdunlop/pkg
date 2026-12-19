package parquetedb

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
)

func TestTypesValueStatAndComparisonCoverage(t *testing.T) {
	// 1. valueToConstant + constantToParquetValue + decodeStatBytes across all colKinds.
	tMillis := time.Date(2026, 6, 15, 12, 30, 0, 123_000_000, time.UTC)
	tMicros := time.Date(2026, 6, 15, 12, 30, 0, 123_456_000, time.UTC)
	tNanos := time.Date(2026, 6, 15, 12, 30, 0, 123_456_789, time.UTC)
	dDays := int32(20000)
	dStr := time.Unix(int64(dDays)*86400, 0).UTC().Format("2006-01-02")

	var b4 [4]byte
	var b8 [8]byte

	// Bool
	ciBool := columnInfo{kind: kindBool}
	if got := ciBool.valueToConstant(parquet.BooleanValue(true)); got != datalog.Bool(true) {
		t.Fatalf("bool valueToConstant = %v", got)
	}
	if pv, ok := ciBool.constantToParquetValue(datalog.Bool(true)); !ok || !pv.Boolean() {
		t.Fatalf("bool constantToParquetValue failed")
	}
	if _, ok := ciBool.constantToParquetValue(datalog.Integer(1)); ok {
		t.Fatal("bool should reject integer")
	}
	if c, ok := ciBool.decodeStatBytes([]byte{1}); !ok || c != datalog.Bool(true) {
		t.Fatalf("bool decodeStatBytes = %v %v", c, ok)
	}

	// Int32 & Int64
	ciI32 := columnInfo{kind: kindInt32}
	if got := ciI32.valueToConstant(parquet.Int32Value(-42)); got != datalog.Integer(-42) {
		t.Fatalf("int32 = %v", got)
	}
	if pv, ok := ciI32.constantToParquetValue(datalog.Integer(-42)); !ok || pv.Int32() != -42 {
		t.Fatalf("int32 pv failed")
	}
	if _, ok := ciI32.constantToParquetValue(datalog.Integer(math.MaxInt64)); ok {
		t.Fatal("int32 should reject out-of-range int64")
	}
	neg42 := int32(-42)
	binary.LittleEndian.PutUint32(b4[:], uint32(neg42))
	if c, ok := ciI32.decodeStatBytes(b4[:]); !ok || c != datalog.Integer(-42) {
		t.Fatalf("int32 stat = %v %v", c, ok)
	}

	ciI64 := columnInfo{kind: kindInt64}
	if pv, ok := ciI64.constantToParquetValue(datalog.Float(100.0)); !ok || pv.Int64() != 100 {
		t.Fatalf("int64 from exact float failed")
	}
	if _, ok := ciI64.constantToParquetValue(datalog.Float(100.5)); ok {
		t.Fatal("int64 should reject fractional float")
	}
	if pv, ok := ciI64.constantToParquetValue(datalog.Uint(55)); !ok || pv.Int64() != 55 {
		t.Fatalf("int64 from small uint failed")
	}
	if _, ok := ciI64.constantToParquetValue(datalog.Uint(math.MaxUint64)); ok {
		t.Fatal("int64 should reject >MaxInt64 uint")
	}

	// Uint32 & Uint64
	ciU32 := columnInfo{kind: kindUint32}
	if pv, ok := ciU32.constantToParquetValue(datalog.Uint(3000000000)); !ok || uint32(pv.Int32()) != 3000000000 {
		t.Fatalf("uint32 pv failed")
	}
	if _, ok := ciU32.constantToParquetValue(datalog.Integer(-1)); ok {
		t.Fatal("uint32 should reject negative")
	}
	binary.LittleEndian.PutUint32(b4[:], 3000000000)
	if c, ok := ciU32.decodeStatBytes(b4[:]); !ok || c != datalog.Uint(3000000000) {
		t.Fatalf("uint32 stat = %v %v", c, ok)
	}

	ciU64 := columnInfo{kind: kindUint64}
	const bigU uint64 = math.MaxInt64 + 99
	if pv, ok := ciU64.constantToParquetValue(datalog.Uint(bigU)); !ok || uint64(pv.Int64()) != bigU {
		t.Fatalf("uint64 pv failed")
	}
	if pv, ok := ciU64.constantToParquetValue(datalog.Float(42.0)); !ok || uint64(pv.Int64()) != 42 {
		t.Fatalf("uint64 from exact float failed")
	}
	binary.LittleEndian.PutUint64(b8[:], bigU)
	if c, ok := ciU64.decodeStatBytes(b8[:]); !ok || c != datalog.Uint(bigU) {
		t.Fatalf("uint64 stat = %v %v", c, ok)
	}

	// Float32 & Float64
	ciF32 := columnInfo{kind: kindFloat32}
	if got := ciF32.valueToConstant(parquet.FloatValue(1.5)); got != datalog.Float(1.5) {
		t.Fatalf("float32 = %v", got)
	}
	if pv, ok := ciF32.constantToParquetValue(datalog.Float(1.5)); !ok || pv.Float() != 1.5 {
		t.Fatalf("float32 pv failed")
	}
	binary.LittleEndian.PutUint32(b4[:], math.Float32bits(1.5))
	if c, ok := ciF32.decodeStatBytes(b4[:]); !ok || c != datalog.Float(1.5) {
		t.Fatalf("float32 stat = %v %v", c, ok)
	}
	binary.LittleEndian.PutUint32(b4[:], math.Float32bits(float32(math.NaN())))
	if _, ok := ciF32.decodeStatBytes(b4[:]); ok {
		t.Fatal("float32 NaN stat should be ignored")
	}

	ciF64 := columnInfo{kind: kindFloat64}
	if got := ciF64.valueToConstant(parquet.DoubleValue(2.25)); got != datalog.Float(2.25) {
		t.Fatalf("float64 = %v", got)
	}
	if pv, ok := ciF64.constantToParquetValue(datalog.Integer(7)); !ok || pv.Double() != 7.0 {
		t.Fatalf("float64 from int failed")
	}
	if pv, ok := ciF64.constantToParquetValue(datalog.Uint(8)); !ok || pv.Double() != 8.0 {
		t.Fatalf("float64 from uint failed")
	}
	if _, ok := ciF64.constantToParquetValue(datalog.Float(math.NaN())); ok {
		t.Fatal("float64 should reject NaN")
	}
	binary.LittleEndian.PutUint64(b8[:], math.Float64bits(2.25))
	if c, ok := ciF64.decodeStatBytes(b8[:]); !ok || c != datalog.Float(2.25) {
		t.Fatalf("float64 stat = %v %v", c, ok)
	}
	binary.LittleEndian.PutUint64(b8[:], math.Float64bits(math.NaN()))
	if _, ok := ciF64.decodeStatBytes(b8[:]); ok {
		t.Fatal("float64 NaN stat should be ignored")
	}

	// Bytes (valid UTF8 + raw binary hex)
	ciBytes := columnInfo{kind: kindBytes}
	if got := ciBytes.valueToConstant(parquet.ByteArrayValue([]byte{0xff, 0x0a})); got != datalog.String("ff0a") {
		t.Fatalf("raw bytes = %v, want ff0a", got)
	}
	if got := ciBytes.valueToConstant(parquet.ByteArrayValue([]byte("ascii"))); got != datalog.String("ascii") {
		t.Fatalf("utf8 bytes = %v", got)
	}
	if _, ok := ciBytes.decodeStatBytes([]byte{0xff, 0xfe}); ok {
		t.Fatal("non-UTF8 bytes stat should be skipped")
	}
	if pv, ok := ciBytes.constantToParquetValue(datalog.String("abc")); !ok || string(pv.ByteArray()) != "abc" {
		t.Fatalf("bytes pv failed")
	}

	// Timestamps (millis, micros, nanos) and Date
	ciTM := columnInfo{kind: kindTimestampMillis}
	if pv, ok := ciTM.constantToParquetValue(datalog.String(tMillis.Format(tsLayoutMillis))); !ok || pv.Int64() != tMillis.UnixMilli() {
		t.Fatalf("ts millis pv failed")
	}
	if _, ok := ciTM.constantToParquetValue(datalog.String(tNanos.Format(tsLayoutNanos))); ok {
		t.Fatal("ts millis should reject sub-ms precision")
	}
	binary.LittleEndian.PutUint64(b8[:], uint64(tMillis.UnixMilli()))
	if c, ok := ciTM.decodeStatBytes(b8[:]); !ok || c != datalog.String(tMillis.Format(tsLayoutMillis)) {
		t.Fatalf("ts millis stat = %v %v", c, ok)
	}

	ciTU := columnInfo{kind: kindTimestampMicros}
	if pv, ok := ciTU.constantToParquetValue(datalog.String(tMicros.Format(tsLayoutMicros))); !ok || pv.Int64() != tMicros.UnixMicro() {
		t.Fatalf("ts micros pv failed")
	}
	binary.LittleEndian.PutUint64(b8[:], uint64(tMicros.UnixMicro()))
	if c, ok := ciTU.decodeStatBytes(b8[:]); !ok || c != datalog.String(tMicros.Format(tsLayoutMicros)) {
		t.Fatalf("ts micros stat = %v %v", c, ok)
	}

	ciTN := columnInfo{kind: kindTimestampNanos}
	if got := ciTN.valueToConstant(parquet.Int64Value(tNanos.UnixNano())); got != datalog.String(tNanos.Format(tsLayoutNanos)) {
		t.Fatalf("ts nanos value = %v", got)
	}
	if pv, ok := ciTN.constantToParquetValue(datalog.String(tNanos.Format(tsLayoutNanos))); !ok || pv.Int64() != tNanos.UnixNano() {
		t.Fatalf("ts nanos pv failed")
	}
	binary.LittleEndian.PutUint64(b8[:], uint64(tNanos.UnixNano()))
	if c, ok := ciTN.decodeStatBytes(b8[:]); !ok || c != datalog.String(tNanos.Format(tsLayoutNanos)) {
		t.Fatalf("ts nanos stat = %v %v", c, ok)
	}

	ciDate := columnInfo{kind: kindDate}
	if got := ciDate.valueToConstant(parquet.Int32Value(dDays)); got != datalog.String(dStr) {
		t.Fatalf("date value = %v, want %s", got, dStr)
	}
	if pv, ok := ciDate.constantToParquetValue(datalog.String(dStr)); !ok || pv.Int32() != dDays {
		t.Fatalf("date pv failed")
	}
	binary.LittleEndian.PutUint32(b4[:], uint32(dDays))
	if c, ok := ciDate.decodeStatBytes(b4[:]); !ok || c != datalog.String(dStr) {
		t.Fatalf("date stat = %v %v", c, ok)
	}

	// Null constantToParquetValue
	if pv, ok := ciI64.constantToParquetValue(datalog.Null{}); !ok || !pv.IsNull() {
		t.Fatal("null pv failed")
	}

	// 2. compareConstants & constantsEqual across int64 / uint64 / float64 / NaN / strings.
	cmpCases := []struct {
		a, b datalog.Constant
		want int
		ok   bool
	}{
		{datalog.Integer(-1), datalog.Uint(0), -1, true},
		{datalog.Uint(0), datalog.Integer(-1), 1, true},
		{datalog.Integer(10), datalog.Uint(10), 0, true},
		{datalog.Integer(10), datalog.Float(10.5), -1, true},
		{datalog.Integer(10), datalog.Float(9.5), 1, true},
		{datalog.Integer(10), datalog.Float(-1e30), 1, true},
		{datalog.Integer(10), datalog.Float(1e30), -1, true},
		{datalog.Float(10.5), datalog.Integer(10), 1, true},
		{datalog.Uint(bigU), datalog.Float(-1.0), 1, true},
		{datalog.Uint(bigU), datalog.Float(1e30), -1, true},
		{datalog.Uint(10), datalog.Float(10.5), -1, true},
		{datalog.Float(10.5), datalog.Uint(10), 1, true},
		{datalog.Float(math.NaN()), datalog.Float(1.0), 0, false},
		{datalog.Integer(1), datalog.Float(math.NaN()), 0, false},
		{datalog.Uint(1), datalog.Float(math.NaN()), 0, false},
		{datalog.Float(1.0), datalog.Float(2.0), -1, true},
	}
	for _, tc := range cmpCases {
		got, ok := compareConstants(tc.a, tc.b)
		if ok != tc.ok || got != tc.want {
			t.Errorf("compareConstants(%v, %v) = (%d, %v), want (%d, %v)", tc.a, tc.b, got, ok, tc.want, tc.ok)
		}
	}
	if !constantsEqual(datalog.Float(math.NaN()), datalog.Float(math.NaN())) {
		t.Error("NaN == NaN should hold for constantsEqual")
	}
	if !constantsEqual(datalog.Integer(10), datalog.Uint(10)) {
		t.Error("Integer(10) == Uint(10) should hold")
	}

	// 3. prefixUpperBound & matchRange & intervalsOverlap.
	if u, ok := prefixUpperBound("/tmp/"); !ok || u != "/tmp0" {
		t.Fatalf("prefixUpperBound(/tmp/) = %q %v", u, ok)
	}
	if _, ok := prefixUpperBound("\xff\xff"); ok {
		t.Fatal("all-0xff prefix should have no upper bound")
	}
	if _, ok := prefixUpperBound(""); ok {
		t.Fatal("empty prefix should have no upper bound")
	}

	rt := datalog.RangeTerm{Min: datalog.Integer(5), MinInclusive: false, Max: datalog.Integer(10), MaxInclusive: false}
	if matchRange(datalog.Null{}, rt) || matchRange(datalog.Integer(5), rt) || matchRange(datalog.Integer(10), rt) || !matchRange(datalog.Integer(7), rt) {
		t.Fatal("matchRange boundary checks failed")
	}

	ivs := []rowInterval{{start: 10, end: 20}, {start: 50, end: 60}}
	if intervalsOverlap(ivs, rowInterval{start: 0, end: 10}) || !intervalsOverlap(ivs, rowInterval{start: 15, end: 25}) || intervalsOverlap(ivs, rowInterval{start: 20, end: 50}) || !intervalsOverlap(ivs, rowInterval{start: 55, end: 70}) {
		t.Fatal("intervalsOverlap boundary checks failed")
	}
}

func TestConfigValidationAndDatabaseDirectMethodsAndLocalGlob(t *testing.T) {
	// Config validation errors.
	badConfigs := []Config{
		{Tables: []TableSpec{{Predicates: []PredicateSpec{{Name: "p"}}}}},
		{Tables: []TableSpec{{File: "a.pq", PartitionColumn: "h", Predicates: []PredicateSpec{{Name: "p"}}}}},
		{Tables: []TableSpec{{Partitions: []PartitionEntry{{Key: "k", File: "a.pq"}}, Predicates: []PredicateSpec{{Name: "p"}}}}},
		{Tables: []TableSpec{{File: "a.pq"}}},
		{Tables: []TableSpec{{File: "a.pq", Predicates: []PredicateSpec{{Name: ""}}}}},
		{Tables: []TableSpec{{File: "a.pq", Predicates: []PredicateSpec{{Name: "p", Columns: []string{"a"}, Unnest: "missing"}}}}},
		{Tables: []TableSpec{{File: "a.pq", Predicates: []PredicateSpec{
			{Name: "p", Columns: []string{"a"}},
			{Name: "p", Columns: []string{"b"}},
		}}}},
	}
	for i, c := range badConfigs {
		if err := c.Validate(); err == nil {
			t.Errorf("badConfigs[%d] unexpectedly validated", i)
		}
	}

	// Create 2 local partitioned Parquet files and open via OpenLocal + PartitionGlob.
	type miniRow struct {
		ID    int64   `parquet:"id"`
		Score float64 `parquet:"score"`
		Tag   string  `parquet:"tag"`
	}
	dir := t.TempDir()
	for _, host := range []string{"h1", "h2"} {
		p := filepath.Join(dir, "hosts", host, "items.parquet")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		w := parquet.NewGenericWriter[miniRow](f)
		_, err = w.Write([]miniRow{
			{ID: 1, Score: 1.5, Tag: "alpha"},
			{ID: 2, Score: 3.5, Tag: "beta"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}

	cfg := Config{
		Tables: []TableSpec{{
			PartitionColumn: "host",
			PartitionGlob:   "hosts/{host}/items.parquet",
			Predicates: []PredicateSpec{{
				Name:    "item",
				Columns: []string{"id", "score", "tag"},
			}},
		}},
	}
	db, err := OpenLocal(context.Background(), cfg, dir, Options{LazyFooters: true})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer db.Close()

	// Predicates(), EstimateRows() (extrapolated while h2 is still lazy), PredicateCounts().
	predCount := 0
	for name, arity := range db.Predicates() {
		if name == "item" && arity == 4 {
			predCount++
		}
	}
	if predCount != 1 {
		t.Fatalf("Predicates() count = %d, want 1", predCount)
	}
	if est, ok := db.EstimateRows("item", 4); !ok || est != 4 {
		t.Fatalf("EstimateRows(item/4) = (%d, %v), want (4, true)", est, ok)
	}
	for pa, n := range db.PredicateCounts() {
		if pa.Name != "item" || n != -1 {
			// h2 is still unopened, so exact FactCount is -1 until opened
			t.Fatalf("PredicateCounts before open = (%+v, %d), want (item/4, -1)", pa, n)
		}
	}

	// Direct Database.Query() and Database.Facts().
	var qRows [][]datalog.Constant
	for row, err := range db.Query(context.Background(), "item", datalog.String("h2"), datalog.Variable("ID"), datalog.Variable("S"), datalog.String("beta")) {
		if err != nil {
			t.Fatalf("Query() error: %v", err)
		}
		qRows = append(qRows, row)
	}
	if len(qRows) != 1 || qRows[0][1] != datalog.Integer(2) || qRows[0][2] != datalog.Float(3.5) {
		t.Fatalf("Query() = %v", qRows)
	}

	// Cancelled context propagates an error from Facts and Query.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	var gotCancelErr error
	for _, err := range db.Facts(cancelCtx, "item", 4) {
		gotCancelErr = err
	}
	if !errors.Is(gotCancelErr, context.Canceled) {
		t.Fatalf("Facts(canceled) err = %v, want context.Canceled", gotCancelErr)
	}

	totalFacts := 0
	for _, err := range db.Facts(context.Background(), "item", 4) {
		if err != nil {
			t.Fatalf("Facts() error: %v", err)
		}
		totalFacts++
	}
	if totalFacts != 4 {
		t.Fatalf("Facts() = %d, want 4", totalFacts)
	}
	// Now both partitions are open, so FactCount and EstimateRows are exact (4).
	if got := db.FactCount("item", 4); got != 4 {
		t.Fatalf("FactCount after open = %d, want 4", got)
	}

	// OpenZip with Deflate-compressed entry (exercising bytesRangeSource path).
	zipPath := filepath.Join(dir, "deflated.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(zf)
	raw, err := os.ReadFile(filepath.Join(dir, "hosts", "h1", "items.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	ew, err := zw.CreateHeader(&zip.FileHeader{Name: "items.parquet", Method: zip.Deflate})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ew.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	_ = zf.Close()

	zdb, err := OpenZip(context.Background(), Config{
		Tables: []TableSpec{{
			File:       "items.parquet",
			Predicates: []PredicateSpec{{Name: "item"}}, // default all columns
		}},
	}, zipPath, Options{})
	if err != nil {
		t.Fatalf("OpenZip(deflate): %v", err)
	}
	defer zdb.Close()
	zCount := 0
	for range zdb.Facts(context.Background(), "item", 3) {
		zCount++
	}
	if zCount != 2 {
		t.Fatalf("OpenZip(deflate) count = %d, want 2", zCount)
	}
}
