package seminaive

import (
	"context"
	"math"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestUint64ConstantsAndOperations(t *testing.T) {
	const (
		bigA uint64 = math.MaxInt64 + 1   // 9223372036854775808
		bigB uint64 = math.MaxUint64 - 10 // 18446744073709551605
		bigC uint64 = math.MaxUint64      // 18446744073709551615
	)

	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "inode",
		Terms: []datalog.TermDeclaration{
			{Name: "path", Type: datalog.TermString},
			{Name: "num", Type: datalog.TermUint},
		},
	})
	for _, f := range []datalog.Fact{
		{Name: "inode", Terms: []datalog.Constant{datalog.String("/a"), datalog.Uint(42)}},
		{Name: "inode", Terms: []datalog.Constant{datalog.String("/b"), datalog.Uint(bigA)}},
		{Name: "inode", Terms: []datalog.Constant{datalog.String("/c"), datalog.Uint(bigB)}},
		{Name: "inode", Terms: []datalog.Constant{datalog.String("/d"), datalog.Uint(bigC)}},
	} {
		if err := b.AddFact(f); err != nil {
			t.Fatalf("AddFact(%v): %v", f, err)
		}
	}
	db := b.Build()

	// Verify TermUint accepts Uint and non-negative Integer, rejects negative Integer.
	ds := datalog.NewDeclarationSet(db.Declarations())
	if err := ds.CheckFact(datalog.Fact{Name: "inode", Terms: []datalog.Constant{datalog.String("/ok"), datalog.Integer(0)}}); err != nil {
		t.Fatalf("TermUint should accept non-negative Integer: %v", err)
	}
	if err := ds.CheckFact(datalog.Fact{Name: "inode", Terms: []datalog.Constant{datalog.String("/ok2"), datalog.Uint(bigC)}}); err != nil {
		t.Fatalf("TermUint should accept Uint: %v", err)
	}
	if err := ds.CheckFact(datalog.Fact{Name: "inode", Terms: []datalog.Constant{datalog.String("/bad"), datalog.Integer(-1)}}); err == nil {
		t.Fatalf("TermUint should reject negative Integer")
	}

	rulesSrc := `
		small_match(P) :- inode(P, 42).
		max_match(P) :- inode(P, 18446744073709551615).
		above_int64(P, N) :- inode(P, N), N > 9223372036854775807.
		delta(P, D) :- inode(P, N), N >= 18446744073709551605, D is 18446744073709551615 - N.
		max_inode(M) :- M = max(N) : inode(?, N).
		min_inode(M) :- M = min(N) : inode(?, N).
	`
	rs, err := syntax.ParseAll(rulesSrc)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	var decls []datalog.Declaration
	for d := range db.Declarations() {
		decls = append(decls, d)
	}
	tr, err := New(WithDeclarations(decls), WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), db)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}
	prov, _ := ProvenanceOf(out)

	// small_match: Uint(42) joins with Integer literal 42.
	var small []string
	for row, _ := range out.Facts(context.Background(), "small_match", 1) {
		small = append(small, string(row[0].(datalog.String)))
	}
	if len(small) != 1 || small[0] != "/a" {
		t.Fatalf("small_match = %v, want [/a]", small)
	}

	// max_match: parsed uint64 literal matches Uint(MaxUint64).
	var maxm []string
	for row, _ := range out.Facts(context.Background(), "max_match", 1) {
		maxm = append(maxm, string(row[0].(datalog.String)))
	}
	if len(maxm) != 1 || maxm[0] != "/d" {
		t.Fatalf("max_match = %v, want [/d]", maxm)
	}

	// above_int64: exact comparison against MaxInt64.
	gotAbove := map[string]datalog.Constant{}
	for row, _ := range out.Facts(context.Background(), "above_int64", 2) {
		gotAbove[string(row[0].(datalog.String))] = row[1]
	}
	if len(gotAbove) != 3 || gotAbove["/b"] != datalog.Uint(bigA) || gotAbove["/c"] != datalog.Uint(bigB) || gotAbove["/d"] != datalog.Uint(bigC) {
		t.Fatalf("above_int64 = %v", gotAbove)
	}

	// delta: exact uint64 subtraction.
	gotDelta := map[string]int64{}
	for row, _ := range out.Facts(context.Background(), "delta", 2) {
		gotDelta[string(row[0].(datalog.String))] = int64(row[1].(datalog.Integer))
	}
	if gotDelta["/c"] != 10 || gotDelta["/d"] != 0 || len(gotDelta) != 2 {
		t.Fatalf("delta = %v, want {/c:10, /d:0}", gotDelta)
	}

	// min / max aggregates preserve exact uint64 / int64 values.
	for row, _ := range out.Facts(context.Background(), "max_inode", 1) {
		if row[0] != datalog.Uint(bigC) {
			t.Fatalf("max_inode = %T(%v), want Uint(%d)", row[0], row[0], bigC)
		}
	}
	for row, _ := range out.Facts(context.Background(), "min_inode", 1) {
		if row[0] != datalog.Integer(42) {
			t.Fatalf("min_inode = %T(%v), want Integer(42)", row[0], row[0])
		}
	}

	// Provenance explains derived facts involving Uint64 cleanly.
	if _, ok := prov.Explain(datalog.Fact{Name: "max_match", Terms: []datalog.Constant{datalog.String("/d")}}); !ok {
		t.Fatalf("expected provenance for max_match(/d)")
	}
}

func TestCompareUint64EdgeCases(t *testing.T) {
	const (
		bigA uint64 = math.MaxInt64 + 1
		bigC uint64 = math.MaxUint64
	)
	cases := []struct {
		a, b any
		want int
		ok   bool
	}{
		{bigA, float64(-1.5), 1, true},
		{bigA, float64(9223372036854775808.0), 0, true},  // exact 2^63
		{bigA, float64(9223372036854775808.0) + 1e10, -1, true},
		{uint64(10), float64(10.5), -1, true},
		{uint64(10), float64(9.5), 1, true},
		{bigC, float64(18446744073709551616.0), -1, true}, // 2^64 > MaxUint64
		{bigC, math.Inf(1), -1, true},
		{bigC, math.Inf(-1), 1, true},
		{bigC, math.NaN(), 0, false},
		{float64(9223372036854775808.0), bigA, 0, true},
		{float64(-1.0), bigA, -1, true},
		{int64(-5), bigA, -1, true},
		{bigA, int64(-5), 1, true},
		{int64(100), bigA, -1, true},
		{bigA, int64(100), 1, true},
	}
	for _, tc := range cases {
		got, ok := compareValues(tc.a, tc.b)
		if ok != tc.ok || got != tc.want {
			t.Errorf("compareValues(%T(%v), %T(%v)) = (%d, %v), want (%d, %v)", tc.a, tc.a, tc.b, tc.b, got, ok, tc.want, tc.ok)
		}
	}
}

func TestUint64ArithmeticAndAggSumEdgeCases(t *testing.T) {
	const big uint64 = math.MaxInt64 + 1 // 2^63

	// Direct applyBinOp tests covering unsigned, mixed neg-int/uint, and float promotion.
	checkOp := func(op string, a, b, want any) {
		t.Helper()
		got, ok := applyBinOp(op, a, b)
		if !ok || got != want {
			t.Errorf("applyBinOp(%q, %T(%v), %T(%v)) = (%T(%v), %v), want %T(%v)", op, a, a, b, b, got, got, ok, want, want)
		}
	}
	checkOp("+", big, uint64(5), big+5)
	checkOp("-", big, uint64(1), uint64(math.MaxInt64))
	checkOp("-", uint64(5), uint64(10), int64(-5))
	checkOp("-", uint64(0), big, int64(math.MinInt64))
	checkOp("*", uint64(1<<32), uint64(1<<31), uint64(1<<63))
	checkOp("/", big, uint64(2), uint64(1<<62))
	checkOp("mod", big+7, uint64(10), (big+7)%10)

	// Mixed uint64 with negative int64.
	checkOp("+", big, int64(-1), uint64(math.MaxInt64))
	checkOp("-", big, int64(-5), big+5)
	checkOp("*", uint64(0), int64(-5), int64(0))
	checkOp("*", uint64(10), int64(-3), int64(-30))
	checkOp("*", uint64(1<<62), int64(-2), int64(math.MinInt64))
	checkOp("/", big, int64(-1), int64(math.MinInt64))
	checkOp("/", big, int64(-2), int64(-(1 << 62)))
	checkOp("mod", big+3, int64(-5), (big+3)%5)

	// Mixed negative int64 with uint64.
	checkOp("+", int64(-5), big, big-5)
	checkOp("-", int64(-5), uint64(10), int64(-15))
	checkOp("-", int64(-1), uint64(math.MaxInt64), int64(math.MinInt64))
	checkOp("*", int64(-3), uint64(10), int64(-30))
	checkOp("/", int64(-20), uint64(4), int64(-5))
	checkOp("/", int64(math.MinInt64), uint64(1), int64(math.MinInt64))
	checkOp("mod", int64(-23), uint64(5), int64(-3))

	// Mixed uint64 with float64.
	checkOp("+", big, float64(0.5), float64(big)+0.5)
	checkOp("+", float64(0.5), big, 0.5+float64(big))
	checkOp("+", int64(10), big, big+10)
	checkOp("+", big, int64(10), big+10)

	// Division/mod by zero returns (nil, false).
	for _, op := range []string{"/", "mod"} {
		if _, ok := applyBinOp(op, big, uint64(0)); ok {
			t.Errorf("expected %s by zero to fail", op)
		}
		if _, ok := applyBinOp(op, int64(-5), uint64(0)); ok {
			t.Errorf("expected neg %s by zero to fail", op)
		}
	}

	// Overflow panics arithmeticOverflowError.
	expectOverflow := func(op string, a, b any) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Errorf("expected overflow panic for %v %s %v", a, op, b)
				return
			}
			if _, ok := r.(arithmeticOverflowError); !ok {
				t.Errorf("expected arithmeticOverflowError, got %T: %v", r, r)
			}
		}()
		applyBinOp(op, a, b)
	}
	expectOverflow("+", uint64(math.MaxUint64), uint64(1))
	expectOverflow("-", uint64(0), uint64(math.MaxUint64))
	expectOverflow("*", big, uint64(2))
	expectOverflow("*", big, int64(-2))
	expectOverflow("/", uint64(math.MaxUint64), int64(-1))
	expectOverflow("-", int64(-10), big)

	// AggSum with uint64 + positive/negative int64 + float64 promotion + overflow.
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_plus_i"), datalog.Uint(big)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_plus_i"), datalog.Integer(5)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_minus_i"), datalog.Uint(big)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_minus_i"), datalog.Integer(-10)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("i_neg_plus_u"), datalog.Integer(-20)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("i_neg_plus_u"), datalog.Uint(big)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_float"), datalog.Uint(big)}})
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("u_float"), datalog.Float(0.25)}})

	rs, err := syntax.ParseAll(`s(K, T) :- T = sum(V) : v(K, V).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), b.Build())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]datalog.Constant{}
	for row, _ := range out.Facts(context.Background(), "s", 2) {
		got[string(row[0].(datalog.String))] = row[1]
	}
	if got["u_plus_i"] != datalog.Uint(big+5) {
		t.Errorf("u_plus_i = %v, want Uint(%d)", got["u_plus_i"], big+5)
	}
	if got["u_minus_i"] != datalog.Integer(int64(big-10)) {
		t.Errorf("u_minus_i = %v, want Integer(%d)", got["u_minus_i"], big-10)
	}
	if got["i_neg_plus_u"] != datalog.Integer(int64(big-20)) {
		t.Errorf("i_neg_plus_u = %v, want Integer(%d)", got["i_neg_plus_u"], big-20)
	}
	if _, ok := got["u_float"].(datalog.Float); !ok {
		t.Errorf("u_float = %T(%v), want Float", got["u_float"], got["u_float"])
	}

	// AggSum uint64 overflow errors cleanly.
	bo := memory.NewBuilder()
	bo.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("ov"), datalog.Uint(math.MaxUint64)}})
	bo.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.String("ov"), datalog.Integer(1)}})
	_, err = tr.Transform(context.Background(), bo.Build())
	if err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatalf("expected sum overflow error, got %v", err)
	}
}
