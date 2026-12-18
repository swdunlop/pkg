package seminaive

import (
	"context"
	"math"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestUint64ConstantsAndOperations(t *testing.T) {
	const (
		bigA uint64 = math.MaxInt64 + 1       // 9223372036854775808
		bigB uint64 = math.MaxUint64 - 10     // 18446744073709551605
		bigC uint64 = math.MaxUint64          // 18446744073709551615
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
	prov := NewProvenance()
	tr, err := New(WithDeclarations(decls), WithProvenance(prov)).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), db)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	// small_match: Uint(42) joins with Integer literal 42.
	var small []string
	for row := range out.Facts("small_match", 1) {
		small = append(small, string(row[0].(datalog.String)))
	}
	if len(small) != 1 || small[0] != "/a" {
		t.Fatalf("small_match = %v, want [/a]", small)
	}

	// max_match: parsed uint64 literal matches Uint(MaxUint64).
	var maxm []string
	for row := range out.Facts("max_match", 1) {
		maxm = append(maxm, string(row[0].(datalog.String)))
	}
	if len(maxm) != 1 || maxm[0] != "/d" {
		t.Fatalf("max_match = %v, want [/d]", maxm)
	}

	// above_int64: exact comparison against MaxInt64.
	gotAbove := map[string]datalog.Constant{}
	for row := range out.Facts("above_int64", 2) {
		gotAbove[string(row[0].(datalog.String))] = row[1]
	}
	if len(gotAbove) != 3 || gotAbove["/b"] != datalog.Uint(bigA) || gotAbove["/c"] != datalog.Uint(bigB) || gotAbove["/d"] != datalog.Uint(bigC) {
		t.Fatalf("above_int64 = %v", gotAbove)
	}

	// delta: exact uint64 subtraction.
	gotDelta := map[string]int64{}
	for row := range out.Facts("delta", 2) {
		gotDelta[string(row[0].(datalog.String))] = int64(row[1].(datalog.Integer))
	}
	if gotDelta["/c"] != 10 || gotDelta["/d"] != 0 || len(gotDelta) != 2 {
		t.Fatalf("delta = %v, want {/c:10, /d:0}", gotDelta)
	}

	// min / max aggregates preserve exact uint64 / int64 values.
	for row := range out.Facts("max_inode", 1) {
		if row[0] != datalog.Uint(bigC) {
			t.Fatalf("max_inode = %T(%v), want Uint(%d)", row[0], row[0], bigC)
		}
	}
	for row := range out.Facts("min_inode", 1) {
		if row[0] != datalog.Integer(42) {
			t.Fatalf("min_inode = %T(%v), want Integer(42)", row[0], row[0])
		}
	}

	// Provenance explains derived facts involving Uint64 cleanly.
	if _, ok := prov.Explain(datalog.Fact{Name: "max_match", Terms: []datalog.Constant{datalog.String("/d")}}); !ok {
		t.Fatalf("expected provenance for max_match(/d)")
	}
}
