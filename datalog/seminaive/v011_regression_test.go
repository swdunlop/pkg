package seminaive

import (
	"context"
	"errors"
	"iter"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestLatticeRejectsCaseInsensitiveStringConstraints(t *testing.T) {
	for _, pred := range []string{"@ci_contains", "@ci_starts_with", "@ci_ends_with"} {
		src := `
.lattice best(k, min(label)).
best(K, L) :- src(K, L).
best(K, "z") :- best(K, L), ` + pred + `(L, "a").
`
		rs, err := syntax.ParseAll(src)
		if err != nil {
			t.Fatalf("%s parse: %v", pred, err)
		}
		if _, err := New().Compile(rs); err == nil {
			t.Errorf("expected Compile to reject non-monotone %s on provisional lattice column", pred)
		}
	}
}

func TestCompileRejectsNilCallbacks(t *testing.T) {
	rs, _ := syntax.ParseAll(`p(X) :- q(X).`)
	if _, err := New(WithBuiltin("@bad", nil)).Compile(rs); err == nil {
		t.Error("expected Compile to reject nil WithBuiltin")
	}
	if _, err := New(WithMultiBuiltin("@bad", 1, nil)).Compile(rs); err == nil {
		t.Error("expected Compile to reject nil WithMultiBuiltin")
	}
	if _, err := New(WithExternal("ext", 1, nil)).Compile(rs); err == nil {
		t.Error("expected Compile to reject nil WithExternal")
	}
}

type failingEDB struct {
	datalog.Database
	failErr error
}

func (f *failingEDB) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	if f.failErr != nil {
		return func(yield func([]datalog.Constant, error) bool) {
			yield(nil, f.failErr)
		}
	}
	return f.Database.Query(ctx, pred, terms...)
}

func (f *failingEDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	if f.failErr != nil {
		return func(yield func([]datalog.Constant, error) bool) {
			yield(nil, f.failErr)
		}
	}
	return func(yield func([]datalog.Constant, error) bool) {
		for row, err := range f.Database.Facts(ctx, q.Predicate, q.Arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if len(q.Projected) == q.Arity {
				masked := make([]datalog.Constant, len(row))
				copy(masked, row)
				for i, keep := range q.Projected {
					if !keep {
						masked[i] = datalog.Null{}
					}
				}
				row = masked
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

func TestExplainContextSurfacesEDBErrorAndSkipsSupersededLattice(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "untouched", Terms: []datalog.Constant{datalog.String("a")}})
	_ = b.AddFact(datalog.Fact{Name: "dist", Terms: []datalog.Constant{datalog.String("n1"), datalog.Integer(10)}})
	_ = b.AddFact(datalog.Fact{Name: "dist", Terms: []datalog.Constant{datalog.String("n1"), datalog.Integer(2)}})
	edb := &failingEDB{Database: b.Build()}

	rs, err := syntax.ParseAll(`
.lattice dist(node, min(d)).
seen(X) :- dist(X, _).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := New(WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}
	prov, ok := ProvenanceOf(out)
	if !ok {
		t.Fatal("missing provenance")
	}

	// Superseded lattice row dist("n1", 10) must NOT be misreported as a live base fact.
	if _, found, err := prov.ExplainContext(context.Background(), datalog.Fact{
		Name: "dist", Terms: []datalog.Constant{datalog.String("n1"), datalog.Integer(10)},
	}); err != nil || found {
		t.Fatalf("superseded lattice row: found=%v err=%v, want false, nil", found, err)
	}

	// Simulate closed EDB: ExplainContext must surface the error rather than silently returning ok=false.
	wantErr := errors.New("edb closed")
	edb.failErr = wantErr
	if _, _, err := prov.ExplainContext(context.Background(), datalog.Fact{
		Name: "untouched", Terms: []datalog.Constant{datalog.String("a")},
	}); !errors.Is(err, wantErr) {
		t.Fatalf("ExplainContext on closed EDB: err=%v, want %v", err, wantErr)
	}
}

func TestLayeredMixedPredsProjectedDedup(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "p", Terms: []datalog.Constant{datalog.String("k"), datalog.String("v1")}})
	edb := &failingEDB{Database: b.Build()}

	rs, err := syntax.ParseAll(`
p("k", "v1").
p("k", "v2").
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}
	pdb := out.(datalog.PushdownDatabase)
	var rows [][]datalog.Constant
	for row, err := range pdb.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "p",
		Arity:     2,
		Projected: []bool{true, false},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	// With column 1 unprojected (masked to null), ("k", null) must be deduplicated to 1 row.
	if len(rows) != 1 {
		t.Fatalf("mixedPreds projected QueryPushdown emitted %d rows (want 1 deduplicated): %+v", len(rows), rows)
	}
}

func TestCheckUndefinedResolvesLatticesPerAtom(t *testing.T) {
	full, err := syntax.ParseAll(`
.lattice score(host, max(val)).
score("h1", 10).
`)
	if err != nil {
		t.Fatal(err)
	}
	target, err := syntax.ParseAll(`
high(H) :- score(host: H, val: V), V > 5, bogus(col: H).
`)
	if err != nil {
		t.Fatal(err)
	}
	warns := New().CheckUndefinedFor(target, full, nil)
	if len(warns) != 1 || warns[0].Pred != "bogus" || strings.Contains(warns[0].String(), "score") {
		t.Fatalf("CheckUndefinedFor = %+v, want only bogus/1 warning (score lattice must resolve)", warns)
	}
}
