package seminaive

import (
	"context"
	"iter"
	"slices"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestSliceTransitiveAndBasePreds(t *testing.T) {
	src := `
.lattice dist(node, min(hops)).

allow("ok").

% Unrelated branch (should be excluded)
other_hit(X) :- other_table(X).
other_count(N) :- N = count : other_hit(X).

% Target branch
mid(X) :- raw_a(X, Y), not allow(Y).
dist(X, 1) :- mid(X).
dist(Z, D2) :- dist(X, D1), raw_edge(X, Z), D2 is D1 + 1.
final_count(N) :- N = count : dist(X, ?).
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	eng := New()
	sliced, basePreds, err := eng.Slice(rs, datalog.PredArity{Name: "final_count", Arity: 1})
	if err != nil {
		t.Fatalf("Slice: %v", err)
	}

	// Only allow/1, mid/1, dist/2 (2 rules) should survive in Rules (4 rules), not other_hit.
	if len(sliced.Rules) != 4 {
		t.Fatalf("len(sliced.Rules) = %d, want 4: %v", len(sliced.Rules), sliced.Rules)
	}
	for _, r := range sliced.Rules {
		if r.Head.Pred == "other_hit" {
			t.Errorf("unrelated rule other_hit survived slice")
		}
	}
	// Only final_count/1 should survive in AggRules, not other_count.
	if len(sliced.AggRules) != 1 || sliced.AggRules[0].Head.Pred != "final_count" {
		t.Fatalf("sliced.AggRules = %v, want [final_count]", sliced.AggRules)
	}
	// dist/2 lattice must survive.
	if len(sliced.Lattices) != 1 || sliced.Lattices[0].Pred != "dist" {
		t.Fatalf("sliced.Lattices = %v, want [dist]", sliced.Lattices)
	}
	// Base predicates should be exactly raw_a/2 and raw_edge/2 (allow/1 is defined inline by fact).
	wantBase := []datalog.PredArity{
		{Name: "raw_a", Arity: 2},
		{Name: "raw_edge", Arity: 2},
	}
	if !slices.Equal(basePreds, wantBase) {
		t.Errorf("basePreds = %v, want %v", basePreds, wantBase)
	}
}

func TestSliceNamedArgsAndMixedEDB(t *testing.T) {
	decls := []datalog.Declaration{
		{
			Name: "proc",
			Terms: []datalog.TermDeclaration{
				{Name: "pid", Type: datalog.TermInteger},
				{Name: "exe", Type: datalog.TermString},
			},
		},
		{
			Name: "socket",
			Terms: []datalog.TermDeclaration{
				{Name: "pid", Type: datalog.TermInteger},
				{Name: "port", Type: datalog.TermInteger},
			},
		},
		{
			// Mixed predicate: both declared in EDB and defined by a rule.
			Name: "edge",
			Terms: []datalog.TermDeclaration{
				{Name: "src", Type: datalog.TermString},
				{Name: "dst", Type: datalog.TermString},
			},
		},
	}

	src := `
listener(Exe, Port) :- proc(pid: P, exe: Exe), socket(pid: P, port: Port).
unused(X) :- edge(src: X, dst: ?).
edge(Y, X) :- edge(X, Y).
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	eng := New(WithDeclarations(slices.Values(decls)))
	sliced, basePreds, err := eng.Slice(rs, datalog.PredArity{Name: "listener", Arity: 2})
	if err != nil {
		t.Fatalf("Slice listener: %v", err)
	}
	if len(sliced.Rules) != 1 || sliced.Rules[0].Head.Pred != "listener" {
		t.Fatalf("sliced.Rules = %v, want [listener]", sliced.Rules)
	}
	wantBase := []datalog.PredArity{
		{Name: "proc", Arity: 2},
		{Name: "socket", Arity: 2},
	}
	if !slices.Equal(basePreds, wantBase) {
		t.Errorf("basePreds = %v, want %v", basePreds, wantBase)
	}

	// Mixed EDB+IDB predicate should still appear in basePreds when declared.
	_, edgeBase, err := eng.Slice(rs, datalog.PredArity{Name: "edge", Arity: -1})
	if err != nil {
		t.Fatalf("Slice edge: %v", err)
	}
	wantEdgeBase := []datalog.PredArity{{Name: "edge", Arity: 2}}
	if !slices.Equal(edgeBase, wantEdgeBase) {
		t.Errorf("edgeBase = %v, want %v", edgeBase, wantEdgeBase)
	}
}

func TestWithGoalsPreservesOriginalRuleIndices(t *testing.T) {
	src := `
unused_a(X) :- raw_unused(X).
unused_b(X) :- unused_a(X).
unused_agg(N) :- N = count : unused_b(X).

seed("alpha").
seed("beta").
target(X) :- seed(X).
target_count(N) :- N = count : target(X).
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	tr, err := New(
		WithProvenance(),
		WithGoals(datalog.PredArity{Name: "target_count", Arity: 1}),
	).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	out, err := tr.Transform(context.Background(), datalog.Empty{})
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	prov, ok := ProvenanceOf(out)
	if !ok {
		t.Fatal("ProvenanceOf returned false")
	}

	// target("alpha") was produced by rs.Rules[4] ("target(X) :- seed(X).").
	dt, ok := prov.ExplainTree(datalog.Fact{Name: "target", Terms: []datalog.Constant{datalog.String("alpha")}})
	if !ok {
		t.Fatal("ExplainTree target(alpha) failed")
	}
	if dt.RuleIndex < 0 || dt.RuleIndex >= len(rs.Rules) {
		t.Fatalf("target RuleIndex=%d out of range", dt.RuleIndex)
	}
	if rs.Rules[dt.RuleIndex].Head.Pred != "target" {
		t.Errorf("rs.Rules[%d] = %s, want head 'target'", dt.RuleIndex, rs.Rules[dt.RuleIndex])
	}

	// target_count(2) was produced by rs.AggRules[1] ("target_count(N) :- N = count : target(X).").
	dc, ok := prov.ExplainTree(datalog.Fact{Name: "target_count", Terms: []datalog.Constant{datalog.Integer(2)}})
	if !ok {
		t.Fatal("ExplainTree target_count(2) failed")
	}
	if dc.RuleIndex != 1 {
		t.Errorf("target_count RuleIndex = %d, want 1 (index into original rs.AggRules)", dc.RuleIndex)
	}
	if rs.AggRules[dc.RuleIndex].Head.Pred != "target_count" {
		t.Errorf("rs.AggRules[%d] = %s, want head 'target_count'", dc.RuleIndex, rs.AggRules[dc.RuleIndex])
	}
}

type trackingPushdownDB struct {
	datalog.Database
	queried map[string]int
}

var _ datalog.PushdownDatabase = (*trackingPushdownDB)(nil)

func (db *trackingPushdownDB) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	db.queried[pred]++
	return db.Database.Query(ctx, pred, terms...)
}

func (db *trackingPushdownDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	db.queried[q.Predicate]++
	terms := make([]datalog.Term, q.Arity)
	for i := range terms {
		terms[i] = datalog.Variable("X")
	}
	return db.Database.Query(ctx, q.Predicate, terms...)
}

func TestWithGoalsDoesNotQueryUntouchedTables(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "wanted_table", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "untouched_table", Terms: []datalog.Constant{datalog.String("b")}})
	base := b.Build()

	tracked := &trackingPushdownDB{Database: base, queried: map[string]int{}}

	rs, err := syntax.ParseAll(`
wanted(X) :- wanted_table(X).
untouched(X) :- untouched_table(X).
`)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	tr, err := New(WithGoals(datalog.PredArity{Name: "wanted", Arity: 1})).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), tracked)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	if tracked.queried["untouched_table"] != 0 {
		t.Errorf("untouched_table was queried %d times, want 0", tracked.queried["untouched_table"])
	}
	if tracked.queried["wanted_table"] == 0 {
		t.Errorf("wanted_table was never queried")
	}

	var got []string
	for row, err := range out.Query(context.Background(), "wanted", datalog.Variable("X")) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(row[0].(datalog.String)))
	}
	if !slices.Equal(got, []string{"a"}) {
		t.Errorf("wanted = %v, want [a]", got)
	}
}
