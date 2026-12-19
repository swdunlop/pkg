package seminaive_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

// TestProvenanceTwoRuleChain proves the core mechanism end-to-end: a base
// fact feeds a first-order rule, whose output feeds a second rule, and
// Explain/ExplainTree recover both hops correctly -- rule text, body facts,
// and base-fact leaves.
func TestProvenanceTwoRuleChain(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("bob"), datalog.String("ann")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		grandparent(X, Z) :- parent(X, Y), parent(Y, Z).
		ancestor(X, Z) :- grandparent(X, Z).
	`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, ok := seminaive.ProvenanceOf(output)
	if !ok {
		t.Fatal("expected Provenance on output")
	}

	ancestor := datalog.Fact{Name: "ancestor", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("ann")}}
	d, ok := prov.Explain(ancestor)
	if !ok {
		t.Fatalf("Explain(%v) not found", ancestor)
	}
	if d.Base {
		t.Fatalf("ancestor fact should not be a base fact")
	}
	if !strings.Contains(d.Rule, "ancestor(X, Z) :- grandparent(X, Z)") {
		t.Errorf("unexpected rule text: %q", d.Rule)
	}
	if len(d.Body) != 1 || d.Body[0].Fact.Name != "grandparent" {
		t.Fatalf("expected one grandparent body fact, got %+v", d.Body)
	}

	tree, ok := prov.ExplainTree(ancestor)
	if !ok {
		t.Fatalf("ExplainTree(%v) not found", ancestor)
	}
	if len(tree.Body) != 1 {
		t.Fatalf("expected 1 child, got %d", len(tree.Body))
	}
	gp := tree.Body[0]
	if gp.Base {
		t.Fatalf("grandparent should have its own witness, not be base")
	}
	if !strings.Contains(gp.Rule, "grandparent(X, Z) :- parent(X, Y), parent(Y, Z)") {
		t.Errorf("unexpected grandparent rule text: %q", gp.Rule)
	}
	if len(gp.Body) != 2 {
		t.Fatalf("expected 2 parent body facts, got %d", len(gp.Body))
	}
	for _, p := range gp.Body {
		if p.Fact.Name != "parent" {
			t.Errorf("expected parent body fact, got %s", p.Fact.Name)
		}
		if !p.Base {
			t.Errorf("parent(%v) should be a base fact", p.Fact.Terms)
		}
	}

	rendered := tree.String()
	if !strings.Contains(rendered, "ancestor(") || !strings.Contains(rendered, "grandparent(") || !strings.Contains(rendered, "[base fact]") {
		t.Errorf("rendered tree missing expected content:\n%s", rendered)
	}
	t.Logf("rendered tree:\n%s", rendered)
}

// TestProvenanceAggregateRuleDocThreading is TestProvenanceRuleDocThreading's
// aggregate mirror: a %% doc block on an AggregateRule must thread through the
// aggregate witness path (explainAggLocked/explainTreeAggLocked ->
// aggRuleDoc) onto the Derivation's Doc field, with the aggregate Rule text
// staying bare, and the text renderer citing the doc ahead of the rule line.
// The plain-rule and aggregate paths use different provenance code, so the
// plain-rule test alone leaves this branch unpinned.
func TestProvenanceAggregateRuleDocThreading(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "d", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(1)}})
	b.AddFact(datalog.Fact{Name: "d", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(2)}})
	input := b.Build()

	rs, err := syntax.ParseAll("%% total value per key\ntotal(K, T) :- T = sum(V) : d(K, V).")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	fact := datalog.Fact{Name: "total", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(3)}}
	d, ok := prov.Explain(fact)
	if !ok {
		t.Fatalf("Explain(%v) not found", fact)
	}
	if !d.Aggregate {
		t.Fatalf("expected an aggregate derivation, got %+v", d)
	}
	if d.Doc != "total value per key" {
		t.Errorf("Doc = %q, want %q", d.Doc, "total value per key")
	}
	if strings.Contains(d.Rule, "%%") {
		t.Errorf("aggregate Rule text must not carry the doc block: %q", d.Rule)
	}

	tree, ok := prov.ExplainTree(fact)
	if !ok {
		t.Fatal("ExplainTree not found")
	}
	rendered := tree.String()
	if !strings.Contains(rendered, "%% total value per key") {
		t.Errorf("rendered tree must cite the aggregate rule doc:\n%s", rendered)
	}
	docIdx := strings.Index(rendered, "%% total value per key")
	ruleIdx := strings.Index(rendered, "rule: total(K, T)")
	if ruleIdx < 0 || docIdx < 0 || docIdx > ruleIdx {
		t.Errorf("doc must render ahead of the aggregate rule line:\n%s", rendered)
	}
}

// TestProvenanceDisabledChangesNothing confirms that compiling and
// transforming without WithProvenance behaves identically to before the
// feature existed -- no observable side effects, same results.
func TestProvenanceDisabledChangesNothing(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("bob"), datalog.String("ann")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`grandparent(X, Z) :- parent(X, Y), parent(Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "grandparent", 2) {
		results = append(results, string(row[0].(datalog.String))+","+string(row[1].(datalog.String)))
	}
	if len(results) != 1 || results[0] != "tom,ann" {
		t.Errorf("expected [tom,ann], got %v", results)
	}
}

// TestProvenanceBaseFact confirms that an input-database fact (never
// derived) explains as a base fact via a Provenance-enabled Transform, even
// though it appears in the output database.
func TestProvenanceBaseFact(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`nobody(X) :- parent(X, Y), parent(Y, X).`) // never fires; just needs a rule present
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	parent := datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}}
	d, ok := prov.Explain(parent)
	if !ok {
		t.Fatalf("Explain(%v) not found", parent)
	}
	if !d.Base {
		t.Errorf("input fact should explain as base, got %+v", d)
	}
}

// TestProvenanceAssertedFact confirms a fact asserted directly in the
// ruleset (a rule with an empty, fully-ground body) also explains as base --
// the spec calls out that asserted facts get no witness, same as input
// facts, distinguished only by "absence from the map".
func TestProvenanceAssertedFact(t *testing.T) {
	input := memory.NewBuilder().Build()
	rs, err := syntax.ParseAll(`likes("ann", "pizza").`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	fact := datalog.Fact{Name: "likes", Terms: []datalog.Constant{datalog.String("ann"), datalog.String("pizza")}}
	d, ok := prov.Explain(fact)
	if !ok {
		t.Fatalf("Explain(%v) not found", fact)
	}
	if !d.Base {
		t.Errorf("asserted fact should explain as base, got %+v", d)
	}
}

// TestProvenanceConstraintDetail confirms a constraint (comparison) body
// item grounds to a readable detail line citing the resolved values.
func TestProvenanceConstraintDetail(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "port_count", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Integer(34)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`concern(H) :- port_count(H, N), N > 20.`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	fact := datalog.Fact{Name: "concern", Terms: []datalog.Constant{datalog.String("ws01")}}
	d, ok := prov.Explain(fact)
	if !ok {
		t.Fatalf("Explain(%v) not found", fact)
	}
	if len(d.Detail) != 1 {
		t.Fatalf("expected 1 detail line, got %v", d.Detail)
	}
	if !strings.Contains(d.Detail[0], "34") || !strings.Contains(d.Detail[0], ">") || !strings.Contains(d.Detail[0], "20") {
		t.Errorf("unexpected constraint detail: %q", d.Detail[0])
	}
}

// TestProvenanceNegationDetail confirms a negated body atom grounds to a
// detail line describing the atom that had no match.
func TestProvenanceNegationDetail(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "user", Terms: []datalog.Constant{datalog.String("ann")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`orphan(X) :- user(X), not banned(X).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	fact := datalog.Fact{Name: "orphan", Terms: []datalog.Constant{datalog.String("ann")}}
	d, ok := prov.Explain(fact)
	if !ok {
		t.Fatalf("Explain(%v) not found", fact)
	}
	if len(d.Detail) != 1 {
		t.Fatalf("expected 1 detail line, got %v", d.Detail)
	}
	if !strings.Contains(d.Detail[0], "not") || !strings.Contains(d.Detail[0], "banned") || !strings.Contains(d.Detail[0], "ann") {
		t.Errorf("unexpected negation detail: %q", d.Detail[0])
	}
}

// TestProvenanceDiscardedOnFactLimitAbort confirms that a Transform aborted
// by WithFactLimit leaves the caller's Provenance exactly as it was before
// the call -- no partial witnesses from the failed run leak through.
func TestProvenanceDiscardedOnFactLimitAbort(t *testing.T) {
	b := memory.NewBuilder()
	for i := 0; i < 50; i++ {
		b.AddFact(datalog.Fact{Name: "node", Terms: []datalog.Constant{datalog.Integer(int64(i))}})
	}
	input := b.Build()

	// Cross product blows past a tiny fact limit.
	rs, err := syntax.ParseAll(`pair(X, Y) :- node(X), node(Y).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance(), seminaive.WithFactLimit(5)).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Transform(context.Background(), input)
	if err == nil {
		t.Fatalf("expected a FactLimitError")
	}
	var fle seminaive.FactLimitError
	if !errors.As(err, &fle) || !errors.Is(err, seminaive.FactLimitError{}) {
		t.Fatalf("expected FactLimitError, got %v", err)
	}
	if out != nil {
		t.Fatalf("expected nil output database on FactLimitError")
	}
	if _, ok := seminaive.ProvenanceOf(out); ok {
		t.Fatalf("expected no provenance on nil output")
	}
}

// TestProvenanceRepeatedBodyAtomGroundsDistinctFacts covers the
// double-occurrence grounding trap called out in the feature spec: a body
// atom appearing twice with different variables must ground to two distinct
// facts under the winning substitution, not the same fact twice.
func TestProvenanceRepeatedBodyAtomGroundsDistinctFacts(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("b"), datalog.String("c")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`path2(X, Z) :- edge(X, Y), edge(Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	fact := datalog.Fact{Name: "path2", Terms: []datalog.Constant{datalog.String("a"), datalog.String("c")}}
	d, ok := prov.Explain(fact)
	if !ok {
		t.Fatalf("Explain(%v) not found", fact)
	}
	if len(d.Body) != 2 {
		t.Fatalf("expected 2 body facts, got %d", len(d.Body))
	}
	if d.Body[0].Fact.Terms[0].(datalog.String) == d.Body[1].Fact.Terms[0].(datalog.String) &&
		d.Body[0].Fact.Terms[1].(datalog.String) == d.Body[1].Fact.Terms[1].(datalog.String) {
		t.Errorf("expected two distinct edge facts, got the same fact twice: %+v", d.Body)
	}
}

// TestProvenanceRuleDocThreading pins the predicate-docs synergy the
// provenance spec planned for: a %% doc block on a rule surfaces on the
// Derivation's Doc field (with Rule staying bare rule text, no doc mixed
// in) and the text renderer cites the doc ahead of the rule line.
func TestProvenanceRuleDocThreading(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "conn", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(1)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		%% A connection was seen at all.
		%% Second line of the doc.
		seen(H) :- conn(H, ?).
	`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	seen := datalog.Fact{Name: "seen", Terms: []datalog.Constant{datalog.String("a")}}
	d, ok := prov.Explain(seen)
	if !ok {
		t.Fatalf("Explain(%v) not found", seen)
	}
	if want := "A connection was seen at all.\nSecond line of the doc."; d.Doc != want {
		t.Errorf("Doc = %q, want %q", d.Doc, want)
	}
	if strings.Contains(d.Rule, "%%") {
		t.Errorf("Rule text must not carry the doc block: %q", d.Rule)
	}

	tree, ok := prov.ExplainTree(seen)
	if !ok {
		t.Fatal("ExplainTree not found")
	}
	rendered := tree.String()
	if !strings.Contains(rendered, "%% A connection was seen at all.") ||
		!strings.Contains(rendered, "%% Second line of the doc.") {
		t.Errorf("rendered tree must cite the rule doc:\n%s", rendered)
	}
	docIdx := strings.Index(rendered, "%% A connection")
	ruleIdx := strings.Index(rendered, "rule: seen(H)")
	if ruleIdx < 0 || docIdx < 0 || docIdx > ruleIdx {
		t.Errorf("doc must render ahead of the rule line:\n%s", rendered)
	}
}

func TestProvenanceConcurrentTransformsIndependent(t *testing.T) {
	rs, err := syntax.ParseAll(`reach(X, Y) :- edge(X, Y). reach(X, Z) :- edge(X, Y), reach(Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			a := datalog.String(fmt.Sprintf("a%d", id))
			b := datalog.String(fmt.Sprintf("b%d", id))
			c := datalog.String(fmt.Sprintf("c%d", id))
			mb := memory.NewBuilder()
			mb.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{a, b}})
			mb.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{b, c}})
			out, err := tr.Transform(context.Background(), mb.Build())
			if err != nil {
				errs <- err
				return
			}
			prov, ok := seminaive.ProvenanceOf(out)
			if !ok {
				errs <- fmt.Errorf("goroutine %d: missing provenance", id)
				return
			}
			d, ok := prov.Explain(datalog.Fact{Name: "reach", Terms: []datalog.Constant{a, c}})
			if !ok || d.Base {
				errs <- fmt.Errorf("goroutine %d: missing witness for reach(%v, %v)", id, a, c)
				return
			}
			// Must not see another goroutine's facts.
			otherA := datalog.String(fmt.Sprintf("a%d", (id+1)%8))
			otherC := datalog.String(fmt.Sprintf("c%d", (id+1)%8))
			if _, ok := prov.Explain(datalog.Fact{Name: "reach", Terms: []datalog.Constant{otherA, otherC}}); ok {
				errs <- fmt.Errorf("goroutine %d: leaked witness from another run", id)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
