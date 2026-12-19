package seminaive

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestDerivationRuleIdentityMultiFileAndAgg(t *testing.T) {
	dir := t.TempDir()
	fileA := filepath.Join(dir, "a.dl")
	fileB := filepath.Join(dir, "b.dl")
	mainFile := filepath.Join(dir, "main.dl")

	// Two files define identical rule text for different seed predicates (and
	// include facts mixed before rules to verify RuleIndex points into the
	// original Ruleset.Rules slice, not the facts-stripped slice).
	if err := os.WriteFile(fileA, []byte("seed_a(\"x\").\n\nhit(X) :- seed_a(X).\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("% comment\nseed_b(\"y\").\n\n\nhit(X) :- seed_b(X).\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mainFile, []byte(`.include "a.dl".
.include "b.dl".

hit_count(N) :- N = count : hit(X).
`), 0o644); err != nil {
		t.Fatal(err)
	}

	rs, err := syntax.LoadFile(mainFile)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}

	tr, err := New(WithProvenance()).Compile(rs)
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

	// Check hit("x") came from a.dl line 3 and RuleIndex points to rs.Rules[RuleIndex].
	dx, ok := prov.ExplainTree(datalog.Fact{Name: "hit", Terms: []datalog.Constant{datalog.String("x")}})
	if !ok {
		t.Fatal("ExplainTree hit(x) failed")
	}
	if dx.RuleSource != fileA || dx.RuleLine != 3 {
		t.Errorf("hit(x): RuleSource=%q RuleLine=%d, want %q line 3", dx.RuleSource, dx.RuleLine, fileA)
	}
	if dx.RuleIndex < 0 || dx.RuleIndex >= len(rs.Rules) {
		t.Fatalf("hit(x): RuleIndex=%d out of bounds (len=%d)", dx.RuleIndex, len(rs.Rules))
	}
	if got := rs.Rules[dx.RuleIndex]; got.Source != fileA || got.Line != 3 {
		t.Errorf("rs.Rules[%d] = %s:%d, want %s:3", dx.RuleIndex, got.Source, got.Line, fileA)
	}
	// Base leaf must have RuleIndex == -1.
	if len(dx.Body) != 1 || !dx.Body[0].Base || dx.Body[0].RuleIndex != -1 {
		t.Errorf("hit(x) base body = %+v, want Base=true RuleIndex=-1", dx.Body)
	}

	// Check hit("y") came from b.dl line 5 and has a distinct RuleIndex.
	dy, ok := prov.ExplainTree(datalog.Fact{Name: "hit", Terms: []datalog.Constant{datalog.String("y")}})
	if !ok {
		t.Fatal("ExplainTree hit(y) failed")
	}
	if dy.RuleSource != fileB || dy.RuleLine != 5 {
		t.Errorf("hit(y): RuleSource=%q RuleLine=%d, want %q line 5", dy.RuleSource, dy.RuleLine, fileB)
	}
	if dy.RuleIndex == dx.RuleIndex {
		t.Errorf("hit(x) and hit(y) shared RuleIndex %d", dy.RuleIndex)
	}
	if got := rs.Rules[dy.RuleIndex]; got.Source != fileB || got.Line != 5 {
		t.Errorf("rs.Rules[%d] = %s:%d, want %s:5", dy.RuleIndex, got.Source, got.Line, fileB)
	}

	// Check aggregate hit_count(2) came from main.dl line 4 with AggRules index 0.
	dc, ok := prov.ExplainTree(datalog.Fact{Name: "hit_count", Terms: []datalog.Constant{datalog.Integer(2)}})
	if !ok {
		t.Fatal("ExplainTree hit_count(2) failed")
	}
	if !dc.Aggregate || dc.RuleIndex != 0 || dc.RuleSource != mainFile || dc.RuleLine != 4 {
		t.Errorf("hit_count(2): Aggregate=%v RuleIndex=%d RuleSource=%q RuleLine=%d, want true, 0, %q, 4",
			dc.Aggregate, dc.RuleIndex, dc.RuleSource, dc.RuleLine, mainFile)
	}
	// Synthetic aggregate sample container must have RuleIndex == -1 and AggregateSolution == true.
	if dc.AggregateSolution {
		t.Errorf("hit_count(2) root must not have AggregateSolution=true")
	}
	if len(dc.Body) != 2 || dc.Body[0].RuleIndex != -1 || !dc.Body[0].AggregateSolution || !dc.Body[1].AggregateSolution {
		t.Errorf("hit_count(2) sample nodes = %+v, want 2 samples with RuleIndex=-1 and AggregateSolution=true", dc.Body)
	}
	if len(dc.Body[0].Body) != 1 || dc.Body[0].Body[0].AggregateSolution {
		t.Errorf("hit_count(2) sample child must not have AggregateSolution=true: %+v", dc.Body[0].Body)
	}
	// One-step Explain must also mark aggregate solution nodes with AggregateSolution=true.
	dc1, ok := prov.Explain(datalog.Fact{Name: "hit_count", Terms: []datalog.Constant{datalog.Integer(2)}})
	if !ok || len(dc1.Body) != 2 || !dc1.Body[0].AggregateSolution || !dc1.Body[1].AggregateSolution {
		t.Errorf("Explain hit_count(2) sample nodes = %+v, want AggregateSolution=true", dc1.Body)
	}
}
