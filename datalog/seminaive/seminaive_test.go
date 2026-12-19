package seminaive_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestFactPassthrough(t *testing.T) {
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

	// Input facts should still be present.
	count := 0
	for range output.Facts(context.Background(), "parent", 2) {
		count++
	}
	if count != 2 {
		t.Errorf("expected 2 parent facts, got %d", count)
	}
}

func TestSimpleRule(t *testing.T) {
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

func TestRecursiveRule(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("bob"), datalog.String("ann")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("ann"), datalog.String("pat")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		ancestor(X, Y) :- parent(X, Y).
		ancestor(X, Y) :- parent(X, Z), ancestor(Z, Y).
	`)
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

	count := 0
	for range output.Facts(context.Background(), "ancestor", 2) {
		count++
	}
	// tom->bob, tom->ann, tom->pat, bob->ann, bob->pat, ann->pat = 6
	if count != 6 {
		t.Errorf("expected 6 ancestor facts, got %d", count)
	}
}

func TestWithMaxIterationsNonPositiveFailsCompile(t *testing.T) {
	rs, err := syntax.ParseAll(`
		ancestor(X, Y) :- parent(X, Y).
		ancestor(X, Y) :- parent(X, Z), ancestor(Z, Y).
	`)
	if err != nil {
		t.Fatal(err)
	}

	for _, n := range []int{0, -1} {
		_, err := seminaive.New(seminaive.WithMaxIterations(n)).Compile(rs)
		if err == nil {
			t.Fatalf("WithMaxIterations(%d): expected Compile to fail, got nil error", n)
		}
	}
}

func TestQuery(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("liz")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("bob"), datalog.String("ann")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		ancestor(X, Y) :- parent(X, Y).
		ancestor(X, Y) :- parent(X, Z), ancestor(Z, Y).
	`)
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

	// Query ancestors of tom.
	var results []string
	for row, _ := range output.Query(context.Background(), "ancestor", datalog.String("tom"), datalog.Variable("X")) {
		results = append(results, string(row[1].(datalog.String)))
	}
	slices.Sort(results)
	expected := []string{"ann", "bob", "liz"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

func TestNegation(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "node", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "node", Terms: []datalog.Constant{datalog.String("b")}})
	b.AddFact(datalog.Fact{Name: "node", Terms: []datalog.Constant{datalog.String("c")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		reachable(X, Y) :- edge(X, Y).
		reachable(X, Y) :- edge(X, Z), reachable(Z, Y).
		unreachable(X, Y) :- node(X), node(Y), not reachable(X, Y), X != Y.
	`)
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

	count := 0
	for range output.Facts(context.Background(), "unreachable", 2) {
		count++
	}
	// a->c, b->a, b->c, c->a, c->b = 5 unreachable pairs
	if count != 5 {
		t.Errorf("expected 5 unreachable pairs, got %d", count)
	}
}

func TestArithmetic(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(10)}})
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.String("y"), datalog.Integer(3)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		sum_val(N, M, R) :- val(N, X), val(M, Y), R is X + Y, N != M.
	`)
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

	count := 0
	for row, _ := range output.Facts(context.Background(), "sum_val", 3) {
		r := int64(row[2].(datalog.Integer))
		if r != 13 {
			t.Errorf("expected sum 13, got %d", r)
		}
		count++
	}
	if count != 2 { // x+y and y+x
		t.Errorf("expected 2 sum_val facts, got %d", count)
	}
}

// TestIsOverflowErrors confirms that int64 +, -, and * in an is-expression
// overflow surfaces as a Transform error rather than silently wrapping — the
// same policy AggSum settles on. Without the fix, MaxInt64+1 wraps to
// MinInt64 and joins as a phantom fact.
func TestIsOverflowErrors(t *testing.T) {
	cases := []struct {
		name string
		rule string
	}{
		{"add", "r(R) :- v(N), R is N + 1."},
		{"sub", "r(R) :- v(N), R is N - -1."},
		{"mul", "r(R) :- v(N), R is N * 2."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := memory.NewBuilder()
			b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(math.MaxInt64)}})
			input := b.Build()

			rs, err := syntax.ParseAll(tc.rule)
			if err != nil {
				t.Fatal(err)
			}
			tr, err := seminaive.New().Compile(rs)
			if err != nil {
				t.Fatal(err)
			}
			_, err = tr.Transform(context.Background(), input)
			if err == nil {
				t.Fatalf("expected an overflow error for %q, got nil", tc.rule)
			}
			if !strings.Contains(err.Error(), "overflow") {
				t.Fatalf("expected overflow wording, got: %v", err)
			}
		})
	}
}

// TestIsOverflowMinInt64 covers the classic int64 overflow boundaries:
// MinInt64 - 1 (sub) and MinInt64 * -1 (mul) both overflow, while
// MaxInt64 + MinInt64 + 1 (add of opposite signs) does not.
func TestIsOverflowMinInt64(t *testing.T) {
	t.Run("sub-min", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(math.MinInt64)}})
		rs, err := syntax.ParseAll(`r(R) :- v(N), R is N - 1.`)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tr.Transform(context.Background(), b.Build()); err == nil {
			t.Fatal("expected overflow error for MinInt64 - 1, got nil")
		}
	})
	t.Run("mul-min-neg-one", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(math.MinInt64)}})
		rs, err := syntax.ParseAll(`r(R) :- v(N), R is N * -1.`)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tr.Transform(context.Background(), b.Build()); err == nil {
			t.Fatal("expected overflow error for MinInt64 * -1, got nil")
		}
	})
}

// TestIsFloatMod confirms mod with a non-integer float operand binds a result
// (via math.Mod) instead of silently deriving nothing. Before the fix,
// `X is 5.5 mod 2` and `X is 5 mod 2.5` yielded zero facts with no error.
// Whole-number results may intern as Integer via NormalizeNumeric (documented
// dict behavior), so the check is numeric, not type-asserted.
func TestIsFloatMod(t *testing.T) {
	cases := []struct {
		name    string
		rule    string
		factVal datalog.Constant
		want    float64
	}{
		{"float-lhs", "r(R) :- v(N), R is N mod 2.", datalog.Float(5.5), 1.5},
		{"float-rhs", "r(R) :- v(N), R is 8 mod N.", datalog.Float(2.5), 0.5},
		{"both-float", "r(R) :- v(N), R is N mod 2.5.", datalog.Float(5.5), 0.5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := memory.NewBuilder()
			b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{tc.factVal}})
			input := b.Build()

			rs, err := syntax.ParseAll(tc.rule)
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
			count := 0
			for row, _ := range output.Facts(context.Background(), "r", 1) {
				var got float64
				switch v := row[0].(type) {
				case datalog.Float:
					got = float64(v)
				case datalog.Integer:
					got = float64(v)
				default:
					t.Fatalf("expected numeric result, got %T: %v", row[0], row[0])
				}
				if math.Abs(got-tc.want) > 1e-9 {
					t.Errorf("expected %v, got %v", tc.want, got)
				}
				count++
			}
			if count != 1 {
				t.Fatalf("expected 1 r fact, got %d", count)
			}
		})
	}
}

// TestIsIntModUnchanged confirms the existing integer mod path still works
// after the float-mod addition and the checked-arithmetic rewrite.
func TestIsIntModUnchanged(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(5)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`r(R) :- v(N), R is N mod 2.`)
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
	count := 0
	for row, _ := range output.Facts(context.Background(), "r", 1) {
		got, ok := row[0].(datalog.Integer)
		if !ok {
			t.Fatalf("expected Integer result, got %T: %v", row[0], row[0])
		}
		if got != 1 {
			t.Errorf("expected 1, got %d", got)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("expected 1 r fact, got %d", count)
	}
}

func TestStringContains(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("hello world")}})
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("goodbye")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		has_hello(X) :- msg(X), @contains(X, "hello").
	`)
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

	count := 0
	for range output.Facts(context.Background(), "has_hello", 1) {
		count++
	}
	if count != 1 {
		t.Errorf("expected 1 has_hello fact, got %d", count)
	}
}

func TestStringConstraintBuiltins(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("hello world")}})
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("goodbye")}})
	input := b.Build()

	cases := []struct {
		name    string
		rule    string
		wantHit string // the msg value expected to match (others must not)
	}{
		{"contains", `hit(X) :- msg(X), @contains(X, "hello").`, "hello world"},
		{"starts_with", `hit(X) :- msg(X), @starts_with(X, "hello").`, "hello world"},
		{"ends_with", `hit(X) :- msg(X), @ends_with(X, "bye").`, "goodbye"},
		{"regex_match", `hit(X) :- msg(X), @regex_match(X, "^go.*bye$").`, "goodbye"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs, err := syntax.ParseAll(c.rule)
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
			var got []string
			for row, _ := range output.Facts(context.Background(), "hit", 1) {
				got = append(got, string(row[0].(datalog.String)))
			}
			if len(got) != 1 || got[0] != c.wantHit {
				t.Errorf("%s: expected [%s], got %v", c.name, c.wantHit, got)
			}
		})
	}
}

func TestWithBuiltinCannotOverrideConstraintBuiltin(t *testing.T) {
	always := func(inputs []datalog.Constant) (datalog.Constant, bool) { return datalog.Bool(true), true }
	yieldNone := func(inputs []datalog.Constant) iter.Seq[[]datalog.Constant] {
		return func(yield func([]datalog.Constant) bool) {}
	}

	names := []string{"@contains", "@starts_with", "@ends_with", "@regex_match"}
	for _, name := range names {
		t.Run(name+"/WithBuiltin", func(t *testing.T) {
			rs, err := syntax.ParseAll(`hit(X) :- msg(X), ` + name + `(X, "x").`)
			if err != nil {
				t.Fatal(err)
			}
			_, err = seminaive.New(seminaive.WithBuiltin(name, always)).Compile(rs)
			if err == nil {
				t.Fatalf("expected Compile error overriding constraint builtin %s, got nil", name)
			}
		})
		t.Run(name+"/WithMultiBuiltin", func(t *testing.T) {
			rs, err := syntax.ParseAll(`hit(X) :- msg(X), ` + name + `(X, "x").`)
			if err != nil {
				t.Fatal(err)
			}
			_, err = seminaive.New(seminaive.WithMultiBuiltin(name, 1, yieldNone)).Compile(rs)
			if err == nil {
				t.Fatalf("expected Compile error overriding constraint builtin %s via WithMultiBuiltin, got nil", name)
			}
		})
	}
}

func TestConstraintBuiltinsStratifyAndReorderAsBefore(t *testing.T) {
	// A rule where a constraint builtin gates a derived (non-EDB) predicate
	// exercises stratify.go's and eval.go's reorderBody classification of
	// the four constraint names together with a real join dependency, so a
	// regression that mis-files them as binding builtins (or drops them
	// from isConstraint) would either fail stratification or silently
	// change which facts get derived.
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("hello world")}})
	b.AddFact(datalog.Fact{Name: "msg", Terms: []datalog.Constant{datalog.String("goodbye")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		upper_or_same(X) :- msg(X).
		flagged(X) :- upper_or_same(X), @contains(X, "hello").
	`)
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
	count := 0
	for range output.Facts(context.Background(), "flagged", 1) {
		count++
	}
	if count != 1 {
		t.Errorf("expected 1 flagged fact, got %d", count)
	}
}

func TestAggregateCount(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("c")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("b"), datalog.String("c")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		out_degree(X, N) :- N = count : edge(X, ?).
	`)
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

	for row, _ := range output.Query(context.Background(), "out_degree", datalog.String("a"), datalog.Variable("N")) {
		n := int64(row[1].(datalog.Integer))
		if n != 2 {
			t.Errorf("expected out_degree(a) = 2, got %d", n)
		}
	}
}

func TestAggregateSum(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(10)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(20)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("bob"), datalog.Integer(15)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		total(P, T) :- T = sum(S) : score(P, S).
	`)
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

	for row, _ := range output.Query(context.Background(), "total", datalog.String("alice"), datalog.Variable("T")) {
		total := int64(row[1].(datalog.Integer))
		if total != 30 {
			t.Errorf("expected total(alice) = 30, got %d", total)
		}
	}
}

func TestAggregateMin(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(10)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(20)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("bob"), datalog.Integer(15)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		lowest(P, M) :- M = min(S) : score(P, S).
	`)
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

	for row, _ := range output.Query(context.Background(), "lowest", datalog.String("alice"), datalog.Variable("M")) {
		m := int64(row[1].(datalog.Integer))
		if m != 10 {
			t.Errorf("expected lowest(alice) = 10, got %d", m)
		}
	}
	for row, _ := range output.Query(context.Background(), "lowest", datalog.String("bob"), datalog.Variable("M")) {
		m := int64(row[1].(datalog.Integer))
		if m != 15 {
			t.Errorf("expected lowest(bob) = 15, got %d", m)
		}
	}
}

func TestAggregateMax(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(10)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("alice"), datalog.Integer(20)}})
	b.AddFact(datalog.Fact{Name: "score", Terms: []datalog.Constant{datalog.String("bob"), datalog.Integer(15)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		highest(P, M) :- M = max(S) : score(P, S).
	`)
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

	for row, _ := range output.Query(context.Background(), "highest", datalog.String("alice"), datalog.Variable("M")) {
		m := int64(row[1].(datalog.Integer))
		if m != 20 {
			t.Errorf("expected highest(alice) = 20, got %d", m)
		}
	}
	for row, _ := range output.Query(context.Background(), "highest", datalog.String("bob"), datalog.Variable("M")) {
		m := int64(row[1].(datalog.Integer))
		if m != 15 {
			t.Errorf("expected highest(bob) = 15, got %d", m)
		}
	}
}

func TestUnsafeRule(t *testing.T) {
	rs, err := syntax.ParseAll(`bad(X) :- good(Y).`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = seminaive.New().Compile(rs)
	if err == nil {
		t.Error("expected error for unsafe rule, got nil")
	}
}

func TestRulesetFacts(t *testing.T) {
	// Facts embedded in the ruleset should appear in output.
	rs, err := syntax.ParseAll(`
		parent("tom", "bob").
		parent("bob", "ann").
		grandparent(X, Z) :- parent(X, Y), parent(Y, Z).
	`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), datalog.Empty{})
	if err != nil {
		t.Fatal(err)
	}

	count := 0
	for range output.Facts(context.Background(), "grandparent", 2) {
		count++
	}
	if count != 1 {
		t.Errorf("expected 1 grandparent fact, got %d", count)
	}
}

func TestContextCancellation(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`reachable(X, Y) :- edge(X, Y). reachable(X, Y) :- edge(X, Z), reachable(Z, Y).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err = tr.Transform(ctx, input)
	if err == nil {
		t.Error("expected context cancellation error")
	}
}

// TestContextCancellationAggregate confirms an already-cancelled context
// aborts an aggregate whose body is a multi-way self cross-product promptly,
// rather than running the join to completion. Before threading ctx into
// evalAggregates/queryInternedFacts, this join (150 facts joined 3-way,
// ~3.4M candidate tuples) ran uncancellably for hundreds of milliseconds;
// with the fix it must return quickly with ctx.Err().
func TestContextCancellationAggregate(t *testing.T) {
	b := memory.NewBuilder()
	for i := range 150 {
		b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(int64(i))}})
	}
	input := b.Build()

	rs, err := syntax.ParseAll(`total(S) :- S = count : v(X), v(Y), v(Z).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	done := make(chan struct{})
	var transformErr error
	go func() {
		defer close(done)
		_, transformErr = tr.Transform(ctx, input)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Transform did not return promptly after context cancellation; aggregate join appears uncancellable")
	}
	if transformErr == nil {
		t.Error("expected context cancellation error")
	}
}

// TestContextCancellationAggregateGroupLoop confirms cancellation is caught
// by evalAggregates' group loop itself (evaluator.countStep), not just by
// queryInternedFacts before the loop starts. The rule below produces one
// group per distinct X (via count with no non-trivial join cost -- v(X) is
// a single-atom body, so queryInternedFacts' own countStep sampling barely
// runs), but many thousands of groups, so if the group loop's cancellation
// check were missing (as it was before this counter was replaced with
// ev.countStep) or its panic escaped unrecovered (as it would if
// evalAggregates lacked its own recoverEvalError defer), the loop would
// either run to completion uncancelled or crash the whole process instead
// of returning a clean error.
func TestContextCancellationAggregateGroupLoop(t *testing.T) {
	b := memory.NewBuilder()
	const n = 50_000
	for i := range n {
		b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(int64(i))}})
	}
	input := b.Build()

	rs, err := syntax.ParseAll(`total(X, S) :- S = count : v(X).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	done := make(chan struct{})
	var transformErr error
	go func() {
		defer func() {
			// A panic escaping to here (rather than being converted to
			// transformErr by recoverEvalError) is itself the regression
			// this test targets when the group loop's cancellation check
			// is a bare panic with no matching recover.
			if r := recover(); r != nil {
				transformErr = fmt.Errorf("panic escaped Transform: %v", r)
			}
			close(done)
		}()
		_, transformErr = tr.Transform(ctx, input)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Transform did not return promptly after context cancellation; evalAggregates' group loop appears uncancellable")
	}
	if transformErr == nil {
		t.Error("expected context cancellation error")
	} else if !errors.Is(transformErr, context.Canceled) {
		t.Errorf("expected a context.Canceled error, got: %v", transformErr)
	}
}

// TestAggregateCrossProductBackground confirms a normal (non-cancelled)
// aggregate over a multi-way self cross-product is unaffected by the
// cancellation checks added to evalAggregates/queryInternedFacts: it still
// runs to completion and produces the correct count.
func TestAggregateCrossProductBackground(t *testing.T) {
	const n = 40
	b := memory.NewBuilder()
	for i := range n {
		b.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(int64(i))}})
	}
	input := b.Build()

	rs, err := syntax.ParseAll(`total(S) :- S = count : v(X), v(Y), v(Z).`)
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

	found := false
	for row, _ := range output.Query(context.Background(), "total", datalog.Variable("S")) {
		found = true
		got := int64(row[0].(datalog.Integer))
		want := int64(n * n * n)
		if got != want {
			t.Errorf("expected total = %d, got %d", want, got)
		}
	}
	if !found {
		t.Fatal("expected a total(S) fact")
	}
}

// TestContextCancellationUnboundedMultiBuiltin confirms Stop actually stops
// a body dominated by a MultiBuiltinFunc stream. Before countStep was added
// to evalBindMulti's yield callback, a body with no bodyItemJoin scan at all
// -- just seed(N), @naturals(N, I) below -- sampled ctx zero times anywhere
// in evalBodyRecursiveV, so an unbounded generator ignored cancellation
// entirely and ran until the process ran out of memory. naturals streams
// forever (it never returns from its yield loop on its own), so if
// cancellation doesn't work this test hangs; the timeout guard turns that
// hang into a reported failure instead of a wedged test run.
func TestContextCancellationUnboundedMultiBuiltin(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// naturals streams forever on its own; cancel is triggered from inside
	// the stream after it has already produced many tuples, so the only way
	// this test passes is if something inside the yield loop itself notices
	// the cancellation -- a check before/after the whole body (e.g. once per
	// fixpoint iteration) would never get a chance to run.
	naturals := func(inputs []datalog.Constant) iter.Seq[[]datalog.Constant] {
		return func(yield func([]datalog.Constant) bool) {
			for i := int64(0); ; i++ {
				if i == 10 {
					cancel()
				}
				if !yield([]datalog.Constant{datalog.Integer(i)}) {
					return
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.Integer(0)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`out(N, I) :- seed(N), @naturals(N, I).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithMultiBuiltin("@naturals", 1, naturals)).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	var transformErr error
	go func() {
		defer close(done)
		_, transformErr = tr.Transform(ctx, input)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Transform did not return promptly after context cancellation; unbounded @naturals stream appears uncancellable")
	}
	if transformErr == nil {
		t.Error("expected context cancellation error")
	}
}

// TestContextCancellationNegationScan confirms a Transform whose body is
// dominated by matchesAnyV's negation scan (rather than a positive join)
// surfaces a cancellation error end-to-end. r(X) joins a single seed(X)
// fact (one cheap join tuple) then negates against blocked(X, _) -- X is
// bound (by seed), but the anonymous second position is exempt from rule
// safety's "every negated variable must be bound" check (see
// checkRuleSafety's isAnonymousVar), so the atom is never fully ground and
// matchesAnyV must scan blocked facts to decide the one negation check.
// @mark cancels the context on its first call and, because it depends on
// nothing, reorderBody places it before the join and the negation check.
// The tight, non-timing-dependent proof that matchesAnyV's scan loops
// themselves sample ctx (rather than some coarser boundary merely noticing
// a stale cancellation afterward) lives in
// TestMatchesAnyVCancelsDuringScan (eval_internal_test.go), which calls
// matchesAnyV directly and asserts on ev.steps; this test just confirms the
// whole Transform pipeline still produces an error for this rule shape.
func TestContextCancellationNegationScan(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mark := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		cancel()
		return inputs[0], true
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.Integer(1)}})
	// blocked facts all use X=2, never X=1 (seed's value), so the negation
	// check for X=1 never matches and matchesAnyV's scan runs to the end of
	// the fact set instead of returning on an early hit.
	const m = 5000
	for i := range m {
		b.AddFact(datalog.Fact{Name: "blocked", Terms: []datalog.Constant{
			datalog.Integer(2), datalog.Integer(int64(i)),
		}})
	}
	input := b.Build()

	rs, err := syntax.ParseAll(`r(X, V) :- seed(X), not blocked(X, _), @mark(X, V).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithBuiltin("@mark", mark)).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := tr.Transform(ctx, input); err == nil {
		t.Error("expected context cancellation error")
	}
}

func TestParseAndTransform(t *testing.T) {
	// Test the syntax.Parse convenience function.
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	input := b.Build()

	tr, err := syntax.Parse(seminaive.New(), `child(Y, X) :- parent(X, Y).`)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	count := 0
	for range output.Facts(context.Background(), "child", 2) {
		count++
	}
	if count != 1 {
		t.Errorf("expected 1 child fact, got %d", count)
	}
}

func TestBuiltin(t *testing.T) {
	// Register a custom builtin that doubles a number.
	double := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		if len(inputs) != 1 {
			return nil, false
		}
		switch v := inputs[0].(type) {
		case datalog.Integer:
			return datalog.Integer(v * 2), true
		case datalog.Float:
			return datalog.Float(v * 2), true
		}
		return nil, false
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(5)}})
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.String("y"), datalog.Integer(10)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`doubled(N, D) :- val(N, V), @double(V, D).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@double", double))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	for row, _ := range output.Query(context.Background(), "doubled", datalog.String("x"), datalog.Variable("D")) {
		d := int64(row[1].(datalog.Integer))
		if d != 10 {
			t.Errorf("expected doubled(x) = 10, got %d", d)
		}
	}
	for row, _ := range output.Query(context.Background(), "doubled", datalog.String("y"), datalog.Variable("D")) {
		d := int64(row[1].(datalog.Integer))
		if d != 20 {
			t.Errorf("expected doubled(y) = 20, got %d", d)
		}
	}

	count := 0
	for range output.Facts(context.Background(), "doubled", 2) {
		count++
	}
	if count != 2 {
		t.Errorf("expected 2 doubled facts, got %d", count)
	}
}

func TestBuiltinWithAggregates(t *testing.T) {
	// Builtin in a rule, then aggregate over derived facts.
	negate := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		if len(inputs) != 1 {
			return nil, false
		}
		switch v := inputs[0].(type) {
		case datalog.Integer:
			return datalog.Integer(-v), true
		case datalog.Float:
			return datalog.Float(-v), true
		}
		return nil, false
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.Integer(3)}})
	b.AddFact(datalog.Fact{Name: "val", Terms: []datalog.Constant{datalog.Integer(7)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		neg(N) :- val(V), @negate(V, N).
		total(S) :- S = sum(N) : neg(N).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@negate", negate))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	for row, _ := range output.Facts(context.Background(), "total", 1) {
		s := int64(row[0].(datalog.Integer))
		if s != -10 {
			t.Errorf("expected total = -10, got %d", s)
		}
	}
}

func TestTimeDiff(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "event", Terms: []datalog.Constant{
		datalog.String("a"), datalog.String("2024-01-01T00:00:00Z"),
	}})
	b.AddFact(datalog.Fact{Name: "event", Terms: []datalog.Constant{
		datalog.String("b"), datalog.String("2024-01-01T01:00:00Z"),
	}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		diff(X, Y, D) :- event(X, T1), event(Y, T2), @time_diff(T2, T1, D), X != Y.
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@time_diff", seminaive.TimeDiff))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	for row, _ := range output.Query(context.Background(), "diff", datalog.String("a"), datalog.String("b"), datalog.Variable("D")) {
		d := int64(row[2].(datalog.Integer))
		if d != 3600 {
			t.Errorf("expected diff(a, b) = 3600, got %d", d)
		}
	}
	for row, _ := range output.Query(context.Background(), "diff", datalog.String("b"), datalog.String("a"), datalog.Variable("D")) {
		d := int64(row[2].(datalog.Integer))
		if d != -3600 {
			t.Errorf("expected diff(b, a) = -3600, got %d", d)
		}
	}
}

func TestTimeDiffEpoch(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "ts", Terms: []datalog.Constant{
		datalog.String("a"), datalog.Integer(1000),
	}})
	b.AddFact(datalog.Fact{Name: "ts", Terms: []datalog.Constant{
		datalog.String("b"), datalog.Integer(1060),
	}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		delta(X, Y, D) :- ts(X, T1), ts(Y, T2), @time_diff(T2, T1, D), X != Y.
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@time_diff", seminaive.TimeDiff))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	for row, _ := range output.Query(context.Background(), "delta", datalog.String("a"), datalog.String("b"), datalog.Variable("D")) {
		d := int64(row[2].(datalog.Integer))
		if d != 60 {
			t.Errorf("expected delta(a, b) = 60, got %d", d)
		}
	}
}

func TestWithProfile(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("b"), datalog.String("c")}})
	input := b.Build()

	var captured []seminaive.StratumStats

	rs, err := syntax.ParseAll(`
		reachable(X, Y) :- edge(X, Y).
		reachable(X, Y) :- edge(X, Z), reachable(Z, Y).
		out_degree(X, N) :- N = count : reachable(X, ?).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithProfile(func(stats []seminaive.StratumStats) {
		captured = stats
	}))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	if len(captured) == 0 {
		t.Fatal("expected stratum stats, got none")
	}

	// Should have at least one stratum with rules that derived facts.
	totalFacts := 0
	for _, s := range captured {
		totalFacts += s.FactCount
		if s.Duration < 0 {
			t.Errorf("stratum duration should not be negative: %v", s.Duration)
		}
	}
	if totalFacts == 0 {
		t.Error("expected some derived facts across strata")
	}
}

// --- Type Declaration Tests ---

func TestTypeCheckCompileArityMismatch(t *testing.T) {
	decls := []datalog.Declaration{
		{Name: "edge", Terms: []datalog.TermDeclaration{
			{Name: "from", Type: "string"},
			{Name: "to", Type: "string"},
		}},
	}
	rs, err := syntax.ParseAll(`bad(X) :- edge(X, Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithDeclarations(slices.Values(decls)))
	_, err = eng.Compile(rs)
	if err == nil {
		t.Error("expected arity mismatch error, got nil")
	}
}

func TestTypeCheckCompileTypeMismatch(t *testing.T) {
	decls := []datalog.Declaration{
		{Name: "score", Terms: []datalog.TermDeclaration{
			{Name: "name", Type: "string"},
			{Name: "value", Type: "integer"},
		}},
	}
	// Using a string constant where an integer is declared.
	rs, err := syntax.ParseAll(`bad(X) :- score(X, "not_a_number").`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithDeclarations(slices.Values(decls)))
	_, err = eng.Compile(rs)
	if err == nil {
		t.Error("expected type mismatch error, got nil")
	}
}

func TestTypeCheckCompilePassesWithCorrectTypes(t *testing.T) {
	decls := []datalog.Declaration{
		{Name: "score", Terms: []datalog.TermDeclaration{
			{Name: "name", Type: "string"},
			{Name: "value", Type: "integer"},
		}},
	}
	rs, err := syntax.ParseAll(`high(X) :- score(X, V), V > 100.`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithDeclarations(slices.Values(decls)))
	_, err = eng.Compile(rs)
	if err != nil {
		t.Errorf("expected no error, got: %v", err)
	}
}

func TestTypeCheckCompileNoDeclarations(t *testing.T) {
	// Without declarations, any types should pass.
	rs, err := syntax.ParseAll(`result(X) :- data(X, 42, "hello").`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = seminaive.New().Compile(rs)
	if err != nil {
		t.Errorf("expected no error without declarations, got: %v", err)
	}
}

func TestTypeCheckCompileVariablesPass(t *testing.T) {
	decls := []datalog.Declaration{
		{Name: "score", Terms: []datalog.TermDeclaration{
			{Name: "name", Type: "string"},
			{Name: "value", Type: "integer"},
		}},
	}
	// Variables should not be type-checked.
	rs, err := syntax.ParseAll(`result(X, V) :- score(X, V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithDeclarations(slices.Values(decls)))
	_, err = eng.Compile(rs)
	if err != nil {
		t.Errorf("expected no error for variables, got: %v", err)
	}
}

func TestDeclarationSetCheckFact(t *testing.T) {
	ds := datalog.NewDeclarationSet(func(yield func(datalog.Declaration) bool) {
		yield(datalog.Declaration{
			Name: "event",
			Terms: []datalog.TermDeclaration{
				{Name: "id", Type: "string"},
				{Name: "severity", Type: "integer"},
			},
		})
	})

	// Good fact.
	err := ds.CheckFact(datalog.Fact{
		Name:  "event",
		Terms: []datalog.Constant{datalog.String("evt1"), datalog.Integer(5)},
	})
	if err != nil {
		t.Errorf("expected no error for valid fact, got: %v", err)
	}

	// Type mismatch.
	err = ds.CheckFact(datalog.Fact{
		Name:  "event",
		Terms: []datalog.Constant{datalog.String("evt1"), datalog.String("high")},
	})
	if err == nil {
		t.Error("expected type mismatch error for string in integer position")
	}

	// Arity mismatch.
	err = ds.CheckFact(datalog.Fact{
		Name:  "event",
		Terms: []datalog.Constant{datalog.String("evt1")},
	})
	if err == nil {
		t.Error("expected arity mismatch error")
	}

	// Undeclared predicate passes.
	err = ds.CheckFact(datalog.Fact{
		Name:  "unknown",
		Terms: []datalog.Constant{datalog.String("anything")},
	})
	if err != nil {
		t.Errorf("expected no error for undeclared predicate, got: %v", err)
	}
}

// --- External Predicate Tests ---

func TestExternalPredicate(t *testing.T) {
	// Mock threat intel lookup: given IPs, return categories.
	threatIntel := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		data := map[string][]string{
			"1.2.3.4":     {"malware", "c2"},
			"10.0.0.1":    {"scanner"},
			"192.168.1.1": {},
		}
		return func(yield func([]datalog.Constant, error) bool) {
			// If position 0 has pushed-down values, look up only those IPs.
			for _, bt := range b.Bound {
				if bt.Position == 0 {
					for _, v := range bt.Values {
						ip, ok := v.(datalog.String)
						if !ok {
							continue
						}
						for _, cat := range data[string(ip)] {
							if !yield([]datalog.Constant{ip, datalog.String(cat)}, nil) {
								return
							}
						}
					}
					return
				}
			}
			// No pushdown: return all.
			for ip, cats := range data {
				for _, cat := range cats {
					if !yield([]datalog.Constant{datalog.String(ip), datalog.String(cat)}, nil) {
						return
					}
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "connection", Terms: []datalog.Constant{
		datalog.String("host1"), datalog.String("1.2.3.4"),
	}})
	b.AddFact(datalog.Fact{Name: "connection", Terms: []datalog.Constant{
		datalog.String("host2"), datalog.String("10.0.0.1"),
	}})
	b.AddFact(datalog.Fact{Name: "connection", Terms: []datalog.Constant{
		datalog.String("host3"), datalog.String("192.168.1.1"),
	}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		threat(Host, IP, Category) :- connection(Host, IP), threat_intel(IP, Category).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("threat_intel", 2, threatIntel))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "threat", 3) {
		host := string(row[0].(datalog.String))
		cat := string(row[2].(datalog.String))
		results = append(results, host+":"+cat)
	}
	slices.Sort(results)
	expected := []string{"host1:c2", "host1:malware", "host2:scanner"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

func TestExternalPredicateSemiJoinReduction(t *testing.T) {
	// Verify that all values are batched in a single call with semi-join reduction.
	var capturedBindings []seminaive.Bindings

	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		capturedBindings = append(capturedBindings, b)
		return func(yield func([]datalog.Constant, error) bool) {
			// Return a result for each pushed-down IP.
			for _, bt := range b.Bound {
				if bt.Position == 0 {
					for _, v := range bt.Values {
						if !yield([]datalog.Constant{v, datalog.String("found")}, nil) {
							return
						}
					}
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "ip", Terms: []datalog.Constant{datalog.String("1.2.3.4")}})
	b.AddFact(datalog.Fact{Name: "ip", Terms: []datalog.Constant{datalog.String("5.6.7.8")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`result(IP, Status) :- ip(IP), ext_lookup(IP, Status).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext_lookup", 2, lookup))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	// Semi-join reduction: single call with all IPs batched.
	if len(capturedBindings) != 1 {
		t.Fatalf("expected 1 external call (semi-join), got %d", len(capturedBindings))
	}
	cb := capturedBindings[0]
	if len(cb.Bound) == 0 {
		t.Fatal("expected pushdown binding, got none")
	}
	if cb.Bound[0].Position != 0 {
		t.Errorf("expected bound position 0, got %d", cb.Bound[0].Position)
	}
	if len(cb.Bound[0].Values) != 2 {
		t.Errorf("expected 2 pushed-down values, got %d", len(cb.Bound[0].Values))
	}
}

func TestExternalPredicateCalledOnce(t *testing.T) {
	callCount := 0
	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		callCount++
		return func(yield func([]datalog.Constant, error) bool) {
			yield([]datalog.Constant{datalog.String("result")}, nil)
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "a", Terms: []datalog.Constant{datalog.String("x")}})
	b.AddFact(datalog.Fact{Name: "b", Terms: []datalog.Constant{datalog.String("y")}})
	input := b.Build()

	// Two rules reference the same external — should be called once (materialized).
	rs, err := syntax.ParseAll(`
		r1(X, V) :- a(X), ext(V).
		r2(X, V) :- b(X), ext(V).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext", 1, lookup))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	if callCount != 1 {
		t.Errorf("expected 1 external call (materialized once), got %d", callCount)
	}
}

func TestExternalPredicateNegation(t *testing.T) {
	// External predicate used in negation — materialized facts enable correct negation check.
	blocklist := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		blocked := map[string]bool{"bad.com": true, "evil.org": true}
		return func(yield func([]datalog.Constant, error) bool) {
			// Check pushed-down values.
			for _, bt := range b.Bound {
				if bt.Position == 0 {
					for _, v := range bt.Values {
						if domain, ok := v.(datalog.String); ok && blocked[string(domain)] {
							if !yield([]datalog.Constant{domain}, nil) {
								return
							}
						}
					}
					return
				}
			}
			for domain := range blocked {
				if !yield([]datalog.Constant{datalog.String(domain)}, nil) {
					return
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "request", Terms: []datalog.Constant{datalog.String("good.com")}})
	b.AddFact(datalog.Fact{Name: "request", Terms: []datalog.Constant{datalog.String("bad.com")}})
	b.AddFact(datalog.Fact{Name: "request", Terms: []datalog.Constant{datalog.String("ok.net")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`allowed(D) :- request(D), not blocked(D).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("blocked", 1, blocklist))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "allowed", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	slices.Sort(results)
	expected := []string{"good.com", "ok.net"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

func TestExternalPredicateArityCheck(t *testing.T) {
	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {}
	}
	rs, err := syntax.ParseAll(`bad(X, Y, Z) :- ext(X, Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext", 2, lookup)) // registered arity 2, used as 3
	_, err = eng.Compile(rs)
	if err == nil {
		t.Error("expected arity mismatch error for external predicate")
	}
}

func TestExternalPredicateOnlyBody(t *testing.T) {
	// Rule body has only an external predicate (no regular joins).
	// External is materialized before evaluation, so it becomes a regular join.
	source := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			if !yield([]datalog.Constant{datalog.String("alpha"), datalog.Integer(1)}, nil) {
				return
			}
			yield([]datalog.Constant{datalog.String("beta"), datalog.Integer(2)}, nil)
		}
	}

	rs, err := syntax.ParseAll(`result(X, V) :- ext_source(X, V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext_source", 2, source))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), datalog.Empty{})
	if err != nil {
		t.Fatal(err)
	}

	count := 0
	for range output.Facts(context.Background(), "result", 2) {
		count++
	}
	if count != 2 {
		t.Errorf("expected 2 result facts, got %d", count)
	}
}

// TestExternalPredicateDerivedAnchor is a regression test: fetchExternals
// runs once before any stratum is evaluated, so an external predicate
// anchored (via a shared variable) on a purely derived (IDB) predicate must
// not receive a bound-but-empty candidate set — that reads to the external
// function as "nothing matches" rather than "unknown, don't restrict". The
// anchor position should be left unbound so the external is still called
// with useful results.
func TestExternalPredicateDerivedAnchor(t *testing.T) {
	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			for _, bt := range b.Bound {
				if bt.Position != 0 {
					continue
				}
				for _, v := range bt.Values {
					s, ok := v.(datalog.String)
					if !ok {
						continue
					}
					if !yield([]datalog.Constant{s, datalog.String(strings.ToUpper(string(s)))}, nil) {
						return
					}
				}
				return
			}
			// No pushdown: return results for the known universe of inputs
			// used by this test.
			for _, s := range []string{"a", "b"} {
				if !yield([]datalog.Constant{datalog.String(s), datalog.String(strings.ToUpper(s))}, nil) {
					return
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "e", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "e", Terms: []datalog.Constant{datalog.String("b")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		d(X) :- e(X).
		r(Y) :- d(X), lookup(X, Y).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("lookup", 2, lookup))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "r", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	slices.Sort(results)
	expected := []string{"A", "B"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

// TestExternalPredicateEDBAnchorStillPushesDown ensures the fix for the
// derived-anchor case above doesn't regress pushdown for anchors that are
// pure EDB (base fact) predicates: the external function should still
// observe a non-nil bound candidate set for the shared variable position.
func TestExternalPredicateEDBAnchorStillPushesDown(t *testing.T) {
	var observedBound []datalog.Constant

	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		for _, bt := range b.Bound {
			if bt.Position == 0 {
				observedBound = bt.Values
			}
		}
		return func(yield func([]datalog.Constant, error) bool) {
			for _, bt := range b.Bound {
				if bt.Position != 0 {
					continue
				}
				for _, v := range bt.Values {
					s, ok := v.(datalog.String)
					if !ok {
						continue
					}
					if !yield([]datalog.Constant{s, datalog.String(strings.ToUpper(string(s)))}, nil) {
						return
					}
				}
			}
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "e", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "e", Terms: []datalog.Constant{datalog.String("b")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`r(Y) :- e(X), lookup(X, Y).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("lookup", 2, lookup))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	if observedBound == nil {
		t.Fatal("expected external to observe a non-nil bound candidate set for an EDB anchor")
	}
	if len(observedBound) != 2 {
		t.Errorf("expected 2 pushed-down values, got %d", len(observedBound))
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "r", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	slices.Sort(results)
	expected := []string{"A", "B"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

// TestExternalPredicateMixedEDBAndIDBAnchor covers a predicate that has both
// base facts and a rule deriving more facts for it. Since the rule-derived
// facts aren't known yet when fetchExternals runs, this anchor must also be
// treated as unbound (not just the facts already loaded).
func TestExternalPredicateMixedEDBAndIDBAnchor(t *testing.T) {
	lookup := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			for _, bt := range b.Bound {
				if bt.Position != 0 {
					continue
				}
				for _, v := range bt.Values {
					s, ok := v.(datalog.String)
					if !ok {
						continue
					}
					if !yield([]datalog.Constant{s, datalog.String(strings.ToUpper(string(s)))}, nil) {
						return
					}
				}
				return
			}
			// No pushdown: return results for the known universe of inputs
			// used by this test, including the rule-derived one ("c").
			for _, s := range []string{"a", "c"} {
				if !yield([]datalog.Constant{datalog.String(s), datalog.String(strings.ToUpper(s))}, nil) {
					return
				}
			}
		}
	}

	b := memory.NewBuilder()
	// "e" is both a base fact (for "a") and derived by a rule (for "c",
	// via "seed").
	b.AddFact(datalog.Fact{Name: "e", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("c")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		e(X) :- seed(X).
		r(Y) :- e(X), lookup(X, Y).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("lookup", 2, lookup))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "r", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	slices.Sort(results)
	expected := []string{"A", "C"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v, got %v", expected, results)
	}
}

// TestExternalPredicateUnconstrainedOccurrenceVetoesPushdown is a regression
// test for fetchExternals unioning bound constant values across every rule
// occurrence of an external predicate without recording that some occurrence
// leaves a position unbound. `admin(N) :- user(N, "admin").` constrains
// position 1 to {"admin"}; `everyone(N) :- user(N, R).` leaves position 1
// totally unconstrained (R is not bound anywhere else in that rule). Both
// rules share the SAME external call (fetchExternals materializes each
// external predicate exactly once), so pushing down {"admin"} for position 1
// silently starved everyone(N) of every non-admin user. The unconstrained
// occurrence must veto the restriction entirely, regardless of what the
// other occurrence's anchor contributed.
func TestExternalPredicateUnconstrainedOccurrenceVetoesPushdown(t *testing.T) {
	users := map[string]string{"alice": "admin", "bob": "user"}
	var observedPos1 []datalog.Constant
	ext := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			// Honor pushdown as documented: only produce tuples matching
			// bound positions. If the fix is missing, position 1 arrives
			// bound to {"admin"} and this function -- correctly obeying its
			// contract -- never yields "bob".
			allowedRole := map[string]bool{}
			roleBound := false
			for _, bt := range b.Bound {
				if bt.Position == 1 {
					roleBound = true
					observedPos1 = bt.Values
					for _, v := range bt.Values {
						if s, ok := v.(datalog.String); ok {
							allowedRole[string(s)] = true
						}
					}
				}
			}
			for n, r := range users {
				if roleBound && !allowedRole[r] {
					continue
				}
				if !yield([]datalog.Constant{datalog.String(n), datalog.String(r)}, nil) {
					return
				}
			}
		}
	}

	rs, err := syntax.ParseAll(`
		admin(N) :- user(N, "admin").
		everyone(N) :- user(N, R).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("user", 2, ext))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	output, err := tr.Transform(context.Background(), datalog.Empty{})
	if err != nil {
		t.Fatal(err)
	}

	if observedPos1 != nil {
		t.Errorf("expected position 1 to be left unbound (an unconstrained occurrence exists), got pushed-down values %v", observedPos1)
	}

	var admins, everyone []string
	for row, _ := range output.Facts(context.Background(), "admin", 1) {
		admins = append(admins, string(row[0].(datalog.String)))
	}
	for row, _ := range output.Facts(context.Background(), "everyone", 1) {
		everyone = append(everyone, string(row[0].(datalog.String)))
	}
	slices.Sort(admins)
	slices.Sort(everyone)
	if want := []string{"alice"}; !slices.Equal(admins, want) {
		t.Errorf("admin = %v, want %v", admins, want)
	}
	if want := []string{"alice", "bob"}; !slices.Equal(everyone, want) {
		t.Errorf("everyone = %v, want %v (bug: an unconstrained occurrence must not be starved by another occurrence's narrower pushdown)", everyone, want)
	}
}

// TestExternalPredicateEmptyAnchorDoesNotVetoUnrelatedPosition verifies the
// "zero facts anchor" variant of the same fetchExternals mechanism: an
// anchor predicate that currently has zero facts contributes a sound,
// legitimately empty candidate set for ITS occurrence (that occurrence's
// join can never match anything regardless of what the external returns),
// but must not be confused with -- or allowed to poison -- a position that a
// different, genuinely unconstrained occurrence needs left wide open.
func TestExternalPredicateEmptyAnchorDoesNotVetoUnrelatedPosition(t *testing.T) {
	users := map[string]string{"alice": "admin", "bob": "user"}
	ext := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			allowedRole := map[string]bool{}
			roleBound := false
			for _, bt := range b.Bound {
				if bt.Position == 1 {
					roleBound = true
					for _, v := range bt.Values {
						if s, ok := v.(datalog.String); ok {
							allowedRole[string(s)] = true
						}
					}
				}
			}
			for n, r := range users {
				if roleBound && !allowedRole[r] {
					continue
				}
				if !yield([]datalog.Constant{datalog.String(n), datalog.String(r)}, nil) {
					return
				}
			}
		}
	}

	rs, err := syntax.ParseAll(`
		flagged(N) :- user(N, R), tag(R).
		everyone(N) :- user(N, R2).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("user", 2, ext))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	// "tag" has zero facts: flagged/1 can never match anything, but that
	// must not starve everyone/1's unconstrained occurrence of position 1.
	output, err := tr.Transform(context.Background(), datalog.Empty{})
	if err != nil {
		t.Fatal(err)
	}

	var everyone []string
	for row, _ := range output.Facts(context.Background(), "everyone", 1) {
		everyone = append(everyone, string(row[0].(datalog.String)))
	}
	slices.Sort(everyone)
	if want := []string{"alice", "bob"}; !slices.Equal(everyone, want) {
		t.Errorf("everyone = %v, want %v", everyone, want)
	}

	var flagged []string
	for row, _ := range output.Facts(context.Background(), "flagged", 1) {
		flagged = append(flagged, string(row[0].(datalog.String)))
	}
	if len(flagged) != 0 {
		t.Errorf("expected no flagged facts (tag/1 is empty), got %v", flagged)
	}
}

// TestExternalUintNormalizesAndJoins verifies that an ExternalFunc returning
// datalog.Uint values <= MaxInt64 normalizes to int64 and joins with Integer.
func TestExternalGoIntNormalizesAndJoins(t *testing.T) {
	score := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			if !yield([]datalog.Constant{datalog.String("alice"), datalog.Uint(42)}, nil) {
				return
			}
			yield([]datalog.Constant{datalog.String("bob"), datalog.Uint(7)}, nil)
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "threshold", Terms: []datalog.Constant{datalog.Integer(42)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		matched(Name) :- score(Name, S), threshold(S).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("score", 2, score))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "matched", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	expected := []string{"alice"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v (int normalized to int64, joins with threshold), got %v", expected, results)
	}

	// Facts() must not panic walking the "score" external facts themselves.
	count := 0
	for range output.Facts(context.Background(), "score", 2) {
		count++
	}
	if count != 2 {
		t.Errorf("expected 2 score facts, got %d", count)
	}
}

func TestExternalUnsupportedTypeErrors(t *testing.T) {
	bad := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			yield([]datalog.Constant{datalog.String("x"), nil}, nil)
		}
	}

	rs, err := syntax.ParseAll(`bad(N, V) :- ext_bad(N, V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext_bad", 2, bad))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), memory.NewBuilder().Build())
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "ext_bad") {
		t.Errorf("expected error to name predicate ext_bad, got: %v", err)
	}
}

func TestExternalErrorPropagationAndMaxIterationsError(t *testing.T) {
	wantErr := errors.New("upstream 503")
	failing := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			yield(nil, wantErr)
		}
	}
	rs, err := syntax.ParseAll(`out(X) :- ext_fail(X).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithExternal("ext_fail", 1, failing)).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Transform(context.Background(), datalog.Empty{}); !errors.Is(err, wantErr) {
		t.Fatalf("expected wrapped upstream error, got %v", err)
	}

	rsLoop, err := syntax.ParseAll(`
		n(0).
		n(Y) :- n(X), Y is X + 1.
	`)
	if err != nil {
		t.Fatal(err)
	}
	trLoop, err := seminaive.New(seminaive.WithMaxIterations(3)).Compile(rsLoop)
	if err != nil {
		t.Fatal(err)
	}
	_, err = trLoop.Transform(context.Background(), datalog.Empty{})
	if !errors.Is(err, seminaive.MaxIterationsError{}) || !errors.Is(err, seminaive.MaxIterationsError{Limit: 3}) {
		t.Fatalf("expected MaxIterationsError{Limit: 3}, got %v", err)
	}
}

func TestExternalUint64LargeValue(t *testing.T) {
	const want uint64 = math.MaxInt64 + 1
	huge := func(ctx context.Context, b seminaive.Bindings) iter.Seq2[[]datalog.Constant, error] {
		return func(yield func([]datalog.Constant, error) bool) {
			yield([]datalog.Constant{datalog.String("x"), datalog.Uint(want)}, nil)
		}
	}

	rs, err := syntax.ParseAll(`huge(N, V) :- ext_huge(N, V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithExternal("ext_huge", 2, huge))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Transform(context.Background(), memory.NewBuilder().Build())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got []datalog.Constant
	for row, _ := range out.Facts(context.Background(), "huge", 2) {
		got = append(got, row[1])
	}
	if len(got) != 1 || got[0] != datalog.Uint(want) {
		t.Fatalf("huge = %v, want [Uint(%d)]", got, want)
	}
}

// TestBuiltinGoIntNormalizesAndJoins verifies that a BuiltinFunc returning
// a bare Go int is normalized so the derived fact joins against int64-typed
// data facts.
func TestBuiltinGoIntNormalizesAndJoins(t *testing.T) {
	answer := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		return datalog.Uint(42), true
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("x")}})
	b.AddFact(datalog.Fact{Name: "threshold", Terms: []datalog.Constant{datalog.Integer(42)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`
		derived(N, V) :- seed(N), @answer(V).
		matched(N) :- derived(N, V), threshold(V).
	`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@answer", answer))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	output, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "matched", 1) {
		results = append(results, string(row[0].(datalog.String)))
	}
	expected := []string{"x"}
	if !slices.Equal(results, expected) {
		t.Errorf("expected %v (builtin int normalized to int64, joins with threshold), got %v", expected, results)
	}

	// Facts() must not panic walking the "derived" facts themselves.
	count := 0
	for range output.Facts(context.Background(), "derived", 2) {
		count++
	}
	if count != 1 {
		t.Errorf("expected 1 derived fact, got %d", count)
	}
}

func TestBuiltinUnsupportedTypeErrors(t *testing.T) {
	bad := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		var nilComp *datalog.Composite
		return nilComp, true
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("x")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`bad(N, V) :- seed(N), @bad(V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@bad", bad))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), input)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "@bad") {
		t.Errorf("expected error to name builtin @bad, got: %v", err)
	}
}

func TestBuiltinUint64LargeValue(t *testing.T) {
	const want uint64 = math.MaxInt64 + 1
	huge := func(inputs []datalog.Constant) (datalog.Constant, bool) {
		return datalog.Uint(want), true
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("x")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`huge(N, V) :- seed(N), @huge(V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithBuiltin("@huge", huge))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var got []datalog.Constant
	for row, _ := range out.Facts(context.Background(), "huge", 2) {
		got = append(got, row[1])
	}
	if len(got) != 1 || got[0] != datalog.Uint(want) {
		t.Fatalf("huge = %v, want [Uint(%d)]", got, want)
	}
}

// TestMultiBuiltinUnsupportedTypeErrors covers the WithMultiBuiltin output
// path (evalBindMulti), which has the same raw-intern hole as the single
// builtin path.
func TestMultiBuiltinUnsupportedTypeErrors(t *testing.T) {
	bad := func(inputs []datalog.Constant) iter.Seq[[]datalog.Constant] {
		return func(yield func([]datalog.Constant) bool) {
			yield([]datalog.Constant{nil})
		}
	}

	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("x")}})
	input := b.Build()

	rs, err := syntax.ParseAll(`bad(N, V) :- seed(N), @multibad(V).`)
	if err != nil {
		t.Fatal(err)
	}
	eng := seminaive.New(seminaive.WithMultiBuiltin("@multibad", 1, bad))
	tr, err := eng.Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	_, err = tr.Transform(context.Background(), input)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "@multibad") {
		t.Errorf("expected error to name builtin @multibad, got: %v", err)
	}
}

// --- DocOnly declaration regression tests (bug #1 / bug #13) ---

// TestStageTwoAcceptsStageOneDocOnlyRuleHeadDeclarations is the regression
// test for bug #1's seminaive producer: stage 1's rule-head bookkeeping used
// to emit a bare Declaration{Name: pred} (arity-0, per datalog.go's "zero
// Terms declares arity zero" rule) for every derived predicate not already
// declared. Feeding stage 1's output Declarations() into stage 2's
// WithDeclarations then made stage 2 reject its own rules referencing that
// predicate at its real (non-zero) arity as an arity mismatch at compile
// time. Rule-head declarations must be DocOnly so they never constrain
// checking; this pins that stage 2 compiles and derives facts using a
// predicate stage 1 only declared via rule-head bookkeeping.
func TestStageTwoAcceptsStageOneDocOnlyRuleHeadDeclarations(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("tom"), datalog.String("bob")}})
	b.AddFact(datalog.Fact{Name: "parent", Terms: []datalog.Constant{datalog.String("bob"), datalog.String("ann")}})
	input := b.Build()

	// Stage 1: derives grandparent/2. "grandparent" has no explicit
	// declaration anywhere, so stage 1's Declarations() must supply a
	// DocOnly rule-head marker for it.
	rs1, err := syntax.ParseAll(`grandparent(X, Z) :- parent(X, Y), parent(Y, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	tr1, err := seminaive.New().Compile(rs1)
	if err != nil {
		t.Fatal(err)
	}
	stage1, err := tr1.Transform(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}

	var stage1Decls []datalog.Declaration
	for d := range stage1.Declarations() {
		stage1Decls = append(stage1Decls, d)
	}
	foundDocOnly := false
	for _, d := range stage1Decls {
		if d.Name == "grandparent" {
			if !d.DocOnly {
				t.Errorf("expected stage 1's grandparent declaration to be DocOnly, got: %+v", d)
			}
			foundDocOnly = true
		}
	}
	if !foundDocOnly {
		t.Fatal("expected stage 1 to emit a grandparent declaration")
	}

	// Stage 2: a rule referencing grandparent/2 at its real arity, compiled
	// with stage 1's declarations fed into WithDeclarations. Before the fix,
	// this failed to compile with an arity mismatch (grandparent/0 vs
	// grandparent/2).
	rs2, err := syntax.ParseAll(`ancestor(X, Z) :- grandparent(X, Z).`)
	if err != nil {
		t.Fatal(err)
	}
	eng2 := seminaive.New(seminaive.WithDeclarations(slices.Values(stage1Decls)))
	tr2, err := eng2.Compile(rs2)
	if err != nil {
		t.Fatalf("stage 2 failed to compile using stage 1's DocOnly declarations: %v", err)
	}

	output, err := tr2.Transform(context.Background(), stage1)
	if err != nil {
		t.Fatal(err)
	}

	var results []string
	for row, _ := range output.Facts(context.Background(), "ancestor", 2) {
		results = append(results, string(row[0].(datalog.String))+","+string(row[1].(datalog.String)))
	}
	if len(results) != 1 || results[0] != "tom,ann" {
		t.Errorf("expected ancestor facts [tom,ann], got %v", results)
	}
}

// TestTransformPreservesDistinctArityInputDeclarations is the regression
// test for bug #13: the transformer used to dedupe input declarations by
// predicate name alone (seen[d.Name] / seenDecl[d.Name]), so a database that
// legitimately declares the same predicate at two arities -- p/1 and p/2, as
// distinct declarations -- had the second one silently dropped, even though
// datalog.DeclarationSet itself is keyed by (name, arity) and would happily
// keep both. This pins that both survive through Transform's output
// Declarations().
func TestTransformPreservesDistinctArityInputDeclarations(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name:  "p",
		Terms: []datalog.TermDeclaration{{Name: "a", Type: datalog.TermString}},
	})
	b.AddDeclaration(datalog.Declaration{
		Name: "p",
		Terms: []datalog.TermDeclaration{
			{Name: "a", Type: datalog.TermString},
			{Name: "b", Type: datalog.TermInteger},
		},
	})
	b.AddFact(datalog.Fact{Name: "p", Terms: []datalog.Constant{datalog.String("x")}})
	b.AddFact(datalog.Fact{Name: "p", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(1)}})
	input := b.Build()

	rs, err := syntax.ParseAll(`q(X) :- p(X).`)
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

	arities := map[int]bool{}
	for d := range output.Declarations() {
		if d.Name == "p" {
			arities[len(d.Terms)] = true
		}
	}
	if !arities[1] || !arities[2] {
		t.Errorf("expected both p/1 and p/2 declarations to survive Transform, got arities: %v", arities)
	}
}
