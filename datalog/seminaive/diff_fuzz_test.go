package seminaive

import (
	"context"
	"fmt"
	"iter"
	"math"
	"math/big"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/refeval"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

// FuzzArithmeticBigIntOracle cross-checks applyBinOp (+, -, *, /, mod), AggSum
// (order-independence + overflow), and TimeDiff against exact math/big.Int
// arithmetic across int64/uint64 boundaries.
func FuzzArithmeticBigIntOracle(f *testing.F) {
	f.Add(int64(0), int64(1), uint64(0), uint64(math.MaxInt64)+1)
	f.Add(int64(math.MaxInt64), int64(-1), uint64(math.MaxUint64), uint64(math.MaxInt64))
	f.Add(int64(math.MinInt64), int64(-1), uint64(math.MaxInt64)+10, uint64(5))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), uint64(1<<63), uint64(1<<63))

	f.Fuzz(func(t *testing.T, a, b int64, ua, ub uint64) {
		ops := []string{"+", "-", "*", "/", "mod"}
		for _, op := range ops {
			ba := big.NewInt(a)
			bb := big.NewInt(b)
			got, ok, overflow := evalBinOpChecked(op, a, b)
			if (op == "/" || op == "mod") && b == 0 {
				if ok || overflow {
					t.Fatalf("int64 %d %s 0: got (%v, ok=%v, ovf=%v), want no result", a, op, got, ok, overflow)
				}
				continue
			}
			var want big.Int
			switch op {
			case "+":
				want.Add(ba, bb)
			case "-":
				want.Sub(ba, bb)
			case "*":
				want.Mul(ba, bb)
			case "/":
				want.Quo(ba, bb)
			case "mod":
				want.Rem(ba, bb)
			}
			if !want.IsInt64() {
				if !overflow {
					t.Fatalf("int64 %d %s %d = %s overflows int64, but applyBinOp did not overflow (got %v, ok=%v)", a, op, b, want.String(), got, ok)
				}
			} else {
				if overflow || !ok {
					t.Fatalf("int64 %d %s %d = %s fits int64, got (val=%v, ok=%v, ovf=%v)", a, op, b, want.String(), got, ok, overflow)
				}
				if got != want.Int64() {
					t.Fatalf("int64 %d %s %d = %v, want %d", a, op, b, got, want.Int64())
				}
			}
		}

		// AggSum order-independence & big.Int oracle for [a, b, -a].
		// Exact mathematical sum of [a, b, -a] is always b (except when a == MinInt64
		// where -a is represented via uint64(1<<63)), so test [a, b, c] with big.Int!
		c := -b
		if b == math.MinInt64 {
			c = math.MaxInt64
		}
		var wantSum big.Int
		wantSum.Add(big.NewInt(a), big.NewInt(b))
		wantSum.Add(&wantSum, big.NewInt(c))

		rs, _ := syntax.ParseAll(`s(T) :- T = sum(V) : v(?, V).`)
		tr, _ := New().Compile(rs)

		orders := [][]int64{{a, b, c}, {c, a, b}, {b, c, a}}
		for _, ord := range orders {
			mb := memory.NewBuilder()
			for idx, v := range ord {
				_ = mb.AddFact(datalog.Fact{Name: "v", Terms: []datalog.Constant{datalog.Integer(int64(idx)), datalog.Integer(v)}})
			}
			out, err := tr.Transform(context.Background(), mb.Build())
			if !wantSum.IsInt64() {
				if err == nil {
					t.Fatalf("AggSum(%v) = %s overflows int64, expected error", ord, wantSum.String())
				}
				continue
			}
			if err != nil {
				t.Fatalf("AggSum(%v) = %s fits int64, got err: %v", ord, wantSum.String(), err)
			}
			var got datalog.Constant
			for row, _ := range out.Facts(context.Background(), "s", 1) {
				got = row[0]
			}
			if got != datalog.Integer(wantSum.Int64()) {
				t.Fatalf("AggSum(%v) = %v, want %d", ord, got, wantSum.Int64())
			}
		}

		// TimeDiff exact check for uint64 inputs within int64/uint64 range.
		diffOut, diffOK := TimeDiff([]datalog.Constant{datalog.Uint(ua), datalog.Uint(ub)})
		if !diffOK {
			t.Fatalf("TimeDiff(%d, %d) returned ok=false", ua, ub)
		}
		var wantDiff big.Int
		wantDiff.Sub(new(big.Int).SetUint64(ua), new(big.Int).SetUint64(ub))
		if wantDiff.IsInt64() {
			if diffOut != datalog.Integer(wantDiff.Int64()) {
				t.Fatalf("TimeDiff(%d, %d) = %T(%v), want Integer(%d)", ua, ub, diffOut, diffOut, wantDiff.Int64())
			}
		}
	})
}

func evalBinOpChecked(op string, a, b int64) (res any, ok bool, overflow bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, isOvf := r.(arithmeticOverflowError); isOvf {
				overflow = true
				return
			}
			panic(r)
		}
	}()
	v, ok := applyBinOp(op, a, b)
	return v, ok, false
}

// simplePushdownDB wraps a *memory.Database to implement datalog.PushdownDatabase
// for differential pushdown-vs-generic fuzzing.
type simplePushdownDB struct {
	*memory.Database
}

func (s simplePushdownDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		for row, err := range s.Database.Facts(ctx, q.Predicate, q.Arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !matchSimplePushdown(row, q) {
				continue
			}
			out := make([]datalog.Constant, len(row))
			for i, c := range row {
				if len(q.Projected) == len(row) && !q.Projected[i] {
					out[i] = datalog.Null{}
				} else {
					out[i] = c
				}
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

func matchSimplePushdown(row []datalog.Constant, q datalog.PushdownQuery) bool {
	for _, bt := range q.Bound {
		matched := false
		for _, v := range bt.Values {
			if constantsEqual(row[bt.Position], v) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, rt := range q.Ranges {
		c := row[rt.Position]
		if rt.Min != nil {
			cmpVal, ok := compareConstantsForPushdown(c, rt.Min)
			if !ok || cmpVal < 0 || (cmpVal == 0 && !rt.MinInclusive) {
				return false
			}
		}
		if rt.Max != nil {
			cmpVal, ok := compareConstantsForPushdown(c, rt.Max)
			if !ok || cmpVal > 0 || (cmpVal == 0 && !rt.MaxInclusive) {
				return false
			}
		}
	}
	return true
}

func compareConstantsForPushdown(a, b datalog.Constant) (int, bool) {
	ai, ok1 := a.(datalog.Integer)
	bi, ok2 := b.(datalog.Integer)
	if ok1 && ok2 {
		switch {
		case ai < bi:
			return -1, true
		case ai > bi:
			return 1, true
		default:
			return 0, true
		}
	}
	return 0, false
}

// FuzzDifferentialRefEvalAndMetamorphic generates structured stratified Datalog
// programs and base graphs from fuzz bytes and asserts:
//  1. Equivalence with the naive reference evaluator (internal/refeval).
//  2. Equivalence between memory.Database and PushdownDatabase execution.
//  3. Invariance under rule and fact order permutations.
//  4. Idempotence: Transform(Transform(edb)) == Transform(edb).
//  5. Positive monotonicity (when no negation rules are generated).
func FuzzDifferentialRefEvalAndMetamorphic(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
	f.Add([]byte{0, 1, 1, 2, 2, 0, 3, 4, 2, 3, 0, 5, 1})
	f.Add([]byte{4, 3, 2, 1, 0, 5, 5, 2, 1, 4, 3, 0, 2, 1})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 4 {
			return
		}
		pos := 0
		nextByte := func() byte {
			b := data[pos%len(data)]
			pos++
			return b
		}

		const domain = 5
		var baseFacts []datalog.Fact
		nEdges := int(nextByte()%10) + 1
		for range nEdges {
			u := int64(nextByte() % domain)
			v := int64(nextByte() % domain)
			baseFacts = append(baseFacts, datalog.Fact{
				Name:  "edge",
				Terms: []datalog.Constant{datalog.Integer(u), datalog.Integer(v)},
			})
		}
		nBlocked := int(nextByte() % 4)
		for range nBlocked {
			u := int64(nextByte() % domain)
			baseFacts = append(baseFacts, datalog.Fact{
				Name:  "blocked",
				Terms: []datalog.Constant{datalog.Integer(u)},
			})
		}

		useNeg := nextByte()%2 == 0
		cutoff := int64(nextByte() % domain)

		var prog strings.Builder
		prog.WriteString("reach(X, Y) :- edge(X, Y).\n")
		prog.WriteString("reach(X, Z) :- reach(X, Y), edge(Y, Z).\n")
		fmt.Fprintf(&prog, "filtered(X, Y) :- edge(X, Y), X >= %d, Y <= %d.\n", cutoff/2, cutoff+2)
		if useNeg {
			prog.WriteString("safe_reach(X, Y) :- reach(X, Y), not blocked(Y).\n")
		} else {
			prog.WriteString("two_hop(X, Z) :- edge(X, Y), edge(Y, Z).\n")
		}

		rs, err := syntax.ParseAll(prog.String())
		if err != nil {
			t.Fatalf("ParseAll: %v", err)
		}

		// 1. Reference evaluator oracle.
		want, err := refeval.Eval(baseFacts, rs.Rules, 100)
		if err != nil {
			t.Fatalf("refeval.Eval: %v", err)
		}

		// 2. Standard seminaive evaluation on memory.Database.
		mb := memory.NewBuilder()
		for _, bf := range baseFacts {
			_ = mb.AddFact(bf)
		}
		edb := mb.Build()

		tr, err := New().Compile(rs)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		outMem, err := tr.Transform(context.Background(), edb)
		if err != nil {
			t.Fatalf("Transform(mem): %v", err)
		}
		gotMem := collectFactSet(t, outMem)
		assertEqualFactSets(t, "seminaive vs refeval", gotMem, want)

		// 3. PushdownDatabase equivalence.
		outPush, err := tr.Transform(context.Background(), simplePushdownDB{Database: edb})
		if err != nil {
			t.Fatalf("Transform(pushdown): %v", err)
		}
		assertEqualFactSets(t, "pushdown vs mem", collectFactSet(t, outPush), gotMem)

		// 4. Reversed rule + fact permutation invariance.
		revRules := make([]syntax.Rule, len(rs.Rules))
		for i := range rs.Rules {
			revRules[i] = rs.Rules[len(rs.Rules)-1-i]
		}
		mbRev := memory.NewBuilder()
		for i := len(baseFacts) - 1; i >= 0; i-- {
			_ = mbRev.AddFact(baseFacts[i])
		}
		trRev, err := New().Compile(syntax.Ruleset{Rules: revRules})
		if err != nil {
			t.Fatalf("Compile(rev): %v", err)
		}
		outRev, err := trRev.Transform(context.Background(), mbRev.Build())
		if err != nil {
			t.Fatalf("Transform(rev): %v", err)
		}
		assertEqualFactSets(t, "permuted vs original", collectFactSet(t, outRev), gotMem)

		// 5. Idempotence: Transform(Transform(edb)) == Transform(edb).
		outIdem, err := tr.Transform(context.Background(), outMem)
		if err != nil {
			t.Fatalf("Transform(idempotence): %v", err)
		}
		assertEqualFactSets(t, "idempotence", collectFactSet(t, outIdem), gotMem)

		// 6. Positive monotonicity (when no negation rules are present).
		if !useNeg {
			mbPlus := memory.NewBuilder()
			for _, bf := range baseFacts {
				_ = mbPlus.AddFact(bf)
			}
			_ = mbPlus.AddFact(datalog.Fact{
				Name:  "edge",
				Terms: []datalog.Constant{datalog.Integer(0), datalog.Integer(domain - 1)},
			})
			outPlus, err := tr.Transform(context.Background(), mbPlus.Build())
			if err != nil {
				t.Fatalf("Transform(monotone): %v", err)
			}
			gotPlus := collectFactSet(t, outPlus)
			for k := range gotMem {
				if _, ok := gotPlus[k]; !ok {
					t.Fatalf("positive monotonicity violated: fact %s disappeared after adding base edge", k)
				}
			}
		}
	})
}

func collectFactSet(t *testing.T, db datalog.Database) map[string]struct{} {
	t.Helper()
	out := make(map[string]struct{})
	for pred, arity := range db.Predicates() {
		for row, err := range db.Facts(context.Background(), pred, arity) {
			if err != nil {
				t.Fatalf("Facts(%s/%d): %v", pred, arity, err)
			}
			var b strings.Builder
			b.WriteString(pred)
			b.WriteByte('(')
			for i, c := range row {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString(c.String())
			}
			b.WriteByte(')')
			out[b.String()] = struct{}{}
		}
	}
	return out
}

func assertEqualFactSets(t *testing.T, label string, got, want map[string]struct{}) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: count mismatch got=%d want=%d\ngot=%v\nwant=%v", label, len(got), len(want), got, want)
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			t.Fatalf("%s: missing fact %s", label, k)
		}
	}
}
