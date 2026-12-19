package seminaive_test

import (
	"context"
	"math"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestLatticeShortestPathOnCyclicGraphAndProvenance(t *testing.T) {
	// Cyclic graph with a long direct path (A->D cost 10) and a shorter
	// multi-hop shortcut (A->B->C->D cost 3), plus a cycle D->A->B.
	b := memory.NewBuilder()
	edges := []struct {
		src, dst string
		w        int64
	}{
		{"a", "d", 10},
		{"a", "b", 1},
		{"b", "c", 1},
		{"c", "d", 1},
		{"d", "a", 1}, // cycle back to start!
		{"c", "b", 1}, // inner cycle!
	}
	for _, e := range edges {
		if err := b.AddFact(datalog.Fact{
			Name:  "edge",
			Terms: []datalog.Constant{datalog.String(e.src), datalog.String(e.dst), datalog.Integer(e.w)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.AddFact(datalog.Fact{
		Name:  "seed",
		Terms: []datalog.Constant{datalog.String("a")},
	}); err != nil {
		t.Fatal(err)
	}
	input := b.Build()

	src := `
%% Shortest weighted distance from seed nodes.
.lattice dist(node, min(hops)).

dist(N, 0) :- seed(N).
dist(Dst, D2) :- dist(Src, D1), edge(Src, Dst, W), D2 is D1 + W.

% Strictly later stratum can do equality / lower-bound checks freely on final min values.
within_three(N, D) :- dist(N, D), D >= 2, D <= 3.
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), input)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	// Verify exact single winning distance per node (no superseded dist("d", 10)!).
	got := map[string]int64{}
	count := 0
	for row, _ := range out.Facts(context.Background(), "dist", 2) {
		count++
		got[string(row[0].(datalog.String))] = int64(row[1].(datalog.Integer))
	}
	if count != 4 {
		t.Fatalf("dist count = %d, want 4 (superseded tuples must not remain): %v", count, got)
	}
	want := map[string]int64{"a": 0, "b": 1, "c": 2, "d": 3}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("dist(%q) = %d, want %d", k, got[k], w)
		}
	}

	// Verify later stratum saw only final values.
	wt := map[string]int64{}
	for row, _ := range out.Facts(context.Background(), "within_three", 2) {
		wt[string(row[0].(datalog.String))] = int64(row[1].(datalog.Integer))
	}
	if len(wt) != 2 || wt["c"] != 2 || wt["d"] != 3 {
		t.Fatalf("within_three = %v, want {c:2, d:3}", wt)
	}

	// Verify Provenance explains dist("d", 3) through the optimal shortcut path
	// (c -> b -> a -> seed(a)) and reports the superseded dist("d", 10) as absent!
	tree, ok := prov.ExplainTree(datalog.Fact{
		Name:  "dist",
		Terms: []datalog.Constant{datalog.String("d"), datalog.Integer(3)},
	})
	if !ok || tree.Base || len(tree.Body) != 2 {
		t.Fatalf("ExplainTree(dist(d, 3)) = ok:%v %+v", ok, tree)
	}
	if tree.Body[0].Fact.Terms[0] != datalog.String("c") || tree.Body[0].Fact.Terms[1] != datalog.Integer(2) {
		t.Fatalf("expected optimal parent witness dist(c, 2), got %+v", tree.Body[0].Fact)
	}
	if _, ok := prov.Explain(datalog.Fact{
		Name:  "dist",
		Terms: []datalog.Constant{datalog.String("d"), datalog.Integer(10)},
	}); ok {
		t.Fatal("superseded fact dist(d, 10) must not be explainable")
	}

	// Verify assembled declaration carries .lattice doc and "lattice min" annotation.
	foundDecl := false
	for d := range out.Declarations() {
		if d.Name == "dist" {
			foundDecl = true
			if !strings.Contains(d.Use, "Shortest weighted distance") {
				t.Fatalf("dist decl Use = %q", d.Use)
			}
			if len(d.Terms) != 2 || d.Terms[0].Name != "node" || d.Terms[1].Name != "hops" || d.Terms[1].Use != "lattice min" {
				t.Fatalf("dist decl Terms = %+v", d.Terms)
			}
		}
	}
	if !foundDecl {
		t.Fatal("dist declaration missing")
	}
}

func TestLatticeEarliestCompromiseTimestamp(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "implant_process", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Integer(100), datalog.String("2026-12-18T01:00:00.000Z")}})
	// ws01 -> ws02 at 02:00, ws01 -> ws03 at 01:30, ws03 -> ws02 at 01:45 (earlier!), ws02 -> ws01 at 03:00 (cycle), ws01 -> ws04 at 00:30 (BEFORE compromise -> ignored!)
	logins := []struct{ src, dst, ts string }{
		{"ws01", "ws02", "2026-12-18T02:00:00.000Z"},
		{"ws01", "ws03", "2026-12-18T01:30:00.000Z"},
		{"ws03", "ws02", "2026-12-18T01:45:00.000Z"},
		{"ws02", "ws01", "2026-12-18T03:00:00.000Z"},
		{"ws01", "ws04", "2026-12-18T00:30:00.000Z"},
	}
	for _, l := range logins {
		b.AddFact(datalog.Fact{Name: "ssh_login", Terms: []datalog.Constant{datalog.String(l.src), datalog.String(l.dst), datalog.String(l.ts)}})
	}

	rs, err := syntax.ParseAll(`
.lattice compromised(host, min(first_seen)).

compromised(Host, Time) :-
    implant_process(Host, ?, Time).

compromised(DstHost, Time) :-
    compromised(SrcHost, SrcTime),
    ssh_login(SrcHost, DstHost, LoginTime),
    LoginTime >= SrcTime,
    Time is LoginTime.
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), b.Build())
	if err != nil {
		t.Fatal(err)
	}

	got := map[string]string{}
	for row, _ := range out.Facts(context.Background(), "compromised", 2) {
		got[string(row[0].(datalog.String))] = string(row[1].(datalog.String))
	}
	if got["ws01"] != "2026-12-18T01:00:00.000Z" ||
		got["ws03"] != "2026-12-18T01:30:00.000Z" ||
		got["ws02"] != "2026-12-18T01:45:00.000Z" ||
		len(got) != 3 {
		t.Fatalf("compromised = %v", got)
	}
}

func TestLatticeMaxRiskPropagationMixedNumericAndMultiColumn(t *testing.T) {
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "direct_risk", Terms: []datalog.Constant{datalog.String("c"), datalog.Integer(100)}})
	b.AddFact(datalog.Fact{Name: "direct_risk", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(10)}})
	// Cyclic ownership with dampening factors < 1: a owns b (0.5), b owns c (0.7), c owns a (0.1).
	b.AddFact(datalog.Fact{Name: "owns", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b"), datalog.Float(0.5)}})
	b.AddFact(datalog.Fact{Name: "owns", Terms: []datalog.Constant{datalog.String("b"), datalog.String("c"), datalog.Float(0.7)}})
	b.AddFact(datalog.Fact{Name: "owns", Terms: []datalog.Constant{datalog.String("c"), datalog.String("a"), datalog.Float(0.1)}})

	// Multi-column lattice inputs: (ws01, 5, t2) and (ws01, 3, t1) -> (ws01, 5, t1)
	b.AddFact(datalog.Fact{Name: "raw_alert", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Integer(5), datalog.String("2026-12-18T02:00:00Z")}})
	b.AddFact(datalog.Fact{Name: "raw_alert", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Integer(3), datalog.String("2026-12-18T01:00:00Z")}})
	// Null row should be skipped cleanly!
	b.AddFact(datalog.Fact{Name: "raw_alert", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Null{}, datalog.String("2026-12-18T00:00:00Z")}})

	// Uint64 > MaxInt64 in lattice!
	const bigA uint64 = math.MaxInt64 + 10
	const bigB uint64 = math.MaxUint64
	b.AddFact(datalog.Fact{Name: "raw_inode", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Uint(bigA)}})
	b.AddFact(datalog.Fact{Name: "raw_inode", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Uint(bigB)}})
	b.AddFact(datalog.Fact{Name: "raw_inode", Terms: []datalog.Constant{datalog.String("ws01"), datalog.Integer(42)}})

	rs, err := syntax.ParseAll(`
.lattice entity_risk(entity, max(score)).
.lattice host_alert(host, max(severity), min(first_seen)).
.lattice max_inode(host, max(inode)).

entity_risk(E, Score) :- direct_risk(E, Score).
entity_risk(Parent, PropScore) :-
    entity_risk(Child, ChildScore),
    owns(Parent, Child, Pct),
    Pct >= 0,
    PropScore is ChildScore * Pct.

host_alert(H, Sev, Ts) :- raw_alert(H, Sev, Ts).
max_inode(H, Ino) :- raw_inode(H, Ino).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), b.Build())
	if err != nil {
		t.Fatal(err)
	}

	// entity_risk: c=100, b=70, a=35 (integer-normalized from 70.0 and 35.0!)
	risks := map[string]datalog.Constant{}
	for row, _ := range out.Facts(context.Background(), "entity_risk", 2) {
		risks[string(row[0].(datalog.String))] = row[1]
	}
	if risks["c"] != datalog.Integer(100) || risks["b"] != datalog.Integer(70) || risks["a"] != datalog.Integer(35) {
		t.Fatalf("entity_risk = %v, want {a:35, b:70, c:100}", risks)
	}

	// host_alert: component-wise (max=5, min=01:00:00Z), null row ignored!
	var alerts [][]datalog.Constant
	for row, _ := range out.Facts(context.Background(), "host_alert", 3) {
		alerts = append(alerts, row)
	}
	if len(alerts) != 1 || alerts[0][1] != datalog.Integer(5) || alerts[0][2] != datalog.String("2026-12-18T01:00:00Z") {
		t.Fatalf("host_alert = %v", alerts)
	}

	// max_inode: exact MaxUint64!
	for row, _ := range out.Facts(context.Background(), "max_inode", 2) {
		if row[1] != datalog.Uint(bigB) {
			t.Fatalf("max_inode = %T(%v), want Uint(%d)", row[1], row[1], bigB)
		}
	}
}

func TestLatticeCompileMonotonicityErrors(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "equality on min in same stratum",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, 1) :- d(N, V), edge(N, M), V = 0.
`,
			want: "non-monotone constraint",
		},
		{
			name: "lower bound on min in same stratum",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V > 1, V2 is V + 1.
`,
			want: "non-monotone constraint",
		},
		{
			name: "upper bound on max in same stratum",
			src: `
.lattice r(n, max(v)).
r(N, 1) :- seed(N).
r(M, V2) :- r(N, V), edge(N, M), V < 10, V2 is V + 1.
`,
			want: "non-monotone constraint",
		},
		{
			name: "constant match on provisional lattice col",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, 1) :- d(N, 0), edge(N, M).
`,
			want: "non-monotone lattice use",
		},
		{
			name: "non-lattice peer in same SCC reading lattice col",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, V2) :- peer(M, V), V2 is V + 1.
peer(M, V) :- d(N, V), edge(N, M).
`,
			want: "non-lattice predicate peer reads provisional lattice column",
		},
		{
			name: "join on provisional lattice var in same stratum",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, V) :- d(N, V), edge(N, M), allowed(V).
`,
			want: "cannot join against allowed",
		},
		{
			name: "provisional lattice var into head key column",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(V, 1) :- d(N, V), edge(N, ?).
`,
			want: "cannot populate key column",
		},
		{
			name: "min feeding max in same SCC",
			src: `
.lattice a(n, min(v)).
.lattice b(n, max(v)).
a(N, 1) :- seed(N).
b(N, V) :- a(N, V).
a(N, V) :- b(N, V).
`,
			want: "cannot feed max column",
		},
		{
			name: "explicit ?1 bypass on non-lattice peer",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, 1) :- peer(M).
peer(N) :- d(N, ?1), ?1 > 5.
`,
			want: "non-lattice predicate peer reads provisional lattice column",
		},
		{
			name: "explicit ?1 bypass on min lower bound",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, ?1) :- d(N, ?1), edge(N, M), ?1 > 5.
`,
			want: "non-monotone constraint",
		},
		{
			name: "same-atom self-join lat(V, V)",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(V, V) :- d(V, V).
`,
			want: "cannot join against d",
		},
		{
			name: "same-atom key matched via is expression lat(K, D), K is D + 1",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(K, D) :- d(K, D), K is D + 1.
`,
			want: "cannot join against d",
		},
		{
			name: "mod operator on provisional lattice var",
			src: `
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V2 is V mod 10.
`,
			want: "not monotone",
		},
		{
			name: "tainted divisor on provisional lattice var",
			src: `
.lattice d(n, min(v)).
d(N, 1) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V2 is 100 / V.
`,
			want: "cannot appear in divisor",
		},
		{
			name: "subtraction c - V flips min to max",
			src: `
.lattice d(n, min(v)).
d(N, 1) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V2 is 100 - V.
`,
			want: "cannot feed min column",
		},
		{
			name: "negative constant scale flips min to max",
			src: `
.lattice d(n, min(v)).
d(N, 1) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V2 is V * -2.
`,
			want: "cannot feed min column",
		},
		{
			name: "unknown sign multiplier rejected",
			src: `
.lattice d(n, max(v)).
d(N, 1) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M, W), V2 is V * W.
`,
			want: "unknown sign",
		},
		{
			name: "mixing min and max in addition rejected",
			src: `
.lattice m(n, min(a), max(b)).
m(N, 1, 1) :- seed(N).
m(M, S, 2) :- m(N, A, B), edge(N, M), S is A + B.
`,
			want: "cannot combine min and max",
		},
		{
			name: "re-binding tainted var via is rejected",
			src: `
.lattice d(n, min(v)).
d(N, 1) :- seed(N).
d(M, V) :- d(N, V), edge(N, M), V is 5.
`,
			want: "cannot be matched by 'is'",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rs, err := syntax.ParseAll(tc.src)
			if err != nil {
				t.Fatalf("ParseAll failed unexpectedly: %v", err)
			}
			_, err = seminaive.New().Compile(rs)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Compile err = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestLatticeRuntimeErrorsAndDivergenceGuard(t *testing.T) {
	t.Run("rejects NaN", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "in", Terms: []datalog.Constant{datalog.String("a"), datalog.Float(math.NaN())}})
		rs, _ := syntax.ParseAll(".lattice m(k, min(v)).\nm(K, V) :- in(K, V).")
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tr.Transform(context.Background(), b.Build())
		if err == nil || !strings.Contains(err.Error(), "NaN") {
			t.Fatalf("expected NaN error, got %v", err)
		}
	})

	t.Run("rejects mixed string and integer", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "in", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(1)}})
		b.AddFact(datalog.Fact{Name: "in", Terms: []datalog.Constant{datalog.String("a"), datalog.String("two")}})
		rs, _ := syntax.ParseAll(".lattice m(k, min(v)).\nm(K, V) :- in(K, V).")
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tr.Transform(context.Background(), b.Build())
		if err == nil || !strings.Contains(err.Error(), "incompatible scalar types") {
			t.Fatalf("expected mixed-type error, got %v", err)
		}
	})

	t.Run("negative cycle caught by maxIter", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("a")}})
		b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("a")}})
		rs, _ := syntax.ParseAll(`
.lattice d(n, min(v)).
d(N, 0) :- seed(N).
d(M, V2) :- d(N, V), edge(N, M), V2 is V - 1.
`)
		tr, err := seminaive.New(seminaive.WithMaxIterations(20)).Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tr.Transform(context.Background(), b.Build())
		if err == nil || !strings.Contains(err.Error(), "fixpoint not reached") {
			t.Fatalf("expected fixpoint error on negative cycle, got %v", err)
		}
	})

	t.Run("ground-fact-only lattice folds without rules", func(t *testing.T) {
		rs, err := syntax.ParseAll(`
.lattice best(k, min(v)).
best("a", 10).
best("a", 3).
best("a", 7).
report(K, V) :- best(K, V).
`)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := seminaive.New().Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		out, err := tr.Transform(context.Background(), memory.NewBuilder().Build())
		if err != nil {
			t.Fatal(err)
		}
		var vals []int64
		for row, _ := range out.Facts(context.Background(), "report", 2) {
			vals = append(vals, int64(row[1].(datalog.Integer)))
		}
		if len(vals) != 1 || vals[0] != 3 {
			t.Fatalf("report = %v, want [3]", vals)
		}
	})
}

func TestLatticeProvenanceRetractedWitnessNotReportedAsBase(t *testing.T) {
	// dist("b", 10) is derived in iteration 0 from direct("b", 10);
	// reached("b", 1) is derived in iteration 1 from dist("b", 10) (via wildcard);
	// dist("b", 2) supersedes dist("b", 10) in iteration 1 (from shortcut a->b).
	// When explaining reached("b", 1), its child dist("b", 10) must NOT be
	// misreported as a base fact — it must expand to its deriving rule!
	b := memory.NewBuilder()
	b.AddFact(datalog.Fact{Name: "direct", Terms: []datalog.Constant{datalog.String("b"), datalog.Integer(10)}})
	b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("a")}})
	b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b"), datalog.Integer(2)}})

	rs, err := syntax.ParseAll(`
.lattice dist(node, min(hops)).
.lattice reached(node, min(flag)).

dist(N, 0) :- seed(N).
dist(N, D) :- direct(N, D).
dist(Dst, D2) :- dist(Src, D1), edge(Src, Dst, W), D2 is D1 + W.
reached(N, 1) :- dist(N, _).
dist(N, 999) :- reached(N, _), edge(N, N, _).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), b.Build())
	if err != nil {
		t.Fatal(err)
	}
	prov, ok := seminaive.ProvenanceOf(out)
	if !ok {
		t.Fatal("expected provenance on output DB")
	}

	// Superseded dist("b", 10) must still not be directly explainable.
	if _, ok := prov.Explain(datalog.Fact{
		Name:  "dist",
		Terms: []datalog.Constant{datalog.String("b"), datalog.Integer(10)},
	}); ok {
		t.Fatal("superseded dist(b, 10) must not be explainable at top level")
	}

	// Explaining reached("b", 1) must expand its dist("b", ...) child as a derived rule, never Base: true.
	tree, ok := prov.ExplainTree(datalog.Fact{
		Name:  "reached",
		Terms: []datalog.Constant{datalog.String("b"), datalog.Integer(1)},
	})
	if !ok || tree.Base || len(tree.Body) != 1 {
		t.Fatalf("ExplainTree(reached(b, 1)) = ok:%v %+v", ok, tree)
	}
	child := tree.Body[0]
	if child.Base {
		t.Fatalf("child %s of reached(b, 1) was falsely reported as Base=true", child.Fact)
	}
	if child.Rule == "" || len(child.Body) == 0 {
		t.Fatalf("expected child %s to expand to its deriving rule, got %+v", child.Fact, child)
	}
}

func TestEngineSafetyEdgeCasesAndMaxIterOne(t *testing.T) {
	t.Run("zero-arg json_get compile error without panic", func(t *testing.T) {
		rs := syntax.Ruleset{
			Rules: []syntax.Rule{{
				Head: syntax.Atom{Pred: "r", Terms: []datalog.Term{datalog.Integer(1)}},
				Body: []syntax.Atom{{Pred: "@json_get", Terms: nil}},
			}},
		}
		if _, err := seminaive.New().Compile(rs); err == nil {
			t.Fatal("expected compile error for 0-arg @json_get()")
		}
	})

	t.Run("zero-arg custom builtin compile error without panic", func(t *testing.T) {
		rs := syntax.Ruleset{
			Rules: []syntax.Rule{{
				Head: syntax.Atom{Pred: "r", Terms: []datalog.Term{datalog.Integer(1)}},
				Body: []syntax.Atom{{Pred: "@zero", Terms: nil}},
			}},
		}
		eng := seminaive.New(seminaive.WithBuiltin("@zero", func(in []datalog.Constant) (datalog.Constant, bool) {
			return datalog.Integer(1), true
		}))
		if _, err := eng.Compile(rs); err == nil {
			t.Fatal("expected compile error for 0-arg custom builtin")
		}
	})

	t.Run("negated is and wrong-arity is rejected", func(t *testing.T) {
		rsNeg := syntax.Ruleset{
			Rules: []syntax.Rule{{
				Head: syntax.Atom{Pred: "r", Terms: []datalog.Term{datalog.Variable("X")}},
				Body: []syntax.Atom{
					{Pred: "p", Terms: []datalog.Term{datalog.Variable("X")}},
					{Pred: "is", Negated: true, Terms: []datalog.Term{datalog.Variable("Y")}, Expr: syntax.TermExpr{Term: datalog.Variable("X")}},
				},
			}},
		}
		if _, err := seminaive.New().Compile(rsNeg); err == nil {
			t.Fatal("expected compile error for negated is")
		}

		rsArity := syntax.Ruleset{
			Rules: []syntax.Rule{{
				Head: syntax.Atom{Pred: "r", Terms: []datalog.Term{datalog.Variable("X")}},
				Body: []syntax.Atom{
					{Pred: "p", Terms: []datalog.Term{datalog.Variable("X")}},
					{Pred: "is", Terms: nil, Expr: syntax.TermExpr{Term: datalog.Variable("X")}},
				},
			}},
		}
		if _, err := seminaive.New().Compile(rsArity); err == nil {
			t.Fatal("expected compile error for 0-term is")
		}
	})

	t.Run("unsafe wildcard in constraints rejected", func(t *testing.T) {
		for _, src := range []string{
			`r(X) :- p(X), _ > 5.`,
			`r(X) :- p(X), @contains(_, "foo").`,
			`r(X) :- p(X), ?0 = 1.`,
			`r(X) :- p(X), X = _.`,
		} {
			rs, err := syntax.ParseAll(src)
			if err != nil {
				t.Fatalf("ParseAll(%q): %v", src, err)
			}
			if _, err := seminaive.New().Compile(rs); err == nil {
				t.Fatalf("expected unsafe rule compile error for %q", src)
			}
		}
	})

	t.Run("WithMaxIterations(1) succeeds on non-recursive strata", func(t *testing.T) {
		b := memory.NewBuilder()
		b.AddFact(datalog.Fact{Name: "in", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(10)}})
		b.AddFact(datalog.Fact{Name: "in", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(3)}})

		rs, err := syntax.ParseAll(`
.lattice best(k, min(v)).
out(K, V) :- in(K, V).
best(K, V) :- out(K, V).
`)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := seminaive.New(seminaive.WithMaxIterations(1)).Compile(rs)
		if err != nil {
			t.Fatal(err)
		}
		out, err := tr.Transform(context.Background(), b.Build())
		if err != nil {
			t.Fatalf("WithMaxIterations(1) failed on non-recursive strata: %v", err)
		}
		var got []int64
		for row, _ := range out.Facts(context.Background(), "best", 2) {
			got = append(got, int64(row[1].(datalog.Integer)))
		}
		if len(got) != 1 || got[0] != 3 {
			t.Fatalf("best = %v, want [3]", got)
		}
	})
}
