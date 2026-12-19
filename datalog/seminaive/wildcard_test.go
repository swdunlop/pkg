package seminaive_test

import (
	"context"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestWildcardsDoNotConsumeVarLimit(t *testing.T) {
	ctx := context.Background()
	var b memory.Builder
	// 11-column process facts (mirrors Magpie Windows silver processes.parquet).
	b.AddFact(datalog.Fact{
		Name: "process",
		Terms: []datalog.Constant{
			datalog.Integer(4), datalog.Integer(0), datalog.String("System"),
			datalog.String(""), datalog.String(""), datalog.Null{},
			datalog.String(""), datalog.String(""), datalog.Bool(false),
			datalog.String("2026-12-19T02:28:52.000000Z"), datalog.Integer(100),
		},
	})
	b.AddFact(datalog.Fact{
		Name: "process",
		Terms: []datalog.Constant{
			datalog.Integer(8024), datalog.Integer(4), datalog.String("WmiPrvSE.exe"),
			datalog.String("WmiPrvSE.exe"), datalog.String(`C:\Windows\System32\WmiPrvSE.exe`), datalog.String("aaa"),
			datalog.String("SYSTEM"), datalog.String("S-1-5-18"), datalog.Bool(true),
			datalog.String("2026-12-19T02:29:00.000000Z"), datalog.Integer(200),
		},
	})
	b.AddFact(datalog.Fact{
		Name: "process",
		Terms: []datalog.Constant{
			datalog.Integer(8176), datalog.Integer(8024), datalog.String("svchosts.exe"),
			datalog.String(`C:\Users\Public\svchosts.exe -t`), datalog.String(`C:\Users\Public\svchosts.exe`), datalog.String("bbb"),
			datalog.String("lab"), datalog.String("S-1-5-21-1000"), datalog.Bool(true),
			datalog.String("2026-12-19T02:29:07.000000Z"), datalog.Integer(300),
		},
	})
	db := b.Build()

	// Rules join and anti-join 11-column predicates directly using 17-19 '?' wildcards
	// and underscore-prefixed don't-cares, well past MaxRuleVars=16 if wildcards
	// consumed VarSub slots.
	rules := `
		.lattice depth(pid, min(hops)).

		parent_edge(Parent, Child) :- process(Child, Parent, ?, ?, ?, ?, ?, ?, ?, ?, ?).
		ancestor(Anc, Desc) :- parent_edge(Anc, Desc).
		ancestor(Anc, Desc) :- parent_edge(Anc, Mid), ancestor(Mid, Desc).

		% 5 named vars + 17 '?' wildcards = 22 tokens
		suspect_ancestry(AncPid, AncName, SusPid, SusName) :-
			process(SusPid, ?, SusName, ?, SusPath, ?, ?, ?, ?, ?, ?),
			@contains(SusPath, "Users\\Public"),
			ancestor(AncPid, SusPid),
			process(AncPid, ?, AncName, ?, ?, ?, ?, ?, ?, ?, ?).

		% 2 named vars + 19 '?' wildcards = 21 tokens (including negation wildcards)
		root_pid(Pid) :-
			process(Pid, Ppid, ?, ?, ?, ?, ?, ?, ?, ?, ?),
			not process(Ppid, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?).

		depth(Pid, 0) :- root_pid(Pid).
		depth(Child, D2) :-
			depth(Parent, D1),
			process(Child, Parent, ?, ?, ?, ?, ?, ?, ?, ?, ?),
			Child != Parent,
			D2 is D1 + 1.

		% Underscore-prefixed single-occurrence don't-cares (MCP query shape)
		underscore_join(Pid1, Pid2) :-
			process(Pid1, _P1, _N1, _C1, _F1, _H1, _U1, _S1, _E1, _T1, _R1),
			process(Pid2, Pid1, _N2, _C2, _F2, _H2, _U2, _S2, _E2, _T2, _R2).

		% Aggregate with many wildcards + provenance contributor sampling
		child_count(Parent, N) :-
			N = count : process(?, Parent, ?, ?, ?, ?, ?, ?, ?, ?, ?),
			process(Parent, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?).
	`
	rs, err := syntax.ParseAll(rules)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("Compile failed (wildcards should not consume VarSub slots): %v", err)
	}
	out, err := tr.Transform(ctx, db)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	// Verify suspect_ancestry results.
	gotAnc := factStrings(t, out, "suspect_ancestry", 4)
	if len(gotAnc) != 2 {
		t.Fatalf("suspect_ancestry: got %v, want 2 rows", gotAnc)
	}

	// Verify provenance captured the FULL 11-column base facts even though
	// 17 columns were wildcards!
	prov, ok := seminaive.ProvenanceOf(out)
	if !ok || prov == nil {
		t.Fatal("expected provenance on output DB")
	}
	tree, found := prov.ExplainTree(datalog.Fact{
		Name: "suspect_ancestry",
		Terms: []datalog.Constant{
			datalog.Integer(8024), datalog.String("WmiPrvSE.exe"),
			datalog.Integer(8176), datalog.String("svchosts.exe"),
		},
	})
	if !found {
		t.Fatal("ExplainTree did not find suspect_ancestry fact")
	}
	rendered := tree.String()
	if !strings.Contains(rendered, `C:\\Users\\Public\\svchosts.exe -t`) || !strings.Contains(rendered, `S-1-5-18`) {
		t.Errorf("ExplainTree missing full base fact columns:\n%s", rendered)
	}

	// Verify root_pid and lattice depth.
	gotDepth := factStrings(t, out, "depth", 2)
	wantDepth := []string{"4,0", "8024,1", "8176,2"}
	if len(gotDepth) != len(wantDepth) {
		t.Fatalf("depth: got %v, want %v", gotDepth, wantDepth)
	}
	for i := range wantDepth {
		if gotDepth[i] != wantDepth[i] {
			t.Errorf("depth[%d] = %q, want %q", i, gotDepth[i], wantDepth[i])
		}
	}

	// Verify underscore-prefixed don't-cares join properly.
	gotUnder := factStrings(t, out, "underscore_join", 2)
	if len(gotUnder) != 2 {
		t.Fatalf("underscore_join: got %v, want 2 rows", gotUnder)
	}

	// Verify aggregate + provenance sampling with wildcards.
	gotCnt := factStrings(t, out, "child_count", 2)
	if len(gotCnt) != 2 {
		t.Fatalf("child_count: got %v, want 2 rows", gotCnt)
	}
	aggTree, found := prov.ExplainTree(datalog.Fact{
		Name:  "child_count",
		Terms: []datalog.Constant{datalog.Integer(8024), datalog.Integer(1)},
	})
	if !found {
		t.Fatal("ExplainTree did not find child_count fact")
	}
	if !strings.Contains(aggTree.String(), "WmiPrvSE.exe") {
		t.Errorf("aggregate ExplainTree missing contributor base fact:\n%s", aggTree.String())
	}
}

func TestWildcardOutputsInIsAndBuiltins(t *testing.T) {
	ctx := context.Background()
	var b memory.Builder
	comp, err := datalog.ParseComposite([]byte(`{"k": 10, "other": 20}`))
	if err != nil {
		t.Fatal(err)
	}
	b.AddFact(datalog.Fact{Name: "item", Terms: []datalog.Constant{datalog.String("a"), datalog.Integer(5), comp}})
	b.AddFact(datalog.Fact{Name: "item", Terms: []datalog.Constant{datalog.String("zero"), datalog.Integer(0), comp}})
	db := b.Build()

	rules := `
		nonzero(Name) :- item(Name, N, ?), _ is 10 / N.
		has_k(Name) :- item(Name, ?, Obj), @json_get(Obj, "k", ?).
		keys(Name, K) :- item(Name, ?, Obj), @json_items(Obj, K, ?).
	`
	rs, err := syntax.ParseAll(rules)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(ctx, db)
	if err != nil {
		t.Fatal(err)
	}

	if got := factStrings(t, out, "nonzero", 1); len(got) != 1 || got[0] != `"a"` {
		t.Errorf("nonzero: got %v, want [\"a\"]", got)
	}
	if got := factStrings(t, out, "has_k", 1); len(got) != 2 {
		t.Errorf("has_k: got %v, want 2 rows", got)
	}
	if got := factStrings(t, out, "keys", 2); len(got) != 4 {
		t.Errorf("keys: got %v, want 4 rows", got)
	}
}

func TestLowerBuiltin(t *testing.T) {
	ctx := context.Background()
	var b memory.Builder
	b.AddFact(datalog.Fact{Name: "win_file", Terms: []datalog.Constant{datalog.String(`C:\Windows\System32\PING.EXE`)}})
	b.AddFact(datalog.Fact{Name: "win_file", Terms: []datalog.Constant{datalog.Null{}}})
	b.AddFact(datalog.Fact{Name: "win_file", Terms: []datalog.Constant{datalog.Integer(42)}})
	b.AddFact(datalog.Fact{Name: "amcache", Terms: []datalog.Constant{datalog.String(`c:\windows\system32\ping.exe`)}})
	db := b.Build()

	rules := `
		matched(Orig, Lower) :-
			win_file(Orig),
			@lower(Orig, Lower),
			amcache(Lower).
		const_filter(Orig) :-
			win_file(Orig),
			@lower(Orig, "c:\\windows\\system32\\ping.exe").
	`
	rs, err := syntax.ParseAll(rules)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if got := factStrings(t, out, "matched", 2); len(got) != 1 {
		t.Fatalf("matched: got %v, want 1 row", got)
	}
	if got := factStrings(t, out, "const_filter", 1); len(got) != 1 {
		t.Fatalf("const_filter: got %v, want 1 row", got)
	}

	// Wrong arity rejected at compile time.
	badRS, err := syntax.ParseAll(`bad(X) :- win_file(X), @lower(X).`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seminaive.New().Compile(badRS); err == nil {
		t.Error("expected compile error for 1-arg @lower(X)")
	}
}
