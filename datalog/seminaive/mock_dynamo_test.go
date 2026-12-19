package seminaive_test

import (
	"context"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

// mockDynamoDB exercises the public PushdownDatabase, RowEstimator, and
// AccessPatternDatabase interfaces the way a proprietary DynamoDB EDB would:
// composite (PK, SK) BatchGetItem via BoundTuples, PK+SK Query with RangeTerm/
// Prefix, GSI access patterns, allow_scan: false enforcement, and per-key call
// accounting.
type mockDynamoDB struct {
	mu          sync.Mutex
	decls       []datalog.Declaration
	tables      map[datalog.PredArity][][]datalog.Constant
	patterns    map[datalog.PredArity][]datalog.AccessPattern
	estimates   map[datalog.PredArity]int64
	calls       []datalog.PushdownQuery
	batchKeys   int
	queryCalls  int
	probedPKs   map[string]int
	allowScans  bool
}

var (
	_ datalog.Database              = (*mockDynamoDB)(nil)
	_ datalog.PushdownDatabase      = (*mockDynamoDB)(nil)
	_ datalog.RowEstimator          = (*mockDynamoDB)(nil)
	_ datalog.AccessPatternDatabase = (*mockDynamoDB)(nil)
)

func (m *mockDynamoDB) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		for pa := range m.tables {
			if !yield(pa.Name, pa.Arity) {
				return
			}
		}
	}
}

func (m *mockDynamoDB) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		for _, d := range m.decls {
			if !yield(d) {
				return
			}
		}
	}
}

func (m *mockDynamoDB) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	return m.QueryPushdown(ctx, datalog.PushdownQuery{Predicate: pred, Arity: arity})
}

func (m *mockDynamoDB) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	q := datalog.PushdownQuery{Predicate: pred, Arity: len(terms)}
	for i, t := range terms {
		if c, ok := t.(datalog.Constant); ok {
			q.Bound = append(q.Bound, datalog.BoundTerm{Position: i, Values: []datalog.Constant{c}})
		}
	}
	return m.QueryPushdown(ctx, q)
}

func (m *mockDynamoDB) EstimateRows(pred string, arity int) (int64, bool) {
	n, ok := m.estimates[datalog.PredArity{Name: pred, Arity: arity}]
	return n, ok
}

func (m *mockDynamoDB) AccessPatterns(pred string, arity int) ([]datalog.AccessPattern, bool) {
	p, ok := m.patterns[datalog.PredArity{Name: pred, Arity: arity}]
	return p, ok
}

func (m *mockDynamoDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		pa := datalog.PredArity{Name: q.Predicate, Arity: q.Arity}

		m.mu.Lock()
		m.calls = append(m.calls, q)
		pats := m.patterns[pa]
		if !m.allowScans && len(pats) > 0 && len(q.Bound) == 0 && len(q.BoundTuples) == 0 {
			m.mu.Unlock()
			yield(nil, fmt.Errorf("mockDynamoDB: scan forbidden on %s/%d", q.Predicate, q.Arity))
			return
		}
		if len(q.BoundTuples) > 0 {
			m.batchKeys += len(q.BoundTuples[0].Tuples)
		} else if len(q.Bound) > 0 {
			m.queryCalls++
			for _, v := range q.Bound[0].Values {
				if m.probedPKs == nil {
					m.probedPKs = make(map[string]int)
				}
				m.probedPKs[v.String()]++
			}
		}
		rows := m.tables[pa]
		m.mu.Unlock()

		for _, row := range rows {
			if !mockRowMatches(row, q) {
				continue
			}
			if !yield(slices.Clone(row), nil) {
				return
			}
		}
	}
}

func mockRowMatches(row []datalog.Constant, q datalog.PushdownQuery) bool {
	for _, bt := range q.Bound {
		ok := false
		for _, v := range bt.Values {
			if row[bt.Position] == v {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, bts := range q.BoundTuples {
		ok := false
		for _, tup := range bts.Tuples {
			all := true
			for i, pos := range bts.Positions {
				if row[pos] != tup[i] {
					all = false
					break
				}
			}
			if all {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	for _, rt := range q.Ranges {
		if rt.Prefix != "" {
			s, ok := row[rt.Position].(datalog.String)
			if !ok || !strings.HasPrefix(string(s), rt.Prefix) {
				return false
			}
		}
		if rt.Min != nil {
			s, ok := row[rt.Position].(datalog.Integer)
			ms, mok := rt.Min.(datalog.Integer)
			if !ok || !mok || s < ms || (s == ms && !rt.MinInclusive) {
				return false
			}
		}
	}
	return true
}

func TestMockDynamoCompositeKeyBatchGetNoCartesianExplosion(t *testing.T) {
	// Local memory DB has 5 correlated (host, pid) pairs (and reports 1000
	// estimated rows — larger than DynamoDB's estimate of 50! AccessPatterns
	// must STILL schedule local first so DynamoDB gets bound keys).
	lb := memory.NewBuilder()
	for i := range 5 {
		_ = lb.AddFact(datalog.Fact{
			Name:  "local_suspicious",
			Terms: []datalog.Constant{datalog.String(fmt.Sprintf("h%d", i)), datalog.Integer(int64(100 + i))},
		})
	}
	localDB := lb.Build()

	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "dynamo_proc", Arity: 3}: {
				{datalog.String("h0"), datalog.Integer(100), datalog.String("beacon.exe")},
				{datalog.String("h2"), datalog.Integer(102), datalog.String("mimikatz.exe")},
				// Distractor: h0 with pid 102 (in Cartesian product, NOT in correlated pairs!).
				{datalog.String("h0"), datalog.Integer(102), datalog.String("distractor.exe")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "dynamo_proc", Arity: 3}: {
				{RequiredBound: []int{0, 1}, Cost: 1}, // BatchGetItem (PK, SK)
				{RequiredBound: []int{0}, Cost: 5},    // Query by PK
			},
		},
		estimates: map[datalog.PredArity]int64{
			// Deliberately tiny estimate to prove AccessPatterns beats RowEstimator.
			{Name: "dynamo_proc", Arity: 3}: 1,
		},
	}

	fed := datalog.NewFederated(localDB, dynamo)
	rs, err := syntax.ParseAll(`
hit(Host, Pid, Exe) :- local_suspicious(Host, Pid), dynamo_proc(Host, Pid, Exe).
`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), fed)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	// Verify exact 5 correlated (PK, SK) tuples sent via BoundTuples (NOT 25 Cartesian keys!).
	if len(dynamo.calls) != 1 {
		t.Fatalf("dynamo calls = %d, want 1", len(dynamo.calls))
	}
	if dynamo.batchKeys != 5 {
		t.Fatalf("BatchGetItem keys = %d, want exact 5 (not 25 Cartesian product)", dynamo.batchKeys)
	}
	if len(dynamo.calls[0].BoundTuples) != 1 || !slices.Equal(dynamo.calls[0].BoundTuples[0].Positions, []int{0, 1}) {
		t.Fatalf("BoundTuples = %+v, want positions [0 1]", dynamo.calls[0].BoundTuples)
	}

	var hits []string
	for row, err := range out.Facts(context.Background(), "hit", 3) {
		if err != nil {
			t.Fatal(err)
		}
		hits = append(hits, string(row[0].(datalog.String))+":"+string(row[2].(datalog.String)))
	}
	slices.Sort(hits)
	if !slices.Equal(hits, []string{"h0:beacon.exe", "h2:mimikatz.exe"}) {
		t.Errorf("hits = %v, want [h0:beacon.exe h2:mimikatz.exe]", hits)
	}
}

func TestMockDynamoPrefixQueryAndFailFastScanGuard(t *testing.T) {
	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "dynamo_event", Arity: 3}: {
				{datalog.String("host1"), datalog.String("PROC#001"), datalog.String("cmd.exe")},
				{datalog.String("host1"), datalog.String("FILE#001"), datalog.String("evil.dll")},
				{datalog.String("host2"), datalog.String("PROC#002"), datalog.String("pwsh.exe")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "dynamo_event", Arity: 3}: {
				{RequiredBound: []int{0}, Cost: 5},
			},
		},
	}

	// 1. Bound PK + @starts_with on SK -> Query receives exact PK + RangeTerm.Prefix.
	rs, err := syntax.ParseAll(`
proc_ev(SK, Val) :- dynamo_event("host1", SK, Val), @starts_with(SK, "PROC#").
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), dynamo)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}
	if len(dynamo.calls) != 1 || len(dynamo.calls[0].Ranges) != 1 || dynamo.calls[0].Ranges[0].Prefix != "PROC#" {
		t.Fatalf("expected PK bound + SK prefix 'PROC#', got %+v", dynamo.calls)
	}
	var vals []string
	for row, err := range out.Facts(context.Background(), "proc_ev", 2) {
		if err != nil {
			t.Fatal(err)
		}
		vals = append(vals, string(row[1].(datalog.String)))
	}
	if !slices.Equal(vals, []string{"cmd.exe"}) {
		t.Errorf("proc_ev = %v, want [cmd.exe]", vals)
	}

	// 2. Unbindable rule fails fast BEFORE calling DynamoDB (0 extra calls).
	callsBefore := len(dynamo.calls)
	badRS, err := syntax.ParseAll(`all_ev(H, SK, V) :- dynamo_event(H, SK, V).`)
	if err != nil {
		t.Fatal(err)
	}
	badTR, err := seminaive.New().Compile(badRS)
	if err != nil {
		t.Fatal(err)
	}
	_, err = badTR.Transform(context.Background(), dynamo)
	if err == nil || !strings.Contains(err.Error(), "no access pattern satisfied") {
		t.Fatalf("unbound scan error = %v, want 'no access pattern satisfied'", err)
	}
	if len(dynamo.calls) != callsBefore {
		t.Errorf("fail-fast violated: QueryPushdown was called %d times", len(dynamo.calls)-callsBefore)
	}
}

func TestMockDynamoRecursiveDeltaProbing(t *testing.T) {
	// Graph in DynamoDB: a -> b -> c -> d -> b (cycle!) plus 50 unreachable nodes.
	edges := [][]datalog.Constant{
		{datalog.String("a"), datalog.String("b")},
		{datalog.String("b"), datalog.String("c")},
		{datalog.String("c"), datalog.String("d")},
		{datalog.String("d"), datalog.String("b")},
	}
	for i := range 50 {
		edges = append(edges, []datalog.Constant{
			datalog.String(fmt.Sprintf("unrelated_%d", i)),
			datalog.String(fmt.Sprintf("unrelated_%d", i+1)),
		})
	}

	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "dynamo_edge", Arity: 2}: edges,
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "dynamo_edge", Arity: 2}: {
				{RequiredBound: []int{0}, Cost: 5},
			},
		},
	}

	rs, err := syntax.ParseAll(`
seed("a").
reach(X) :- seed(X).
reach(Y) :- reach(X), dynamo_edge(X, Y).
`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), dynamo)
	if err != nil {
		t.Fatalf("Transform recursive: %v", err)
	}

	var reached []string
	for row, err := range out.Facts(context.Background(), "reach", 1) {
		if err != nil {
			t.Fatal(err)
		}
		reached = append(reached, string(row[0].(datalog.String)))
	}
	slices.Sort(reached)
	if !slices.Equal(reached, []string{"a", "b", "c", "d"}) {
		t.Fatalf("reached = %v, want [a b c d]", reached)
	}

	// Each reachable key must be probed AT MOST ONCE; unreachable nodes NEVER probed!
	if len(dynamo.probedPKs) != 4 {
		t.Fatalf("probed PKs = %v, want exact 4 keys {a, b, c, d}", dynamo.probedPKs)
	}
	for _, k := range []string{`"a"`, `"b"`, `"c"`, `"d"`} {
		if dynamo.probedPKs[k] != 1 {
			t.Errorf("PK %s probed %d times, want 1", k, dynamo.probedPKs[k])
		}
	}
}

func TestMockDynamoTableAndGSIInSameStratum(t *testing.T) {
	// A5 regression: one rule binds Table PK (pos 0) and another rule in the
	// same stratum binds GSI PK (pos 2) on the same DynamoDB predicate.
	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "item", Arity: 3}: {
				{datalog.String("pk1"), datalog.String("sk1"), datalog.String("gsiA")},
				{datalog.String("pk2"), datalog.String("sk2"), datalog.String("gsiB")},
				{datalog.String("pk3"), datalog.String("sk3"), datalog.String("gsiC")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "item", Arity: 3}: {
				{RequiredBound: []int{0}, Cost: 1}, // Table PK
				{RequiredBound: []int{2}, Cost: 2}, // GSI PK
			},
		},
	}

	rs, err := syntax.ParseAll(`
seed_pk("pk1").
seed_gsi("gsiC").
found(PK, SK, GSI) :- seed_pk(PK), item(PK, SK, GSI).
found(PK, SK, GSI) :- seed_gsi(GSI), item(PK, SK, GSI).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), dynamo)
	if err != nil {
		t.Fatalf("Transform Table+GSI stratum: %v", err)
	}
	var got []string
	for row, err := range out.Facts(context.Background(), "found", 3) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(row[0].(datalog.String))+":"+string(row[2].(datalog.String)))
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"pk1:gsiA", "pk3:gsiC"}) {
		t.Fatalf("found = %v, want [pk1:gsiA pk3:gsiC]", got)
	}
	if len(dynamo.calls) != 2 {
		t.Errorf("expected 2 pattern-grouped DynamoDB calls (Table PK + GSI PK), got %d", len(dynamo.calls))
	}
}

func TestMockDynamoNonLinearRecursiveAndStratumFetchedAnchor(t *testing.T) {
	// A3a + A3b regression:
	// 1. Non-linear recursion: combine(X, Y, Z) requires BOTH pos 0 and pos 1 bound.
	//    Base derives node("a") and node("b") via an EDB seed table in the same stratum;
	//    combine("a", "b", "c") produces node("c"), then combine("a", "c", "d")
	//    REQUIRES (existing("a") ⋈ delta("c"))!
	lb := memory.NewBuilder()
	_ = lb.AddFact(datalog.Fact{Name: "seed_edb", Terms: []datalog.Constant{datalog.String("root"), datalog.String("a")}})
	_ = lb.AddFact(datalog.Fact{Name: "seed_edb", Terms: []datalog.Constant{datalog.String("root"), datalog.String("b")}})

	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "combine", Arity: 3}: {
				{datalog.String("a"), datalog.String("b"), datalog.String("c")},
				{datalog.String("a"), datalog.String("c"), datalog.String("d")},
				{datalog.String("d"), datalog.String("b"), datalog.String("e")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "combine", Arity: 3}: {
				{RequiredBound: []int{0, 1}, Cost: 1},
			},
		},
	}

	fed := datalog.NewFederated(lb.Build(), dynamo)
	rs, err := syntax.ParseAll(`
node(X) :- seed_edb("root", X).
node(Z) :- node(X), node(Y), combine(X, Y, Z).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), fed)
	if err != nil {
		t.Fatalf("Transform non-linear recursive: %v", err)
	}
	var nodes []string
	for row, err := range out.Facts(context.Background(), "node", 1) {
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, string(row[0].(datalog.String)))
	}
	slices.Sort(nodes)
	if !slices.Equal(nodes, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("nodes = %v, want [a b c d e]", nodes)
	}
}

func TestMockDynamoFetchedTuplesExtraBoundAndChainedTransform(t *testing.T) {
	// A4 regression: Stratum 1 queries rel(PK, SK, Tag) with BoundTuples([0,1]) AND Tag="t1";
	// Stratum 2 queries rel(PK, SK, Tag) with the SAME (PK, SK) but Tag="t2"!
	// Stratum 2 MUST NOT skip (PK, SK) due to over-broad fetchedTuples caching.
	// Also verifies A2: chained Stage-2 Transform preserves AccessPatternDatabase & BoundTuples!
	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "rel", Arity: 3}: {
				{datalog.String("p1"), datalog.String("s1"), datalog.String("t1")},
				{datalog.String("p1"), datalog.String("s1"), datalog.String("t2")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "rel", Arity: 3}: {
				{RequiredBound: []int{0, 1}, Cost: 1},
			},
		},
	}

	rs1, err := syntax.ParseAll(`
k("p1", "s1").
stage1(PK, SK) :- k(PK, SK), rel(PK, SK, "t1").
stage2_check(PK, SK) :- stage1(PK, SK), rel(PK, SK, "t2").
`)
	if err != nil {
		t.Fatal(err)
	}
	tr1, err := seminaive.New().Compile(rs1)
	if err != nil {
		t.Fatal(err)
	}
	out1, err := tr1.Transform(context.Background(), dynamo)
	if err != nil {
		t.Fatalf("Stage 1 Transform: %v", err)
	}
	var got2 int
	for _, err := range out1.Facts(context.Background(), "stage2_check", 2) {
		if err != nil {
			t.Fatal(err)
		}
		got2++
	}
	if got2 != 1 {
		t.Fatalf("stage2_check count = %d, want 1 (extra bound column must not be masked by fetchedTuples)", got2)
	}

	// Chained Stage 2: unbound scan on rel/3 through layeredDatabase MUST fail fast!
	badRS2, err := syntax.ParseAll(`scan_rel(A, B, C) :- rel(A, B, C).`)
	if err != nil {
		t.Fatal(err)
	}
	badTR2, err := seminaive.New().Compile(badRS2)
	if err != nil {
		t.Fatal(err)
	}
	callsBefore := len(dynamo.calls)
	if _, err := badTR2.Transform(context.Background(), out1); err == nil || !strings.Contains(err.Error(), "no access pattern satisfied") {
		t.Fatalf("Stage 2 unbound scan error = %v, want access pattern error", err)
	}
	if len(dynamo.calls) != callsBefore {
		t.Errorf("Stage 2 unbound scan called DynamoDB %d times, want 0", len(dynamo.calls)-callsBefore)
	}

	// Chained Stage 2: BoundTuples against Stage 1 derived IDB predicate (stage1/2) works accurately!
	var idbRows int
	for _, err := range datalog.QueryPushdown(context.Background(), out1, datalog.PushdownQuery{
		Predicate: "stage1",
		Arity:     2,
		BoundTuples: []datalog.BoundTupleSet{{
			Positions: []int{0, 1},
			Tuples:    [][]datalog.Constant{{datalog.String("p1"), datalog.String("s1")}},
		}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		idbRows++
	}
	if idbRows != 1 {
		t.Errorf("layeredDatabase BoundTuples on stage1 = %d, want 1", idbRows)
	}
}

func TestMockDynamoMultiAnchorIntersectionAndRecursiveRangeDedup(t *testing.T) {
	// B4b regression: 0-row positive anchor + huge anchor -> 0 DynamoDB calls.
	// B4d regression: recursive PK + @starts_with(SK, "EDGE#") probes each PK once!
	lb := memory.NewBuilder()
	for i := range 20 {
		_ = lb.AddFact(datalog.Fact{Name: "big_anchor", Terms: []datalog.Constant{datalog.String(fmt.Sprintf("k%d", i))}})
	}
	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "edge_sk", Arity: 3}: {
				{datalog.String("a"), datalog.String("EDGE#1"), datalog.String("b")},
				{datalog.String("b"), datalog.String("EDGE#2"), datalog.String("c")},
				{datalog.String("c"), datalog.String("EDGE#3"), datalog.String("a")},
				{datalog.String("a"), datalog.String("META#1"), datalog.String("ignored")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "edge_sk", Arity: 3}: {{RequiredBound: []int{0}, Cost: 5}},
		},
	}
	fed := datalog.NewFederated(lb.Build(), dynamo)

	// 1. Multi-anchor intersection with empty anchor -> 0 calls!
	rsEmpty, err := syntax.ParseAll(`
empty_anchor(X) :- big_anchor(X), X = "does_not_exist".
hit(X, SK, Y) :- empty_anchor(X), big_anchor(X), edge_sk(X, SK, Y).
`)
	if err != nil {
		t.Fatal(err)
	}
	trEmpty, err := seminaive.New().Compile(rsEmpty)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trEmpty.Transform(context.Background(), fed); err != nil {
		t.Fatal(err)
	}
	if len(dynamo.calls) != 0 {
		t.Errorf("empty anchor intersection still made %d DynamoDB calls, want 0", len(dynamo.calls))
	}

	// 2. Recursive PK + SK prefix -> each visited PK probed ONCE!
	rsRec, err := syntax.ParseAll(`
reach("a").
reach(Next) :- reach(Cur), edge_sk(Cur, SK, Next), @starts_with(SK, "EDGE#").
`)
	if err != nil {
		t.Fatal(err)
	}
	trRec, err := seminaive.New().Compile(rsRec)
	if err != nil {
		t.Fatal(err)
	}
	outRec, err := trRec.Transform(context.Background(), dynamo)
	if err != nil {
		t.Fatal(err)
	}
	var reached []string
	for row, err := range outRec.Facts(context.Background(), "reach", 1) {
		if err != nil {
			t.Fatal(err)
		}
		reached = append(reached, string(row[0].(datalog.String)))
	}
	slices.Sort(reached)
	if !slices.Equal(reached, []string{"a", "b", "c"}) {
		t.Fatalf("reached = %v, want [a b c]", reached)
	}
	for _, k := range []string{`"a"`, `"b"`, `"c"`} {
		if dynamo.probedPKs[k] != 1 {
			t.Errorf("PK %s with SK prefix probed %d times, want 1", k, dynamo.probedPKs[k])
		}
	}
}
