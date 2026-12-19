package datalog_test

import (
	"context"
	"encoding/json"
	"math"
	"slices"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
)

func TestPushdownQueryJSONRoundTrip(t *testing.T) {
	comp, err := datalog.ParseComposite([]byte(`{"k":[1,true]}`))
	if err != nil {
		t.Fatal(err)
	}
	bigU := datalog.Uint(uint64(math.MaxInt64) + 99)

	orig := datalog.PushdownQuery{
		Predicate: "items",
		Arity:     4,
		Projected: []bool{true, true, false, true},
		Bound: []datalog.BoundTerm{
			{Position: 0, Values: []datalog.Constant{datalog.String("pk1"), datalog.Null{}}},
		},
		BoundTuples: []datalog.BoundTupleSet{
			{
				Positions: []int{0, 1},
				Tuples: [][]datalog.Constant{
					{datalog.String("pk1"), bigU},
					{datalog.String("pk2"), comp},
				},
			},
		},
		Ranges: []datalog.RangeTerm{
			{
				Position:     2,
				Min:          datalog.Integer(10),
				MinInclusive: true,
				Max:          datalog.Float(99.5),
				MaxInclusive: false,
				Prefix:       "abc",
			},
		},
	}

	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal PushdownQuery: %v", err)
	}
	var got datalog.PushdownQuery
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("Unmarshal PushdownQuery: %v", err)
	}

	if got.Predicate != orig.Predicate || got.Arity != orig.Arity || !slices.Equal(got.Projected, orig.Projected) {
		t.Fatalf("header mismatch: %+v vs %+v", got, orig)
	}
	if len(got.Bound) != 1 || got.Bound[0].Position != 0 || len(got.Bound[0].Values) != 2 {
		t.Fatalf("Bound mismatch: %+v", got.Bound)
	}
	if got.Bound[0].Values[0] != datalog.String("pk1") || got.Bound[0].Values[1] != (datalog.Null{}) {
		t.Fatalf("Bound values = %#v", got.Bound[0].Values)
	}
	if len(got.BoundTuples) != 1 || !slices.Equal(got.BoundTuples[0].Positions, []int{0, 1}) || len(got.BoundTuples[0].Tuples) != 2 {
		t.Fatalf("BoundTuples mismatch: %+v", got.BoundTuples)
	}
	if got.BoundTuples[0].Tuples[0][1] != bigU {
		t.Fatalf("BoundTuples uint = %#v, want %#v", got.BoundTuples[0].Tuples[0][1], bigU)
	}
	gotComp, ok := got.BoundTuples[0].Tuples[1][1].(*datalog.Composite)
	if !ok || gotComp.Canonical() != comp.Canonical() {
		t.Fatalf("BoundTuples composite = %#v, want %s", got.BoundTuples[0].Tuples[1][1], comp.Canonical())
	}
	if len(got.Ranges) != 1 || got.Ranges[0].Min != datalog.Integer(10) || !got.Ranges[0].MinInclusive ||
		got.Ranges[0].Max != datalog.Float(99.5) || got.Ranges[0].MaxInclusive || got.Ranges[0].Prefix != "abc" {
		t.Fatalf("Ranges mismatch: %+v", got.Ranges)
	}
}

type accessPatternDB struct {
	*memory.Database
	patterns map[datalog.PredArity][]datalog.AccessPattern
}

func (a *accessPatternDB) AccessPatterns(pred string, arity int) ([]datalog.AccessPattern, bool) {
	p, ok := a.patterns[datalog.PredArity{Name: pred, Arity: arity}]
	return p, ok
}

func TestFederatedRoutingUnionAndAccessPatterns(t *testing.T) {
	b1 := memory.NewBuilder()
	b1.AddDeclaration(datalog.Declaration{
		Name:  "local_only",
		Terms: []datalog.TermDeclaration{{Name: "k", Type: datalog.TermString}},
	})
	_ = b1.AddFact(datalog.Fact{Name: "local_only", Terms: []datalog.Constant{datalog.String("a")}})
	_ = b1.AddFact(datalog.Fact{Name: "shared", Terms: []datalog.Constant{datalog.String("x"), datalog.Integer(1)}})
	_ = b1.AddFact(datalog.Fact{Name: "shared", Terms: []datalog.Constant{datalog.String("dup"), datalog.Integer(2)}})
	db1 := b1.Build()

	b2 := memory.NewBuilder()
	b2.AddDeclaration(datalog.Declaration{
		Name: "remote_only",
		Terms: []datalog.TermDeclaration{
			{Name: "pk", Type: datalog.TermString},
			{Name: "sk", Type: datalog.TermInteger},
		},
	})
	_ = b2.AddFact(datalog.Fact{Name: "remote_only", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(10)}})
	_ = b2.AddFact(datalog.Fact{Name: "remote_only", Terms: []datalog.Constant{datalog.String("h2"), datalog.Integer(20)}})
	_ = b2.AddFact(datalog.Fact{Name: "shared", Terms: []datalog.Constant{datalog.String("dup"), datalog.Integer(2)}})
	_ = b2.AddFact(datalog.Fact{Name: "shared", Terms: []datalog.Constant{datalog.String("y"), datalog.Integer(3)}})
	db2 := &accessPatternDB{
		Database: b2.Build(),
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "remote_only", Arity: 2}: {{RequiredBound: []int{0}, Cost: 5}},
		},
	}

	fed := datalog.NewFederated(db1, db2)

	// BackendsFor reports exact owners.
	if owners := fed.BackendsFor("local_only", 1); len(owners) != 1 || owners[0] != db1 {
		t.Fatalf("BackendsFor(local_only/1) = %v", owners)
	}
	if owners := fed.BackendsFor("shared", 2); len(owners) != 2 {
		t.Fatalf("BackendsFor(shared/2) = %d owners, want 2", len(owners))
	}

	// AccessPatterns delegates for single-owner predicates.
	pats, ok := fed.AccessPatterns("remote_only", 2)
	if !ok || len(pats) != 1 || !slices.Equal(pats[0].RequiredBound, []int{0}) {
		t.Fatalf("AccessPatterns(remote_only/2) = (%+v, %v)", pats, ok)
	}
	if _, ok := fed.AccessPatterns("local_only", 1); ok {
		t.Fatalf("AccessPatterns(local_only/1) unexpectedly true")
	}

	// QueryPushdown with BoundTuples filters non-PushdownDatabase child accurately.
	var gotRemote []string
	for row, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "remote_only",
		Arity:     2,
		BoundTuples: []datalog.BoundTupleSet{{
			Positions: []int{0, 1},
			Tuples:    [][]datalog.Constant{{datalog.String("h2"), datalog.Integer(20)}},
		}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		gotRemote = append(gotRemote, string(row[0].(datalog.String)))
	}
	if !slices.Equal(gotRemote, []string{"h2"}) {
		t.Fatalf("remote_only BoundTuples = %v, want [h2]", gotRemote)
	}

	// Multi-owner predicate unions & deduplicates cleanly.
	var sharedKeys []string
	for row, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "shared",
		Arity:     2,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		sharedKeys = append(sharedKeys, string(row[0].(datalog.String)))
	}
	slices.Sort(sharedKeys)
	if !slices.Equal(sharedKeys, []string{"dup", "x", "y"}) {
		t.Fatalf("shared union = %v, want [dup x y]", sharedKeys)
	}

	// EstimateRows sums across owners; FactCount returns exact for single-owner and -1 for multi-owner.
	if n, ok := fed.EstimateRows("shared", 2); !ok || n != 4 {
		t.Errorf("EstimateRows(shared/2) = (%d, %v), want (4, true)", n, ok)
	}
	if n := fed.FactCount("local_only", 1); n != 1 {
		t.Errorf("FactCount(local_only/1) = %d, want 1", n)
	}
	if n := fed.FactCount("shared", 2); n != -1 {
		t.Errorf("FactCount(shared/2) = %d, want -1", n)
	}

	// BackendsFor must return a defensive clone (mutating caller slice cannot corrupt router).
	owners := fed.BackendsFor("local_only", 1)
	owners[0] = nil
	if again := fed.BackendsFor("local_only", 1); len(again) != 1 || again[0] != db1 {
		t.Errorf("BackendsFor was aliased: %v", again)
	}
}

func TestParseJSONRejectsTrailingTokens(t *testing.T) {
	badInputs := []string{
		`123 @@@`,
		`"hello" "world"`,
		`true false`,
		`[1,2] trailing`,
	}
	for _, in := range badInputs {
		if _, err := datalog.ParseJSON([]byte(in)); err == nil {
			t.Errorf("ParseJSON(%q) succeeded, want trailing-token error", in)
		}
	}
}

func TestPushdownQueryUnmarshalValidation(t *testing.T) {
	badJSON := []struct {
		name string
		raw  string
	}{
		{"negative_arity", `{"predicate":"p","arity":-1}`},
		{"huge_arity", `{"predicate":"p","arity":999999}`},
		{"projected_mismatch", `{"predicate":"p","arity":2,"projected":[true]}`},
		{"bound_oob", `{"predicate":"p","arity":2,"bound":[{"position":2,"values":["a"]}]}`},
		{"bound_dup_pos", `{"predicate":"p","arity":2,"bound":[{"position":0,"values":["a"]},{"position":0,"values":["b"]}]}`},
		{"bound_tuples_empty_pos", `{"predicate":"p","arity":2,"bound_tuples":[{"positions":[],"tuples":[]}]}`},
		{"bound_tuples_dup_pos", `{"predicate":"p","arity":2,"bound_tuples":[{"positions":[0,0],"tuples":[[1,1]]}]}`},
		{"bound_tuples_oob", `{"predicate":"p","arity":2,"bound_tuples":[{"positions":[0,2],"tuples":[[1,2]]}]}`},
		{"range_oob", `{"predicate":"p","arity":2,"ranges":[{"position":2,"min":1}]}`},
	}
	for _, tc := range badJSON {
		t.Run(tc.name, func(t *testing.T) {
			var q datalog.PushdownQuery
			if err := json.Unmarshal([]byte(tc.raw), &q); err == nil {
				t.Errorf("Unmarshal(%s) succeeded, want validation error", tc.raw)
			}
		})
	}
}

func TestFederatedExactNumericAndInvalidUTF8Dedup(t *testing.T) {
	const bigA int64 = (1 << 53) + 1
	const bigB int64 = (1 << 53) + 2

	b1 := memory.NewBuilder()
	_ = b1.AddFact(datalog.Fact{Name: "nums", Terms: []datalog.Constant{datalog.Integer(bigA)}})
	_ = b1.AddFact(datalog.Fact{Name: "nums", Terms: []datalog.Constant{datalog.Integer(bigB)}})
	_ = b1.AddFact(datalog.Fact{Name: "nums", Terms: []datalog.Constant{datalog.Integer(1)}})
	_ = b1.AddFact(datalog.Fact{Name: "raws", Terms: []datalog.Constant{datalog.String("\xff"), datalog.String("v1")}})
	_ = b1.AddFact(datalog.Fact{Name: "zeros", Terms: []datalog.Constant{datalog.Float(math.Copysign(0, -1))}})
	_ = b1.AddFact(datalog.Fact{Name: "proj", Terms: []datalog.Constant{datalog.String("k"), datalog.String("secret1")}})

	b2 := memory.NewBuilder()
	_ = b2.AddFact(datalog.Fact{Name: "raws", Terms: []datalog.Constant{datalog.String("\xfe"), datalog.String("v1")}})
	_ = b2.AddFact(datalog.Fact{Name: "zeros", Terms: []datalog.Constant{datalog.Float(0.0)}})
	_ = b2.AddFact(datalog.Fact{Name: "proj", Terms: []datalog.Constant{datalog.String("k"), datalog.String("secret2")}})

	fed := datalog.NewFederated(b1.Build(), b2.Build())

	// Exact int64 > 2^53 range must distinguish (1<<53)+1 from (1<<53)+2!
	var bigGot []int64
	for row, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "nums",
		Arity:     1,
		Ranges: []datalog.RangeTerm{{
			Position:     0,
			Min:          datalog.Integer(bigA),
			MinInclusive: false,
		}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		bigGot = append(bigGot, int64(row[0].(datalog.Integer)))
	}
	if !slices.Equal(bigGot, []int64{bigB}) {
		t.Errorf("exact > 2^53 range = %v, want [%d]", bigGot, bigB)
	}

	// Cross-numeric Bound equality: Float(1.0) must match Integer(1).
	var eqCount int
	for _, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "nums",
		Arity:     1,
		Bound:     []datalog.BoundTerm{{Position: 0, Values: []datalog.Constant{datalog.Float(1.0)}}},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		eqCount++
	}
	if eqCount != 1 {
		t.Errorf("cross-numeric Bound(Float(1.0)) matched %d rows, want 1", eqCount)
	}

	// Invalid UTF-8 strings \xff and \xfe must NOT collide during multi-owner dedup.
	var rawGot []string
	for row, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "raws",
		Arity:     2,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		rawGot = append(rawGot, string(row[0].(datalog.String)))
	}
	slices.Sort(rawGot)
	if !slices.Equal(rawGot, []string{"\xfe", "\xff"}) {
		t.Errorf("invalid UTF-8 dedup = %x, want [fe ff]", rawGot)
	}

	// -0.0 and +0.0 must deduplicate as equal across owners.
	var zeroCount int
	for _, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "zeros",
		Arity:     1,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		zeroCount++
	}
	if zeroCount != 1 {
		t.Errorf("-0.0/+0.0 dedup count = %d, want 1", zeroCount)
	}

	// Multi-owner Projected masking must deduplicate masked rows cleanly.
	var projCount int
	for _, err := range fed.QueryPushdown(context.Background(), datalog.PushdownQuery{
		Predicate: "proj",
		Arity:     2,
		Projected: []bool{true, false},
	}) {
		if err != nil {
			t.Fatal(err)
		}
		projCount++
	}
	if projCount != 1 {
		t.Errorf("multi-owner projected dedup count = %d, want 1", projCount)
	}
}

func TestFederatedAccessPatternsEmptyAndDedup(t *testing.T) {
	b1 := memory.NewBuilder()
	_ = b1.AddFact(datalog.Fact{Name: "p", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	_ = b1.AddFact(datalog.Fact{Name: "blocked", Terms: []datalog.Constant{datalog.String("a")}})
	db1 := &accessPatternDB{
		Database: b1.Build(),
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "p", Arity: 2}:       {{RequiredBound: []int{0}, Cost: 2}},
			{Name: "blocked", Arity: 1}: {}, // empty slice, true => unsatisfiable!
		},
	}

	b2 := memory.NewBuilder()
	_ = b2.AddFact(datalog.Fact{Name: "p", Terms: []datalog.Constant{datalog.String("c"), datalog.String("d")}})
	_ = b2.AddFact(datalog.Fact{Name: "blocked", Terms: []datalog.Constant{datalog.String("b")}})
	db2 := &accessPatternDB{
		Database: b2.Build(),
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "p", Arity: 2}:       {{RequiredBound: []int{0}, Cost: 3}},
			{Name: "blocked", Arity: 1}: {{RequiredBound: []int{0}, Cost: 1}},
		},
	}

	fed := datalog.NewFederated(db1, db2)

	// Unsatisfiable child must propagate ([]AccessPattern{}, true), not fall back to unconstrained!
	pats, ok := fed.AccessPatterns("blocked", 1)
	if !ok || len(pats) != 0 {
		t.Fatalf("AccessPatterns(blocked/1) = (%+v, %v), want ([], true)", pats, ok)
	}

	// Overlapping patterns across owners dedup cleanly and sum cost.
	pPats, pOK := fed.AccessPatterns("p", 2)
	if !pOK || len(pPats) != 1 || !slices.Equal(pPats[0].RequiredBound, []int{0}) || pPats[0].Cost != 5 {
		t.Fatalf("AccessPatterns(p/2) = (%+v, %v), want ([{[0] 5}], true)", pPats, pOK)
	}
}
