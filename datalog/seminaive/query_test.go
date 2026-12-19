package seminaive

import (
	"context"
	"slices"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestEngineQueryWithNamedArgsAndExplainRow(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "socket",
		Terms: []datalog.TermDeclaration{
			{Name: "proc_key", Type: datalog.TermString},
			{Name: "state", Type: datalog.TermString},
			{Name: "local_port", Type: datalog.TermInteger},
		},
	})
	b.AddDeclaration(datalog.Declaration{
		Name: "process",
		Terms: []datalog.TermDeclaration{
			{Name: "entity_key", Type: datalog.TermString},
			{Name: "exe_name", Type: datalog.TermString},
		},
	})
	b.AddDeclaration(datalog.Declaration{
		Name: "unused_table",
		Terms: []datalog.TermDeclaration{
			{Name: "val", Type: datalog.TermString},
		},
	})
	b.AddFact(datalog.Fact{
		Name: "socket",
		Terms: []datalog.Constant{
			datalog.String("p1"), datalog.String("LISTEN"), datalog.Integer(8443),
		},
	})
	b.AddFact(datalog.Fact{
		Name: "socket",
		Terms: []datalog.Constant{
			datalog.String("p2"), datalog.String("ESTABLISHED"), datalog.Integer(50000),
		},
	})
	b.AddFact(datalog.Fact{
		Name: "process",
		Terms: []datalog.Constant{
			datalog.String("p1"), datalog.String("beacon.exe"),
		},
	})
	b.AddFact(datalog.Fact{
		Name: "process",
		Terms: []datalog.Constant{
			datalog.String("p2"), datalog.String("chrome.exe"),
		},
	})
	b.AddFact(datalog.Fact{
		Name:  "unused_table",
		Terms: []datalog.Constant{datalog.String("never")},
	})

	tracked := &trackingPushdownDB{Database: b.Build(), queried: map[string]int{}}

	// Ruleset has an unused rule touching unused_table, plus a derived helper rule.
	rs, err := syntax.ParseAll(`
unused_rule(X) :- unused_table(X).
listening_proc(Key, Exe) :- process(entity_key: Key, exe_name: Exe).
`)
	if err != nil {
		t.Fatalf("ParseAll rules: %v", err)
	}

	stmt, err := syntax.ParseStatement(`socket(proc_key: _P, state: "LISTEN", local_port: Port), listening_proc(_P, Exe)?`)
	if err != nil {
		t.Fatalf("ParseStatement query: %v", err)
	}
	q := *stmt.(*syntax.Query)

	eng := New(WithProvenance())
	qr, err := eng.Query(context.Background(), rs, q, tracked)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}

	// Untouched table must not be queried thanks to goal-directed slicing.
	if tracked.queried["unused_table"] != 0 {
		t.Errorf("unused_table queried %d times, want 0", tracked.queried["unused_table"])
	}

	// _P must be omitted; Port and Exe projected in query order.
	if !slices.Equal(qr.Vars, []string{"Port", "Exe"}) {
		t.Fatalf("Vars = %v, want [Port Exe]", qr.Vars)
	}
	if len(qr.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1: %v", len(qr.Rows), qr.Rows)
	}
	if qr.Rows[0][0] != datalog.Integer(8443) || qr.Rows[0][1] != datalog.String("beacon.exe") {
		t.Fatalf("Rows[0] = %v, want [8443 beacon.exe]", qr.Rows[0])
	}

	// Explain the matched row and verify root + child provenance.
	d, ok, err := qr.ExplainRow(context.Background(), qr.Rows[0])
	if err != nil {
		t.Fatalf("ExplainRow: %v", err)
	}
	if !ok {
		t.Fatal("ExplainRow returned ok=false")
	}
	if d.RuleIndex != -1 {
		t.Errorf("root RuleIndex = %d, want -1", d.RuleIndex)
	}
	if !strings.HasSuffix(d.Rule, "?") {
		t.Errorf("root Rule = %q, want query text ending with '?'", d.Rule)
	}
	if len(d.Body) != 2 {
		t.Fatalf("len(d.Body) = %d, want 2: %+v", len(d.Body), d.Body)
	}
	// Body[0] is base socket fact, Body[1] is derived listening_proc with RuleIndex == 1 (original rs.Rules[1]).
	if !d.Body[0].Base || d.Body[0].Fact.Name != "socket" {
		t.Errorf("d.Body[0] = %+v, want base socket fact", d.Body[0])
	}
	if d.Body[1].Base || d.Body[1].Fact.Name != "listening_proc" || d.Body[1].RuleIndex != 1 {
		t.Errorf("d.Body[1] = %+v, want derived listening_proc with RuleIndex=1", d.Body[1])
	}
	if len(d.Body[1].Body) != 1 || !d.Body[1].Body[0].Base || d.Body[1].Body[0].Fact.Name != "process" {
		t.Errorf("d.Body[1].Body = %+v, want [base process fact]", d.Body[1].Body)
	}

	// Non-matching row must return ok=false.
	_, ok, err = qr.ExplainRow(context.Background(), []datalog.Constant{datalog.Integer(9999), datalog.String("none")})
	if err != nil || ok {
		t.Errorf("ExplainRow non-existent = (%v, %v), want (false, nil)", ok, err)
	}
}

func TestEngineQueryPreservesNamedArgOrderAndBooleanQuery(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "pair",
		Terms: []datalog.TermDeclaration{
			{Name: "first", Type: datalog.TermString},
			{Name: "second", Type: datalog.TermString},
		},
	})
	b.AddFact(datalog.Fact{
		Name:  "pair",
		Terms: []datalog.Constant{datalog.String("A"), datalog.String("B")},
	})
	db := b.Build()

	// Write NamedArgs in reverse column order (second before first): Vars must
	// follow the query's written order [S, F], not table column order [F, S].
	stmt, err := syntax.ParseStatement(`pair(second: S, first: F)?`)
	if err != nil {
		t.Fatal(err)
	}
	qr, err := New(WithProvenance()).Query(context.Background(), syntax.Ruleset{}, *stmt.(*syntax.Query), db)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if !slices.Equal(qr.Vars, []string{"S", "F"}) {
		t.Fatalf("Vars = %v, want [S F]", qr.Vars)
	}
	if len(qr.Rows) != 1 || qr.Rows[0][0] != datalog.String("B") || qr.Rows[0][1] != datalog.String("A") {
		t.Fatalf("Rows = %v, want [[B A]]", qr.Rows)
	}

	// Boolean/ground query (no projected vars): yields one empty row when true,
	// and ExplainRow(ctx, nil) explains why it matched.
	bstmt, err := syntax.ParseStatement(`pair(first: "A", second: _)?`)
	if err != nil {
		t.Fatal(err)
	}
	bqr, err := New(WithProvenance()).Query(context.Background(), syntax.Ruleset{}, *bstmt.(*syntax.Query), db)
	if err != nil {
		t.Fatalf("boolean Query: %v", err)
	}
	if len(bqr.Vars) != 0 {
		t.Fatalf("boolean Vars = %v, want empty", bqr.Vars)
	}
	if len(bqr.Rows) != 1 || len(bqr.Rows[0]) != 0 {
		t.Fatalf("boolean Rows = %v, want [[]]", bqr.Rows)
	}
	bd, ok, err := bqr.ExplainRow(context.Background(), nil)
	if err != nil || !ok {
		t.Fatalf("boolean ExplainRow = (%v, %v), want (true, nil)", ok, err)
	}
	if len(bd.Body) != 1 || bd.Body[0].Fact.Name != "pair" {
		t.Errorf("boolean derivation body = %+v, want [pair]", bd.Body)
	}
}
