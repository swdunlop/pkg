package seminaive

import (
	"context"
	"slices"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestNullTermPassesTypeCheckForTypedColumns(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "autorun_program",
		Terms: []datalog.TermDeclaration{
			{Name: "entity_key", Type: datalog.TermString},
			{Name: "autorun_kind", Type: datalog.TermString},
			{Name: "norm_path", Type: datalog.TermString},
			{Name: "exe_name", Type: datalog.TermString},
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "autorun_program",
		Terms: []datalog.Constant{
			datalog.String("k1"), datalog.String("logon_script"), datalog.Null{}, datalog.String("evil.bat"),
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "autorun_program",
		Terms: []datalog.Constant{
			datalog.String("k2"), datalog.String("logon_script"), datalog.String(`c:\windows\ok.bat`), datalog.String("ok.bat"),
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "autorun_program",
		Terms: []datalog.Constant{
			datalog.String("k3"), datalog.String("logon_script"), datalog.Null{}, datalog.Null{},
		},
	})
	db := b.Build()

	rs, err := syntax.ParseAll(`
attack_hit("T1037.001", Key, "bare_name", Exe) :-
    autorun_program(entity_key: Key, autorun_kind: "logon_script", norm_path: null, exe_name: Exe),
    Exe != null.

has_path(Key) :-
    autorun_program(entity_key: Key, autorun_kind: "logon_script", norm_path: ?, exe_name: ?),
    not autorun_program(entity_key: Key, autorun_kind: "logon_script", norm_path: null, exe_name: ?).
`)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	tr, err := New(WithDeclarations(db.Declarations())).Compile(rs)
	if err != nil {
		t.Fatalf("Compile with WithDeclarations and null term: %v", err)
	}
	out, err := tr.Transform(context.Background(), db)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	var hits []string
	for row, err := range out.Facts(context.Background(), "attack_hit", 4) {
		if err != nil {
			t.Fatal(err)
		}
		hits = append(hits, string(row[1].(datalog.String))+":"+string(row[3].(datalog.String)))
	}
	if !slices.Equal(hits, []string{"k1:evil.bat"}) {
		t.Errorf("attack_hit = %v, want [k1:evil.bat]", hits)
	}

	var withPath []string
	for row, err := range out.Facts(context.Background(), "has_path", 1) {
		if err != nil {
			t.Fatal(err)
		}
		withPath = append(withPath, string(row[0].(datalog.String)))
	}
	if !slices.Equal(withPath, []string{"k2"}) {
		t.Errorf("has_path = %v, want [k2]", withPath)
	}

	// Non-null type mismatch must still fail Compile.
	badRS, err := syntax.ParseAll(`bad(Key) :- autorun_program(entity_key: Key, autorun_kind: 42).`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(WithDeclarations(db.Declarations())).Compile(badRS); err == nil {
		t.Errorf("Compile accepted integer 42 for TermString column autorun_kind")
	}
}
