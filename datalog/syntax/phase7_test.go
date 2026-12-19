package syntax_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestNamedArgParsingAndResolution(t *testing.T) {
	src := `
hit(SvcKey) :-
    sec_event(kind: "service_installed", event_id: 7045, object_key: SvcKey),
    not benign(name: SvcKey).
sec_event(event_id: 7045, object_key: K)?
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	if !syntax.HasNamedArgs(rs) {
		t.Fatal("expected HasNamedArgs to be true")
	}
	if got := rs.Rules[0].Body[0].String(); !strings.Contains(got, `kind: "service_installed"`) {
		t.Fatalf("Atom.String() = %q, expected named-arg form", got)
	}

	decls := datalog.NewDeclarationSet(slices.Values([]datalog.Declaration{
		{
			Name: "sec_event",
			Terms: []datalog.TermDeclaration{
				{Name: "entity_key"},
				{Name: "kind"},
				{Name: "event_id"},
				{Name: "object_key"},
			},
		},
		{
			Name: "benign",
			Terms: []datalog.TermDeclaration{
				{Name: "id"},
				{Name: "name"},
			},
		},
	}))

	resolved, err := syntax.ResolveNamedArgs(rs, decls)
	if err != nil {
		t.Fatalf("ResolveNamedArgs: %v", err)
	}
	if syntax.HasNamedArgs(resolved) {
		t.Fatal("expected no remaining NamedArgs after resolution")
	}

	a := resolved.Rules[0].Body[0]
	if len(a.Terms) != 4 {
		t.Fatalf("sec_event arity = %d, want 4", len(a.Terms))
	}
	if a.Terms[1] != datalog.String("service_installed") || a.Terms[2] != datalog.Integer(7045) || a.Terms[3] != datalog.Variable("SvcKey") {
		t.Fatalf("unexpected resolved terms: %v", a.Terms)
	}
	if _, ok := a.Terms[0].(datalog.Variable); !ok {
		t.Fatalf("expected fresh anon var at pos 0, got %T", a.Terms[0])
	}

	// Verify queries also resolve.
	qa := resolved.Queries[0].Body[0]
	if len(qa.Terms) != 4 || qa.Terms[2] != datalog.Integer(7045) || qa.Terms[3] != datalog.Variable("K") {
		t.Fatalf("unexpected resolved query atom: %v", qa)
	}
}

func TestNamedArgErrors(t *testing.T) {
	parseErrs := []struct {
		src  string
		want string
	}{
		{`p(a: 1).`, "named arguments are not allowed in rule or fact heads"},
		{`p(X) :- q(X), @contains(a: X, b: "y").`, "named arguments are not allowed on builtin"},
		{`p(X) :- q(a: X, X).`, "cannot mix named and positional"},
		{`p(X) :- q(X, a: X).`, "cannot mix positional and named"},
		{`p(X) :- q(a: X, a: "y").`, "duplicate named argument"},
	}
	for _, tc := range parseErrs {
		_, err := syntax.ParseAll(tc.src)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseAll(%q): got err=%v, want substring %q", tc.src, err, tc.want)
		}
	}

	// Unknown column and missing declaration errors during resolution.
	rs, err := syntax.ParseAll(`p(X) :- ev(bad_col: X).`)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	if _, err := syntax.ResolveNamedArgs(rs, datalog.DeclarationSet{}); err == nil || !strings.Contains(err.Error(), "require a predicate declaration") {
		t.Fatalf("expected missing declaration error, got %v", err)
	}

	decls := datalog.NewDeclarationSet(slices.Values([]datalog.Declaration{
		{Name: "ev", Terms: []datalog.TermDeclaration{{Name: "id"}, {Name: "kind"}}},
	}))
	if _, err := syntax.ResolveNamedArgs(rs, decls); err == nil || !strings.Contains(err.Error(), "declared: ev/2(id, kind)") {
		t.Fatalf("expected unknown-column error listing declared columns, got %v", err)
	}
}

func TestIncludeLoadFSAndFile(t *testing.T) {
	fsys := fstest.MapFS{
		"main.dl": &fstest.MapFile{Data: []byte(`
.include "sub/a.dl".
.include "sub/b.dl".
out(X) :- from_a(X), from_b(X).
`)},
		"sub/a.dl": &fstest.MapFile{Data: []byte(`
.include "shared.dl".
from_a(X) :- base(X).
`)},
		"sub/b.dl": &fstest.MapFile{Data: []byte(`
.include "shared.dl".
from_b(X) :- base(X).
`)},
		"sub/shared.dl": &fstest.MapFile{Data: []byte(`
base("ok").
`)},
	}

	rs, err := syntax.LoadFS(fsys, "main.dl")
	if err != nil {
		t.Fatalf("LoadFS: %v", err)
	}
	if len(rs.Includes) != 0 {
		t.Fatalf("expected resolved Includes to be empty, got %v", rs.Includes)
	}
	// shared.dl must be deduplicated (loaded once -> 1 base fact + 3 rules = 4 rules total).
	if len(rs.Rules) != 4 {
		t.Fatalf("got %d rules, want 4 (diamond include deduplicated): %v", len(rs.Rules), rs.Rules)
	}

	// Cycle detection.
	cycleFS := fstest.MapFS{
		"a.dl": &fstest.MapFile{Data: []byte(`.include "b.dl".`)},
		"b.dl": &fstest.MapFile{Data: []byte(`.include "a.dl".`)},
	}
	if _, err := syntax.LoadFS(cycleFS, "a.dl"); err == nil || !strings.Contains(err.Error(), "include cycle") {
		t.Fatalf("expected include cycle error, got %v", err)
	}

	// Root escape rejection.
	escapeFS := fstest.MapFS{
		"a.dl": &fstest.MapFile{Data: []byte(`.include "../secret.dl".`)},
	}
	if _, err := syntax.LoadFS(escapeFS, "a.dl"); err == nil || !strings.Contains(err.Error(), "escapes filesystem root") {
		t.Fatalf("expected root escape error, got %v", err)
	}

	// Local filesystem LoadFile round-trip.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ref.dl"), []byte(`ref("T1059").`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.dl"), []byte(".include \"ref.dl\".\nhit(T) :- ref(T).\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fileRS, err := syntax.LoadFile(filepath.Join(dir, "rules.dl"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if len(fileRS.Rules) != 2 {
		t.Fatalf("LoadFile rules = %d, want 2", len(fileRS.Rules))
	}
}
