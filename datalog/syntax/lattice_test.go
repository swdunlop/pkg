package syntax

import (
	"strings"
	"testing"
)

func TestParseLatticeDirectiveAndRoundTrip(t *testing.T) {
	src := `%% Shortest hop distance from a known-bad hash.
.lattice near_lead(host, pid, min(hops)).

%% Combined risk and earliest sighting per host.
.lattice host_alert(host, max(severity), min(first_seen)).

near_lead(H, P, 0) :- seed(H, P).
`
	rs, err := ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	if len(rs.Lattices) != 2 {
		t.Fatalf("len(Lattices) = %d, want 2", len(rs.Lattices))
	}
	if len(rs.Rules) != 1 {
		t.Fatalf("len(Rules) = %d, want 1", len(rs.Rules))
	}

	l0 := rs.Lattices[0]
	if l0.Pred != "near_lead" || l0.Arity() != 3 || l0.Doc != "Shortest hop distance from a known-bad hash." {
		t.Fatalf("unexpected l0: %+v", l0)
	}
	if l0.Columns[0] != (LatticeColumn{Name: "host", Op: LatticeKey}) ||
		l0.Columns[1] != (LatticeColumn{Name: "pid", Op: LatticeKey}) ||
		l0.Columns[2] != (LatticeColumn{Name: "hops", Op: LatticeMin}) {
		t.Fatalf("unexpected l0 columns: %+v", l0.Columns)
	}

	// Verify exact round-trip via String() -> ParseStatement.
	for i, l := range rs.Lattices {
		printed := l.String()
		reparsed, err := ParseStatement(printed)
		if err != nil {
			t.Fatalf("reparse lattice %d (%q): %v", i, printed, err)
		}
		got, ok := reparsed.(*LatticeDecl)
		if !ok || got.String() != printed {
			t.Fatalf("round-trip mismatch:\nwant: %q\ngot:  %q", printed, got)
		}
	}
}

func TestParseLatticeErrors(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want string
	}{
		{"unknown directive", `.foo bar(x).`, "unknown directive"},
		{"no lattice col", `.lattice plain(a, b).`, "at least one min(...) or max(...)"},
		{"bad op", `.lattice bad(a, sum(b)).`, "unknown lattice operator"},
		{"builtin name", `.lattice @bad(a, min(b)).`, "cannot start with '@'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseAll(tc.src)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want substring %q", err, tc.want)
			}
		})
	}
}
