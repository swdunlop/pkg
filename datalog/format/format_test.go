package format_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog/format"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestFormatGolden(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty",
			in:   "",
			want: "",
		},
		{
			name: "whitespace only",
			in:   "   \t\r\n\n  \n",
			want: "",
		},
		{
			name: "comments only",
			in:   "\n\n% header  \r\n% line 2\t\n\n\n% footer\n\n",
			want: "% header\n% line 2\n\n% footer\n",
		},
		{
			name: "short single-atom rule collapses to one line",
			in: `
owns(Owner, Account) :-
    person_own_account(Owner, Account).
`,
			want: "owns(Owner, Account) :- person_own_account(Owner, Account).\n",
		},
		{
			name: "long single-atom rule wraps onto two lines with tab",
			in:   `hash_blindspot(EntityKey, MatchedValue, "over_limit") :- signal(source_table: "files", entity_key: EntityKey, signal_kind: "hash_over_limit", matched_value: MatchedValue).`,
			want: `hash_blindspot(EntityKey, MatchedValue, "over_limit") :-
	signal(source_table: "files", entity_key: EntityKey, signal_kind: "hash_over_limit", matched_value: MatchedValue).
`,
		},
		{
			name: "multi-atom rule expands to one atom per line",
			in:   `ancestor(X,Y):-parent(X,Z),ancestor(Z,Y).`,
			want: "ancestor(X, Y) :-\n\tparent(X, Z),\n\tancestor(Z, Y).\n",
		},
		{
			name: "preserves question mark and underscore anonymous variables",
			in: `
p(X) :- q(X, ?), r(X, _), s(X, ?0).
`,
			want: "p(X) :-\n\tq(X, ?),\n\tr(X, _),\n\ts(X, ?0).\n",
		},
		{
			name: "negation and builtins and comparisons",
			in: `
alert(Host, Path) :-
    process(Host, Path),
    not @starts_with(Path, "c:\\windows\\"),
    not allowlisted(Path),
    Path!="",
    - 5 < 10.
`,
			want: `alert(Host, Path) :-
	process(Host, Path),
	not @starts_with(Path, "c:\\windows\\"),
	not allowlisted(Path),
	Path != "",
	-5 < 10.
`,
		},
		{
			name: "arithmetic expressions preserve parens and unary minus",
			in: `
calc(X, Y, Z, W, U) :-
    base(X),
    Y is (X+1)*2 mod 5,
    Z is -X,
    W is - -5,
    U is - 18446744073709551615.
`,
			want: `calc(X, Y, Z, W, U) :-
	base(X),
	Y is (X + 1) * 2 mod 5,
	Z is -X,
	W is -(-5),
	U is -(18446744073709551615).
`,
		},
		{
			name: "destructuring patterns preserved without desugaring",
			in: `
suspicious(P,Name,H,T):-process(P,{name:Name,"Upper":4,empty:{},}),list(L,[H,2|T]),empty_arr([]).
`,
			want: `suspicious(P, Name, H, T) :-
	process(P, {name: Name, "Upper": 4, empty: {}}),
	list(L, [H, 2 | T]),
	empty_arr([]).
`,
		},
		{
			name: "named arguments",
			in:   `svc(K):-sec_event(kind:"service_installed",event_id:7045,object_key:K).`,
			want: "svc(K) :- sec_event(kind: \"service_installed\", event_id: 7045, object_key: K).\n",
		},
		{
			name: "directives include and lattice",
			in: `
.include   "mitre_ref.dl" .

%% Shortest hop distance.
.lattice  taint_hops( entity , min( hops ) , max( ts ) ) .
`,
			want: `.include "mitre_ref.dl".

%% Shortest hop distance.
.lattice taint_hops(entity, min(hops), max(ts)).
`,
		},
		{
			name: "aggregate rules short medium and multi-atom",
			in: `
cycle_count(N) :-
    N = count : has_cycle(_).

concern(Entity, Total) :- Total = sum(W) : entity_technique_weight(Entity, ?, W).

total_amount(Owner, Total) :- Total = sum(Amt) : owns(Owner, Acct), transfer(Acct, _, Amt).
`,
			want: `cycle_count(N) :- N = count : has_cycle(_).

concern(Entity, Total) :-
	Total = sum(W) : entity_technique_weight(Entity, ?, W).

total_amount(Owner, Total) :-
	Total = sum(Amt) :
		owns(Owner, Acct),
		transfer(Acct, _, Amt).
`,
		},
		{
			name: "queries single and multi-atom and negative sign reset",
			in: `
p(1)? -2 < X?
lateral(Src, Dst, ?), high_volume(Src, ?)?
`,
			want: `p(1)?
-2 < X?
lateral(Src, Dst, ?),
high_volume(Src, ?)?
`,
		},
		{
			name: "fact table column alignment and group breaks",
			in: `
%% Technique catalog
technique("T1105", "Command and Control", "Ingress Tool Transfer", 30).
technique("T1070.004", "Defense Evasion", "Indicator Removal: File Deletion",30).
technique("T1543.003", "Persistence", "Create or Modify System Process: Windows Service",40).

mitigates("M1038", "T1036.003"). % first
mitigates("M1040", "T1105").     % second

port(80). % http
port(443). % https
port(8080). % alt
`,
			want: `%% Technique catalog
technique("T1105",     "Command and Control", "Ingress Tool Transfer",                            30).
technique("T1070.004", "Defense Evasion",     "Indicator Removal: File Deletion",                 30).
technique("T1543.003", "Persistence",         "Create or Modify System Process: Windows Service", 40).

mitigates("M1038", "T1036.003"). % first
mitigates("M1040", "T1105").     % second

port(80).   % http
port(443).  % https
port(8080). % alt
`,
		},
		{
			name: "doc comments attached vs detached and empty and banners",
			in: `
%%%% Section Banner
% plain comment

%%no space doc
%%
%%  indented code
attached(1).

%% detached doc stays detached

other(2).
`,
			want: `%%%% Section Banner
% plain comment

%% no space doc
%%
%%  indented code
attached(1).

%% detached doc stays detached

other(2).
`,
		},
		{
			name: "inline comments inside rules and atoms and patterns",
			in: `
rule(X) :- % rule note
    % before first
    foo(
        X, % arg X
        {
            a: 1, % field a
            b: 2
        }
    ), % after foo
    bar(X). % end note
`,
			want: `rule(X) :- % rule note
	% before first
	foo(
		X, % arg X
		{
			a: 1, % field a
			b: 2
		}
	), % after foo
	bar(X). % end note
`,
		},
		{
			name: "multiple statements on one line split cleanly",
			in:   `a(1). b(2). c(X) :- a(X).`,
			want: "a(1).\nb(2).\nc(X) :- a(X).\n",
		},
		{
			name: "reserved literals true false null and uint64 and floats",
			in:   `f(true,false,null,18446744073709551615,.5,1.5e3,-9223372036854775808).`,
			want: "f(true, false, null, 18446744073709551615, .5, 1.5e3, -9223372036854775808).\n",
		},
		{
			name: "aggregate lookahead fallback to ordinary equality",
			in:   `p(X) :- X = count, q(count).`,
			want: "p(X) :-\n\tX = count,\n\tq(count).\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := format.String(tc.in)
			if err != nil {
				t.Fatalf("format.String error: %v", err)
			}
			if got != tc.want {
				t.Errorf("format mismatch:\n--- got ---\n%s--- want ---\n%s", got, tc.want)
			}
			// Idempotence check.
			got2, err := format.String(got)
			if err != nil {
				t.Fatalf("second format.String error: %v", err)
			}
			if got2 != got {
				t.Errorf("not idempotent:\n--- first ---\n%s--- second ---\n%s", got, got2)
			}
			// Semantic equivalence with syntax.ParseAll.
			assertSemanticEquiv(t, tc.in, got)
		})
	}
}

func TestFormatRejectsInvalidSyntax(t *testing.T) {
	invalid := []string{
		`p(1)`,
		`p("unterminated`,
		`p("bad \q escape").`,
		`p(\x).`,
		`p(!1).`,
		`@(1).`,
		`not p(1).`,
		`p(1) is 2.`,
		`1 < 2.`,
		`p(a: 1).`,
		`@contains(X, "a").`,
		`p({a: 1}).`,
		`p(X) :- not q({a: 1}).`,
		`p(X) :- q({Upper: X}).`,
		`p(X) :- q([A B]).`,
		`p(X) :- q(a: 1, 2).`,
		`p(X) :- q(1, a: 2).`,
		`p(X) :- q(a: 1, a: 2).`,
		`p(X) :- @contains(a: X, b: "y").`,
		`p(X) :- true is 1.`,
		`p(X) :- true = count : q(X).`,
		`p(X) :- N = count(X) : q(X).`,
		`p(- -5).`,
		`p(99999999999999999999999999999).`,
		`.unknown "x".`,
		`.include "".`,
		`.lattice p(a, b).`,
		`.lattice @p(a, min(b)).`,
		`.lattice p(a, avg(b)).`,
	}

	for _, src := range invalid {
		if _, err := format.String(src); err == nil {
			t.Errorf("expected format.String to reject %q, but it succeeded", src)
		}
		if _, err := syntax.ParseAll(src); err == nil {
			t.Errorf("test bug: syntax.ParseAll accepted %q", src)
		}
	}
}

func TestFormatExamplesCorpus(t *testing.T) {
	var files []string
	err := filepath.WalkDir("../examples", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".dl") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking examples: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("expected at least one .dl file under ../examples")
	}

	for _, path := range files {
		t.Run(path, func(t *testing.T) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			formatted, err := format.Source(raw)
			if err != nil {
				t.Fatalf("format.Source(%s): %v", path, err)
			}
			// Idempotence.
			formatted2, err := format.Source(formatted)
			if err != nil {
				t.Fatalf("second format.Source(%s): %v", path, err)
			}
			if string(formatted2) != string(formatted) {
				t.Errorf("%s: formatting is not idempotent", path)
			}
			// No trailing whitespace on any line, LF only.
			if strings.Contains(string(formatted), "\r") {
				t.Errorf("%s: output contains CR", path)
			}
			for i, line := range strings.Split(string(formatted), "\n") {
				if strings.HasSuffix(line, " ") || strings.HasSuffix(line, "\t") {
					t.Errorf("%s line %d: trailing whitespace: %q", path, i+1, line)
				}
			}
			// Semantic equivalence.
			assertSemanticEquiv(t, string(raw), string(formatted))
		})
	}
}

func FuzzFormat(f *testing.F) {
	seeds := []string{
		"",
		"% comment\n",
		"%% doc\np(1, \"a\").\n",
		"a(X, Y) :- b(X, Z), c(Z, Y).\n",
		"r(X) :- s(X, {a: 1, \"B\": [H | T]}), Y is -(X + 1) * 2 mod 3.\n",
		".include \"ref.dl\".\n.lattice d(k, min(v)).\nd(K, 0) :- seed(K).\n",
		"c(K, N) :- N = count : e(K, ?).\ns(K, T) :- T = sum(V) : e(K, V), V > 0.\n",
		"p(1)? -2 < X?\n",
		"p(X) :- q(a: X, b: _), not @ci_contains(X, \"foo\").\n",
		"p(1). %% inline doc\nq(2).\n",
		"p(1)\n% before dot\n.\n",
		"a(X) :- X = count, b(count).\n",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, input string) {
		origRS, origErr := syntax.ParseAll(input)
		out, fmtErr := format.String(input)

		if origErr != nil {
			if fmtErr == nil {
				// If syntax rejected it, format must also reject it.
				t.Fatalf("format accepted input rejected by syntax.ParseAll (%v):\ninput: %q\nout: %q", origErr, input, out)
			}
			return
		}
		if fmtErr != nil {
			t.Fatalf("format rejected valid Datalog accepted by syntax.ParseAll:\nerr: %v\ninput: %q", fmtErr, input)
		}

		// Idempotence.
		out2, err := format.String(out)
		if err != nil {
			t.Fatalf("second format failed: %v\nfirst out:\n%s", err, out)
		}
		if out2 != out {
			t.Fatalf("not idempotent:\ninput: %q\nout1: %q\nout2: %q", input, out, out2)
		}

		// Reparse and verify semantic equivalence.
		fmtRS, err := syntax.ParseAll(out)
		if err != nil {
			t.Fatalf("formatted output failed syntax.ParseAll: %v\ninput: %q\nout: %q", err, input, out)
		}
		compareRulesets(t, input, out, origRS, fmtRS)
	})
}

func assertSemanticEquiv(t *testing.T, orig, formatted string) {
	t.Helper()
	rs1, err := syntax.ParseAll(orig)
	if err != nil {
		t.Fatalf("syntax.ParseAll(orig): %v", err)
	}
	rs2, err := syntax.ParseAll(formatted)
	if err != nil {
		t.Fatalf("syntax.ParseAll(formatted): %v\nformatted:\n%s", err, formatted)
	}
	compareRulesets(t, orig, formatted, rs1, rs2)
}

func normalizeDoc(doc string) string {
	if doc == "" {
		return ""
	}
	lines := strings.Split(doc, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " \t")
	}
	return strings.Join(lines, "\n")
}

// normalizeExprInString compares rules semantically, allowing "- 5" (parsed as
// 0 - 5 in syntax) to match "-5" (parsed as -5) if they only differ in that
// unary-minus literal fold.
func compareRulesets(t *testing.T, orig, formatted string, a, b syntax.Ruleset) {
	t.Helper()
	if len(a.Includes) != len(b.Includes) ||
		len(a.Lattices) != len(b.Lattices) ||
		len(a.Rules) != len(b.Rules) ||
		len(a.AggRules) != len(b.AggRules) ||
		len(a.Queries) != len(b.Queries) {
		t.Fatalf("statement count mismatch:\norig: %q\nfmt:  %q\norig counts: inc=%d lat=%d rule=%d agg=%d q=%d\nfmt  counts: inc=%d lat=%d rule=%d agg=%d q=%d",
			orig, formatted,
			len(a.Includes), len(a.Lattices), len(a.Rules), len(a.AggRules), len(a.Queries),
			len(b.Includes), len(b.Lattices), len(b.Rules), len(b.AggRules), len(b.Queries))
	}
	for i := range a.Includes {
		if a.Includes[i].Path != b.Includes[i].Path || normalizeDoc(a.Includes[i].Doc) != normalizeDoc(b.Includes[i].Doc) {
			t.Fatalf("include[%d] mismatch: %+v vs %+v", i, a.Includes[i], b.Includes[i])
		}
	}
	for i := range a.Lattices {
		la, lb := a.Lattices[i], b.Lattices[i]
		if la.Pred != lb.Pred || !reflect.DeepEqual(la.Columns, lb.Columns) || normalizeDoc(la.Doc) != normalizeDoc(lb.Doc) {
			t.Fatalf("lattice[%d] mismatch: %+v vs %+v", i, la, lb)
		}
	}
	for i := range a.Rules {
		ra, rb := a.Rules[i], b.Rules[i]
		if normalizeDoc(ra.Doc) != normalizeDoc(rb.Doc) {
			t.Fatalf("rule[%d] doc mismatch: %q vs %q\norig: %q\nfmt:  %q", i, ra.Doc, rb.Doc, orig, formatted)
		}
		ra.Doc, rb.Doc = "", ""
		if ra.Head.String() != rb.Head.String() || len(ra.Body) != len(rb.Body) {
			t.Fatalf("rule[%d] shape mismatch:\norig: %s\nfmt:  %s", i, ra.String(), rb.String())
		}
	}
	for i := range a.AggRules {
		aa, ab := a.AggRules[i], b.AggRules[i]
		if normalizeDoc(aa.Doc) != normalizeDoc(ab.Doc) {
			t.Fatalf("agg[%d] doc mismatch: %q vs %q", i, aa.Doc, ab.Doc)
		}
		if aa.Head.String() != ab.Head.String() || aa.ResultVar != ab.ResultVar || aa.Kind != ab.Kind || len(aa.Body) != len(ab.Body) {
			t.Fatalf("agg[%d] shape mismatch:\norig: %s\nfmt:  %s", i, aa.String(), ab.String())
		}
	}
	for i := range a.Queries {
		qa, qb := a.Queries[i], b.Queries[i]
		if normalizeDoc(qa.Doc) != normalizeDoc(qb.Doc) {
			t.Fatalf("query[%d] doc mismatch: %q vs %q", i, qa.Doc, qb.Doc)
		}
		if len(qa.Body) != len(qb.Body) {
			t.Fatalf("query[%d] body len mismatch:\norig: %s\nfmt:  %s", i, qa.String(), qb.String())
		}
	}
}
