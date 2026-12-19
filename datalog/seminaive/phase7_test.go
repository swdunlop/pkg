package seminaive_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestStringBuiltinsStripAndConcat(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "entity", Terms: []datalog.Constant{datalog.String(`file:c:\temp\evil.exe`)}})
	_ = b.AddFact(datalog.Fact{Name: "entity", Terms: []datalog.Constant{datalog.String(`svc:updater`)}})
	_ = b.AddFact(datalog.Fact{Name: "raw_path", Terms: []datalog.Constant{datalog.String(`c:\windows\hosts`)}})
	in := b.Build()

	src := `
path_from_entity(P) :- entity(E), @strip_prefix(E, "file:", P).
stem(S) :- path_from_entity(P), @strip_suffix(P, ".exe", S).
entity_from_path(K) :- raw_path(P), @concat("file:", P, K).
ci_hit(E) :- entity(E), @ci_contains(E, "EVIL"), @ci_starts_with(E, "FILE:"), @ci_ends_with(E, ".EXE").
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), in)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	checkSingle := func(pred, want string) {
		t.Helper()
		var got []string
		for row, _ := range out.Facts(context.Background(), pred, 1) {
			got = append(got, string(row[0].(datalog.String)))
		}
		if len(got) != 1 || got[0] != want {
			t.Fatalf("%s = %v, want [%q]", pred, got, want)
		}
	}
	checkSingle("path_from_entity", `c:\temp\evil.exe`)
	checkSingle("stem", `c:\temp\evil`)
	checkSingle("entity_from_path", `file:c:\windows\hosts`)
	checkSingle("ci_hit", `file:c:\temp\evil.exe`)

	// @strip_prefix is strictly non-growing, so recursion with it is allowed and terminates.
	recStrip := `
tail("aaa").
tail(R) :- tail(S), @strip_prefix(S, "a", R).
`
	rs2, err := syntax.ParseAll(recStrip)
	if err != nil {
		t.Fatalf("ParseAll recStrip: %v", err)
	}
	tr2, err := seminaive.New().Compile(rs2)
	if err != nil {
		t.Fatalf("Compile recStrip: %v", err)
	}
	out2, err := tr2.Transform(context.Background(), memory.NewBuilder().Build())
	if err != nil {
		t.Fatalf("Transform recStrip: %v", err)
	}
	count := 0
	for range out2.Facts(context.Background(), "tail", 1) {
		count++
	}
	if count != 4 { // "aaa", "aa", "a", ""
		t.Fatalf("recursive @strip_prefix count = %d, want 4", count)
	}

	// @concat inside a recursive stratum must be rejected at compile time.
	recConcat := `
grow("a").
grow(S2) :- grow(S), @concat(S, "a", S2).
`
	rs3, err := syntax.ParseAll(recConcat)
	if err != nil {
		t.Fatalf("ParseAll recConcat: %v", err)
	}
	if _, err := seminaive.New().Compile(rs3); err == nil || !strings.Contains(err.Error(), "cannot be used in recursive stratum") {
		t.Fatalf("expected recursive @concat compile error, got %v", err)
	}
}

func TestNamedColumnsEndToEndWithDeclarations(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{
		Name: "sec_event",
		Terms: []datalog.Constant{
			datalog.String("ev:1"),
			datalog.String("service_installed"),
			datalog.Integer(7045),
			datalog.String("svc:evil"),
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name: "sec_event",
		Terms: []datalog.Constant{
			datalog.String("ev:2"),
			datalog.String("logon"),
			datalog.Integer(4624),
			datalog.String("user:alice"),
		},
	})
	decls := []datalog.Declaration{
		{
			Name: "sec_event",
			Terms: []datalog.TermDeclaration{
				{Name: "entity_key", Type: datalog.TermString},
				{Name: "kind", Type: datalog.TermString},
				{Name: "event_id", Type: datalog.TermInteger},
				{Name: "object_key", Type: datalog.TermString},
			},
		},
	}
	in := b.Build()

	src := `
%% Service installation detected via named columns.
svc_hit(Svc) :- sec_event(kind: "service_installed", event_id: 7045, object_key: Svc).
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	tr, err := seminaive.New(
		seminaive.WithDeclarations(slices.Values(decls)),
		seminaive.WithProvenance(),
	).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), in)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	var hits []string
	for row, _ := range out.Facts(context.Background(), "svc_hit", 1) {
		hits = append(hits, string(row[0].(datalog.String)))
	}
	if len(hits) != 1 || hits[0] != "svc:evil" {
		t.Fatalf("svc_hit = %v, want [svc:evil]", hits)
	}

	// Verify provenance denoises the synthesized ?0 wildcard back to bare "?".
	prov, _ := seminaive.ProvenanceOf(out)
	d, ok := prov.ExplainTree(datalog.Fact{Name: "svc_hit", Terms: []datalog.Constant{datalog.String("svc:evil")}})
	if !ok {
		t.Fatal("ExplainTree failed")
	}
	if strings.Contains(d.Rule, "?0") {
		t.Fatalf("expected denoised '?' wildcard in Rule, got: %s", d.Rule)
	}
	if !strings.Contains(d.Rule, `sec_event(?, "service_installed", 7045, Svc)`) {
		t.Fatalf("unexpected denoised rule text: %s", d.Rule)
	}
}

func TestProvenanceNarrativeAndLatticeMetadata(t *testing.T) {
	b := memory.NewBuilder()
	_ = b.AddFact(datalog.Fact{Name: "seed", Terms: []datalog.Constant{datalog.String("a")}})
	_ = b.AddFact(datalog.Fact{Name: "edge", Terms: []datalog.Constant{datalog.String("a"), datalog.String("b")}})
	in := b.Build()

	src := `
%% Shortest hop count from initial seed.
.lattice dist(node, min(hops)).

dist(N, 0) :- seed(N).
dist(Dst, H2) :- dist(Src, H1), edge(Src, Dst), H2 is H1 + 1.

%% Entity reached within 2 hops of a seed.
close(N, H) :- dist(N, H), H <= 2.
`
	rs, err := syntax.ParseAll(src)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	out, err := tr.Transform(context.Background(), in)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	prov, _ := seminaive.ProvenanceOf(out)
	tree, ok := prov.ExplainTree(datalog.Fact{
		Name:  "close",
		Terms: []datalog.Constant{datalog.String("b"), datalog.Integer(1)},
	})
	if !ok {
		t.Fatal("ExplainTree(close(b, 1)) failed")
	}

	full := tree.String()
	if !strings.Contains(full, "[lattice min(hops)]") {
		t.Fatalf("expected [lattice min(hops)] badge in String():\n%s", full)
	}
	if !strings.Contains(full, "Shortest hop count from initial seed.") {
		t.Fatalf("expected .lattice Doc in String():\n%s", full)
	}

	narr := tree.Narrative()
	if strings.Contains(narr, "rule: close(") {
		t.Fatalf("expected Narrative() to omit mechanical rule line for documented close rule:\n%s", narr)
	}
	if strings.Contains(narr, "rule: dist(") {
		t.Fatalf("expected Narrative() to omit mechanical rule line when .lattice Doc is present:\n%s", narr)
	}
	if !strings.Contains(narr, "%% Entity reached within 2 hops of a seed.") || !strings.Contains(narr, "[lattice min(hops)]") {
		t.Fatalf("expected Narrative() to retain %% docs and lattice badge:\n%s", narr)
	}
}

func TestUnresolvedIncludeRejectedAtCompile(t *testing.T) {
	rs, err := syntax.ParseAll(`.include "other.dl".`)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}
	if _, err := seminaive.New().Compile(rs); err == nil || !strings.Contains(err.Error(), "unresolved .include") {
		t.Fatalf("expected unresolved .include error, got %v", err)
	}
}
