package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestREPLAndSessionScalarLattice(t *testing.T) {
	var out bytes.Buffer
	r := &repl{
		session: &session{provenanceEnabled: true},
		out:     &out,
	}

	// Verify .lattice directive is recognized as a Datalog directive (not a REPL dot-command).
	if !isDatalogDirective(".lattice dist(node, min(hops)).") {
		t.Fatal("expected isDatalogDirective true for .lattice")
	}
	if !isStatementComplete(".lattice dist(node, min(hops)).") {
		t.Fatal("expected isStatementComplete true for complete .lattice")
	}
	if isStatementComplete(".lattice dist(node,") {
		t.Fatal("expected isStatementComplete false for incomplete .lattice")
	}

	stmts := []string{
		`%% Shortest hop count.`,
	}
	_ = stmts

	for _, s := range []string{
		`.lattice dist(node, min(hops)).`,
		`seed("a").`,
		`edge("a", "b", 1).`,
		`edge("b", "c", 1).`,
		`edge("a", "c", 5).`,
		`edge("c", "a", 1).`,
		`dist(N, 0) :- seed(N).`,
		`dist(Dst, D2) :- dist(Src, D1), edge(Src, Dst, W), D2 is D1 + W.`,
	} {
		if err := r.execStatement(s); err != nil {
			t.Fatalf("execStatement(%q): %v", s, err)
		}
	}

	db, prov, err := r.evaluate(context.Background())
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	r.derivedDB = db
	r.derivedProv = prov

	// Verify Fact Browser header renders min(hops).
	var distDecl *datalog.Declaration
	for d := range db.Declarations() {
		if d.Name == "dist" {
			d := d
			distDecl = &d
		}
	}
	hdr := factHeaderNames(distDecl, 2)
	if len(hdr) != 2 || hdr[0] != "node" || hdr[1] != "min(hops)" {
		t.Fatalf("factHeaderNames = %v, want [node min(hops)]", hdr)
	}

	// Verify .describe surfaces lattice min annotation and exact converged count (3).
	out.Reset()
	if err := cmdDescribe(r, "dist"); err != nil {
		t.Fatalf("cmdDescribe: %v", err)
	}
	descText := out.String()
	if !strings.Contains(descText, "dist/2  (3 facts)") || !strings.Contains(descText, "lattice min") {
		t.Fatalf("unexpected .describe output:\n%s", descText)
	}

	// Verify ruleStore round-trip keeps .lattice in dist_2.dl!
	rs, err := syntax.ParseAll(`%% Shortest hop count.
.lattice dist(node, min(hops)).
dist(N, 0) :- seed(N).
`)
	if err != nil {
		t.Fatal(err)
	}
	groups, order, err := splitRuleset(rs)
	if err != nil {
		t.Fatalf("splitRuleset: %v", err)
	}
	if len(order) != 1 || order[0] != (groupKey{Head: "dist", Arity: 2}) {
		t.Fatalf("unexpected group order: %+v", order)
	}
	if !strings.Contains(groups[order[0]].Text, ".lattice dist(node, min(hops)).") {
		t.Fatalf("group text missing .lattice directive:\n%s", groups[order[0]].Text)
	}
}
