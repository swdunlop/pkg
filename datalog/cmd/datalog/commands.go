package main

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	"swdunlop.dev/pkg/datalog"
)

// command represents a meta-command handler.
type command struct {
	name string
	help string
	fn   func(r *repl, args string) error
}

func allCommands() []command {
	return []command{
		{".help", "Show available commands", cmdHelp},
		{".load", "Load Datalog statements from a file: .load <file.dl>", cmdLoad},
		{".reload", "Reload data from the configured -c/-d source", cmdReload},
		{".list", "List all predicates with fact counts", cmdList},
		{".rules", "Show defined rules", cmdRules},
		{".facts", "Dump facts for a predicate: .facts <pred>/<arity>", cmdFacts},
		{".describe", "Describe a predicate: docs, terms, fact counts, and rules that derive/consume it: .describe <pred>", cmdDescribe},
		{".profile", "Toggle per-stratum evaluation stats: .profile [on|off]", cmdProfile},
		{".why", "Explain a derived fact's derivation tree: .why concern(\"ws01\", 87)", cmdWhy},
		{".clear", "Clear rules and/or facts: .clear [rules|facts|all]", cmdClear},
		{".quit", "Exit the REPL", cmdQuit},
		{".exit", "Exit the REPL", cmdQuit},
	}
}

func cmdHelp(r *repl, _ string) error {
	fmt.Fprintln(r.out, "Commands:")
	for _, c := range allCommands() {
		fmt.Fprintf(r.out, "  %-20s %s\n", c.name, c.help)
	}
	fmt.Fprintln(r.out)
	fmt.Fprintln(r.out, "Datalog statements:")
	fmt.Fprintln(r.out, `  parent("tom", "bob").                 Assert a fact`)
	fmt.Fprintln(r.out, "  ancestor(X, Y) :- parent(X, Y).      Define a rule")
	fmt.Fprintln(r.out, `  ancestor("tom", X)?                   Query`)
	fmt.Fprintln(r.out, "  not parent(?, X)                     Negation in rule body")
	fmt.Fprintln(r.out, "  pop(C) :- C = count : person(?, ?).  Aggregate rule")
	return nil
}

func cmdReload(r *repl, _ string) error {
	if r.configPath == "" {
		return fmt.Errorf("no data source configured (use -c flag)")
	}
	if err := r.loadData(); err != nil {
		return err
	}
	fmt.Fprintf(r.out, "Reloaded %s\n", r.configPath)
	return nil
}

func cmdLoad(r *repl, args string) error {
	args = strings.TrimSpace(args)
	if args == "" {
		return fmt.Errorf("usage: .load <file.dl>")
	}
	if err := r.loadFile(args); err != nil {
		return err
	}
	fmt.Fprintf(r.out, "Loaded %s\n", args)
	return nil
}

func cmdList(r *repl, _ string) error {
	type predArity struct {
		pred  string
		arity int
	}
	type predCount struct {
		exact   int64 // >= 0 when exact, -1 when unknown without scanning
		est     int64
		hasEst  bool
	}
	counts := map[predArity]predCount{}
	db, err := r.buildDB()
	if err != nil {
		return err
	}
	cdb, hasCount := db.(datalog.CountedDatabase)
	rem, hasEst := db.(datalog.RowEstimator)
	for pred, arity := range db.Predicates() {
		key := predArity{pred, arity}
		if hasCount {
			n := cdb.FactCount(pred, arity)
			pc := predCount{exact: n}
			if n < 0 && hasEst {
				pc.est, pc.hasEst = rem.EstimateRows(pred, arity)
			}
			counts[key] = pc
			continue
		}
		var n int64
		for _, err := range db.Facts(context.Background(), pred, arity) {
			if err != nil {
				return err
			}
			n++
		}
		counts[key] = predCount{exact: n}
	}
	if len(counts) == 0 {
		fmt.Fprintln(r.out, "No facts in database.")
		return nil
	}
	keys := make([]predArity, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].pred != keys[j].pred {
			return keys[i].pred < keys[j].pred
		}
		return keys[i].arity < keys[j].arity
	})
	for _, k := range keys {
		pc := counts[k]
		if pc.exact >= 0 {
			fmt.Fprintf(r.out, "  %s/%d  (%d facts)\n", k.pred, k.arity, pc.exact)
		} else if pc.hasEst {
			fmt.Fprintf(r.out, "  %s/%d  (~%d rows est.)\n", k.pred, k.arity, pc.est)
		} else {
			fmt.Fprintf(r.out, "  %s/%d  (count unknown)\n", k.pred, k.arity)
		}
	}
	return nil
}

func cmdRules(r *repl, _ string) error {
	if len(r.rules) == 0 && len(r.aggRules) == 0 && len(r.lattices) == 0 {
		fmt.Fprintln(r.out, "No rules defined.")
		return nil
	}
	for _, lat := range r.lattices {
		fmt.Fprintf(r.out, "  %s\n", lat.String())
	}
	for _, rule := range r.rules {
		fmt.Fprintf(r.out, "  %s\n", rule.String())
	}
	for _, ar := range r.aggRules {
		fmt.Fprintf(r.out, "  %s\n", ar.String())
	}
	return nil
}

func cmdFacts(r *repl, args string) error {
	args = strings.TrimSpace(args)
	slash := strings.LastIndex(args, "/")
	if slash < 1 {
		return fmt.Errorf("usage: .facts <pred>/<arity>  (e.g., .facts parent/2)")
	}
	pred := args[:slash]
	var arity int
	if _, err := fmt.Sscanf(args[slash+1:], "%d", &arity); err != nil {
		return fmt.Errorf("usage: .facts <pred>/<arity>  (e.g., .facts parent/2)")
	}
	db, err := r.buildDB()
	if err != nil {
		return err
	}
	count := 0
	for row, err := range db.Facts(context.Background(), pred, arity) {
		if err != nil {
			return err
		}
		fmt.Fprintf(r.out, "  %s(%s)\n", pred, formatTerms(row))
		count++
	}
	if count == 0 {
		fmt.Fprintf(r.out, "No facts for %s/%d.\n", pred, arity)
	}
	return nil
}

// cmdDescribe implements .describe: the REPL frontend for session.describe
// (describe.go), one of three thin frontends over the single
// session-level implementation (the MCP describe tool, mcp.go; the Fact
// Browser's predicate headers, fact_browser.go/view/fact_browser.go), per
// this repo's "one pipeline, N frontends" doctrine. Prints one block per
// arity: declaration use/terms (when known), fact count, and the rules
// that derive or consume this predicate/arity, each with its own doc
// comment if it has one.
func cmdDescribe(r *repl, args string) error {
	args = strings.TrimSpace(args)
	if args == "" {
		return fmt.Errorf("usage: .describe <predicate>")
	}
	result, err := r.describe(args)
	if err != nil {
		return err
	}
	db, _ := r.evaluatedDB()
	rem, hasEst := db.(datalog.RowEstimator)
	for _, a := range result.Arities {
		if a.FactCount >= 0 {
			fmt.Fprintf(r.out, "%s/%d  (%d facts)\n", result.Name, a.Arity, a.FactCount)
		} else if hasEst {
			if est, ok := rem.EstimateRows(result.Name, a.Arity); ok {
				fmt.Fprintf(r.out, "%s/%d  (~%d rows est.)\n", result.Name, a.Arity, est)
			} else {
				fmt.Fprintf(r.out, "%s/%d  (count unknown)\n", result.Name, a.Arity)
			}
		} else {
			fmt.Fprintf(r.out, "%s/%d  (count unknown)\n", result.Name, a.Arity)
		}
		if a.Declaration != nil {
			if a.Declaration.Use != "" {
				fmt.Fprintf(r.out, "  use: %s\n", a.Declaration.Use)
			}
			for i, t := range a.Declaration.Terms {
				if t.Name == "" && t.Use == "" && t.Type == "" {
					continue
				}
				fmt.Fprintf(r.out, "  term %d: %s\n", i, describeTermLine(t))
			}
		}
		if len(a.DerivedBy) > 0 {
			fmt.Fprintln(r.out, "  derived by:")
			for _, ref := range a.DerivedBy {
				printDescribeRuleRef(r, ref)
			}
		}
		if len(a.ConsumedBy) > 0 {
			fmt.Fprintln(r.out, "  consumed by:")
			for _, ref := range a.ConsumedBy {
				printDescribeRuleRef(r, ref)
			}
		}
		fmt.Fprintln(r.out)
	}
	return nil
}

// describeTermLine renders one TermDeclaration for .describe's output:
// name (or "_" for unnamed), type when constrained, and use text when
// present.
func describeTermLine(t datalog.TermDeclaration) string {
	name := t.Name
	if name == "" {
		name = "_"
	}
	line := name
	if t.Type != "" {
		line += " (" + string(t.Type) + ")"
	}
	if t.Use != "" {
		line += ": " + t.Use
	}
	return line
}

// printDescribeRuleRef prints one derivedBy/consumedBy entry, indenting
// its doc comment (if any) beneath the rule text.
func printDescribeRuleRef(r *repl, ref describeRuleRef) {
	fmt.Fprintf(r.out, "    %s\n", ref.RuleText)
	if ref.Doc != "" {
		fmt.Fprintf(r.out, "      %s\n", ref.Doc)
	}
}

func cmdClear(r *repl, args string) error {
	args = strings.TrimSpace(args)
	switch args {
	case "rules":
		r.rules = nil
		r.aggRules = nil
		r.lattices = nil
		r.derivedDB = nil
		r.derivedProv = nil
		r.gen++
		fmt.Fprintln(r.out, "Rules cleared.")
	case "facts":
		r.facts = nil
		r.derivedDB = nil
		r.derivedProv = nil
		r.gen++
		fmt.Fprintln(r.out, "Facts cleared.")
	case "", "all":
		r.facts = nil
		r.rules = nil
		r.aggRules = nil
		r.lattices = nil
		r.derivedDB = nil
		r.derivedProv = nil
		r.gen++
		fmt.Fprintln(r.out, "All facts and rules cleared.")
	default:
		return fmt.Errorf("usage: .clear [rules|facts|all]")
	}
	return nil
}

// cmdWhy implements .why: parse args as one ground fact (reusing the same
// syntax package the rest of the REPL parses statements with, via
// parseFactStatement — see its doc comment for why this is not a
// hand-rolled parser), explain it against the session (computing and
// caching a fixpoint if none is cached yet, exactly like a query would —
// see session.explainTree/explainProvenance), and print the rendered
// derivation tree via seminaive.Derivation.String().
func cmdWhy(r *repl, args string) error {
	args = strings.TrimSpace(args)
	narrative := false
	for _, flag := range []string{"--brief ", "--narrative ", "-n "} {
		if rest, ok := strings.CutPrefix(args, flag); ok {
			narrative = true
			args = strings.TrimSpace(rest)
			break
		}
	}
	if args == "" {
		return fmt.Errorf(`usage: .why [--brief] <fact>  (e.g., .why concern("ws01", 87))`)
	}
	fact, err := parseFactStatement(args)
	if err != nil {
		return err
	}
	d, ok, found, err := r.explainTree(context.Background(), fact)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("this REPL session does not have provenance enabled")
	}
	if !found {
		return fmt.Errorf("%s: no such derived fact in the current evaluation "+
			"(check the predicate/arity and terms, or run a query first)", args)
	}
	if narrative {
		fmt.Fprintln(r.out, d.Narrative())
	} else {
		fmt.Fprintln(r.out, d.String())
	}
	return nil
}

func cmdProfile(r *repl, args string) error {
	switch strings.TrimSpace(args) {
	case "":
		r.profile = !r.profile
	case "on":
		r.profile = true
	case "off":
		r.profile = false
	default:
		return fmt.Errorf("usage: .profile [on|off]")
	}
	if r.profile {
		fmt.Fprintln(r.out, "Profiling on: queries print per-stratum stats.")
	} else {
		fmt.Fprintln(r.out, "Profiling off.")
	}
	return nil
}

func cmdQuit(_ *repl, _ string) error {
	return io.EOF
}
