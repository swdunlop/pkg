package seminaive

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

// QueryResult holds the projected tuples of a [syntax.Query] evaluated by
// [Engine.Query], along with optional derivation provenance when the Engine
// was created with [WithProvenance].
//
// Lifecycle: when provenance is enabled and the input database implements
// [datalog.PushdownDatabase] or [ExplainableDatabase] (directly or inside
// [*datalog.Federated]), QueryResult retains a non-owning reference to that
// input database (through Provenance) to verify base EDB facts and expand
// remote derivations on demand. QueryResult never closes input; callers must
// keep the input database open until all ExplainRow / Provenance calls have
// finished.
type QueryResult struct {
	// Vars lists the projected variable names in the order they first appear in
	// positive atoms of the query body, excluding anonymous variables (? / ?N)
	// and underscore-prefixed variables (_ / _Name). Empty for ground/boolean
	// queries, which yield a single empty row when satisfied and zero rows
	// otherwise.
	Vars []string

	// Rows holds the distinct matching tuples, aligned positionally with Vars.
	Rows [][]datalog.Constant

	// Provenance holds the evaluation's derivation snapshot when the Engine
	// was configured with [WithProvenance], or nil otherwise.
	Provenance *Provenance

	queryPred string
	queryText string
	isBoolean bool
}

// ExplainRow returns the full derivation tree explaining why row matched the
// query. It returns (Derivation{}, false, nil) if provenance was not enabled on
// the Engine or if row is not among the query's matched rows.
//
// The returned root Derivation has Rule set to the query text, RuleIndex set to
// -1, Detail holding the query's grounded constraints/builtins/negations, and
// Body holding the recursive derivations of each positive relational atom in
// the query body (whose own RuleIndex values index the caller's original
// syntax.Ruleset).
func (qr *QueryResult) ExplainRow(ctx context.Context, row []datalog.Constant, opts ...TreeOption) (Derivation, bool, error) {
	if qr == nil || qr.Provenance == nil {
		return Derivation{}, false, nil
	}
	var fact datalog.Fact
	if qr.isBoolean {
		if len(row) != 0 {
			return Derivation{}, false, fmt.Errorf("seminaive: ExplainRow got %d terms for a boolean query with 0 projected variables", len(row))
		}
		fact = datalog.Fact{Name: qr.queryPred, Terms: []datalog.Constant{datalog.Bool(true)}}
	} else {
		if len(row) != len(qr.Vars) {
			return Derivation{}, false, fmt.Errorf("seminaive: ExplainRow got %d terms, query has %d projected variables", len(row), len(qr.Vars))
		}
		fact = datalog.Fact{Name: qr.queryPred, Terms: row}
	}

	d, ok, err := qr.Provenance.ExplainTreeContext(ctx, fact, opts...)
	if err != nil || !ok {
		return Derivation{}, ok, err
	}
	d.Rule = qr.queryText
	d.RuleIndex = -1
	d.RuleSource = ""
	d.RuleLine = 0
	return d, true, nil
}

// Query evaluates a [syntax.Query] against ruleset and input, slicing ruleset
// down to only the rules, aggregates, facts, and lattices transitively needed
// by the query.
//
// Projected variables are taken in the order they first appear across positive
// atoms in query.Body, excluding anonymous variables (? / ?N) and
// underscore-prefixed variables (_ / _Name) and variables appearing only in
// negated atoms.
//
// If the Engine has no explicit declarations registered via [WithDeclarations]
// and input is non-nil, Query automatically uses input.Declarations() to
// resolve named-argument atoms in ruleset and query.
//
// When [WithProvenance] is enabled on the Engine, the returned [QueryResult]
// supports [QueryResult.ExplainRow] to inspect the full derivation tree of any
// matching row.
func (e *Engine) Query(ctx context.Context, ruleset syntax.Ruleset, query syntax.Query, input datalog.Database) (*QueryResult, error) {
	if len(query.Body) == 0 {
		return nil, fmt.Errorf("seminaive: empty query body")
	}
	if len(ruleset.Includes) > 0 {
		return nil, fmt.Errorf("unresolved .include directive %q: load multi-file rulesets with syntax.LoadFile or syntax.LoadFS before Query", ruleset.Includes[0].Path)
	}
	if input == nil {
		input = datalog.Empty{}
	}

	// Copy the Engine so we can set query-specific goals and fallback decls
	// without mutating the caller's Engine.
	eng := *e
	if eng.decls.Len() == 0 {
		eng.decls = datalog.NewDeclarationSet(input.Declarations())
	}

	// Extract projected variable order from the original query before
	// ResolveNamedArgs reorders NamedArgs into positional column order.
	vars := extractQueryProjectedVars(query.Body)
	queryText := query.String()

	// Resolve named arguments across ruleset and query together so .lattice
	// column schemas in ruleset are also available to the query.
	rsWithQuery := syntax.Ruleset{
		Rules:    ruleset.Rules,
		AggRules: ruleset.AggRules,
		Lattices: ruleset.Lattices,
		Queries:  []syntax.Query{query},
	}
	resolved, err := syntax.ResolveNamedArgs(rsWithQuery, eng.decls)
	if err != nil {
		return nil, err
	}
	resolvedQuery := resolved.Queries[0]

	// Pick a synthetic head predicate name that does not collide with anything
	// in the ruleset, declarations, or input database.
	queryPred := freshQueryPredicate(resolved, eng.decls, input)
	isBoolean := len(vars) == 0
	var headTerms []datalog.Term
	if isBoolean {
		headTerms = []datalog.Term{datalog.Bool(true)}
	} else {
		headTerms = make([]datalog.Term, len(vars))
		for i, v := range vars {
			headTerms[i] = datalog.Variable(v)
		}
	}

	synthRule := syntax.Rule{
		Head: syntax.Atom{Pred: queryPred, Terms: headTerms},
		Body: resolvedQuery.Body,
	}

	combined := syntax.Ruleset{
		Rules:    append(slices.Clone(resolved.Rules), synthRule),
		AggRules: resolved.AggRules,
		Lattices: resolved.Lattices,
	}

	// Slice to only the transitive dependencies of the synthetic query head.
	eng.goals = []datalog.PredArity{{Name: queryPred, Arity: len(headTerms)}}
	tr, err := eng.Compile(combined)
	if err != nil {
		return nil, err
	}

	out, err := tr.Transform(ctx, input)
	if err != nil {
		return nil, err
	}

	// Collect matching rows from the derived synthetic predicate.
	wildcards := make([]datalog.Term, len(headTerms))
	for i := range wildcards {
		wildcards[i] = datalog.Variable(fmt.Sprintf("?%d", i))
	}

	var rows [][]datalog.Constant
	for tuple, qerr := range out.Query(ctx, queryPred, wildcards...) {
		if qerr != nil {
			return nil, qerr
		}
		if isBoolean {
			rows = [][]datalog.Constant{{}}
			break
		}
		rows = append(rows, slices.Clone(tuple))
	}

	prov, _ := ProvenanceOf(out)
	return &QueryResult{
		Vars:       vars,
		Rows:       rows,
		Provenance: prov,
		queryPred:  queryPred,
		queryText:  queryText,
		isBoolean:  isBoolean,
	}, nil
}

// extractQueryProjectedVars collects distinct non-anonymous, non-underscore
// variable names in first-seen order across positive atoms of body.
func extractQueryProjectedVars(body []syntax.Atom) []string {
	seen := make(map[string]bool)
	var vars []string
	addTerm := func(t datalog.Term) {
		v, ok := t.(datalog.Variable)
		if !ok {
			return
		}
		name := string(v)
		if name == "" || strings.HasPrefix(name, "?") || strings.HasPrefix(name, "_") {
			return
		}
		if !seen[name] {
			seen[name] = true
			vars = append(vars, name)
		}
	}
	for _, a := range body {
		if a.Negated {
			continue
		}
		if len(a.NamedArgs) > 0 {
			for _, na := range a.NamedArgs {
				addTerm(na.Term)
			}
			continue
		}
		for _, t := range a.Terms {
			addTerm(t)
		}
	}
	return vars
}

func freshQueryPredicate(rs syntax.Ruleset, decls datalog.DeclarationSet, input datalog.Database) string {
	used := make(map[string]bool)
	for _, r := range rs.Rules {
		used[r.Head.Pred] = true
		for _, a := range r.Body {
			used[a.Pred] = true
		}
	}
	for _, ar := range rs.AggRules {
		used[ar.Head.Pred] = true
		for _, a := range ar.Body {
			used[a.Pred] = true
		}
	}
	for _, l := range rs.Lattices {
		used[l.Pred] = true
	}
	for _, q := range rs.Queries {
		for _, a := range q.Body {
			used[a.Pred] = true
		}
	}
	for d := range decls.All() {
		used[d.Name] = true
	}
	if input != nil {
		for pred := range input.Predicates() {
			used[pred] = true
		}
	}
	if !used["_query"] {
		return "_query"
	}
	for i := 1; ; i++ {
		cand := fmt.Sprintf("_query_%d", i)
		if !used[cand] {
			return cand
		}
	}
}
