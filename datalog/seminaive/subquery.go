package seminaive

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	"swdunlop.dev/pkg/datalog/syntax"
)

// Subquery describes a conjunctive sub-query whose relational predicates all
// share one remote Locality, optionally seeded with semi-join bindings from
// local atoms.
//
// Subquery marshals and unmarshals as JSON (rendering Query as canonical
// Datalog text and SeedTuples via datalog.ParseJSON) for direct HTTP/RPC
// transport between Datalog servers.
type Subquery struct {
	// Query is the conjunctive Datalog query to evaluate remotely.
	Query syntax.Query

	// Vars names the output variables in result-tuple order. Empty for a
	// boolean/ground sub-query (which yields one empty tuple when satisfied).
	Vars []string

	// SeedVars and SeedTuples carry local semi-join bindings for variables
	// shared between this remote conjunction and already-evaluated local atoms.
	// Each tuple in SeedTuples has length len(SeedVars).
	SeedVars   []string
	SeedTuples [][]datalog.Constant
}

// MarshalJSON encodes sq as JSON with canonical Datalog query text.
// An explicit empty SeedTuples slice (or non-empty SeedVars with zero tuples)
// is always emitted as "seed_tuples":[] so unsatisfiable semi-join seeds
// survive JSON round-trips intact.
func (sq Subquery) MarshalJSON() ([]byte, error) {
	var seedTuples *[][]datalog.Constant
	if sq.SeedTuples != nil {
		st := sq.SeedTuples
		seedTuples = &st
	} else if len(sq.SeedVars) > 0 {
		empty := [][]datalog.Constant{}
		seedTuples = &empty
	}
	wire := struct {
		Query      string                `json:"query"`
		Vars       []string              `json:"vars,omitempty"`
		SeedVars   []string              `json:"seed_vars,omitempty"`
		SeedTuples *[][]datalog.Constant `json:"seed_tuples,omitempty"`
	}{
		Query:      sq.Query.String(),
		Vars:       sq.Vars,
		SeedVars:   sq.SeedVars,
		SeedTuples: seedTuples,
	}
	return json.Marshal(wire)
}

// UnmarshalJSON decodes a JSON-encoded Subquery, parsing the Datalog query,
// converting SeedTuples via [datalog.ParseJSON], and validating all variable
// names, arity caps, and tuple shapes.
func (sq *Subquery) UnmarshalJSON(data []byte) error {
	var raw struct {
		Query      string              `json:"query"`
		Vars       []string            `json:"vars,omitempty"`
		SeedVars   []string            `json:"seed_vars,omitempty"`
		SeedTuples [][]json.RawMessage `json:"seed_tuples,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	stmt, err := syntax.ParseStatement(raw.Query)
	if err != nil {
		return fmt.Errorf("subquery: parse query %q: %w", raw.Query, err)
	}
	q, ok := stmt.(*syntax.Query)
	if !ok {
		return fmt.Errorf("subquery: expected query statement ending in '?', got %T", stmt)
	}
	var seedTuples [][]datalog.Constant
	if raw.SeedTuples != nil {
		seedTuples = make([][]datalog.Constant, len(raw.SeedTuples))
		for i, row := range raw.SeedTuples {
			if len(row) != len(raw.SeedVars) {
				return fmt.Errorf("subquery: seed tuple %d has %d values, expected %d for seed_vars %v",
					i, len(row), len(raw.SeedVars), raw.SeedVars)
			}
			t := make([]datalog.Constant, len(row))
			for j, elem := range row {
				c, err := datalog.ParseJSON(elem)
				if err != nil {
					return fmt.Errorf("subquery: seed tuple %d col %d: %w", i, j, err)
				}
				t[j] = c
			}
			seedTuples[i] = t
		}
	}
	cand := Subquery{
		Query:      *q,
		Vars:       raw.Vars,
		SeedVars:   raw.SeedVars,
		SeedTuples: seedTuples,
	}
	if err := validateSubquery(cand); err != nil {
		return err
	}
	*sq = cand
	return nil
}

func validateSubqueryVar(name string) error {
	if name == "" {
		return fmt.Errorf("subquery: empty variable name")
	}
	if strings.HasPrefix(name, "?") || name == "_" {
		return fmt.Errorf("subquery: invalid variable name %q: anonymous variables are not allowed", name)
	}
	switch name {
	case "true", "false", "null", "not", "is":
		return fmt.Errorf("subquery: invalid variable name %q: reserved keyword", name)
	}
	for i, r := range name {
		if i == 0 {
			if !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '_') {
				return fmt.Errorf("subquery: invalid variable name %q", name)
			}
		} else {
			if !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_') {
				return fmt.Errorf("subquery: invalid variable name %q", name)
			}
		}
	}
	return nil
}

func validateSubquery(sq Subquery) error {
	if len(sq.Query.Body) == 0 {
		return fmt.Errorf("seminaive: empty subquery body")
	}
	if len(sq.Vars) > interned.MaxFactArity {
		return fmt.Errorf("subquery: %d projected vars exceeds maximum arity %d", len(sq.Vars), interned.MaxFactArity)
	}
	if len(sq.SeedVars) > interned.MaxFactArity {
		return fmt.Errorf("subquery: %d seed vars exceeds maximum arity %d", len(sq.SeedVars), interned.MaxFactArity)
	}
	for _, v := range sq.Vars {
		if err := validateSubqueryVar(v); err != nil {
			return err
		}
	}
	seenSeed := make(map[string]bool, len(sq.SeedVars))
	for _, v := range sq.SeedVars {
		if err := validateSubqueryVar(v); err != nil {
			return err
		}
		if seenSeed[v] {
			return fmt.Errorf("subquery: duplicate seed variable %q", v)
		}
		seenSeed[v] = true
	}
	if len(sq.SeedVars) == 0 && len(sq.SeedTuples) > 0 {
		return fmt.Errorf("subquery: seed_tuples provided with empty seed_vars")
	}
	for i, tup := range sq.SeedTuples {
		if len(tup) != len(sq.SeedVars) {
			return fmt.Errorf("subquery: seed tuple %d has %d terms, expected %d", i, len(tup), len(sq.SeedVars))
		}
		for j, c := range tup {
			if c == nil {
				return fmt.Errorf("subquery: seed tuple %d col %d is nil", i, j)
			}
		}
	}
	return nil
}

// SubqueryDatabase is an optional interface implemented by remote backends
// (such as another Datalog server over HTTP) that can evaluate multi-atom
// conjunctions remotely.
//
// When provenance is disabled (no [WithProvenance]), the semi-naive evaluator
// groups 2+ positive atoms sharing the same non-empty Locality (plus their
// self-contained constraints and same-locality negations) into a single
// QuerySubquery call instead of fetching each predicate separately.
// When provenance is enabled, the evaluator falls back to single-predicate
// pushdown (with [ExplainableDatabase] if implemented) so every intermediate
// fact remains visible in derivation trees.
type SubqueryDatabase interface {
	datalog.PushdownDatabase

	// Locality returns a non-empty backend identity grouping predicates that
	// live on the same remote engine (e.g. a server URL or cluster name).
	// Return "" for predicates that cannot be grouped remotely.
	Locality(pred string, arity int) string

	// QuerySubquery evaluates sq remotely and streams tuples aligned with
	// sq.Vars. ctx carries caller deadlines, cancellation, and application
	// metadata (OTEL spans, auth tokens, tenant headers).
	QuerySubquery(ctx context.Context, sq Subquery) iter.Seq2[[]datalog.Constant, error]
}

// QuerySeeded evaluates a [Subquery] (including any semi-join SeedVars and
// SeedTuples) against ruleset and input, projecting the exact sq.Vars in order
// and slicing ruleset down to only the transitive dependencies of sq.Query.
//
// Remote Datalog HTTP servers can use QuerySeeded directly to serve
// [SubqueryDatabase.QuerySubquery] requests.
func (e *Engine) QuerySeeded(ctx context.Context, ruleset syntax.Ruleset, sq Subquery, input datalog.Database) (*QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateSubquery(sq); err != nil {
		return nil, err
	}
	if len(ruleset.Includes) > 0 {
		return nil, fmt.Errorf("unresolved .include directive %q: load multi-file rulesets with syntax.LoadFile or syntax.LoadFS before QuerySeeded", ruleset.Includes[0].Path)
	}
	if input == nil {
		input = datalog.Empty{}
	}

	// Empty seed set guarantees zero results without touching input.
	if len(sq.SeedVars) > 0 && len(sq.SeedTuples) == 0 {
		return &QueryResult{
			Vars:      slices.Clone(sq.Vars),
			queryText: sq.Query.String(),
			isBoolean: len(sq.Vars) == 0,
		}, nil
	}

	eng := *e
	if eng.decls.Len() == 0 {
		eng.decls = datalog.NewDeclarationSet(input.Declarations())
	}

	rsWithQuery := syntax.Ruleset{
		Rules:    ruleset.Rules,
		AggRules: ruleset.AggRules,
		Lattices: ruleset.Lattices,
		Queries:  []syntax.Query{sq.Query},
	}
	resolved, err := syntax.ResolveNamedArgs(rsWithQuery, eng.decls)
	if err != nil {
		return nil, err
	}
	resolvedBody := slices.Clone(resolved.Queries[0].Body)
	rules := slices.Clone(resolved.Rules)

	// Inject SeedVars/SeedTuples as a fresh inline seed relation joined into the body.
	if len(sq.SeedVars) > 0 {
		seedPred := freshHelperPredicate(resolved, eng.decls, input, "_seed")
		seedAtomTerms := make([]datalog.Term, len(sq.SeedVars))
		for i, v := range sq.SeedVars {
			seedAtomTerms[i] = datalog.Variable(v)
		}
		resolvedBody = append([]syntax.Atom{{Pred: seedPred, Terms: seedAtomTerms}}, resolvedBody...)
		for _, tup := range sq.SeedTuples {
			terms := make([]datalog.Term, len(tup))
			for j, c := range tup {
				terms[j] = c
			}
			rules = append(rules, syntax.Rule{
				Head: syntax.Atom{Pred: seedPred, Terms: terms},
			})
		}
	}

	queryPred := freshHelperPredicate(syntax.Ruleset{
		Rules:    rules,
		AggRules: resolved.AggRules,
		Lattices: resolved.Lattices,
		Queries:  resolved.Queries,
	}, eng.decls, input, "_query")

	vars := slices.Clone(sq.Vars)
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
		Body: resolvedBody,
	}
	combined := syntax.Ruleset{
		Rules:    append(rules, synthRule),
		AggRules: resolved.AggRules,
		Lattices: resolved.Lattices,
	}

	eng.goals = []datalog.PredArity{{Name: queryPred, Arity: len(headTerms)}}
	tr, err := eng.Compile(combined)
	if err != nil {
		return nil, err
	}

	out, err := tr.Transform(ctx, input)
	if err != nil {
		return nil, err
	}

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
		queryText:  sq.Query.String(),
		isBoolean:  isBoolean,
	}, nil
}

// QueryPushdown evaluates a [datalog.PushdownQuery] against ruleset and input,
// streaming matching tuples for (q.Predicate, q.Arity).
//
// When (q.Predicate, q.Arity) is not derived by any rule, aggregate, or lattice
// in ruleset, QueryPushdown delegates directly to [datalog.QueryPushdown] on
// input without compiling or running semi-naive evaluation. Otherwise, it
// slices ruleset to the transitive dependencies of (q.Predicate, q.Arity),
// evaluates via Transform, and filters/streams matching tuples.
//
// Remote Datalog HTTP servers can use QueryPushdown directly to serve
// [datalog.PushdownDatabase.QueryPushdown] requests.
func (e *Engine) QueryPushdown(ctx context.Context, ruleset syntax.Ruleset, q datalog.PushdownQuery, input datalog.Database) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if q.Predicate == "" {
			yield(nil, fmt.Errorf("seminaive: empty pushdown predicate"))
			return
		}
		if q.Arity < 0 || q.Arity > interned.MaxFactArity {
			yield(nil, fmt.Errorf("seminaive: pushdown %s arity %d out of range [0, %d]", q.Predicate, q.Arity, interned.MaxFactArity))
			return
		}
		if len(q.Projected) > 0 && len(q.Projected) != q.Arity {
			yield(nil, fmt.Errorf("seminaive: pushdown %s/%d projected length %d does not match arity", q.Predicate, q.Arity, len(q.Projected)))
			return
		}
		for _, bt := range q.Bound {
			if bt.Position < 0 || bt.Position >= q.Arity {
				yield(nil, fmt.Errorf("seminaive: pushdown %s/%d bound position %d out of range", q.Predicate, q.Arity, bt.Position))
				return
			}
			if len(bt.Values) == 0 {
				return
			}
		}
		for _, bts := range q.BoundTuples {
			if len(bts.Positions) == 0 {
				yield(nil, fmt.Errorf("seminaive: pushdown %s/%d empty bound_tuples positions", q.Predicate, q.Arity))
				return
			}
			for _, pos := range bts.Positions {
				if pos < 0 || pos >= q.Arity {
					yield(nil, fmt.Errorf("seminaive: pushdown %s/%d bound_tuples position %d out of range", q.Predicate, q.Arity, pos))
					return
				}
			}
			if len(bts.Tuples) == 0 {
				return
			}
		}
		for _, rt := range q.Ranges {
			if rt.Position < 0 || rt.Position >= q.Arity {
				yield(nil, fmt.Errorf("seminaive: pushdown %s/%d range position %d out of range", q.Predicate, q.Arity, rt.Position))
				return
			}
		}
		if len(ruleset.Includes) > 0 {
			yield(nil, fmt.Errorf("unresolved .include directive %q: load multi-file rulesets with syntax.LoadFile or syntax.LoadFS before QueryPushdown", ruleset.Includes[0].Path))
			return
		}
		if input == nil {
			input = datalog.Empty{}
		}

		// Determine whether q.Predicate is derived by any rule, aggregate, or lattice.
		isDerived := false
		for _, r := range ruleset.Rules {
			if r.Head.Pred == q.Predicate && (len(r.Head.NamedArgs) > 0 || len(r.Head.Terms) == q.Arity) {
				isDerived = true
				break
			}
		}
		if !isDerived {
			for _, ar := range ruleset.AggRules {
				if ar.Head.Pred == q.Predicate && (len(ar.Head.NamedArgs) > 0 || len(ar.Head.Terms) == q.Arity) {
					isDerived = true
					break
				}
			}
		}
		if !isDerived {
			for _, l := range ruleset.Lattices {
				if l.Pred == q.Predicate && l.Arity() == q.Arity {
					isDerived = true
					break
				}
			}
		}

		if !isDerived {
			for row, err := range datalog.QueryPushdown(ctx, input, q) {
				if !yield(row, err) {
					return
				}
			}
			return
		}

		eng := *e
		if eng.decls.Len() == 0 {
			eng.decls = datalog.NewDeclarationSet(input.Declarations())
		}
		eng.goals = []datalog.PredArity{{Name: q.Predicate, Arity: q.Arity}}
		tr, err := eng.Compile(ruleset)
		if err != nil {
			yield(nil, err)
			return
		}
		out, err := tr.Transform(ctx, input)
		if err != nil {
			yield(nil, err)
			return
		}
		for row, err := range datalog.QueryPushdown(ctx, out, q) {
			if !yield(row, err) {
				return
			}
		}
	}
}

func freshHelperPredicate(rs syntax.Ruleset, decls datalog.DeclarationSet, input datalog.Database, base string) string {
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
	if !used[base] {
		return base
	}
	for i := 1; ; i++ {
		cand := fmt.Sprintf("%s_%d", base, i)
		if !used[cand] {
			return cand
		}
	}
}

// subqueryOwner resolves the single SubqueryDatabase and non-empty Locality
// owning (pred, arity), recursing through nested *datalog.Federated routers
// and *layeredDatabase wrappers (for pure EDB predicates only).
func subqueryOwner(db datalog.Database, pred string, arity int) (SubqueryDatabase, string) {
	if db == nil {
		return nil, ""
	}
	if sdb, ok := db.(SubqueryDatabase); ok {
		if loc := sdb.Locality(pred, arity); loc != "" {
			return sdb, loc
		}
		return nil, ""
	}
	if fed, ok := db.(*datalog.Federated); ok {
		owners := fed.BackendsFor(pred, arity)
		if len(owners) != 1 {
			return nil, ""
		}
		return subqueryOwner(owners[0], pred, arity)
	}
	if ld, ok := db.(*layeredDatabase); ok {
		pa := datalog.PredArity{Name: pred, Arity: arity}
		if ld.pureEDB[pa] {
			return subqueryOwner(ld.edb, pred, arity)
		}
		return nil, ""
	}
	return nil, ""
}

func hasSubqueryBackend(db datalog.Database) bool {
	if db == nil {
		return false
	}
	if _, ok := db.(SubqueryDatabase); ok {
		return true
	}
	if fed, ok := db.(*datalog.Federated); ok {
		for _, b := range fed.Backends() {
			if hasSubqueryBackend(b) {
				return true
			}
		}
	}
	if ld, ok := db.(*layeredDatabase); ok {
		return hasSubqueryBackend(ld.edb)
	}
	return false
}

func sameSubqueryBackend(a, b SubqueryDatabase) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ra, rb := reflect.ValueOf(a), reflect.ValueOf(b)
	if ra.Type() != rb.Type() {
		return false
	}
	if ra.Type().Comparable() {
		return a == b
	}
	return false
}

// rewriteStratumSubqueries inspects non-recursive rules in s for multi-atom
// conjunctions belonging to the same SubqueryDatabase Locality, evaluates each
// remote conjunction in a single QuerySubquery call (seeded by any already-
// satisfiable local anchors), materializes the result as a synthetic internal
// predicate in existing, and returns a rewritten stratum copy whose rule bodies
// reference those synthetic predicates instead of the individual remote atoms.
//
// Disabled when provenance is enabled so intermediate body facts stay intact.
func (t *transformer) rewriteStratumSubqueries(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) (stratum, error) {
	if err := ctx.Err(); err != nil {
		return s, err
	}
	if t.provenance || ps == nil || !hasSubqueryBackend(ps.pdb) || len(s.rules) == 0 {
		return s, nil
	}

	// Skip recursive strata (where a body atom references a head in this stratum).
	headSet := make(map[datalog.PredArity]bool, len(s.rules))
	for _, r := range s.rules {
		headSet[datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}] = true
	}
	for _, r := range s.rules {
		for _, a := range r.Body {
			if !a.Negated && headSet[datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}] {
				return s, nil
			}
		}
	}

	out := s
	rulesCopy := slices.Clone(s.rules)
	anyRewritten := false

	for ri, r := range rulesCopy {
		if err := ctx.Err(); err != nil {
			return s, err
		}
		rewritten, changed, err := t.collapseRuleSubqueries(ctx, ps, r, dict, existing)
		if err != nil {
			return s, err
		}
		if changed {
			rulesCopy[ri] = rewritten
			anyRewritten = true
		}
	}
	if !anyRewritten {
		return s, nil
	}
	out.rules = rulesCopy
	return out, nil
}

func countRuleVarOccurrences(r syntax.Rule) map[string]int {
	counts := make(map[string]int)
	countTerms := func(terms []datalog.Term) {
		for _, term := range terms {
			if v, ok := term.(datalog.Variable); ok {
				counts[string(v)]++
			}
		}
	}
	var countExpr func(e syntax.Expr)
	countExpr = func(e syntax.Expr) {
		switch ex := e.(type) {
		case syntax.TermExpr:
			countTerms([]datalog.Term{ex.Term})
		case syntax.BinExpr:
			countExpr(ex.Left)
			countExpr(ex.Right)
		}
	}
	countTerms(r.Head.Terms)
	for _, a := range r.Body {
		countTerms(a.Terms)
		if a.Expr != nil {
			countExpr(a.Expr)
		}
	}
	return counts
}

func isSingleAnonVar(name string, varCounts map[string]int) bool {
	return isAnonymousVar(name) && varCounts[name] <= 1
}

func constantRoundTripsInQuery(c datalog.Constant) bool {
	switch v := c.(type) {
	case datalog.String, datalog.Integer, datalog.Uint, datalog.Bool, datalog.Null:
		return true
	case datalog.Float:
		f := float64(v)
		return !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		// datalog.ID and *datalog.Composite lack Datalog literal syntax.
		return false
	}
}

func atomRoundTripsInQuery(a syntax.Atom) bool {
	for _, t := range a.Terms {
		if c, ok := t.(datalog.Constant); ok && !constantRoundTripsInQuery(c) {
			return false
		}
	}
	var checkExpr func(e syntax.Expr) bool
	checkExpr = func(e syntax.Expr) bool {
		switch ex := e.(type) {
		case syntax.TermExpr:
			if c, ok := ex.Term.(datalog.Constant); ok {
				return constantRoundTripsInQuery(c)
			}
			return true
		case syntax.BinExpr:
			return checkExpr(ex.Left) && checkExpr(ex.Right)
		default:
			return true
		}
	}
	if a.Expr != nil && !checkExpr(a.Expr) {
		return false
	}
	return true
}

func renameAtomVars(a syntax.Atom, rename map[string]string) syntax.Atom {
	if len(rename) == 0 {
		return a
	}
	out := a
	if len(a.Terms) > 0 {
		out.Terms = make([]datalog.Term, len(a.Terms))
		for i, term := range a.Terms {
			if v, ok := term.(datalog.Variable); ok {
				if nv, hit := rename[string(v)]; hit {
					out.Terms[i] = datalog.Variable(nv)
					continue
				}
			}
			out.Terms[i] = term
		}
	}
	if a.Expr != nil {
		var rewriteExpr func(e syntax.Expr) syntax.Expr
		rewriteExpr = func(e syntax.Expr) syntax.Expr {
			switch ex := e.(type) {
			case syntax.TermExpr:
				if v, ok := ex.Term.(datalog.Variable); ok {
					if nv, hit := rename[string(v)]; hit {
						return syntax.TermExpr{Term: datalog.Variable(nv)}
					}
				}
				return ex
			case syntax.BinExpr:
				return syntax.BinExpr{
					Op:    ex.Op,
					Left:  rewriteExpr(ex.Left),
					Right: rewriteExpr(ex.Right),
				}
			default:
				return e
			}
		}
		out.Expr = rewriteExpr(a.Expr)
	}
	return out
}

func allocSubqPred(ps *pushdownState) string {
	for {
		cand := fmt.Sprintf("_subq_%d", ps.nextSubqID)
		ps.nextSubqID++
		if !ps.usedPredNames[cand] {
			ps.usedPredNames[cand] = true
			return cand
		}
	}
}

// materializeReadyLocalAnchors best-effort materializes every local EDB
// predicate in localRule whose access pattern is ALREADY satisfied before
// remote subqueries run (leaving remote-dependent predicates such as DynamoDB
// tables anchored by a remote subquery untouched for materializeStratumEDB).
func (t *transformer) materializeReadyLocalAnchors(
	ctx context.Context,
	ps *pushdownState,
	localRule syntax.Rule,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) (map[datalog.PredArity]bool, error) {
	neededSet := make(map[datalog.PredArity]bool)
	for _, a := range localRule.Body {
		if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) || isExternalPred(a, t.externals) {
			continue
		}
		pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
		if ps.edbPreds[pa] && !ps.fullLoaded[pa] {
			neededSet[pa] = true
		}
	}
	localFetched := make(map[datalog.PredArity]bool)
	if len(neededSet) == 0 {
		return localFetched, nil
	}

	localStratum := stratum{rules: []syntax.Rule{localRule}}
	estimator, _ := ps.pdb.(datalog.RowEstimator)
	apd, _ := ps.pdb.(datalog.AccessPatternDatabase)

	remaining := make([]datalog.PredArity, 0, len(neededSet))
	for pa := range neededSet {
		remaining = append(remaining, pa)
	}

	estimateOf := func(pa datalog.PredArity) (int64, bool) {
		if estimator == nil {
			return math.MaxInt64, false
		}
		if v, ok := estimator.EstimateRows(pa.Name, pa.Arity); ok {
			return v, true
		}
		return math.MaxInt64, false
	}

	for len(remaining) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		type cand struct {
			idx     int
			pa      datalog.PredArity
			hasCost bool
			cost    int
			hasEst  bool
			est     int64
		}
		var ready []cand
		for i, pa := range remaining {
			if apd == nil {
				est, okEst := estimateOf(pa)
				ready = append(ready, cand{idx: i, pa: pa, hasEst: okEst, est: est})
				continue
			}
			pats, hasPats := apd.AccessPatterns(pa.Name, pa.Arity)
			if !hasPats {
				est, okEst := estimateOf(pa)
				ready = append(ready, cand{idx: i, pa: pa, hasEst: okEst, est: est})
				continue
			}
			if len(pats) == 0 {
				continue
			}
			if bestCost, ok := t.stratumAccessPatternCost(ps, localStratum, pa, pats, localFetched, nil); ok {
				est, okEst := estimateOf(pa)
				ready = append(ready, cand{idx: i, pa: pa, hasCost: true, cost: bestCost, hasEst: okEst, est: est})
			}
		}
		if len(ready) == 0 {
			// Remaining local EDB predicates depend on remote subquery outputs;
			// leave them for materializeStratumEDB after _subq_N is populated.
			break
		}
		sort.Slice(ready, func(i, j int) bool {
			if ready[i].hasCost != ready[j].hasCost {
				return !ready[i].hasCost
			}
			if ready[i].hasCost && ready[i].cost != ready[j].cost {
				return ready[i].cost < ready[j].cost
			}
			if ready[i].hasEst != ready[j].hasEst {
				return ready[i].hasEst
			}
			if ready[i].est != ready[j].est {
				return ready[i].est < ready[j].est
			}
			if ready[i].pa.Name != ready[j].pa.Name {
				return ready[i].pa.Name < ready[j].pa.Name
			}
			return ready[i].pa.Arity < ready[j].pa.Arity
		})
		pick := ready[0]
		if err := t.fetchStratumEDBPredicate(ctx, ps, localStratum, pick.pa, localFetched, nil, 0, dict, existing, existing); err != nil {
			return nil, err
		}
		localFetched[pick.pa] = true
		remaining = append(remaining[:pick.idx], remaining[pick.idx+1:]...)
	}
	return localFetched, nil
}

func (t *transformer) collapseRuleSubqueries(
	ctx context.Context,
	ps *pushdownState,
	r syntax.Rule,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) (syntax.Rule, bool, error) {
	if err := ctx.Err(); err != nil {
		return r, false, err
	}
	varCounts := countRuleVarOccurrences(r)

	// Identify positive pure-EDB atoms with a non-empty SubqueryDatabase Locality,
	// grouped by both backend identity and locality string.
	type locGroup struct {
		id       int
		loc      string
		db       SubqueryDatabase
		atomIdxs []int
		boundVar map[string]bool
	}
	var allGroups []*locGroup

	findOrCreateGroup := func(sdb SubqueryDatabase, loc string) *locGroup {
		for _, g := range allGroups {
			if g.loc == loc && sameSubqueryBackend(g.db, sdb) {
				return g
			}
		}
		g := &locGroup{
			id:       len(allGroups),
			loc:      loc,
			db:       sdb,
			boundVar: make(map[string]bool),
		}
		allGroups = append(allGroups, g)
		return g
	}

	for i, a := range r.Body {
		if a.Negated || isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) || isExternalPred(a, t.externals) {
			continue
		}
		if !atomRoundTripsInQuery(a) {
			continue
		}
		pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
		if !ps.pureEDB[pa] || ps.fullLoaded[pa] {
			continue
		}
		sdb, loc := subqueryOwner(ps.pdb, pa.Name, pa.Arity)
		if sdb == nil || loc == "" {
			continue
		}
		g := findOrCreateGroup(sdb, loc)
		g.atomIdxs = append(g.atomIdxs, i)
		for _, vn := range atomEffectiveVars(a, varCounts) {
			g.boundVar[vn] = true
		}
	}

	// Only collapse localities with >= 2 positive relational atoms in this rule.
	var candidates []*locGroup
	for _, g := range allGroups {
		if len(g.atomIdxs) >= 2 {
			candidates = append(candidates, g)
		}
	}
	if len(candidates) == 0 {
		return r, false, nil
	}

	primaryGroup := make(map[int]int) // body atom index -> owning group id (replaced by _subq_N)
	groupAtomSet := make(map[int]map[int]bool, len(candidates))
	for _, g := range candidates {
		groupAtomSet[g.id] = make(map[int]bool, len(g.atomIdxs))
		for _, idx := range g.atomIdxs {
			primaryGroup[idx] = g.id
			groupAtomSet[g.id][idx] = true
		}
	}

	// Pull self-contained constraints and same-locality negated atoms into each
	// candidate group so filters (like Z > 10 or not remote_excl(X)) run remotely.
	// Constraints whose variables also appear outside the group are copied into
	// the remote subquery while kept locally so local anchors (e.g. X = "const"
	// for a sibling DynamoDB table) retain their bindings.
	copiedConstraint := make(map[int]bool)
	for i, a := range r.Body {
		if _, taken := primaryGroup[i]; taken {
			continue
		}
		if !atomRoundTripsInQuery(a) {
			continue
		}
		switch {
		case isConstraint(a):
			vars := atomEffectiveVars(a, varCounts)
			if len(vars) == 0 {
				continue
			}
			for _, g := range candidates {
				if allVarsIn(vars, g.boundVar) {
					groupAtomSet[g.id][i] = true
					// Check whether any variable of this constraint is needed outside g.
					sharedOutside := false
					for _, vn := range vars {
						if varUsedOutside(vn, r, groupAtomSet[g.id], varCounts) {
							sharedOutside = true
							break
						}
					}
					if sharedOutside {
						copiedConstraint[i] = true
					} else {
						primaryGroup[i] = g.id
					}
					break
				}
			}
		case a.Negated && !isConstraint(a) && a.Pred != "is" && !isBindBuiltin(a, t.builtins) && !isMultiBindBuiltin(a, t.multiBuiltins) && !isExternalPred(a, t.externals):
			pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
			if !ps.pureEDB[pa] {
				continue
			}
			negSDB, negLoc := subqueryOwner(ps.pdb, pa.Name, pa.Arity)
			if negSDB == nil || negLoc == "" {
				continue
			}
			for _, g := range candidates {
				if g.loc == negLoc && sameSubqueryBackend(g.db, negSDB) {
					if allVarsIn(atomEffectiveVars(a, varCounts), g.boundVar) {
						primaryGroup[i] = g.id
						groupAtomSet[g.id][i] = true
					}
					break
				}
			}
		}
	}
	_ = copiedConstraint

	// Filter out any candidate whose projected arity exceeds MaxFactArity.
	groupOutVars := make(map[int][]string, len(candidates))
	var validCandidates []*locGroup
	for _, g := range candidates {
		outsideVars := collectOutsideVars(r, groupAtomSet[g.id], varCounts)
		var outVars []string
		for vn := range g.boundVar {
			if outsideVars[vn] {
				outVars = append(outVars, vn)
			}
		}
		sort.Strings(outVars)
		if len(outVars) > interned.MaxFactArity {
			// Undo grouping for this oversized group so its atoms evaluate normally.
			for idx := range groupAtomSet[g.id] {
				if owner, ok := primaryGroup[idx]; ok && owner == g.id {
					delete(primaryGroup, idx)
				}
			}
			delete(groupAtomSet, g.id)
			continue
		}
		groupOutVars[g.id] = outVars
		validCandidates = append(validCandidates, g)
	}
	if len(validCandidates) == 0 {
		return r, false, nil
	}

	groupByID := make(map[int]*locGroup, len(validCandidates))
	for _, g := range validCandidates {
		groupByID[g.id] = g
	}

	// Best-effort materialize ONLY currently-satisfiable local non-grouped EDB
	// atoms so they can provide SeedTuples for shared join variables without
	// failing on local atoms that depend on remote subquery outputs.
	localRule := syntax.Rule{Head: r.Head}
	for i, a := range r.Body {
		if _, removed := primaryGroup[i]; !removed {
			localRule.Body = append(localRule.Body, a)
		}
	}
	localFetched, err := t.materializeReadyLocalAnchors(ctx, ps, localRule, dict, existing)
	if err != nil {
		return r, false, err
	}

	isMaterializedLocal := func(pa datalog.PredArity) bool {
		if ps.readyPreds[pa] {
			return true
		}
		if ps.fullLoaded[pa] || localFetched[pa] {
			return !ps.derivedHeads[pa] || ps.derivedDone[pa]
		}
		if !ps.edbPreds[pa] && !ps.derivedHeads[pa] {
			return true
		}
		return false
	}

	// Collect all existing variable names in r so any synthetic renamed variables
	// for multi-occurrence ?N intermediates never collide.
	usedVars := make(map[string]bool, len(varCounts))
	for vn := range varCounts {
		usedVars[vn] = true
	}
	nextRenameID := 0
	allocValidVar := func() string {
		for {
			cand := fmt.Sprintf("SubqV%d", nextRenameID)
			nextRenameID++
			if !usedVars[cand] {
				usedVars[cand] = true
				return cand
			}
		}
	}

	// Execute each remote group and replace its primary atoms with a single
	// synthetic local relation in newBody.
	var newBody []syntax.Atom
	groupInserted := make(map[int]bool)

	for i, a := range r.Body {
		gid, removed := primaryGroup[i]
		if !removed {
			newBody = append(newBody, a)
			continue
		}
		if groupInserted[gid] {
			continue
		}
		groupInserted[gid] = true
		g := groupByID[gid]
		outVars := groupOutVars[gid]

		if err := ctx.Err(); err != nil {
			return r, false, err
		}

		// Gather atoms of this group in original body order.
		var subAtoms []syntax.Atom
		for j, ba := range r.Body {
			if groupAtomSet[gid][j] {
				subAtoms = append(subAtoms, ba)
			}
		}

		// Select the best already-materialized local semi-join seed anchor:
		// inspect all materialized positive local atoms sharing variables with
		// g.boundVar; if ANY has 0 facts, short-circuit immediately with 0
		// remote calls; otherwise choose the smallest-cardinality anchor.
		var seedVars []string
		var seedTuples [][]datalog.Constant
		hasSeedAnchor := false
		bestSeedLen := math.MaxInt
		unsatLocal := false

		for _, la := range localRule.Body {
			if la.Negated || isConstraint(la) || la.Pred == "is" || isBindBuiltin(la, t.builtins) || isMultiBindBuiltin(la, t.multiBuiltins) || isExternalPred(la, t.externals) {
				continue
			}
			laPA := datalog.PredArity{Name: la.Pred, Arity: len(la.Terms)}
			if !isMaterializedLocal(laPA) {
				continue
			}
			var sharedVars []string
			var sharedCols []int
			seenV := make(map[string]bool)
			for col, term := range la.Terms {
				if v, ok := term.(datalog.Variable); ok {
					vn := string(v)
					if !isSingleAnonVar(vn, varCounts) && g.boundVar[vn] && !seenV[vn] {
						seenV[vn] = true
						sharedVars = append(sharedVars, vn)
						sharedCols = append(sharedCols, col)
					}
				}
			}
			if len(sharedVars) == 0 {
				continue
			}
			predID := dict.Intern(la.Pred)
			facts := existing.Get(predID, len(la.Terms))
			if len(facts) == 0 {
				unsatLocal = true
				break
			}
			if len(sharedVars) > interned.MaxFactArity {
				continue
			}
			if len(facts) < bestSeedLen {
				bestSeedLen = len(facts)
				hasSeedAnchor = true
				seedVars = sharedVars
				seedTuples = make([][]datalog.Constant, 0, len(facts))
				seenTup := make(map[string]bool, len(facts))
				for k := range facts {
					ids := make([]uint64, len(sharedCols))
					row := make([]datalog.Constant, len(sharedCols))
					for ci, col := range sharedCols {
						ids[ci] = facts[k].Values[col]
						row[ci] = dict.ResolveConstant(ids[ci])
					}
					tk := encodeIDTuple(ids)
					if !seenTup[tk] {
						seenTup[tk] = true
						seedTuples = append(seedTuples, row)
					}
				}
			}
		}

		// Rename any multi-occurrence ?N / invalid variable names inside
		// subAtoms/outVars/seedVars to fresh valid Datalog identifiers for
		// wire transport while keeping original names in local synthTerms.
		rename := make(map[string]string)
		ensureValid := func(vn string) string {
			if validateSubqueryVar(vn) == nil {
				return vn
			}
			if nv, ok := rename[vn]; ok {
				return nv
			}
			nv := allocValidVar()
			rename[vn] = nv
			return nv
		}
		for _, sa := range subAtoms {
			for _, vn := range atomEffectiveVars(sa, varCounts) {
				ensureValid(vn)
			}
		}
		wireOutVars := make([]string, len(outVars))
		for oi, vn := range outVars {
			wireOutVars[oi] = ensureValid(vn)
		}
		wireSeedVars := make([]string, len(seedVars))
		for si, vn := range seedVars {
			wireSeedVars[si] = ensureValid(vn)
		}
		if len(rename) > 0 {
			renamedAtoms := make([]syntax.Atom, len(subAtoms))
			for si, sa := range subAtoms {
				renamedAtoms[si] = renameAtomVars(sa, rename)
			}
			subAtoms = renamedAtoms
		}

		// Materialize synthetic relation _subq_<id>(outVars...) into existing,
		// mark it in ps.pureEDB so filterOutPureEDB strips it from the final
		// output database, and mark it in ps.readyPreds so downstream local
		// atoms (e.g. DynamoDB tables) can anchor from it.
		synthPred := allocSubqPred(ps)

		var synthTerms []datalog.Term
		isBoolSubq := len(outVars) == 0
		if isBoolSubq {
			synthTerms = []datalog.Term{datalog.Bool(true)}
		} else {
			synthTerms = make([]datalog.Term, len(outVars))
			for oi, vn := range outVars {
				synthTerms[oi] = datalog.Variable(vn)
			}
		}
		synthPA := datalog.PredArity{Name: synthPred, Arity: len(synthTerms)}
		ps.pureEDB[synthPA] = true
		ps.readyPreds[synthPA] = true

		// Skip the remote call if any materialized local anchor had 0 facts.
		if !unsatLocal && (!hasSeedAnchor || len(seedTuples) > 0) {
			sq := Subquery{
				Query:      syntax.Query{Body: subAtoms},
				Vars:       wireOutVars,
				SeedVars:   wireSeedVars,
				SeedTuples: seedTuples,
			}
			for row, qerr := range g.db.QuerySubquery(ctx, sq) {
				if qerr != nil {
					return r, false, fmt.Errorf("subquery [%s]: %w", g.loc, qerr)
				}
				if err := ctx.Err(); err != nil {
					return r, false, err
				}
				if isBoolSubq {
					ifact, err := dict.InternFact(datalog.Fact{Name: synthPred, Terms: []datalog.Constant{datalog.Bool(true)}})
					if err != nil {
						return r, false, err
					}
					existing.Add(ifact)
					break
				}
				if len(row) != len(outVars) {
					return r, false, fmt.Errorf("subquery [%s]: expected tuple of arity %d, got %d", g.loc, len(outVars), len(row))
				}
				ifact, err := dict.InternFact(datalog.Fact{Name: synthPred, Terms: row})
				if err != nil {
					return r, false, err
				}
				existing.Add(ifact)
			}
		}

		newBody = append(newBody, syntax.Atom{Pred: synthPred, Terms: synthTerms})
	}

	return syntax.Rule{
		Head:   r.Head,
		Body:   newBody,
		Doc:    r.Doc,
		Source: r.Source,
		Line:   r.Line,
	}, true, nil
}

func varUsedOutside(vn string, r syntax.Rule, inSet map[int]bool, varCounts map[string]int) bool {
	for _, term := range r.Head.Terms {
		if v, ok := term.(datalog.Variable); ok && string(v) == vn {
			return true
		}
	}
	for j, ba := range r.Body {
		if inSet[j] {
			continue
		}
		for _, bv := range atomEffectiveVars(ba, varCounts) {
			if bv == vn {
				return true
			}
		}
	}
	return false
}

func collectOutsideVars(r syntax.Rule, inSet map[int]bool, varCounts map[string]int) map[string]bool {
	outside := make(map[string]bool)
	for _, term := range r.Head.Terms {
		if v, ok := term.(datalog.Variable); ok && !isSingleAnonVar(string(v), varCounts) {
			outside[string(v)] = true
		}
	}
	for j, ba := range r.Body {
		if inSet[j] {
			continue
		}
		for _, vn := range atomEffectiveVars(ba, varCounts) {
			outside[vn] = true
		}
	}
	return outside
}

func atomEffectiveVars(a syntax.Atom, varCounts map[string]int) []string {
	var out []string
	addTerm := func(t datalog.Term) {
		if v, ok := t.(datalog.Variable); ok && !isSingleAnonVar(string(v), varCounts) {
			out = append(out, string(v))
		}
	}
	var addExpr func(e syntax.Expr)
	addExpr = func(e syntax.Expr) {
		switch ex := e.(type) {
		case syntax.TermExpr:
			addTerm(ex.Term)
		case syntax.BinExpr:
			addExpr(ex.Left)
			addExpr(ex.Right)
		}
	}
	for _, t := range a.Terms {
		addTerm(t)
	}
	if a.Expr != nil {
		addExpr(a.Expr)
	}
	return out
}

func allVarsIn(vars []string, set map[string]bool) bool {
	for _, v := range vars {
		if !set[v] {
			return false
		}
	}
	return true
}
