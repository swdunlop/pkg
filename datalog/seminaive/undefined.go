package seminaive

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

// UndefinedPredicate describes a body atom in a rule, aggregate rule, or query
// whose predicate/arity is not provided by any rule head, fact, aggregate rule,
// lattice declaration, schema declaration, input database predicate, builtin,
// or external predicate.
type UndefinedPredicate struct {
	Pred         string
	Arity        int
	KnownArities []int  // non-empty when Pred is known under different arity/arities
	RuleHead     string // empty when the reference is inside a query
	RuleArity    int
	RuleSource   string
	RuleLine     int
}

func (u UndefinedPredicate) String() string {
	var prefix string
	switch {
	case u.RuleHead == "":
		prefix = "query: "
	case u.RuleSource != "" && u.RuleLine > 0:
		prefix = fmt.Sprintf("%s:%d: rule %s/%d: ", u.RuleSource, u.RuleLine, u.RuleHead, u.RuleArity)
	case u.RuleLine > 0:
		prefix = fmt.Sprintf("line %d: rule %s/%d: ", u.RuleLine, u.RuleHead, u.RuleArity)
	default:
		prefix = fmt.Sprintf("rule %s/%d: ", u.RuleHead, u.RuleArity)
	}
	if len(u.KnownArities) > 0 {
		arities := make([]string, len(u.KnownArities))
		for i, a := range u.KnownArities {
			arities[i] = strconv.Itoa(a)
		}
		return fmt.Sprintf("%spredicate %s/%d is undefined (known arities for %s: %s)",
			prefix, u.Pred, u.Arity, u.Pred, strings.Join(arities, ", "))
	}
	return fmt.Sprintf("%spredicate %s/%d is undefined (no facts, declaration, or rule provides it)",
		prefix, u.Pred, u.Arity)
}

// CheckUndefined inspects every rule, aggregate rule, and query in ruleset and
// returns warnings for any body atom whose predicate/arity is not provided by
// ruleset itself, e's declarations/builtins/externals, or db (when non-nil).
func (e *Engine) CheckUndefined(ruleset syntax.Ruleset, db datalog.Database) []UndefinedPredicate {
	return e.CheckUndefinedFor(ruleset, ruleset, db)
}

// CheckUndefinedFor inspects only the statements in target while treating all
// heads, facts, and lattices in full (plus e's declarations/builtins/externals
// and db, when non-nil) as defined providers. This is useful when validating a
// newly added or edited rule group against a larger session ruleset.
func (e *Engine) CheckUndefinedFor(target, full syntax.Ruleset, db datalog.Database) []UndefinedPredicate {
	// Collect known (pred, arity) pairs and known arities per predicate name.
	known := make(map[datalog.PredArity]bool)
	byName := make(map[string]map[int]bool)
	addKnown := func(name string, arity int) {
		k := datalog.PredArity{Name: name, Arity: arity}
		known[k] = true
		if byName[name] == nil {
			byName[name] = make(map[int]bool)
		}
		byName[name][arity] = true
	}

	// Build a merged DeclarationSet from e.decls and db.Declarations() so
	// named-column atoms in target can be desugared before checking arity.
	var declList []datalog.Declaration
	for d := range e.decls.All() {
		addKnown(d.Name, len(d.Terms))
		declList = append(declList, d)
	}
	if db != nil {
		for d := range db.Declarations() {
			if d.DocOnly {
				continue
			}
			addKnown(d.Name, len(d.Terms))
			declList = append(declList, d)
		}
		for pred, arity := range db.Predicates() {
			addKnown(pred, arity)
		}
	}
	for name, ep := range e.externals {
		addKnown(name, ep.arity)
	}
	for _, r := range full.Rules {
		addKnown(r.Head.Pred, len(r.Head.Terms))
	}
	for _, ar := range full.AggRules {
		addKnown(ar.Head.Pred, len(ar.Head.Terms))
	}
	for _, l := range full.Lattices {
		addKnown(l.Pred, l.Arity())
	}

	mergedDecls := datalog.NewDeclarationSet(func(yield func(datalog.Declaration) bool) {
		for _, d := range declList {
			if !yield(d) {
				return
			}
		}
	})

	// Best-effort resolve named arguments on target so declared named-column
	// atoms check against their full declared arity rather than len(NamedArgs).
	checkTarget := target
	if syntax.HasNamedArgs(target) {
		if resolved, err := syntax.ResolveNamedArgs(target, mergedDecls); err == nil {
			checkTarget = resolved
		}
	}

	type dedupKey struct {
		head, pred, src string
		headArity       int
		predArity       int
		line            int
	}
	seen := make(map[dedupKey]bool)
	var out []UndefinedPredicate

	checkBody := func(head string, headArity int, src string, line int, body []syntax.Atom) {
		for _, a := range body {
			if a.Pred == "is" && a.Expr != nil {
				continue
			}
			if isConstraint(a) || isBindBuiltin(a, e.builtins) || isMultiBindBuiltin(a, e.multiBuiltins) {
				continue
			}
			arity := len(a.Terms)
			if len(a.NamedArgs) > 0 {
				// Unresolved named-column atom: if the predicate has a unique
				// declared arity, assume it was intended for that predicate;
				// otherwise report the named-arg count as the missing arity.
				if arities := byName[a.Pred]; len(arities) > 0 {
					continue
				}
				arity = len(a.NamedArgs)
			}
			if known[datalog.PredArity{Name: a.Pred, Arity: arity}] {
				continue
			}
			dk := dedupKey{head: head, headArity: headArity, pred: a.Pred, predArity: arity, src: src, line: line}
			if seen[dk] {
				continue
			}
			seen[dk] = true

			var knownArities []int
			for ka := range byName[a.Pred] {
				knownArities = append(knownArities, ka)
			}
			sort.Ints(knownArities)

			out = append(out, UndefinedPredicate{
				Pred:         a.Pred,
				Arity:        arity,
				KnownArities: knownArities,
				RuleHead:     head,
				RuleArity:    headArity,
				RuleSource:   src,
				RuleLine:     line,
			})
		}
	}

	for _, r := range checkTarget.Rules {
		if len(r.Body) == 0 {
			continue
		}
		checkBody(r.Head.Pred, len(r.Head.Terms), r.Source, r.Line, r.Body)
	}
	for _, ar := range checkTarget.AggRules {
		checkBody(ar.Head.Pred, len(ar.Head.Terms), ar.Source, ar.Line, ar.Body)
	}
	for _, q := range checkTarget.Queries {
		checkBody("", 0, "", 0, q.Body)
	}
	return out
}
