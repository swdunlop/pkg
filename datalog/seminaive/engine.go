package seminaive

import (
	"context"
	"fmt"
	"iter"
	"regexp"
	"strings"
	"time"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	"swdunlop.dev/pkg/datalog/syntax"
)

const defaultMaxIter = 10000

// Bindings describes which term positions have known values during external predicate evaluation.
type Bindings struct {
	Arity int
	Bound []datalog.BoundTerm
}

// ExternalFunc is called once per Transform with the complete set of pushed-down bindings.
// The Bindings describe the semi-join reduction — all possible values for bound positions.
// Returns an iterator of complete tuples paired with any I/O or context error.
type ExternalFunc func(ctx context.Context, b Bindings) iter.Seq2[[]datalog.Constant, error]

// externalPredicate holds the registered metadata for an external predicate.
type externalPredicate struct {
	arity int
	fn    ExternalFunc
}

// BuiltinFunc computes a derived constant from resolved input arguments.
// Convention: all args except the last in the atom are inputs; the last is the output.
// Returns the result constant to intern, or (nil, false) if the builtin cannot produce a result.
type BuiltinFunc func(inputs []datalog.Constant) (datalog.Constant, bool)

// MultiBuiltinFunc yields zero or more output constant tuples for the given inputs.
// Convention: the last N args of the atom (N declared at registration) are
// outputs; the rest are inputs.
type MultiBuiltinFunc func(inputs []datalog.Constant) iter.Seq[[]datalog.Constant]

// multiBuiltin holds a registered multi-result builtin and its output count.
type multiBuiltin struct {
	outputs int
	fn      MultiBuiltinFunc
}

// StratumStats records evaluation metrics for a single stratum.
type StratumStats struct {
	Predicates []string
	RuleCount  int
	AggCount   int
	FactCount  int
	Iterations int
	Duration   time.Duration
}

// Engine implements syntax.Engine using semi-naive evaluation.
type Engine struct {
	maxIter       int
	factLimit     int
	builtins      map[string]BuiltinFunc
	multiBuiltins map[string]multiBuiltin
	externals     map[string]externalPredicate
	decls         datalog.DeclarationSet
	profile       func([]StratumStats)
	provenance    bool
	goals         []datalog.PredArity
}

var _ syntax.Engine = (*Engine)(nil)

// Option configures an Engine.
type Option func(*Engine)

// WithMaxIterations sets the maximum number of fixpoint iterations.
// Transform returns an error if a stratum has not converged when the
// limit is reached, rather than returning incomplete results. n must
// be positive; Compile returns an error otherwise.
func WithMaxIterations(n int) Option {
	return func(e *Engine) { e.maxIter = n }
}

// WithFactLimit caps the total number of facts the evaluator may derive
// during a single Transform call -- counted across every stratum, rule, and
// aggregate (facts loaded from the input database don't count). Unlike a
// post-hoc cap applied to Transform's output, this is enforced during
// evaluation itself: the count is checked once per fact as it is actually
// derived (see FactLimitError), so a rule computing a runaway cross product
// halts as soon as it crosses the limit instead of after it has already
// materialized every derived fact and exhausted memory.
//
// Transform returns a FactLimitError, matchable with errors.As, once the
// limit is exceeded; like every other evaluation error, partial results are
// discarded.
//
// n <= 0 means unlimited, which is also the zero-value Engine's behavior:
// unlike WithMaxIterations (whose zero value would be nonsensical -- zero
// iterations can never converge, so Compile rejects it), an Engine that
// never calls WithFactLimit must still work, so its unset factLimit field
// has to mean "no cap" rather than a compile-time error.
func WithFactLimit(n int) Option {
	return func(e *Engine) { e.factLimit = n }
}

// FactLimitError is returned by Transform (matchable with errors.As or
// errors.Is) when the number of facts derived during evaluation exceeds a
// limit configured with WithFactLimit. See WithFactLimit for exactly what
// counts toward the limit.
type FactLimitError struct {
	Limit int
}

func (e FactLimitError) Error() string {
	return fmt.Sprintf("seminaive: derived fact limit (%d) exceeded", e.Limit)
}

// Is allows errors.Is(err, FactLimitError{}) to match any FactLimitError,
// and errors.Is(err, FactLimitError{Limit: n}) to match that exact limit.
func (e FactLimitError) Is(target error) bool {
	t, ok := target.(FactLimitError)
	return ok && (t.Limit == 0 || t.Limit == e.Limit)
}

// MaxIterationsError is returned by Transform (matchable with errors.As or
// errors.Is) when a recursive stratum fails to reach fixpoint within the
// limit configured with WithMaxIterations.
type MaxIterationsError struct {
	Limit int
}

func (e MaxIterationsError) Error() string {
	return fmt.Sprintf("fixpoint not reached after %d iterations; results would be incomplete (raise the limit with seminaive.WithMaxIterations)", e.Limit)
}

// Is allows errors.Is(err, MaxIterationsError{}) to match any MaxIterationsError,
// and errors.Is(err, MaxIterationsError{Limit: n}) to match that exact limit.
func (e MaxIterationsError) Is(target error) bool {
	t, ok := target.(MaxIterationsError)
	return ok && (t.Limit == 0 || t.Limit == e.Limit)
}

// WithBuiltin registers a named binding builtin that can be used in rule
// bodies. The builtin predicate should start with "@" by convention.
//
// A binding builtin's last atom argument is an output position it binds
// (see BuiltinFunc); registering one under a name already used for a
// non-JSON default (currently only the JSON destructuring builtins:
// @json_get, @json_len, @json_type, @json_slice, @json_each, @json_items)
// replaces that default. The four string constraint predicates -- @contains,
// @starts_with, @ends_with, @regex_match -- are NOT overridable this way:
// they are boolean checks over two already-bound arguments, not binders, and
// registering a same-named BuiltinFunc would silently do nothing (it is
// never consulted by constraint evaluation). Compile rejects any
// WithBuiltin/WithMultiBuiltin registration under one of those four names
// with an explicit error instead of accepting it silently.
func WithBuiltin(name string, fn BuiltinFunc) Option {
	return func(e *Engine) {
		if e.builtins == nil {
			e.builtins = make(map[string]BuiltinFunc)
		}
		e.builtins[name] = fn
	}
}

// WithMultiBuiltin registers a named multi-result builtin that can be used in
// rule bodies. The builtin predicate should start with "@" by convention.
// The last `outputs` args of the atom are output positions; the rest are inputs.
// Like WithBuiltin, this cannot be used to override the four string
// constraint predicates (@contains, @starts_with, @ends_with, @regex_match);
// Compile rejects that with an explicit error.
func WithMultiBuiltin(name string, outputs int, fn MultiBuiltinFunc) Option {
	return func(e *Engine) {
		if e.multiBuiltins == nil {
			e.multiBuiltins = make(map[string]multiBuiltin)
		}
		e.multiBuiltins[name] = multiBuiltin{outputs: outputs, fn: fn}
	}
}

// WithExternal registers an external predicate that provides facts by calling back into Go.
// The engine passes known bindings (pushdown) so the function can query efficiently.
// Arity is required for compile-time validation of rules that reference this predicate.
func WithExternal(name string, arity int, fn ExternalFunc) Option {
	return func(e *Engine) {
		if e.externals == nil {
			e.externals = make(map[string]externalPredicate)
		}
		e.externals[name] = externalPredicate{arity: arity, fn: fn}
	}
}

// WithDeclarations registers predicate declarations (for example,
// db.Declarations() or slices.Values(decls)) for compile-time type checking.
// Constants in rule atoms are validated against declared types and arities.
func WithDeclarations(decls iter.Seq[datalog.Declaration]) Option {
	return func(e *Engine) {
		if decls == nil {
			e.decls = datalog.DeclarationSet{}
			return
		}
		e.decls = datalog.NewDeclarationSet(decls)
	}
}

// WithProfile registers a callback that receives per-stratum evaluation statistics
// after each call to Transform.
func WithProfile(fn func([]StratumStats)) Option {
	return func(e *Engine) { e.profile = fn }
}

// New creates a new semi-naive Engine. The default builtins (@json_get,
// @json_len, @json_type, @json_slice, @json_each, @json_items, @lower)
// are always registered; options may override them by name.
func New(options ...Option) *Engine {
	e := &Engine{maxIter: defaultMaxIter}
	registerDefaultBuiltins(e)
	for _, o := range options {
		o(e)
	}
	return e
}

// Compile validates the ruleset and returns a Transformer that applies the rules.
func (e *Engine) Compile(ruleset syntax.Ruleset) (datalog.Transformer, error) {
	if e.maxIter <= 0 {
		return nil, fmt.Errorf("seminaive: WithMaxIterations(%d): must be positive", e.maxIter)
	}
	if len(ruleset.Includes) > 0 {
		return nil, fmt.Errorf("unresolved .include directive %q: load multi-file rulesets with syntax.LoadFile or syntax.LoadFS before Compile", ruleset.Includes[0].Path)
	}

	var err error
	ruleset, err = syntax.ResolveNamedArgs(ruleset, e.decls)
	if err != nil {
		return nil, err
	}

	var sliceRuleOrigIdx []int
	var sliceAggOrigIdx []int
	if len(e.goals) > 0 {
		sr := e.sliceResolved(ruleset, e.goals)
		ruleset = sr.ruleset
		sliceRuleOrigIdx = sr.ruleOrigIdx
		sliceAggOrigIdx = sr.aggOrigIdx
	}

	for name, ep := range e.externals {
		if ep.fn == nil {
			return nil, fmt.Errorf("external predicate %s: nil function", name)
		}
		if ep.arity < 1 || ep.arity > interned.MaxFactArity {
			return nil, fmt.Errorf("external predicate %s: arity %d out of range [1, %d]",
				name, ep.arity, interned.MaxFactArity)
		}
	}

	for name, fn := range e.builtins {
		if fn == nil {
			return nil, fmt.Errorf("builtin %s: nil function", name)
		}
	}

	// WithMultiBuiltin takes outputs as a plain int with no error return (it
	// is an Option, applied by New before Compile ever sees the engine), so
	// an out-of-range value -- notably negative, but also anything wider
	// than a fact can hold -- can only be caught here. Left unchecked, a
	// negative outputs count reaches checkBodySafety's
	// `a.Terms[:len(a.Terms)-nOut]` slice (nOut negative makes the slice
	// bound exceed len(a.Terms)) and panics with a slice-bounds-out-of-range
	// instead of failing cleanly.
	for name, mb := range e.multiBuiltins {
		if mb.fn == nil {
			return nil, fmt.Errorf("multi-builtin %s: nil function", name)
		}
		if mb.outputs < 0 || mb.outputs > interned.MaxFactArity {
			return nil, fmt.Errorf("multi-builtin %s: outputs %d out of range [0, %d]",
				name, mb.outputs, interned.MaxFactArity)
		}
	}

	// The four string constraint predicates are evaluated directly by
	// checkConstraintV, never by consulting e.builtins/e.multiBuiltins, so a
	// WithBuiltin/WithMultiBuiltin registration under one of these names
	// would silently have no effect. Reject it loudly at compile time
	// instead (see WithBuiltin's doc comment).
	for name := range e.builtins {
		if constraintBuiltinNames[name] {
			return nil, fmt.Errorf("cannot override constraint builtin %s: it is not a binding builtin (see WithBuiltin)", name)
		}
	}
	for name := range e.multiBuiltins {
		if constraintBuiltinNames[name] {
			return nil, fmt.Errorf("cannot override constraint builtin %s: it is not a binding builtin (see WithMultiBuiltin)", name)
		}
	}

	// Separate facts from rules, keeping each non-fact rule's original index
	// in ruleset.Rules so provenance Derivations can report exact RuleIndex.
	var facts []datalog.Fact
	var rules []syntax.Rule
	var ruleOrigIdx []int
	for i, r := range ruleset.Rules {
		if err := checkRuleArity(r.Head, r.Body); err != nil {
			return nil, err
		}
		if fact, ok := r.ToFact(); ok {
			facts = append(facts, fact)
		} else {
			if err := checkBodyBuiltins(r.Body, e.builtins, e.multiBuiltins, e.externals); err != nil {
				return nil, err
			}
			if err := checkRuleSafety(r, e.builtins, e.multiBuiltins, e.externals); err != nil {
				return nil, err
			}
			if err := checkRuleVarLimit(r.Head, nil, r.Body); err != nil {
				return nil, err
			}
			if e.decls.Len() > 0 {
				if err := checkRuleTypes(r, e.decls); err != nil {
					return nil, err
				}
			}
			rules = append(rules, r)
			orig := i
			if sliceRuleOrigIdx != nil {
				orig = sliceRuleOrigIdx[i]
			}
			ruleOrigIdx = append(ruleOrigIdx, orig)
		}
	}
	var aggRuleOrigIdx []int
	if len(ruleset.AggRules) > 0 {
		aggRuleOrigIdx = make([]int, len(ruleset.AggRules))
	}
	for i, ar := range ruleset.AggRules {
		if err := checkRuleArity(ar.Head, ar.Body); err != nil {
			return nil, err
		}
		if err := checkBodyBuiltins(ar.Body, e.builtins, e.multiBuiltins, e.externals); err != nil {
			return nil, err
		}
		if err := checkAggRuleSafety(ar, e.builtins, e.multiBuiltins, e.externals); err != nil {
			return nil, err
		}
		if err := checkRuleVarLimit(ar.Head, ar.AggTerm, ar.Body); err != nil {
			return nil, err
		}
		if e.decls.Len() > 0 {
			if err := checkAggRuleTypes(ar, e.decls); err != nil {
				return nil, err
			}
		}
		orig := i
		if sliceAggOrigIdx != nil {
			orig = sliceAggOrigIdx[i]
		}
		aggRuleOrigIdx[i] = orig
	}

	// Validate .lattice declarations before compiling rules.
	lattices, err := checkLatticeDecls(ruleset.Lattices, ruleset.AggRules, e.externals)
	if err != nil {
		return nil, err
	}

	// Strata depend only on the ruleset, so compute them once here; this
	// also makes unstratifiable programs fail at compile time like every
	// other rule error.
	var strata []stratum
	if len(rules) > 0 || len(ruleset.AggRules) > 0 {
		s, err := stratify(rules, ruleset.AggRules, e.builtins, e.multiBuiltins)
		if err != nil {
			return nil, fmt.Errorf("stratification: %w", err)
		}
		if err := checkLatticeStrata(s, lattices, e.builtins, e.multiBuiltins); err != nil {
			return nil, fmt.Errorf("stratification: %w", err)
		}
		strata = s
	}

	return &transformer{
		rules:          rules,
		ruleOrigIdx:    ruleOrigIdx,
		aggRules:       ruleset.AggRules,
		aggRuleOrigIdx: aggRuleOrigIdx,
		lattices:       lattices,
		latticeList:   ruleset.Lattices,
		strata:        strata,
		facts:         facts,
		maxIter:       e.maxIter,
		factLimit:     e.factLimit,
		builtins:      e.builtins,
		multiBuiltins: e.multiBuiltins,
		externals:     e.externals,
		profile:       e.profile,
		provenance:    e.provenance,
	}, nil
}

// checkRuleSafety ensures:
//   - Variables in is-expressions are bound by preceding positive atoms or is-atoms.
//   - The is-bound variable is then available for subsequent atoms and the head.
//   - Variables in negated atoms and comparison constraints are bound.
//   - All head variables are bound.
func checkRuleSafety(r syntax.Rule, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin, externals map[string]externalPredicate) error {
	bound, err := checkBodySafety(r.Body, builtins, multiBuiltins, externals)
	if err != nil {
		return err
	}

	// Check head variables are bound.
	for _, t := range r.Head.Terms {
		if v, ok := t.(datalog.Variable); ok {
			if !bound[string(v)] {
				return fmt.Errorf("unsafe rule: head variable %s not bound", string(v))
			}
		}
	}
	return nil
}

// checkAggRuleSafety applies the same body-safety analysis as checkRuleSafety
// to an aggregate rule's body, then checks that every group-by variable in
// the head (all head variables except ResultVar) and the aggregated variable
// (AggTerm, when it's a variable rather than a constant) are bound by the
// body. Without this, a group-by or aggregated variable that the body never
// binds would silently compute over an empty/nonsensical grouping and then
// be dropped when GroundCompiled fails to ground the head, rather than
// failing at compile time like every other unsafe rule.
func checkAggRuleSafety(ar syntax.AggregateRule, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin, externals map[string]externalPredicate) error {
	bound, err := checkBodySafety(ar.Body, builtins, multiBuiltins, externals)
	if err != nil {
		return err
	}

	// The result binding (ResultVar -> the computed aggregate) is appended to
	// the group's representative InternedSub last, in evalAggregates; if the
	// body itself also binds a variable with that same name (e.g. `total(S)
	// :- S = sum(V) : p(S, V).`, where the body's own p(S, V) atom binds S),
	// InternedSub.Get returns the FIRST entry with that name -- the body's
	// binding -- so the head is silently grounded with the body's value
	// instead of the aggregate result (total(10) instead of total(3) in that
	// example). Reject this shape at compile time instead of letting the
	// aggregate result be silently shadowed.
	if bound[string(ar.ResultVar)] {
		return fmt.Errorf("unsafe aggregate rule: result variable %s is also bound by the body; the aggregate result would be shadowed by the body's binding", ar.ResultVar)
	}

	for _, t := range ar.Head.Terms {
		v, ok := t.(datalog.Variable)
		if !ok || v == ar.ResultVar {
			continue
		}
		if !bound[string(v)] {
			return fmt.Errorf("unsafe aggregate rule: group-by variable %s not bound", string(v))
		}
	}

	if v, ok := ar.AggTerm.(datalog.Variable); ok {
		if !bound[string(v)] {
			return fmt.Errorf("unsafe aggregate rule: aggregated variable %s not bound", string(v))
		}
	}
	return nil
}

// checkBodySafety walks a rule/aggregate-rule body and returns the set of
// variables that end up bound by its positive atoms (joins, is-atoms, and
// binding builtins), after verifying that every negated atom, comparison
// constraint, and binding-builtin/external input is itself bound by some
// positive atom in the body. It does not check the head; callers apply their
// own head-shape-specific checks (see checkRuleSafety and
// checkAggRuleSafety) using the returned bound set.
func checkBodySafety(body []syntax.Atom, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin, externals map[string]externalPredicate) (map[string]bool, error) {
	bound := map[string]bool{}
	for _, a := range body {
		switch {
		case a.Negated && isConstraint(a) && !constraintBuiltinNames[a.Pred]:
			// Comparison operators (=, !=, <, >, <=, >=) cannot be negated;
			// use the inverse operator directly (!=, >=, etc.). Pure string
			// constraint builtins (@contains, @starts_with, @ends_with,
			// @regex_match, @ci_*) ARE allowed under negation and evaluated
			// inline by bodyItemCompare.
			return nil, fmt.Errorf("unsafe rule: cannot negate constraint %s; negated comparison atoms are not supported (use the inverse comparison operator, e.g. != for \"not =\", instead of negating)", a.Pred)
		case a.Negated && (isBindBuiltin(a, builtins) || isMultiBindBuiltin(a, multiBuiltins)):
			// Same compileBody mismatch as above, for binding builtins: a
			// negated builtin atom is routed to the negativeBody fact-join
			// path too, so the builtin body never runs and its output
			// variable is never bound by evaluation. But the
			// isBindBuiltin/isMultiBindBuiltin cases below (which don't look
			// at a.Negated) would mark that same output variable bound here
			// in safety analysis, so a rule like `r(X, V) :- p(X), not
			// @json_len(X, V).` passes checkRuleSafety (V looks bound) while
			// evaluation never binds V, silently dropping every head
			// (unification against an unbound V fails). Reject instead of
			// letting safety analysis and evaluation disagree.
			return nil, fmt.Errorf("unsafe rule: cannot negate builtin %s; negated atoms test membership in a relation, they cannot bind variables", a.Pred)
		case a.Negated && a.Pred == "is":
			return nil, fmt.Errorf("unsafe rule: cannot negate 'is' expression; negated atoms test membership in a relation")
		case a.Pred == "is":
			if len(a.Terms) != 1 {
				return nil, fmt.Errorf("invalid 'is' atom: expected 1 target term, got %d", len(a.Terms))
			}
			if a.Expr != nil {
				if err := checkExprSafety(a.Expr, bound); err != nil {
					return nil, err
				}
			}
			if v, ok := a.Terms[0].(datalog.Variable); ok {
				bound[string(v)] = true
			}
		case isBindBuiltin(a, builtins):
			if len(a.Terms) < 1 {
				return nil, fmt.Errorf("builtin %s: expected at least 1 argument, got 0", a.Pred)
			}
			// Input args (all except last) must be bound.
			for _, t := range a.Terms[:len(a.Terms)-1] {
				if v, ok := t.(datalog.Variable); ok {
					if !bound[string(v)] {
						return nil, fmt.Errorf("unsafe rule: variable %s in %s not bound", string(v), a.Pred)
					}
				}
			}
			// Output arg (last) becomes bound.
			if v, ok := a.Terms[len(a.Terms)-1].(datalog.Variable); ok {
				bound[string(v)] = true
			}
		case isMultiBindBuiltin(a, multiBuiltins):
			// Input args (all except the declared outputs) must be bound.
			nOut := multiBuiltins[a.Pred].outputs
			if len(a.Terms) < nOut {
				return nil, fmt.Errorf("builtin %s: expected at least %d args, got %d", a.Pred, nOut, len(a.Terms))
			}
			for _, t := range a.Terms[:len(a.Terms)-nOut] {
				if v, ok := t.(datalog.Variable); ok {
					if !bound[string(v)] {
						return nil, fmt.Errorf("unsafe rule: variable %s in %s not bound", string(v), a.Pred)
					}
				}
			}
			// Output args become bound.
			for _, t := range a.Terms[len(a.Terms)-nOut:] {
				if v, ok := t.(datalog.Variable); ok {
					bound[string(v)] = true
				}
			}
		case a.Negated, isConstraint(a):
			// Checked in second pass below.
		default:
			// Regular joins and external predicates bind all variables.
			if ep, ok := externals[a.Pred]; ok {
				if ep.arity != len(a.Terms) {
					return nil, fmt.Errorf("external predicate %s: expected arity %d, got %d", a.Pred, ep.arity, len(a.Terms))
				}
			}
			for _, t := range a.Terms {
				if v, ok := t.(datalog.Variable); ok {
					bound[string(v)] = true
				}
			}
		}
	}

	// Second pass: check negated atoms and comparisons. Negated atoms'
	// variables need only be bound by *some* positive atom in the body, not
	// one preceding them lexically -- evaluation defers all negation checks
	// to the end of the body (see compileBody/evalBodyRecursiveV), so
	// safety analysis must accept that ordering too.
	for _, a := range body {
		if !a.Negated && !isConstraint(a) {
			continue
		}
		for _, t := range a.Terms {
			if v, ok := t.(datalog.Variable); ok {
				name := string(v)
				if a.Negated && !isConstraint(a) && isAnonymousVar(name) {
					continue
				}
				if !bound[name] {
					label := "negated atom " + a.Pred
					if isConstraint(a) {
						if a.Negated {
							label = "negated constraint " + a.Pred
						} else {
							label = "comparison " + a.Pred
						}
					}
					return nil, fmt.Errorf("unsafe rule: variable %s in %s not bound", name, label)
				}
			}
		}
	}

	return bound, nil
}

// checkBodyBuiltins is the compile-time chokepoint for every "@"-prefixed
// body atom, catching two shapes that otherwise compile clean and silently
// derive zero facts forever -- indistinguishable from "no matching data":
//
//  1. An unrecognized "@" predicate (typically a typo, e.g. @json_ge instead
//     of @json_get). The parser reserves "@" for builtins (validateHeadAtom
//     rejects an "@" head), but checkBodySafety/compileBody route anything
//     that isn't a known constraint, bind builtin, or multi-bind builtin
//     through the ordinary join case: it parses and compiles as a join
//     against a predicate that (being a typo) never has any facts, so the
//     rule derives nothing and Compile never complains.
//  2. A wrong-arity call to a builtin this package itself defines (the four
//     string constraints and the always-registered JSON destructuring
//     builtins) -- e.g. @contains(X) with one argument. Every one of these
//     has a fixed, statically-known shape and validates its own arity at
//     RUNTIME with a `len(...) != N` guard that just returns false/no
//     results on mismatch (checkConstraintV's `len(terms) < 2`, jsonGet's
//     `len(inputs) != 2`, ...), so the mismatch is silent there too.
//     constraintBuiltinArity (eval.go) and builtinBuiltinArity (json.go) are
//     the authoritative arity tables this check is driven from -- the same
//     ones the runtime code's own shape assumptions rely on -- rather than a
//     hand-maintained parallel list that could drift from them.
//
// A caller-registered builtin (WithBuiltin/WithMultiBuiltin outside this
// package) has no declared arity anywhere in the Option API, so its calls
// cannot be arity-checked here; only the name-recognition check (1) applies
// to those. isMultiBindBuiltin/isBindBuiltin already recognize them by name,
// so they never fall into the "unknown builtin" branch below.
func checkBodyBuiltins(body []syntax.Atom, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin, externals map[string]externalPredicate) error {
	for _, a := range body {
		if a.Pred == "is" || !strings.HasPrefix(a.Pred, "@") {
			continue
		}
		switch {
		case isExternalPred(a, externals):
			// A registered external predicate is a legitimate body atom even
			// with an @-prefixed name (WithExternal imposes no name
			// restriction). Its arity is already enforced in checkBodySafety,
			// so recognizing it by name here is enough to keep it out of the
			// "unknown builtin" branch below.
		case constraintBuiltinNames[a.Pred]:
			if want, ok := constraintBuiltinArity[a.Pred]; ok && len(a.Terms) != want {
				return fmt.Errorf("builtin %s: expected %d argument(s), got %d", a.Pred, want, len(a.Terms))
			}
			if a.Pred == "@regex_match" && len(a.Terms) == 2 {
				// Only a constant pattern can be validated now; a variable
				// pattern (bound at runtime from a fact/join) is only known
				// once evaluation supplies a value, so its validation stays
				// at cachedRegexp's runtime compile -- see checkConstraintV.
				if pat, ok := a.Terms[1].(datalog.String); ok {
					if _, err := regexp.Compile(string(pat)); err != nil {
						return fmt.Errorf("builtin @regex_match: invalid pattern %q: %w", string(pat), err)
					}
				}
			}
		case isBindBuiltin(a, builtins):
			if want, ok := builtinBuiltinArity[a.Pred]; ok && len(a.Terms) != want {
				return fmt.Errorf("builtin %s: expected %d argument(s), got %d", a.Pred, want, len(a.Terms))
			}
		case isMultiBindBuiltin(a, multiBuiltins):
			if want, ok := builtinBuiltinArity[a.Pred]; ok && len(a.Terms) != want {
				return fmt.Errorf("builtin %s: expected %d argument(s), got %d", a.Pred, want, len(a.Terms))
			}
		default:
			return fmt.Errorf("unknown builtin %s", a.Pred)
		}
	}
	return nil
}

// checkRuleArity rejects any atom (head, fact, or body literal) wider than
// interned.MaxFactArity. The interned representation stores fact values and
// compiled atom terms in fixed [MaxFactArity] arrays, so this is the single
// compile-time gate that keeps every downstream consumer
// (CompileAtomV, HashAndGroundV, InternFact, ...) within bounds; without it
// a wide atom compiles cleanly and panics with an index-out-of-range at
// Transform time. Queries are covered too: they evaluate by compiling a
// synthetic rule through this same path.
func checkRuleArity(head syntax.Atom, body []syntax.Atom) error {
	check := func(a syntax.Atom) error {
		if len(a.Terms) > interned.MaxFactArity {
			return fmt.Errorf("atom %s has arity %d, exceeds maximum %d",
				a.Pred, len(a.Terms), interned.MaxFactArity)
		}
		return nil
	}
	if err := check(head); err != nil {
		return err
	}
	for _, a := range body {
		if err := check(a); err != nil {
			return err
		}
	}
	return nil
}

// countVarOccurrences counts total occurrences of each variable name across an
// optional head atom, optional aggregate term, and rule/query body.
func countVarOccurrences(head *syntax.Atom, aggTerm datalog.Term, body []syntax.Atom) map[string]int {
	counts := map[string]int{}
	addTerms := func(terms []datalog.Term) {
		for _, t := range terms {
			if v, ok := t.(datalog.Variable); ok {
				counts[string(v)]++
			}
		}
	}
	var addExpr func(expr syntax.Expr)
	addExpr = func(expr syntax.Expr) {
		switch e := expr.(type) {
		case syntax.TermExpr:
			addTerms([]datalog.Term{e.Term})
		case syntax.BinExpr:
			addExpr(e.Left)
			addExpr(e.Right)
		}
	}
	if head != nil {
		addTerms(head.Terms)
	}
	if aggTerm != nil {
		addTerms([]datalog.Term{aggTerm})
	}
	for _, a := range body {
		addTerms(a.Terms)
		if a.Expr != nil {
			addExpr(a.Expr)
		}
	}
	return counts
}

// wildcardVarSet returns the set of single-occurrence anonymous/don't-care
// variables that do not need a VarSub slot. Single-occurrence ?0/?1/...
// (parser-generated from ? and _) are always wildcards; when includeUnderscore
// is true, single-occurrence _Name don't-care variables are also treated as
// wildcards. Pattern intermediates always appear at least twice (once in the
// enclosing atom and once in a desugared @json_* builtin), so they retain slots.
func wildcardVarSet(counts map[string]int, includeUnderscore bool) map[string]bool {
	var wildcards map[string]bool
	for name, n := range counts {
		if n != 1 {
			continue
		}
		if isAnonymousVar(name) || (includeUnderscore && strings.HasPrefix(name, "_")) {
			if wildcards == nil {
				wildcards = make(map[string]bool)
			}
			wildcards[name] = true
		}
	}
	return wildcards
}

// checkRuleVarLimit errors when a rule uses more distinct non-wildcard
// variables than the evaluator's fixed-size substitution supports.
// Destructuring patterns consume fresh variables for intermediates (count >= 2),
// while standalone anonymous `?`/`_`/`_Ignored` wildcards occupy no VarSub slot.
func checkRuleVarLimit(head syntax.Atom, aggTerm datalog.Term, body []syntax.Atom) error {
	counts := countVarOccurrences(&head, aggTerm, body)
	wildcards := wildcardVarSet(counts, true)
	nonWildcard := len(counts) - len(wildcards)
	if nonWildcard > interned.MaxRuleVars {
		return fmt.Errorf("rule %s uses %d distinct variables (including pattern intermediates); the maximum is %d",
			head.Pred, nonWildcard, interned.MaxRuleVars)
	}
	return nil
}

// isAnonymousVar returns true for parser-generated anonymous variables (?0, ?1, ...).
func isAnonymousVar(name string) bool {
	return strings.HasPrefix(name, "?") && len(name) > 1 && name[1] >= '0' && name[1] <= '9'
}

// checkExprSafety verifies all variables in an arithmetic expression are bound.
func checkExprSafety(expr syntax.Expr, bound map[string]bool) error {
	switch e := expr.(type) {
	case syntax.TermExpr:
		if v, ok := e.Term.(datalog.Variable); ok {
			if !bound[string(v)] {
				return fmt.Errorf("unsafe rule: variable %s in is-expression not bound by positive atom", string(v))
			}
		}
	case syntax.BinExpr:
		if err := checkExprSafety(e.Left, bound); err != nil {
			return err
		}
		return checkExprSafety(e.Right, bound)
	}
	return nil
}

// checkRuleTypes validates constant types and arities in a rule against declarations.
func checkRuleTypes(r syntax.Rule, ds datalog.DeclarationSet) error {
	if err := ds.CheckAtom(r.Head.Pred, r.Head.Terms); err != nil {
		return fmt.Errorf("rule head: %w", err)
	}
	for _, a := range r.Body {
		if isConstraint(a) || a.Pred == "is" {
			continue
		}
		if err := ds.CheckAtom(a.Pred, a.Terms); err != nil {
			return fmt.Errorf("rule body: %w", err)
		}
	}
	return nil
}

// checkAggRuleTypes validates constant types and arities in an aggregate rule against declarations.
func checkAggRuleTypes(ar syntax.AggregateRule, ds datalog.DeclarationSet) error {
	if err := ds.CheckAtom(ar.Head.Pred, ar.Head.Terms); err != nil {
		return fmt.Errorf("aggregate rule head: %w", err)
	}
	for _, a := range ar.Body {
		if isConstraint(a) || a.Pred == "is" {
			continue
		}
		if err := ds.CheckAtom(a.Pred, a.Terms); err != nil {
			return fmt.Errorf("aggregate rule body: %w", err)
		}
	}
	return nil
}
