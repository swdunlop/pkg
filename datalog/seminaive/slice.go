package seminaive

import (
	"fmt"
	"slices"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

// WithGoals restricts [Engine.Compile] to only the transitive rules, asserted
// facts, aggregate rules, and lattice declarations needed to derive the given
// goal predicates. Original rule indices are preserved in provenance
// [Derivation.RuleIndex] values so derivations still index the caller's full
// ruleset.
//
// Each goal matches exact (Name, Arity) when Arity >= 0, or every arity of
// Name present in the ruleset or declarations when Arity < 0.
func WithGoals(goals ...datalog.PredArity) Option {
	return func(e *Engine) {
		e.goals = append(e.goals, goals...)
	}
}

// Slice returns the minimal subset of ruleset needed to evaluate goals, along
// with the sorted list of base (input/EDB) predicates those rules transitively
// depend on. Named arguments are resolved using the Engine's declarations
// (see [WithDeclarations]) before computing arity-exact dependencies.
//
// When goals is empty, Slice returns the resolved ruleset and all base
// predicates referenced by it. A goal with Arity < 0 matches every arity of
// that predicate name present in ruleset or the Engine's declarations.
func (e *Engine) Slice(ruleset syntax.Ruleset, goals ...datalog.PredArity) (sliced syntax.Ruleset, basePreds []datalog.PredArity, err error) {
	if len(ruleset.Includes) > 0 {
		return syntax.Ruleset{}, nil, fmt.Errorf("unresolved .include directive %q: load multi-file rulesets with syntax.LoadFile or syntax.LoadFS before Slice", ruleset.Includes[0].Path)
	}
	resolved, err := syntax.ResolveNamedArgs(ruleset, e.decls)
	if err != nil {
		return syntax.Ruleset{}, nil, err
	}
	res := e.sliceResolved(resolved, goals)
	return res.ruleset, res.basePreds, nil
}

type sliceResult struct {
	ruleset     syntax.Ruleset
	ruleOrigIdx []int // original index into input ruleset.Rules for each entry in ruleset.Rules
	aggOrigIdx  []int // original index into input ruleset.AggRules for each entry in ruleset.AggRules
	basePreds   []datalog.PredArity
}

// sliceResolved computes the goal-directed dependency slice of a ruleset whose
// named arguments have already been resolved.
func (e *Engine) sliceResolved(rs syntax.Ruleset, goals []datalog.PredArity) sliceResult {
	// Index rules and aggregate rules by head PredArity.
	rulesByHead := make(map[datalog.PredArity][]int)
	aggByHead := make(map[datalog.PredArity][]int)
	hasHead := make(map[datalog.PredArity]bool)
	aritiesByName := make(map[string]map[int]bool)
	recordArity := func(pa datalog.PredArity) {
		if aritiesByName[pa.Name] == nil {
			aritiesByName[pa.Name] = make(map[int]bool)
		}
		aritiesByName[pa.Name][pa.Arity] = true
	}

	for i, r := range rs.Rules {
		pa := datalog.PredArity{Name: r.Head.Pred, Arity: r.Head.Arity()}
		rulesByHead[pa] = append(rulesByHead[pa], i)
		hasHead[pa] = true
		recordArity(pa)
	}
	for i, ar := range rs.AggRules {
		pa := datalog.PredArity{Name: ar.Head.Pred, Arity: ar.Head.Arity()}
		aggByHead[pa] = append(aggByHead[pa], i)
		hasHead[pa] = true
		recordArity(pa)
	}
	for _, ld := range rs.Lattices {
		recordArity(datalog.PredArity{Name: ld.Pred, Arity: len(ld.Columns)})
	}

	inDecls := make(map[datalog.PredArity]bool)
	for d := range e.decls.All() {
		pa := datalog.PredArity{Name: d.Name, Arity: len(d.Terms)}
		inDecls[pa] = true
		recordArity(pa)
	}

	isRelationalAtom := func(a syntax.Atom) bool {
		if a.Pred == "is" || isConstraint(a) || isBindBuiltin(a, e.builtins) || isMultiBindBuiltin(a, e.multiBuiltins) || isExternalPred(a, e.externals) {
			return false
		}
		return true
	}

	// Empty goals means keep the whole ruleset and report all referenced base preds.
	if len(goals) == 0 {
		needed := make(map[datalog.PredArity]bool)
		for pa := range hasHead {
			needed[pa] = true
		}
		for _, r := range rs.Rules {
			for _, a := range r.Body {
				if isRelationalAtom(a) {
					needed[datalog.PredArity{Name: a.Pred, Arity: a.Arity()}] = true
				}
			}
		}
		for _, ar := range rs.AggRules {
			for _, a := range ar.Body {
				if isRelationalAtom(a) {
					needed[datalog.PredArity{Name: a.Pred, Arity: a.Arity()}] = true
				}
			}
		}
		ruleIdx := make([]int, len(rs.Rules))
		for i := range ruleIdx {
			ruleIdx[i] = i
		}
		aggIdx := make([]int, len(rs.AggRules))
		for i := range aggIdx {
			aggIdx[i] = i
		}
		return sliceResult{
			ruleset: syntax.Ruleset{
				Rules:    rs.Rules,
				AggRules: rs.AggRules,
				Lattices: rs.Lattices,
			},
			ruleOrigIdx: ruleIdx,
			aggOrigIdx:  aggIdx,
			basePreds:   collectBasePreds(needed, hasHead, inDecls),
		}
	}

	// Backward BFS from goals across rule and aggregate bodies.
	needed := make(map[datalog.PredArity]bool)
	var queue []datalog.PredArity
	enqueue := func(pa datalog.PredArity) {
		if !needed[pa] {
			needed[pa] = true
			queue = append(queue, pa)
		}
	}

	for _, g := range goals {
		if g.Arity < 0 {
			for arity := range aritiesByName[g.Name] {
				enqueue(datalog.PredArity{Name: g.Name, Arity: arity})
			}
			continue
		}
		enqueue(g)
	}

	for len(queue) > 0 {
		pa := queue[0]
		queue = queue[1:]

		for _, idx := range rulesByHead[pa] {
			for _, a := range rs.Rules[idx].Body {
				if isRelationalAtom(a) {
					enqueue(datalog.PredArity{Name: a.Pred, Arity: a.Arity()})
				}
			}
		}
		for _, idx := range aggByHead[pa] {
			for _, a := range rs.AggRules[idx].Body {
				if isRelationalAtom(a) {
					enqueue(datalog.PredArity{Name: a.Pred, Arity: a.Arity()})
				}
			}
		}
	}

	var out syntax.Ruleset
	var ruleIdx []int
	for i, r := range rs.Rules {
		pa := datalog.PredArity{Name: r.Head.Pred, Arity: r.Head.Arity()}
		if needed[pa] {
			out.Rules = append(out.Rules, r)
			ruleIdx = append(ruleIdx, i)
		}
	}
	var aggIdx []int
	for i, ar := range rs.AggRules {
		pa := datalog.PredArity{Name: ar.Head.Pred, Arity: ar.Head.Arity()}
		if needed[pa] {
			out.AggRules = append(out.AggRules, ar)
			aggIdx = append(aggIdx, i)
		}
	}
	for _, ld := range rs.Lattices {
		pa := datalog.PredArity{Name: ld.Pred, Arity: len(ld.Columns)}
		if needed[pa] {
			out.Lattices = append(out.Lattices, ld)
		}
	}

	return sliceResult{
		ruleset:     out,
		ruleOrigIdx: ruleIdx,
		aggOrigIdx:  aggIdx,
		basePreds:   collectBasePreds(needed, hasHead, inDecls),
	}
}

func collectBasePreds(needed, hasHead, inDecls map[datalog.PredArity]bool) []datalog.PredArity {
	var base []datalog.PredArity
	for pa := range needed {
		if !hasHead[pa] || inDecls[pa] {
			base = append(base, pa)
		}
	}
	slices.SortFunc(base, func(a, b datalog.PredArity) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return a.Arity - b.Arity
	})
	return base
}
