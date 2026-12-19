package seminaive

import (
	"context"
	"encoding/binary"
	"fmt"
	"iter"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	"swdunlop.dev/pkg/datalog/syntax"
)

// pushdownState tracks lazy EDB materialization across strata for a single
// Transform call whose input implements datalog.PushdownDatabase.
type pushdownState struct {
	pdb           datalog.PushdownDatabase
	edbPreds      map[datalog.PredArity]bool
	pureEDB       map[datalog.PredArity]bool
	mixedPreds    map[datalog.PredArity]bool
	derivedHeads  map[datalog.PredArity]bool
	derivedDone   map[datalog.PredArity]bool // derived predicates whose defining strata have finished
	readyPreds    map[datalog.PredArity]bool // predicates fully materialized so far (safe as anchors)
	safeProj      map[datalog.PredArity][]bool
	fullLoaded    map[datalog.PredArity]bool
	fetchedSingle map[datalog.PredArity]map[string]map[uint64]bool // pa -> "pos|rangeKey" -> already-fetched dict IDs
	fetchedTuples map[datalog.PredArity]map[string]map[string]bool // pa -> "posKey|rangeKey" -> already-fetched encoded ID tuples
	usedPredNames map[string]bool                                  // all predicate names present in input/ruleset/synth
	nextSubqID    int                                              // monotonic counter for synthetic _subq_N relations
}

func (t *transformer) initPushdownState(pdb datalog.PushdownDatabase) *pushdownState {
	ps := &pushdownState{
		pdb:           pdb,
		edbPreds:      make(map[datalog.PredArity]bool),
		pureEDB:       make(map[datalog.PredArity]bool),
		mixedPreds:    make(map[datalog.PredArity]bool),
		derivedHeads:  make(map[datalog.PredArity]bool),
		derivedDone:   make(map[datalog.PredArity]bool),
		readyPreds:    make(map[datalog.PredArity]bool),
		safeProj:      make(map[datalog.PredArity][]bool),
		fullLoaded:    make(map[datalog.PredArity]bool),
		fetchedSingle: make(map[datalog.PredArity]map[string]map[uint64]bool),
		fetchedTuples: make(map[datalog.PredArity]map[string]map[string]bool),
		usedPredNames: make(map[string]bool),
	}

	for pred, arity := range pdb.Predicates() {
		ps.edbPreds[datalog.PredArity{Name: pred, Arity: arity}] = true
		ps.usedPredNames[pred] = true
	}
	for d := range pdb.Declarations() {
		ps.usedPredNames[d.Name] = true
		if !d.DocOnly {
			ps.edbPreds[datalog.PredArity{Name: d.Name, Arity: len(d.Terms)}] = true
		}
	}

	for _, r := range t.rules {
		ps.derivedHeads[datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}] = true
		ps.usedPredNames[r.Head.Pred] = true
		for _, a := range r.Body {
			ps.usedPredNames[a.Pred] = true
		}
	}
	for _, ar := range t.aggRules {
		ps.derivedHeads[datalog.PredArity{Name: ar.Head.Pred, Arity: len(ar.Head.Terms)}] = true
		ps.usedPredNames[ar.Head.Pred] = true
		for _, a := range ar.Body {
			ps.usedPredNames[a.Pred] = true
		}
	}

	assertedPreds := make(map[datalog.PredArity]bool)
	for _, f := range t.facts {
		pa := datalog.PredArity{Name: f.Name, Arity: len(f.Terms)}
		assertedPreds[pa] = true
		ps.usedPredNames[f.Name] = true
	}

	for pa := range ps.edbPreds {
		// Lattice predicates are eagerly loaded and folded into l.mem so
		// superseded base EDB rows are never resurrected by layeredDatabase.
		if _, isLat := t.lattices[latticeKey{pred: pa.Name, arity: pa.Arity}]; isLat {
			ps.fullLoaded[pa] = true
			if !ps.derivedHeads[pa] {
				ps.readyPreds[pa] = true
			}
			continue
		}
		if ps.derivedHeads[pa] || assertedPreds[pa] {
			ps.mixedPreds[pa] = true
		} else {
			ps.pureEDB[pa] = true
		}
	}

	// Non-EDB, non-derived predicates (e.g. ground facts asserted in the ruleset)
	// are already completely present in existing before stratum 0.
	for pa := range assertedPreds {
		if !ps.derivedHeads[pa] && !ps.edbPreds[pa] {
			ps.readyPreds[pa] = true
		}
	}

	// Compute program-wide safe column projections per EDB predicate.
	ps.computeSafeProjections(t)
	return ps
}

// computeSafeProjections determines, for each EDB predicate, which term
// positions are observed anywhere in the program. To preserve exact semantics:
//   - If Provenance is enabled, disable projection (all columns required so
//     Explain renders real values instead of null placeholders).
//   - If a predicate appears in any aggregate body, disable projection (so
//     count/sum/avg over anonymous wildcards never collapses distinct tuples).
//   - If a predicate is mixed EDB+IDB, disable projection.
//   - Otherwise, project the union of all referenced positions across all rules.
func (ps *pushdownState) computeSafeProjections(t *transformer) {
	if t.provenance {
		return
	}
	noProj := make(map[datalog.PredArity]bool)
	for pa := range ps.mixedPreds {
		noProj[pa] = true
	}
	for _, ar := range t.aggRules {
		for _, a := range ar.Body {
			if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) {
				continue
			}
			noProj[datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}] = true
		}
	}

	for _, r := range t.rules {
		// Count total occurrences of each variable name across the whole rule.
		varCounts := make(map[string]int)
		countTerms := func(terms []datalog.Term) {
			for _, term := range terms {
				if v, ok := term.(datalog.Variable); ok {
					varCounts[string(v)]++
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

		for _, a := range r.Body {
			if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) {
				continue
			}
			pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
			if !ps.edbPreds[pa] || noProj[pa] {
				continue
			}
			mask := ps.safeProj[pa]
			if mask == nil {
				mask = make([]bool, pa.Arity)
				ps.safeProj[pa] = mask
			}
			for i, term := range a.Terms {
				switch v := term.(type) {
				case datalog.Constant:
					mask[i] = true
				case datalog.Variable:
					name := string(v)
					// Any variable referenced more than once (including parser-generated
					// ?N destructuring intermediates bound by @json_get/@json_type/etc.)
					// must be projected; true wildcards occur once (varCounts == 1).
					if varCounts[name] > 1 {
						mask[i] = true
					}
				}
			}
		}
	}

	// Clear masks that require all columns (nil == full projection).
	for pa, mask := range ps.safeProj {
		allTrue := true
		for _, b := range mask {
			if !b {
				allTrue = false
				break
			}
		}
		if allTrue {
			delete(ps.safeProj, pa)
		}
	}
}

// loadFromPushdown initializes dict, existing, and declarations without eagerly
// scanning non-lattice predicates from the PushdownDatabase. Lattice predicates
// present in pdb are eagerly loaded so seedFromExisting folds them and
// layeredDatabase serves only winning folded values.
func (t *transformer) loadFromPushdown(ctx context.Context, pdb datalog.PushdownDatabase) (*interned.Dict, interned.InternedFactSet, []datalog.Declaration, error) {
	if err := ctx.Err(); err != nil {
		return nil, interned.InternedFactSet{}, nil, err
	}
	dict := interned.NewDict()
	existing := interned.NewInternedFactSet()

	var decls []datalog.Declaration
	seenArity := map[string]bool{}
	for d := range pdb.Declarations() {
		k := declArityKey(d.Name, len(d.Terms))
		if !seenArity[k] {
			seenArity[k] = true
			decls = append(decls, d)
		}
	}

	// Eagerly load any .lattice predicates present in the pushdown EDB.
	if len(t.lattices) > 0 {
		edbPreds := make(map[datalog.PredArity]bool)
		for pred, arity := range pdb.Predicates() {
			edbPreds[datalog.PredArity{Name: pred, Arity: arity}] = true
		}
		for _, d := range decls {
			if !d.DocOnly {
				edbPreds[datalog.PredArity{Name: d.Name, Arity: len(d.Terms)}] = true
			}
		}
		for lk := range t.lattices {
			if err := ctx.Err(); err != nil {
				return nil, interned.InternedFactSet{}, nil, err
			}
			pa := datalog.PredArity{Name: lk.pred, Arity: lk.arity}
			if !edbPreds[pa] {
				continue
			}
			q := datalog.PushdownQuery{Predicate: pa.Name, Arity: pa.Arity}
			for row, err := range pdb.QueryPushdown(ctx, q) {
				if err != nil {
					return nil, interned.InternedFactSet{}, nil, err
				}
				if err := ctx.Err(); err != nil {
					return nil, interned.InternedFactSet{}, nil, err
				}
				ifact, err := dict.InternFact(datalog.Fact{Name: pa.Name, Terms: row})
				if err != nil {
					return nil, interned.InternedFactSet{}, nil, fmt.Errorf("intern lattice fact: %w", err)
				}
				existing.Add(ifact)
			}
		}
	}

	for i, f := range t.facts {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, interned.InternedFactSet{}, nil, err
			}
		}
		ifact, err := dict.InternFact(f)
		if err != nil {
			return nil, interned.InternedFactSet{}, nil, fmt.Errorf("intern fact: %w", err)
		}
		existing.Add(ifact)
	}
	t.internRuleConstants(dict)
	return dict, existing, decls, nil
}

// materializeStratumEDB lazily fetches every EDB predicate needed by stratum s,
// honoring AccessPatternDatabase binding requirements first (so anchor tables
// always run before key-constrained tables like DynamoDB) and breaking ties by
// AccessPattern.Cost and RowEstimator.
//
// In a recursive stratum, any key-constrained EDB predicate whose required
// binding comes from the stratum's own recursive head(s) is returned in
// recursiveEDB (along with stratumFetched) so the fixpoint loop can probe it
// incrementally per delta instead of issuing an unbound scan before iteration 0.
func (t *transformer) materializeStratumEDB(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) (recursiveEDB []datalog.PredArity, stratumFetched map[datalog.PredArity]bool, err error) {
	// Collect all EDB (pred, arity) pairs referenced in this stratum.
	neededSet := make(map[datalog.PredArity]bool)
	collectNeeded := func(body []syntax.Atom) {
		for _, a := range body {
			if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) || isExternalPred(a, t.externals) {
				continue
			}
			pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
			if ps.edbPreds[pa] && !ps.fullLoaded[pa] {
				neededSet[pa] = true
			}
		}
	}
	for _, r := range s.rules {
		collectNeeded(r.Body)
	}
	for _, ar := range s.aggRules {
		collectNeeded(ar.Body)
	}
	stratumFetched = make(map[datalog.PredArity]bool)
	if len(neededSet) == 0 {
		return nil, stratumFetched, nil
	}

	estimator, _ := ps.pdb.(datalog.RowEstimator)
	apd, _ := ps.pdb.(datalog.AccessPatternDatabase)

	stratumHeads := make(map[datalog.PredArity]bool)
	for _, r := range s.rules {
		stratumHeads[datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}] = true
	}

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
			return nil, nil, err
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
			if bestCost, ok := t.stratumAccessPatternCost(ps, s, pa, pats, stratumFetched, nil); ok {
				est, okEst := estimateOf(pa)
				ready = append(ready, cand{idx: i, pa: pa, hasCost: true, cost: bestCost, hasEst: okEst, est: est})
			}
		}

		if len(ready) == 0 {
			// Check whether remaining predicates can be probed incrementally
			// during recursive fixpoint evaluation using this stratum's own
			// head predicates as delta anchors.
			if len(stratumHeads) > 0 && apd != nil {
				allRecursive := true
				for _, pa := range remaining {
					pats, hasPats := apd.AccessPatterns(pa.Name, pa.Arity)
					if !hasPats || len(pats) == 0 {
						allRecursive = false
						return nil, nil, fmt.Errorf("pushdown %s/%d: no access pattern satisfied (requires bound positions matching one of %s)",
							pa.Name, pa.Arity, formatAccessPatterns(pats))
					}
					if _, ok := t.stratumAccessPatternCost(ps, s, pa, pats, stratumFetched, stratumHeads); !ok {
						allRecursive = false
						return nil, nil, fmt.Errorf("pushdown %s/%d: no access pattern satisfied (requires bound positions matching one of %s)",
							pa.Name, pa.Arity, formatAccessPatterns(pats))
					}
				}
				if allRecursive {
					sort.Slice(remaining, func(i, j int) bool {
						if remaining[i].Name != remaining[j].Name {
							return remaining[i].Name < remaining[j].Name
						}
						return remaining[i].Arity < remaining[j].Arity
					})
					return remaining, stratumFetched, nil
				}
			}
			pa := remaining[0]
			var pats []datalog.AccessPattern
			if apd != nil {
				pats, _ = apd.AccessPatterns(pa.Name, pa.Arity)
			}
			return nil, nil, fmt.Errorf("pushdown %s/%d: no access pattern satisfied (requires bound positions matching one of %s)",
				pa.Name, pa.Arity, formatAccessPatterns(pats))
		}

		sort.Slice(ready, func(i, j int) bool {
			// Prefer unconstrained/cheaper-access-pattern candidates, then smallest RowEstimator.
			if ready[i].hasCost != ready[j].hasCost {
				return !ready[i].hasCost // unconstrained anchors run before key-constrained lookups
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
		if err := t.fetchStratumEDBPredicate(ctx, ps, s, pick.pa, stratumFetched, nil, 0, dict, existing, existing); err != nil {
			return nil, nil, err
		}
		stratumFetched[pick.pa] = true
		remaining = append(remaining[:pick.idx], remaining[pick.idx+1:]...)
	}

	return nil, stratumFetched, nil
}

// probeRecursiveStratumEDB fetches newly discovered delta bindings for
// recursive key-constrained EDB predicates on each semi-naive iteration.
func (t *transformer) probeRecursiveStratumEDB(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	recursiveEDB []datalog.PredArity,
	stratumFetched map[datalog.PredArity]bool,
	iter int,
	dict *interned.Dict,
	existing interned.InternedFactSet,
	delta interned.InternedFactSet,
) error {
	stratumHeads := make(map[datalog.PredArity]bool)
	for _, r := range s.rules {
		stratumHeads[datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}] = true
	}
	for _, pa := range recursiveEDB {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := t.fetchStratumEDBPredicate(ctx, ps, s, pa, stratumFetched, stratumHeads, iter, dict, existing, delta); err != nil {
			return err
		}
	}
	return nil
}

type predOccurrence struct {
	body []syntax.Atom
	idx  int
}

func bestSatisfiedPattern(pats []datalog.AccessPattern, boundPos map[int]bool) (datalog.AccessPattern, int, bool) {
	var bestPat datalog.AccessPattern
	bestCost := math.MaxInt
	ok := false
	for _, p := range pats {
		sat := true
		for _, pos := range p.RequiredBound {
			if !boundPos[pos] {
				sat = false
				break
			}
		}
		if sat && (!ok || p.Cost < bestCost || (p.Cost == bestCost && len(p.RequiredBound) > len(bestPat.RequiredBound))) {
			bestPat = p
			bestCost = p.Cost
			ok = true
		}
	}
	return bestPat, bestCost, ok
}

func patternKey(p datalog.AccessPattern) string {
	if len(p.RequiredBound) == 0 {
		return ""
	}
	pos := slices.Clone(p.RequiredBound)
	slices.Sort(pos)
	return encodePosKey(pos)
}

func formatAccessPatterns(pats []datalog.AccessPattern) string {
	if len(pats) == 0 {
		return "[]"
	}
	parts := make([]string, len(pats))
	for i, p := range pats {
		parts[i] = fmt.Sprintf("%v", p.RequiredBound)
	}
	return strings.Join(parts, " or ")
}

func (t *transformer) canAnchorAtom(
	ps *pushdownState,
	pa datalog.PredArity,
	other syntax.Atom,
	stratumFetched map[datalog.PredArity]bool,
	recursiveHeads map[datalog.PredArity]bool,
) bool {
	if other.Negated || isConstraint(other) || other.Pred == "is" {
		return false
	}
	if isBindBuiltin(other, t.builtins) || isMultiBindBuiltin(other, t.multiBuiltins) || isExternalPred(other, t.externals) {
		return false
	}
	otherPA := datalog.PredArity{Name: other.Pred, Arity: len(other.Terms)}
	if otherPA == pa {
		return false
	}
	if recursiveHeads != nil && recursiveHeads[otherPA] {
		return true
	}
	if ps.readyPreds[otherPA] {
		return true
	}
	if ps.fullLoaded[otherPA] || (stratumFetched != nil && stratumFetched[otherPA]) {
		return !ps.derivedHeads[otherPA] || ps.derivedDone[otherPA]
	}
	if !ps.edbPreds[otherPA] && !ps.derivedHeads[otherPA] {
		return true
	}
	return false
}

// occurrenceBoundPositions returns the exact-bound term positions for a single
// occurrence of pa at body[ai], given the currently available anchors.
func (t *transformer) occurrenceBoundPositions(
	ps *pushdownState,
	body []syntax.Atom,
	ai int,
	pa datalog.PredArity,
	stratumFetched map[datalog.PredArity]bool,
	recursiveHeads map[datalog.PredArity]bool,
) map[int]bool {
	a := body[ai]
	occBound := make(map[int]bool)
	for pos, term := range a.Terms {
		switch tv := term.(type) {
		case datalog.Constant:
			occBound[pos] = true
		case datalog.Variable:
			varName := string(tv)
			if isAnonymousVar(varName) {
				continue
			}
			for _, cAtom := range body {
				if !cAtom.Negated && cAtom.Pred == "=" && len(cAtom.Terms) == 2 {
					if _, ok := matchVarConstEq(cAtom, varName); ok {
						occBound[pos] = true
						break
					}
				}
			}
			if occBound[pos] {
				continue
			}
			for oi, other := range body {
				if oi == ai || !t.canAnchorAtom(ps, pa, other, stratumFetched, recursiveHeads) {
					continue
				}
				for _, ot := range other.Terms {
					if ov, ok := ot.(datalog.Variable); ok && string(ov) == varName {
						occBound[pos] = true
						break
					}
				}
				if occBound[pos] {
					break
				}
			}
		}
	}
	return occBound
}

func (t *transformer) collectStratumOccurrences(s stratum, pa datalog.PredArity) []predOccurrence {
	var occs []predOccurrence
	collect := func(body []syntax.Atom) {
		for ai, a := range body {
			if a.Pred != pa.Name || len(a.Terms) != pa.Arity {
				continue
			}
			if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) || isExternalPred(a, t.externals) {
				continue
			}
			occs = append(occs, predOccurrence{body: body, idx: ai})
		}
	}
	for _, r := range s.rules {
		collect(r.Body)
	}
	for _, ar := range s.aggRules {
		collect(ar.Body)
	}
	return occs
}

// stratumAccessPatternCost verifies that EVERY occurrence of pa in stratum s
// satisfies at least one AccessPattern in pats (allowing different occurrences
// in the same stratum to use different patterns, e.g. Table PK vs GSI PK).
// Returns the worst (maximum) best-pattern cost across occurrences.
func (t *transformer) stratumAccessPatternCost(
	ps *pushdownState,
	s stratum,
	pa datalog.PredArity,
	pats []datalog.AccessPattern,
	stratumFetched map[datalog.PredArity]bool,
	recursiveHeads map[datalog.PredArity]bool,
) (int, bool) {
	occs := t.collectStratumOccurrences(s, pa)
	if len(occs) == 0 {
		return 0, true
	}
	maxCost := 0
	for _, occ := range occs {
		occBound := t.occurrenceBoundPositions(ps, occ.body, occ.idx, pa, stratumFetched, recursiveHeads)
		_, cost, ok := bestSatisfiedPattern(pats, occBound)
		if !ok {
			return 0, false
		}
		if cost > maxCost {
			maxCost = cost
		}
	}
	return maxCost, true
}

func (t *transformer) fetchStratumEDBPredicate(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	pa datalog.PredArity,
	stratumFetched map[datalog.PredArity]bool,
	recursiveHeads map[datalog.PredArity]bool,
	iter int,
	dict *interned.Dict,
	existing interned.InternedFactSet,
	delta interned.InternedFactSet,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	occs := t.collectStratumOccurrences(s, pa)
	if len(occs) == 0 {
		return nil
	}

	if apd, ok := ps.pdb.(datalog.AccessPatternDatabase); ok {
		if pats, hasPats := apd.AccessPatterns(pa.Name, pa.Arity); hasPats {
			if len(pats) == 0 {
				return fmt.Errorf("pushdown %s/%d: no access pattern satisfied (requires bound positions matching one of %s)",
					pa.Name, pa.Arity, formatAccessPatterns(pats))
			}
			groups := make(map[string][]predOccurrence)
			var groupOrder []string
			for _, occ := range occs {
				occBound := t.occurrenceBoundPositions(ps, occ.body, occ.idx, pa, stratumFetched, recursiveHeads)
				pat, _, sat := bestSatisfiedPattern(pats, occBound)
				if !sat {
					return fmt.Errorf("pushdown %s/%d: no access pattern satisfied (requires bound positions matching one of %s)",
						pa.Name, pa.Arity, formatAccessPatterns(pats))
				}
				pk := patternKey(pat)
				if _, exists := groups[pk]; !exists {
					groupOrder = append(groupOrder, pk)
				}
				groups[pk] = append(groups[pk], occ)
			}
			for _, pk := range groupOrder {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := t.fetchOccurrenceGroup(ctx, ps, pa, groups[pk], stratumFetched, recursiveHeads, iter, dict, existing, delta); err != nil {
					return err
				}
				if ps.fullLoaded[pa] {
					break
				}
			}
			return nil
		}
	}

	return t.fetchOccurrenceGroup(ctx, ps, pa, occs, stratumFetched, recursiveHeads, iter, dict, existing, delta)
}

func (t *transformer) fetchOccurrenceGroup(
	ctx context.Context,
	ps *pushdownState,
	pa datalog.PredArity,
	occs []predOccurrence,
	stratumFetched map[datalog.PredArity]bool,
	recursiveHeads map[datalog.PredArity]bool,
	iter int,
	dict *interned.Dict,
	existing interned.InternedFactSet,
	delta interned.InternedFactSet,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Accumulate bound sets, correlated bound tuple sets, and ranges across
	// all active occurrences in this pattern group.
	boundIDs := make(map[int]map[uint64]bool)
	boundVeto := make(map[int]bool)
	rangeHull := make(map[int]*datalog.RangeTerm)
	rangeVeto := make(map[int]bool)

	type tupleSetAccum struct {
		positions []int
		tuples    map[string][]uint64
	}
	tupleSets := make(map[string]*tupleSetAccum)
	tupleVeto := make(map[string]bool)
	occCount := 0

	mergeRangeIntoHull := func(pos int, occRange datalog.RangeTerm) {
		if rangeVeto[pos] {
			return
		}
		if prev, exists := rangeHull[pos]; !exists {
			cp := occRange
			rangeHull[pos] = &cp
		} else {
			merged, ok := unionRangeTerm(*prev, occRange)
			if !ok {
				rangeVeto[pos] = true
				delete(rangeHull, pos)
			} else {
				*prev = merged
			}
		}
	}

	processOccurrencePass := func(occ predOccurrence, deltaAtomIdx int) {
		body := occ.body
		ai := occ.idx
		a := body[ai]

		factsForAnchor := func(oi int, other syntax.Atom) []interned.InternedFact {
			predID := dict.Intern(other.Pred)
			if deltaAtomIdx >= 0 && oi == deltaAtomIdx {
				return delta.Get(predID, len(other.Terms))
			}
			return existing.Get(predID, len(other.Terms))
		}

		// Phase 1: compute per-position anchor intersections for this occurrence+pass.
		// Within a single conjunctive body, a variable must satisfy EVERY positive
		// anchor and equality constraint that mentions it. If any anchored position
		// has an empty intersection (e.g. a 0-row anchor), this occurrence+pass
		// cannot fire and is skipped cleanly.
		occPosIDs := make(map[int]map[uint64]bool)
		occPosAnchored := make(map[int]bool)
		constPos := make(map[int]uint64)

		for pos, term := range a.Terms {
			switch tv := term.(type) {
			case datalog.Constant:
				cid := dict.InternConstant(tv)
				constPos[pos] = cid
				occPosIDs[pos] = map[uint64]bool{cid: true}
				occPosAnchored[pos] = true

			case datalog.Variable:
				varName := string(tv)
				if isAnonymousVar(varName) {
					continue
				}
				var posIDs map[uint64]bool
				anchored := false

				intersectWithConst := func(cid uint64) {
					if !anchored {
						posIDs = map[uint64]bool{cid: true}
						anchored = true
						constPos[pos] = cid
						return
					}
					if !posIDs[cid] {
						clear(posIDs)
						delete(constPos, pos)
						return
					}
					posIDs = map[uint64]bool{cid: true}
					constPos[pos] = cid
				}

				for _, cAtom := range body {
					if cAtom.Negated || cAtom.Pred != "=" || len(cAtom.Terms) != 2 {
						continue
					}
					if c, ok := matchVarConstEq(cAtom, varName); ok {
						intersectWithConst(dict.InternConstant(c))
					}
				}

				for oi, other := range body {
					if oi == ai || !t.canAnchorAtom(ps, pa, other, stratumFetched, recursiveHeads) {
						continue
					}
					for j, ot := range other.Terms {
						if ov, ok := ot.(datalog.Variable); ok && string(ov) == varName {
							facts := factsForAnchor(oi, other)
							if !anchored {
								posIDs = make(map[uint64]bool, len(facts))
								for k := range facts {
									posIDs[facts[k].Values[j]] = true
								}
								anchored = true
							} else if len(posIDs) > 0 {
								if len(facts) == 0 {
									clear(posIDs)
									delete(constPos, pos)
								} else {
									next := make(map[uint64]bool, min(len(posIDs), len(facts)))
									for k := range facts {
										v := facts[k].Values[j]
										if posIDs[v] {
											next[v] = true
										}
									}
									posIDs = next
									if len(posIDs) == 0 {
										delete(constPos, pos)
									}
								}
							}
						}
					}
				}

				if anchored {
					if len(posIDs) == 0 {
						// Unsatisfiable conjunction for this occurrence+pass.
						return
					}
					occPosIDs[pos] = posIDs
					occPosAnchored[pos] = true
				}
			}
		}

		// Phase 2: commit this satisfiable occurrence+pass into group accumulators.
		occCount++
		for pos, term := range a.Terms {
			if occPosAnchored[pos] {
				if boundIDs[pos] == nil {
					boundIDs[pos] = make(map[uint64]bool, len(occPosIDs[pos]))
				}
				for id := range occPosIDs[pos] {
					boundIDs[pos][id] = true
				}
			} else {
				boundVeto[pos] = true
			}

			switch tv := term.(type) {
			case datalog.Constant:
				if isOrderableRangeConstant(tv) {
					mergeRangeIntoHull(pos, datalog.RangeTerm{
						Position:     pos,
						Min:          tv,
						MinInclusive: true,
						Max:          tv,
						MaxInclusive: true,
					})
				} else {
					rangeVeto[pos] = true
					delete(rangeHull, pos)
				}
			case datalog.Variable:
				varName := string(tv)
				if isAnonymousVar(varName) {
					rangeVeto[pos] = true
					delete(rangeHull, pos)
					continue
				}
				occRange, hasRange := extractBodyRangeForVar(body, varName, pos)
				if !hasRange {
					rangeVeto[pos] = true
					delete(rangeHull, pos)
				} else {
					mergeRangeIntoHull(pos, occRange)
				}
			}
		}

		// Phase 3: correlated multi-column BoundTuples extraction.
		occTupleKeys := make(map[string]bool)
		for oi, other := range body {
			if oi == ai || !t.canAnchorAtom(ps, pa, other, stratumFetched, recursiveHeads) {
				continue
			}
			var posMap []struct {
				aPos     int
				otherCol int
			}
			for pos, term := range a.Terms {
				v, ok := term.(datalog.Variable)
				if !ok || isAnonymousVar(string(v)) {
					continue
				}
				if _, isConst := constPos[pos]; isConst {
					continue
				}
				for j, ot := range other.Terms {
					if ov, ok := ot.(datalog.Variable); ok && ov == v {
						posMap = append(posMap, struct {
							aPos     int
							otherCol int
						}{aPos: pos, otherCol: j})
						break
					}
				}
			}
			totalCols := len(posMap) + len(constPos)
			if len(posMap) == 0 || totalCols < 2 {
				continue
			}
			positions := make([]int, 0, totalCols)
			colSource := make(map[int]int, len(posMap)) // aPos -> otherCol
			for _, pm := range posMap {
				positions = append(positions, pm.aPos)
				colSource[pm.aPos] = pm.otherCol
			}
			for cpos := range constPos {
				positions = append(positions, cpos)
			}
			slices.Sort(positions)
			pk := encodePosKey(positions)
			occTupleKeys[pk] = true
			if tupleVeto[pk] {
				continue
			}
			acc := tupleSets[pk]
			if acc == nil {
				if occCount > 1 {
					// Earlier occurrence did not constrain this position tuple.
					tupleVeto[pk] = true
					continue
				}
				acc = &tupleSetAccum{
					positions: positions,
					tuples:    make(map[string][]uint64),
				}
				tupleSets[pk] = acc
			}
			facts := factsForAnchor(oi, other)
			for k := range facts {
				ids := make([]uint64, len(positions))
				keep := true
				for idx, pos := range positions {
					if cid, isConst := constPos[pos]; isConst {
						ids[idx] = cid
					} else {
						v := facts[k].Values[colSource[pos]]
						if allowed := occPosIDs[pos]; allowed != nil && !allowed[v] {
							keep = false
							break
						}
						ids[idx] = v
					}
				}
				if !keep {
					continue
				}
				tk := encodeIDTuple(ids)
				if _, dup := acc.tuples[tk]; !dup {
					acc.tuples[tk] = ids
				}
			}
		}
		// Also handle purely constant multi-column keys (e.g. a("pk", "sk", V)).
		if len(constPos) >= 2 {
			positions := make([]int, 0, len(constPos))
			for cpos := range constPos {
				positions = append(positions, cpos)
			}
			slices.Sort(positions)
			pk := encodePosKey(positions)
			occTupleKeys[pk] = true
			if !tupleVeto[pk] {
				acc := tupleSets[pk]
				if acc == nil {
					if occCount > 1 {
						tupleVeto[pk] = true
					} else {
						acc = &tupleSetAccum{
							positions: positions,
							tuples:    make(map[string][]uint64),
						}
						tupleSets[pk] = acc
					}
				}
				if acc != nil {
					ids := make([]uint64, len(positions))
					for idx, pos := range positions {
						ids[idx] = constPos[pos]
					}
					acc.tuples[encodeIDTuple(ids)] = ids
				}
			}
		}
		// Veto any tuple key that this occurrence did not constrain.
		for pk := range tupleSets {
			if !occTupleKeys[pk] {
				tupleVeto[pk] = true
				delete(tupleSets, pk)
			}
		}
	}

	for _, occ := range occs {
		if recursiveHeads == nil || iter == 0 {
			processOccurrencePass(occ, -1)
			continue
		}
		// Semi-naive delta probing: for each positive recursive anchor atom in
		// occ.body that received new delta facts, probe with that anchor reading
		// delta and all other anchors reading existing.
		for oi, other := range occ.body {
			if oi == occ.idx || !t.canAnchorAtom(ps, pa, other, stratumFetched, recursiveHeads) {
				continue
			}
			otherPA := datalog.PredArity{Name: other.Pred, Arity: len(other.Terms)}
			if !recursiveHeads[otherPA] {
				continue
			}
			if len(delta.Get(dict.Intern(other.Pred), len(other.Terms))) == 0 {
				continue
			}
			processOccurrencePass(occ, oi)
		}
	}

	if occCount == 0 {
		return nil
	}

	q := datalog.PushdownQuery{
		Predicate: pa.Name,
		Arity:     pa.Arity,
		Projected: ps.safeProj[pa],
	}

	// Build Bound terms (respecting boundVeto).
	boundPositions := make([]int, 0, len(boundIDs))
	for pos := range boundIDs {
		if !boundVeto[pos] {
			boundPositions = append(boundPositions, pos)
		}
	}
	sort.Ints(boundPositions)

	for _, pos := range boundPositions {
		ids := boundIDs[pos]
		vals := make([]datalog.Constant, 0, len(ids))
		for id := range ids {
			vals = append(vals, dict.ResolveConstant(id))
		}
		q.Bound = append(q.Bound, datalog.BoundTerm{
			Position: pos,
			Values:   vals,
		})
	}

	// Build Range terms (respecting rangeVeto; skip positions already exact-bound).
	rangePositions := make([]int, 0, len(rangeHull))
	for pos := range rangeHull {
		if !rangeVeto[pos] && (boundVeto[pos] || boundIDs[pos] == nil) {
			rangePositions = append(rangePositions, pos)
		}
	}
	sort.Ints(rangePositions)
	for _, pos := range rangePositions {
		q.Ranges = append(q.Ranges, *rangeHull[pos])
	}
	rangeKey := encodeRangesKey(q.Ranges)

	// Build correlated BoundTuples (respecting tupleVeto and deduplicating
	// already-fetched composite keys across strata/recursive iterations only
	// when every exact-bound column is covered by that tuple set).
	tupleKeys := make([]string, 0, len(tupleSets))
	for pk := range tupleSets {
		if !tupleVeto[pk] {
			tupleKeys = append(tupleKeys, pk)
		}
	}
	sort.Strings(tupleKeys)
	var singleTuplePK string
	var tupleCacheKey string
	var newTupleKeys []string
	if len(tupleKeys) == 1 {
		pk := tupleKeys[0]
		acc := tupleSets[pk]
		posSet := make(map[int]bool, len(acc.positions))
		for _, p := range acc.positions {
			posSet[p] = true
		}
		allBoundCovered := true
		for _, bt := range q.Bound {
			if !posSet[bt.Position] {
				allBoundCovered = false
				break
			}
		}
		if allBoundCovered {
			singleTuplePK = pk
			tupleCacheKey = pk + "|" + rangeKey
		}
	}
	for _, pk := range tupleKeys {
		acc := tupleSets[pk]
		var already map[string]bool
		if pk == singleTuplePK && ps.fetchedTuples[pa] != nil {
			already = ps.fetchedTuples[pa][tupleCacheKey]
		}
		tuples := make([][]datalog.Constant, 0, len(acc.tuples))
		var keptIDs [][]uint64
		for tk, ids := range acc.tuples {
			if already != nil && already[tk] {
				continue
			}
			if pk == singleTuplePK {
				newTupleKeys = append(newTupleKeys, tk)
				keptIDs = append(keptIDs, ids)
			}
			row := make([]datalog.Constant, len(ids))
			for i, id := range ids {
				row[i] = dict.ResolveConstant(id)
			}
			tuples = append(tuples, row)
		}
		q.BoundTuples = append(q.BoundTuples, datalog.BoundTupleSet{
			Positions: acc.positions,
			Tuples:    tuples,
		})
		// Keep q.Bound synchronized with the deduplicated BoundTuples so
		// backends inspecting q.Bound also avoid re-fetching cached keys.
		if pk == singleTuplePK && already != nil {
			posToTupleIdx := make(map[int]int, len(acc.positions))
			for i, p := range acc.positions {
				posToTupleIdx[p] = i
			}
			for bi := range q.Bound {
				ti := posToTupleIdx[q.Bound[bi].Position]
				seenCol := make(map[uint64]bool, len(keptIDs))
				vals := make([]datalog.Constant, 0, len(keptIDs))
				for _, ids := range keptIDs {
					id := ids[ti]
					if !seenCol[id] {
						seenCol[id] = true
						vals = append(vals, dict.ResolveConstant(id))
					}
				}
				q.Bound[bi].Values = vals
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	// Fast exit: any empty BoundTerm or BoundTupleSet means no row can match.
	for _, bt := range q.Bound {
		if len(bt.Values) == 0 {
			return nil
		}
	}
	for _, bts := range q.BoundTuples {
		if len(bts.Tuples) == 0 {
			return nil
		}
	}

	// Cross-stratum / recursive delta deduplication for single-column equality probes:
	// keyed by (pos, rangeKey) so recursive walks with sort-key prefixes (e.g.
	// @starts_with(SK, "EDGE#")) also deduplicate previously-visited keys.
	var singleCacheKey string
	var newSingleIDs []uint64
	if len(q.Bound) == 1 && len(q.BoundTuples) == 0 {
		singleBoundPos := q.Bound[0].Position
		singleCacheKey = fmt.Sprintf("%d|%s", singleBoundPos, rangeKey)
		if prevMap := ps.fetchedSingle[pa]; prevMap != nil && prevMap[singleCacheKey] != nil {
			already := prevMap[singleCacheKey]
			var deltaVals []datalog.Constant
			for id := range boundIDs[singleBoundPos] {
				if !already[id] {
					newSingleIDs = append(newSingleIDs, id)
					deltaVals = append(deltaVals, dict.ResolveConstant(id))
				}
			}
			if len(deltaVals) == 0 {
				return nil // all requested keys are already in existing!
			}
			q.Bound[0].Values = deltaVals
		} else {
			for id := range boundIDs[singleBoundPos] {
				newSingleIDs = append(newSingleIDs, id)
			}
		}
	}

	// Execute pushdown query and intern matching rows into existing.
	for row, err := range ps.pdb.QueryPushdown(ctx, q) {
		if err != nil {
			return fmt.Errorf("pushdown %s/%d: %w", pa.Name, pa.Arity, err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(row) != pa.Arity {
			return fmt.Errorf("pushdown %s/%d: expected tuple of arity %d, got %d", pa.Name, pa.Arity, pa.Arity, len(row))
		}
		ifact, err := dict.InternFact(datalog.Fact{Name: pa.Name, Terms: row})
		if err != nil {
			return fmt.Errorf("pushdown %s/%d: %w", pa.Name, pa.Arity, err)
		}
		existing.Add(ifact)
	}

	if len(q.Bound) == 0 && len(q.BoundTuples) == 0 && len(q.Ranges) == 0 {
		ps.fullLoaded[pa] = true
	} else if singleTuplePK != "" && len(newTupleKeys) > 0 {
		if ps.fetchedTuples[pa] == nil {
			ps.fetchedTuples[pa] = make(map[string]map[string]bool)
		}
		if ps.fetchedTuples[pa][tupleCacheKey] == nil {
			ps.fetchedTuples[pa][tupleCacheKey] = make(map[string]bool)
		}
		for _, tk := range newTupleKeys {
			ps.fetchedTuples[pa][tupleCacheKey][tk] = true
		}
	} else if singleCacheKey != "" && len(newSingleIDs) > 0 {
		if ps.fetchedSingle[pa] == nil {
			ps.fetchedSingle[pa] = make(map[string]map[uint64]bool)
		}
		if ps.fetchedSingle[pa][singleCacheKey] == nil {
			ps.fetchedSingle[pa][singleCacheKey] = make(map[uint64]bool)
		}
		for _, id := range newSingleIDs {
			ps.fetchedSingle[pa][singleCacheKey][id] = true
		}
	}

	return nil
}

func encodePosKey(positions []int) string {
	var buf strings.Builder
	for i, p := range positions {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(strconv.Itoa(p))
	}
	return buf.String()
}

func encodeRangesKey(ranges []datalog.RangeTerm) string {
	if len(ranges) == 0 {
		return ""
	}
	var buf strings.Builder
	for i, r := range ranges {
		if i > 0 {
			buf.WriteByte(';')
		}
		buf.WriteString(strconv.Itoa(r.Position))
		buf.WriteByte(':')
		if r.Min != nil {
			if r.MinInclusive {
				buf.WriteByte('[')
			} else {
				buf.WriteByte('(')
			}
			writeCanonicalConstantKey(&buf, r.Min)
		}
		buf.WriteByte(',')
		if r.Max != nil {
			writeCanonicalConstantKey(&buf, r.Max)
			if r.MaxInclusive {
				buf.WriteByte(']')
			} else {
				buf.WriteByte(')')
			}
		}
		if r.Prefix != "" {
			buf.WriteString("|P:")
			buf.WriteString(strconv.Itoa(len(r.Prefix)))
			buf.WriteByte(':')
			buf.WriteString(r.Prefix)
		}
	}
	return buf.String()
}

func isOrderableRangeConstant(c datalog.Constant) bool {
	switch v := c.(type) {
	case datalog.Integer, datalog.Uint, datalog.String:
		return true
	case datalog.Float:
		return !math.IsNaN(float64(v))
	default:
		return false
	}
}

func encodeIDTuple(ids []uint64) string {
	buf := make([]byte, 0, len(ids)*8)
	for _, id := range ids {
		buf = binary.LittleEndian.AppendUint64(buf, id)
	}
	return string(buf)
}

func matchVarConstEq(a syntax.Atom, varName string) (datalog.Constant, bool) {
	if v, ok := a.Terms[0].(datalog.Variable); ok && string(v) == varName {
		if c, ok := a.Terms[1].(datalog.Constant); ok {
			return c, true
		}
	}
	if v, ok := a.Terms[1].(datalog.Variable); ok && string(v) == varName {
		if c, ok := a.Terms[0].(datalog.Constant); ok {
			return c, true
		}
	}
	return nil, false
}

// extractBodyRangeForVar inspects comparison and @starts_with constraints in
// body targeting varName against constants, intersecting them into one RangeTerm.
func extractBodyRangeForVar(body []syntax.Atom, varName string, pos int) (datalog.RangeTerm, bool) {
	rt := datalog.RangeTerm{Position: pos}
	found := false

	applyLower := func(c datalog.Constant, inclusive bool) {
		found = true
		if rt.Min == nil {
			rt.Min = c
			rt.MinInclusive = inclusive
			return
		}
		if cmpVal, ok := compareValues(interned.ConstantToAny(c), interned.ConstantToAny(rt.Min)); ok {
			if cmpVal > 0 || (cmpVal == 0 && !inclusive) {
				rt.Min = c
				rt.MinInclusive = inclusive
			}
		}
	}
	applyUpper := func(c datalog.Constant, inclusive bool) {
		found = true
		if rt.Max == nil {
			rt.Max = c
			rt.MaxInclusive = inclusive
			return
		}
		if cmpVal, ok := compareValues(interned.ConstantToAny(c), interned.ConstantToAny(rt.Max)); ok {
			if cmpVal < 0 || (cmpVal == 0 && !inclusive) {
				rt.Max = c
				rt.MaxInclusive = inclusive
			}
		}
	}

	for _, a := range body {
		if a.Negated || len(a.Terms) != 2 {
			continue
		}
		switch a.Pred {
		case "@starts_with":
			if v, ok := a.Terms[0].(datalog.Variable); ok && string(v) == varName {
				if s, ok := a.Terms[1].(datalog.String); ok && string(s) != "" {
					found = true
					if len(string(s)) > len(rt.Prefix) {
						rt.Prefix = string(s)
					}
				}
			}
		case "=":
			if c, ok := matchVarConstEq(a, varName); ok && isOrderableRangeConstant(c) {
				applyLower(c, true)
				applyUpper(c, true)
			}
		case ">", ">=", "<", "<=":
			v0, isV0 := a.Terms[0].(datalog.Variable)
			c1, isC1 := a.Terms[1].(datalog.Constant)
			if isV0 && isC1 && string(v0) == varName && isOrderableRangeConstant(c1) {
				switch a.Pred {
				case ">":
					applyLower(c1, false)
				case ">=":
					applyLower(c1, true)
				case "<":
					applyUpper(c1, false)
				case "<=":
					applyUpper(c1, true)
				}
				continue
			}
			c0, isC0 := a.Terms[0].(datalog.Constant)
			v1, isV1 := a.Terms[1].(datalog.Variable)
			if isC0 && isV1 && string(v1) == varName && isOrderableRangeConstant(c0) {
				switch a.Pred {
				case "<":
					applyLower(c0, false)
				case "<=":
					applyLower(c0, true)
				case ">":
					applyUpper(c0, false)
				case ">=":
					applyUpper(c0, true)
				}
			}
		}
	}

	return rt, found
}

// unionRangeTerm computes the convex hull of two RangeTerms on the same
// position across multiple occurrences of a predicate in a stratum. Returns
// (zero, false) if the union is completely unbounded.
func unionRangeTerm(a, b datalog.RangeTerm) (datalog.RangeTerm, bool) {
	out := datalog.RangeTerm{Position: a.Position}
	if a.Min != nil && b.Min != nil {
		if cmpVal, ok := compareValues(interned.ConstantToAny(a.Min), interned.ConstantToAny(b.Min)); ok {
			switch {
			case cmpVal < 0:
				out.Min, out.MinInclusive = a.Min, a.MinInclusive
			case cmpVal > 0:
				out.Min, out.MinInclusive = b.Min, b.MinInclusive
			default:
				out.Min, out.MinInclusive = a.Min, a.MinInclusive || b.MinInclusive
			}
		}
	}
	if a.Max != nil && b.Max != nil {
		if cmpVal, ok := compareValues(interned.ConstantToAny(a.Max), interned.ConstantToAny(b.Max)); ok {
			switch {
			case cmpVal > 0:
				out.Max, out.MaxInclusive = a.Max, a.MaxInclusive
			case cmpVal < 0:
				out.Max, out.MaxInclusive = b.Max, b.MaxInclusive
			default:
				out.Max, out.MaxInclusive = a.Max, a.MaxInclusive || b.MaxInclusive
			}
		}
	}
	if a.Prefix != "" && b.Prefix != "" {
		out.Prefix = longestCommonPrefix(a.Prefix, b.Prefix)
	}
	if out.Min == nil && out.Max == nil && out.Prefix == "" {
		return datalog.RangeTerm{}, false
	}
	return out, true
}

func longestCommonPrefix(a, b string) string {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return a[:i]
}

// filterOutPureEDB builds a fact set containing only non-pure-EDB facts (i.e.
// derived IDB and ruleset-asserted facts) for the memory layer of a layered
// output database, so partial pushdown slices of pure EDB tables are never
// leaked from memory.
func filterOutPureEDB(dict *interned.Dict, existing interned.InternedFactSet, pureEDB map[datalog.PredArity]bool) interned.InternedFactSet {
	out := interned.NewInternedFactSet()
	for key := range existing.ByPred {
		pred := dict.Resolve(key.Pred).(string)
		if pureEDB[datalog.PredArity{Name: pred, Arity: key.Arity}] {
			continue
		}
		for _, f := range existing.Get(key.Pred, key.Arity) {
			out.Add(f)
		}
	}
	return out
}

// constantsEqual compares two datalog.Constant values using dictionary identity
// semantics (structural Canonical() equality for *Composite, NaN == NaN, and
// numeric equality across Integer/Uint/Float via compareValues).
func constantsEqual(a, b datalog.Constant) bool {
	if ca, ok := a.(*datalog.Composite); ok {
		cb, ok := b.(*datalog.Composite)
		return ok && ca != nil && cb != nil && ca.Canonical() == cb.Canonical()
	}
	if _, ok := b.(*datalog.Composite); ok {
		return false
	}
	if fa, ok := a.(datalog.Float); ok {
		if fb, ok := b.(datalog.Float); ok && math.IsNaN(float64(fa)) && math.IsNaN(float64(fb)) {
			return true
		}
	}
	if a == b {
		return true
	}
	c, ok := compareValues(interned.ConstantToAny(a), interned.ConstantToAny(b))
	return ok && c == 0
}

// layeredDatabase combines an in-memory IDB/asserted database with an
// underlying PushdownDatabase. Pure EDB predicates always delegate directly to
// edb (never returning partial pushdown slices from mem); pure IDB predicates
// serve from mem; mixed EDB+IDB predicates merge and deduplicate both layers.
//
// Lifecycle: layeredDatabase retains a non-owning reference to edb and never
// closes it. Callers own edb's lifecycle and must keep it open for as long as
// the returned database (or its Provenance) is queried.
type layeredDatabase struct {
	mem        datalog.Database
	edb        datalog.PushdownDatabase
	pureEDB    map[datalog.PredArity]bool
	mixedPreds map[datalog.PredArity]bool
	decls      []datalog.Declaration
	prov       *Provenance
}

var (
	_ datalog.Database              = (*layeredDatabase)(nil)
	_ datalog.PushdownDatabase      = (*layeredDatabase)(nil)
	_ datalog.AccessPatternDatabase = (*layeredDatabase)(nil)
	_ datalog.CountedDatabase       = (*layeredDatabase)(nil)
	_ datalog.RowEstimator          = (*layeredDatabase)(nil)
	_ ProvenanceDatabase            = (*layeredDatabase)(nil)
)

func (l *layeredDatabase) Provenance() *Provenance { return l.prov }

func (l *layeredDatabase) AccessPatterns(pred string, arity int) ([]datalog.AccessPattern, bool) {
	pa := datalog.PredArity{Name: pred, Arity: arity}
	if l.pureEDB[pa] || l.mixedPreds[pa] {
		if apd, ok := l.edb.(datalog.AccessPatternDatabase); ok {
			return apd.AccessPatterns(pred, arity)
		}
	}
	return nil, false
}

func (l *layeredDatabase) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		for _, d := range l.decls {
			if !yield(d) {
				return
			}
		}
	}
}

func (l *layeredDatabase) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		seen := make(map[datalog.PredArity]bool)
		for pred, arity := range l.mem.Predicates() {
			pa := datalog.PredArity{Name: pred, Arity: arity}
			if seen[pa] {
				continue
			}
			seen[pa] = true
			if !yield(pred, arity) {
				return
			}
		}
		for pred, arity := range l.edb.Predicates() {
			pa := datalog.PredArity{Name: pred, Arity: arity}
			if seen[pa] {
				continue
			}
			seen[pa] = true
			if !yield(pred, arity) {
				return
			}
		}
	}
}

func (l *layeredDatabase) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	pa := datalog.PredArity{Name: pred, Arity: arity}
	if l.pureEDB[pa] {
		return l.edb.Facts(ctx, pred, arity)
	}
	if !l.mixedPreds[pa] {
		return l.mem.Facts(ctx, pred, arity)
	}
	return func(yield func([]datalog.Constant, error) bool) {
		seen := interned.NewDict()
		seenSet := interned.NewInternedFactSet()
		emit := func(row []datalog.Constant) bool {
			ifact, err := seen.InternFact(datalog.Fact{Name: pred, Terms: row})
			if err == nil {
				fk := interned.InternedFactHash(ifact)
				if _, dup := seenSet.Index[fk]; dup {
					return true
				}
				seenSet.Add(ifact)
			}
			return yield(row, nil)
		}
		for row, err := range l.edb.Facts(ctx, pred, arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !emit(row) {
				return
			}
		}
		for row, err := range l.mem.Facts(ctx, pred, arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !emit(row) {
				return
			}
		}
	}
}

func (l *layeredDatabase) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	pa := datalog.PredArity{Name: pred, Arity: len(terms)}
	if l.pureEDB[pa] {
		return l.edb.Query(ctx, pred, terms...)
	}
	if !l.mixedPreds[pa] {
		return l.mem.Query(ctx, pred, terms...)
	}
	return func(yield func([]datalog.Constant, error) bool) {
		seen := interned.NewDict()
		seenSet := interned.NewInternedFactSet()
		emit := func(row []datalog.Constant) bool {
			ifact, err := seen.InternFact(datalog.Fact{Name: pred, Terms: row})
			if err == nil {
				fk := interned.InternedFactHash(ifact)
				if _, dup := seenSet.Index[fk]; dup {
					return true
				}
				seenSet.Add(ifact)
			}
			return yield(row, nil)
		}
		for row, err := range l.edb.Query(ctx, pred, terms...) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !emit(row) {
				return
			}
		}
		for row, err := range l.mem.Query(ctx, pred, terms...) {
			if err != nil {
				yield(nil, err)
				return
			}
			if !emit(row) {
				return
			}
		}
	}
}

func (l *layeredDatabase) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	pa := datalog.PredArity{Name: q.Predicate, Arity: q.Arity}
	if l.pureEDB[pa] {
		return l.edb.QueryPushdown(ctx, q)
	}
	if !l.mixedPreds[pa] {
		return func(yield func([]datalog.Constant, error) bool) {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			for _, bt := range q.Bound {
				if len(bt.Values) == 0 {
					return
				}
			}
			for _, bts := range q.BoundTuples {
				if len(bts.Tuples) == 0 {
					return
				}
			}
			for row, err := range l.mem.Facts(ctx, q.Predicate, q.Arity) {
				if err != nil {
					yield(nil, err)
					return
				}
				if err := ctx.Err(); err != nil {
					yield(nil, err)
					return
				}
				if datalog.MatchPushdownRow(row, q) {
					if !yield(row, nil) {
						return
					}
				}
			}
		}
	}
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		for _, bt := range q.Bound {
			if len(bt.Values) == 0 {
				return
			}
		}
		for _, bts := range q.BoundTuples {
			if len(bts.Tuples) == 0 {
				return
			}
		}
		seen := interned.NewDict()
		seenSet := interned.NewInternedFactSet()
		emit := func(row []datalog.Constant) bool {
			ifact, err := seen.InternFact(datalog.Fact{Name: q.Predicate, Terms: row})
			if err == nil {
				fk := interned.InternedFactHash(ifact)
				if _, dup := seenSet.Index[fk]; dup {
					return true
				}
				seenSet.Add(ifact)
			}
			return yield(row, nil)
		}
		for row, err := range l.edb.QueryPushdown(ctx, q) {
			if err != nil {
				yield(nil, err)
				return
			}
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			if !emit(row) {
				return
			}
		}
		for row, err := range l.mem.Facts(ctx, q.Predicate, q.Arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			if datalog.MatchPushdownRow(row, q) {
				out := row
				if len(q.Projected) == q.Arity {
					needMask := false
					for i, keep := range q.Projected {
						if !keep && i < len(row) {
							if _, isNull := row[i].(datalog.Null); !isNull {
								needMask = true
								break
							}
						}
					}
					if needMask {
						masked := make([]datalog.Constant, len(row))
						copy(masked, row)
						for i, keep := range q.Projected {
							if !keep && i < len(masked) {
								masked[i] = datalog.Null{}
							}
						}
						out = masked
					}
				}
				if !emit(out) {
					return
				}
			}
		}
	}
}

func (l *layeredDatabase) FactCount(pred string, arity int) int64 {
	pa := datalog.PredArity{Name: pred, Arity: arity}
	if l.pureEDB[pa] {
		if cd, ok := l.edb.(datalog.CountedDatabase); ok {
			return cd.FactCount(pred, arity)
		}
		return -1
	}
	if l.mixedPreds[pa] {
		return -1
	}
	if cd, ok := l.mem.(datalog.CountedDatabase); ok {
		return cd.FactCount(pred, arity)
	}
	return -1
}

func (l *layeredDatabase) PredicateCounts() iter.Seq2[datalog.PredArity, int64] {
	return func(yield func(datalog.PredArity, int64) bool) {
		seen := make(map[datalog.PredArity]bool)
		if cd, ok := l.mem.(datalog.CountedDatabase); ok {
			for pa, n := range cd.PredicateCounts() {
				seen[pa] = true
				if l.mixedPreds[pa] {
					n = -1
				}
				if !yield(pa, n) {
					return
				}
			}
		}
		if cd, ok := l.edb.(datalog.CountedDatabase); ok {
			for pa, n := range cd.PredicateCounts() {
				if seen[pa] {
					continue
				}
				seen[pa] = true
				if l.mixedPreds[pa] {
					n = -1
				}
				if !yield(pa, n) {
					return
				}
			}
		} else {
			for pred, arity := range l.edb.Predicates() {
				pa := datalog.PredArity{Name: pred, Arity: arity}
				if seen[pa] {
					continue
				}
				seen[pa] = true
				if !yield(pa, -1) {
					return
				}
			}
		}
	}
}

func (l *layeredDatabase) EstimateRows(pred string, arity int) (int64, bool) {
	pa := datalog.PredArity{Name: pred, Arity: arity}
	estimateEDB := func() (int64, bool) {
		if est, ok := l.edb.(datalog.RowEstimator); ok {
			if n, ok := est.EstimateRows(pred, arity); ok {
				return n, true
			}
		}
		if cd, ok := l.edb.(datalog.CountedDatabase); ok {
			if n := cd.FactCount(pred, arity); n >= 0 {
				return n, true
			}
		}
		return 0, false
	}
	if l.pureEDB[pa] {
		return estimateEDB()
	}
	if l.mixedPreds[pa] {
		edbN, ok := estimateEDB()
		if !ok {
			return 0, false
		}
		var memN int64
		if cd, ok := l.mem.(datalog.CountedDatabase); ok {
			if n := cd.FactCount(pred, arity); n >= 0 {
				memN = int64(n)
			}
		}
		return edbN + memN, true
	}
	if cd, ok := l.mem.(datalog.CountedDatabase); ok {
		if n := cd.FactCount(pred, arity); n >= 0 {
			return int64(n), true
		}
	}
	return 0, false
}
