package seminaive

import (
	"context"
	"fmt"
	"iter"
	"math"
	"sort"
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
	readyPreds    map[datalog.PredArity]bool // predicates fully materialized so far (safe as anchors)
	safeProj      map[datalog.PredArity][]bool
	fullLoaded    map[datalog.PredArity]bool
	fetchedSingle map[datalog.PredArity]map[int]map[uint64]bool // pa -> pos -> already-fetched dict IDs
}

func (t *transformer) initPushdownState(pdb datalog.PushdownDatabase) *pushdownState {
	ps := &pushdownState{
		pdb:           pdb,
		edbPreds:      make(map[datalog.PredArity]bool),
		pureEDB:       make(map[datalog.PredArity]bool),
		mixedPreds:    make(map[datalog.PredArity]bool),
		derivedHeads:  make(map[datalog.PredArity]bool),
		readyPreds:    make(map[datalog.PredArity]bool),
		safeProj:      make(map[datalog.PredArity][]bool),
		fullLoaded:    make(map[datalog.PredArity]bool),
		fetchedSingle: make(map[datalog.PredArity]map[int]map[uint64]bool),
	}

	for pred, arity := range pdb.Predicates() {
		ps.edbPreds[datalog.PredArity{Name: pred, Arity: arity}] = true
	}
	for d := range pdb.Declarations() {
		if !d.DocOnly {
			ps.edbPreds[datalog.PredArity{Name: d.Name, Arity: len(d.Terms)}] = true
		}
	}

	for _, r := range t.rules {
		ps.derivedHeads[datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}] = true
	}
	for _, ar := range t.aggRules {
		ps.derivedHeads[datalog.PredArity{Name: ar.Head.Pred, Arity: len(ar.Head.Terms)}] = true
	}

	assertedPreds := make(map[datalog.PredArity]bool)
	for _, f := range t.facts {
		pa := datalog.PredArity{Name: f.Name, Arity: len(f.Terms)}
		assertedPreds[pa] = true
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
			pa := datalog.PredArity{Name: lk.pred, Arity: lk.arity}
			if !edbPreds[pa] {
				continue
			}
			q := datalog.PushdownQuery{Predicate: pa.Name, Arity: pa.Arity}
			for row, err := range pdb.QueryPushdown(ctx, q) {
				if err != nil {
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

	for _, f := range t.facts {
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
// ordering intra-stratum EDB predicates smallest-first (via RowEstimator) so
// small tables can anchor large tables within the same rule.
func (t *transformer) materializeStratumEDB(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) error {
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
	if len(neededSet) == 0 {
		return nil
	}

	// Sort EDB predicates smallest-first so tiny tables (e.g. processes) are
	// fetched first and can anchor huge tables (e.g. files) in single-rule joins.
	estimator, _ := ps.pdb.(datalog.RowEstimator)
	needed := make([]datalog.PredArity, 0, len(neededSet))
	for pa := range neededSet {
		needed = append(needed, pa)
	}
	sort.Slice(needed, func(i, j int) bool {
		ei, okI := int64(math.MaxInt64), false
		ej, okJ := int64(math.MaxInt64), false
		if estimator != nil {
			if v, ok := estimator.EstimateRows(needed[i].Name, needed[i].Arity); ok {
				ei, okI = v, true
			}
			if v, ok := estimator.EstimateRows(needed[j].Name, needed[j].Arity); ok {
				ej, okJ = v, true
			}
		}
		if okI != okJ {
			return okI
		}
		if ei != ej {
			return ei < ej
		}
		if needed[i].Name != needed[j].Name {
			return needed[i].Name < needed[j].Name
		}
		return needed[i].Arity < needed[j].Arity
	})

	// Track which EDB predicates have already been materialized in this stratum
	// (so they can serve as anchors for larger EDB predicates in the same rule).
	stratumFetched := make(map[datalog.PredArity]bool)

	for _, pa := range needed {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := t.fetchStratumEDBPredicate(ctx, ps, s, pa, stratumFetched, dict, existing); err != nil {
			return err
		}
		stratumFetched[pa] = true
	}

	return nil
}

func (t *transformer) fetchStratumEDBPredicate(
	ctx context.Context,
	ps *pushdownState,
	s stratum,
	pa datalog.PredArity,
	stratumFetched map[datalog.PredArity]bool,
	dict *interned.Dict,
	existing interned.InternedFactSet,
) error {
	// Accumulate bound sets and ranges across all occurrences of pa in s.
	boundIDs := make(map[int]map[uint64]bool)
	boundVeto := make(map[int]bool)
	rangeHull := make(map[int]*datalog.RangeTerm)
	rangeVeto := make(map[int]bool)

	canAnchorFrom := func(other syntax.Atom) bool {
		if other.Negated || isConstraint(other) || other.Pred == "is" {
			return false
		}
		if isBindBuiltin(other, t.builtins) || isMultiBindBuiltin(other, t.multiBuiltins) || isExternalPred(other, t.externals) {
			return false
		}
		otherPA := datalog.PredArity{Name: other.Pred, Arity: len(other.Terms)}
		// Do not self-anchor from the same predicate we are currently fetching.
		if otherPA == pa {
			return false
		}
		// Safe if derived in a strictly earlier stratum (readyPreds), OR if an
		// EDB predicate already fully loaded or already fetched earlier in this
		// stratum (smallest-first order), OR if a non-EDB non-derived predicate.
		if ps.readyPreds[otherPA] {
			return true
		}
		if ps.fullLoaded[otherPA] || stratumFetched[otherPA] {
			// Only safe if other is not also derived in the current or a later stratum.
			return !ps.derivedHeads[otherPA]
		}
		if !ps.edbPreds[otherPA] && !ps.derivedHeads[otherPA] {
			return true
		}
		return false
	}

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

	processBody := func(body []syntax.Atom) {
		for ai, a := range body {
			if a.Pred != pa.Name || len(a.Terms) != pa.Arity {
				continue
			}
			if isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) {
				continue
			}

			for pos, term := range a.Terms {
				// 1. Equality / semi-join bound analysis for this occurrence.
				switch tv := term.(type) {
				case datalog.Constant:
					if boundIDs[pos] == nil {
						boundIDs[pos] = make(map[uint64]bool)
					}
					boundIDs[pos][dict.InternConstant(tv)] = true
					// Also include the constant as a point interval in rangeHull so
					// mixing a constant rule (`p(1)`) and a range rule (`p(X), X > 50`)
					// in the same stratum never prunes the constant match.
					switch tv.(type) {
					case datalog.Integer, datalog.Uint, datalog.Float, datalog.String:
						mergeRangeIntoHull(pos, datalog.RangeTerm{
							Position:     pos,
							Min:          tv,
							MinInclusive: true,
							Max:          tv,
							MaxInclusive: true,
						})
					default:
						rangeVeto[pos] = true
						delete(rangeHull, pos)
					}

				case datalog.Variable:
					varName := string(tv)
					if isAnonymousVar(varName) {
						boundVeto[pos] = true
						rangeVeto[pos] = true
						continue
					}

					anchored := false
					// Check equality constraint `Var = Const` or `Const = Var` in same body.
					for _, cAtom := range body {
						if cAtom.Negated || cAtom.Pred != "=" || len(cAtom.Terms) != 2 {
							continue
						}
						if c, ok := matchVarConstEq(cAtom, varName); ok {
							anchored = true
							if boundIDs[pos] == nil {
								boundIDs[pos] = make(map[uint64]bool)
							}
							boundIDs[pos][dict.InternConstant(c)] = true
						}
					}

					// Check join anchors from already-materialized positive atoms.
					if !anchored {
						for oi, other := range body {
							if oi == ai || !canAnchorFrom(other) {
								continue
							}
							for j, ot := range other.Terms {
								if ov, ok := ot.(datalog.Variable); ok && string(ov) == varName {
									anchored = true
									predID := dict.Intern(other.Pred)
									facts := existing.Get(predID, len(other.Terms))
									if boundIDs[pos] == nil {
										boundIDs[pos] = make(map[uint64]bool)
									}
									for k := range facts {
										boundIDs[pos][facts[k].Values[j]] = true
									}
								}
							}
						}
					}
					if !anchored {
						boundVeto[pos] = true
					}

					// 2. Range / @starts_with extraction for this occurrence.
					occRange, hasRange := extractBodyRangeForVar(body, varName, pos)
					if !hasRange {
						rangeVeto[pos] = true
						delete(rangeHull, pos)
					} else {
						mergeRangeIntoHull(pos, occRange)
					}
				}
			}
		}
	}

	for _, r := range s.rules {
		processBody(r.Body)
	}
	for _, ar := range s.aggRules {
		processBody(ar.Body)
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

	// Fast exit: any BoundTerm with 0 candidate values means no row can match!
	for _, bt := range q.Bound {
		if len(bt.Values) == 0 {
			return nil
		}
	}

	// Cross-stratum delta deduplication for single-column equality probes:
	// if we already fetched some keys for (pa, pos) in an earlier stratum, only
	// query the newly discovered keys!
	singleBoundPos := -1
	var newSingleIDs []uint64
	if len(q.Bound) == 1 && len(q.Ranges) == 0 {
		singleBoundPos = q.Bound[0].Position
		if prevMap := ps.fetchedSingle[pa]; prevMap != nil && prevMap[singleBoundPos] != nil {
			already := prevMap[singleBoundPos]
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
		if len(row) != pa.Arity {
			return fmt.Errorf("pushdown %s/%d: expected tuple of arity %d, got %d", pa.Name, pa.Arity, pa.Arity, len(row))
		}
		ifact, err := dict.InternFact(datalog.Fact{Name: pa.Name, Terms: row})
		if err != nil {
			return fmt.Errorf("pushdown %s/%d: %w", pa.Name, pa.Arity, err)
		}
		existing.Add(ifact)
	}

	if len(q.Bound) == 0 && len(q.Ranges) == 0 {
		ps.fullLoaded[pa] = true
	} else if singleBoundPos >= 0 {
		if ps.fetchedSingle[pa] == nil {
			ps.fetchedSingle[pa] = make(map[int]map[uint64]bool)
		}
		if ps.fetchedSingle[pa][singleBoundPos] == nil {
			ps.fetchedSingle[pa][singleBoundPos] = make(map[uint64]bool)
		}
		for _, id := range newSingleIDs {
			ps.fetchedSingle[pa][singleBoundPos][id] = true
		}
	}

	return nil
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
		case ">", ">=", "<", "<=":
			v0, isV0 := a.Terms[0].(datalog.Variable)
			c1, isC1 := a.Terms[1].(datalog.Constant)
			if isV0 && isC1 && string(v0) == varName {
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
			if isC0 && isV1 && string(v1) == varName {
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

// matchPushdownRow checks if a row satisfies a PushdownQuery (used when
// serving QueryPushdown against the in-memory IDB layer of layeredDatabase).
func matchPushdownRow(row []datalog.Constant, q datalog.PushdownQuery) bool {
	if len(row) != q.Arity {
		return false
	}
	for _, bt := range q.Bound {
		if bt.Position < 0 || bt.Position >= len(row) {
			return false
		}
		matched := false
		for _, cand := range bt.Values {
			if constantsEqual(row[bt.Position], cand) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, rt := range q.Ranges {
		if rt.Position < 0 || rt.Position >= len(row) {
			return false
		}
		rv := interned.ConstantToAny(row[rt.Position])
		if rt.Min != nil {
			c, ok := compareValues(rv, interned.ConstantToAny(rt.Min))
			if !ok || c < 0 || (c == 0 && !rt.MinInclusive) {
				return false
			}
		}
		if rt.Max != nil {
			c, ok := compareValues(rv, interned.ConstantToAny(rt.Max))
			if !ok || c > 0 || (c == 0 && !rt.MaxInclusive) {
				return false
			}
		}
		if rt.Prefix != "" {
			s, ok := row[rt.Position].(datalog.String)
			if !ok || !strings.HasPrefix(string(s), rt.Prefix) {
				return false
			}
		}
	}
	return true
}

// layeredDatabase combines an in-memory IDB/asserted database with an
// underlying PushdownDatabase. Pure EDB predicates always delegate directly to
// edb (never returning partial pushdown slices from mem); pure IDB predicates
// serve from mem; mixed EDB+IDB predicates merge and deduplicate both layers.
type layeredDatabase struct {
	mem        datalog.Database
	edb        datalog.PushdownDatabase
	pureEDB    map[datalog.PredArity]bool
	mixedPreds map[datalog.PredArity]bool
	decls      []datalog.Declaration
	prov       *Provenance
}

var (
	_ datalog.Database         = (*layeredDatabase)(nil)
	_ datalog.PushdownDatabase = (*layeredDatabase)(nil)
	_ datalog.CountedDatabase  = (*layeredDatabase)(nil)
	_ datalog.RowEstimator     = (*layeredDatabase)(nil)
	_ ProvenanceDatabase       = (*layeredDatabase)(nil)
)

func (l *layeredDatabase) Provenance() *Provenance { return l.prov }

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
			for row, err := range l.mem.Facts(ctx, q.Predicate, q.Arity) {
				if err != nil {
					yield(nil, err)
					return
				}
				if matchPushdownRow(row, q) {
					if !yield(row, nil) {
						return
					}
				}
			}
		}
	}
	return func(yield func([]datalog.Constant, error) bool) {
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
			if !emit(row) {
				return
			}
		}
		for row, err := range l.mem.Facts(ctx, q.Predicate, q.Arity) {
			if err != nil {
				yield(nil, err)
				return
			}
			if matchPushdownRow(row, q) {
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
	if l.pureEDB[pa] {
		if est, ok := l.edb.(datalog.RowEstimator); ok {
			return est.EstimateRows(pred, arity)
		}
		return 0, false
	}
	if l.mixedPreds[pa] {
		est, ok := l.edb.(datalog.RowEstimator)
		if !ok {
			return 0, false
		}
		edbN, ok := est.EstimateRows(pred, arity)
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
