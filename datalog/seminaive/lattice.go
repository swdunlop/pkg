package seminaive

import (
	"fmt"
	"math"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	"swdunlop.dev/pkg/datalog/syntax"
)

// latticeValueError is panicked by the lattice upsert path when a rule derives
// an invalid value (NaN, unsupported type like bool/composite, or mixed scalar
// families such as string + integer) for a lattice column. It unwinds through
// evalBodyRecursiveV and is recovered by recoverEvalError.
type latticeValueError struct {
	pred string
	col  string
	err  error
}

func (e latticeValueError) Error() string {
	return fmt.Sprintf("lattice %s column %s: %v", e.pred, e.col, e.err)
}

func (e latticeValueError) Unwrap() error { return e.err }

// latticeKey identifies a lattice declaration by (name, arity).
type latticeKey struct {
	pred  string
	arity int
}

// checkLatticeDecls validates all .lattice declarations in a ruleset and
// returns a lookup map keyed by (pred, arity).
func checkLatticeDecls(
	lattices []syntax.LatticeDecl,
	aggRules []syntax.AggregateRule,
	externals map[string]externalPredicate,
) (map[latticeKey]syntax.LatticeDecl, error) {
	if len(lattices) == 0 {
		return nil, nil
	}
	byKey := make(map[latticeKey]syntax.LatticeDecl, len(lattices))
	for _, l := range lattices {
		arity := l.Arity()
		if arity < 1 || arity > interned.MaxFactArity {
			return nil, fmt.Errorf("lattice %s: arity %d out of range [1, %d]", l.Pred, arity, interned.MaxFactArity)
		}
		hasOp := false
		for _, c := range l.Columns {
			if c.Op == syntax.LatticeMin || c.Op == syntax.LatticeMax {
				hasOp = true
				break
			}
		}
		if !hasOp {
			return nil, fmt.Errorf("lattice %s/%d: must declare at least one min or max column", l.Pred, arity)
		}
		k := latticeKey{pred: l.Pred, arity: arity}
		if _, dup := byKey[k]; dup {
			return nil, fmt.Errorf("duplicate .lattice declaration for %s/%d", l.Pred, arity)
		}
		if _, isExt := externals[l.Pred]; isExt {
			return nil, fmt.Errorf("lattice %s/%d: cannot declare an external predicate as a lattice", l.Pred, arity)
		}
		byKey[k] = l
	}
	for _, ar := range aggRules {
		k := latticeKey{pred: ar.Head.Pred, arity: len(ar.Head.Terms)}
		if _, isLat := byKey[k]; isLat {
			return nil, fmt.Errorf("lattice %s/%d: cannot also be derived by an aggregate rule", ar.Head.Pred, len(ar.Head.Terms))
		}
	}
	return byKey, nil
}

type latVarInfo struct {
	op      syntax.LatticeOp
	srcPred string
	srcCol  string
	atomIdx int
}

// checkLatticeStrata enforces compile-time soundness for lattice predicates
// within their defining recursive strata:
//
//  1. A non-lattice predicate in the same stratum/SCC as a lattice predicate
//     may not read any lattice column of that predicate (it must sit in a
//     strictly later stratum so it observes converged values and keeps
//     Provenance witnesses live).
//  2. Within the same stratum as a lattice predicate p(K, L), any lattice
//     column value L (and any variable derived from L via is-expressions) must
//     only be used monotonically:
//     - no constant matching at a lattice position (implicit equality test)
//     - no =, !=, or string builtins (@contains/@starts_with/@ends_with/@regex_match)
//     - for min: forbid L > X / L >= X (allow L < X / L <= X, e.g. LoginTime >= SrcTime)
//     - for max: forbid L < X / L <= X (allow L > X / L >= X)
//     - no joining L as an equality key in another positive atom
//     - no binding L into a key column of a rule head
func checkLatticeStrata(
	strata []stratum,
	lattices map[latticeKey]syntax.LatticeDecl,
	builtins map[string]BuiltinFunc,
	multiBuiltins map[string]multiBuiltin,
) error {
	if len(lattices) == 0 {
		return nil
	}

	for _, s := range strata {
		if len(s.rules) == 0 {
			continue
		}

		for _, r := range s.rules {
			headKey := latticeKey{pred: r.Head.Pred, arity: len(r.Head.Terms)}
			headLat, headIsLat := lattices[headKey]

			// Collect lattice-tainted variables read from lattice predicates
			// belonging to THIS stratum (provisional values!).
			latVars := make(map[string]latVarInfo)

			for ai, a := range r.Body {
				if a.Negated || isConstraint(a) || a.Pred == "is" || isBindBuiltin(a, builtins) || isMultiBindBuiltin(a, multiBuiltins) {
					continue
				}
				if !s.predicates[a.Pred] {
					// Strictly lower stratum: values are already final/converged!
					continue
				}
				lat, isLat := lattices[latticeKey{pred: a.Pred, arity: len(a.Terms)}]
				if !isLat {
					continue
				}
				for pos, col := range lat.Columns {
					if col.Op == syntax.LatticeKey {
						continue
					}
					term := a.Terms[pos]
					switch tv := term.(type) {
					case datalog.Constant:
						return fmt.Errorf(
							"non-monotone lattice use in rule %s: constant %s matches provisional lattice column %s(%s) in the same stratum; move this check to a later stratum",
							r.Head.Pred, tv.String(), a.Pred, col.Name,
						)
					case datalog.Variable:
						name := string(tv)
						if isAnonymousVar(name) {
							continue
						}
						if !headIsLat {
							return fmt.Errorf(
								"unstratifiable lattice use: non-lattice predicate %s reads provisional lattice column %s(%s) in the same recursive stratum; move %s to a later stratum or bind only key columns",
								r.Head.Pred, a.Pred, col.Name, r.Head.Pred,
							)
						}
						if prev, exists := latVars[name]; exists {
							return fmt.Errorf(
								"non-monotone lattice use in rule %s: variable %s joins provisional lattice columns %s(%s) and %s(%s) in the same stratum",
								r.Head.Pred, name, prev.srcPred, prev.srcCol, a.Pred, col.Name,
							)
						}
						latVars[name] = latVarInfo{
							op:      col.Op,
							srcPred: a.Pred,
							srcCol:  col.Name,
							atomIdx: ai,
						}
					}
				}
			}

			if len(latVars) == 0 {
				continue
			}

			// Propagate lattice taint through is-expressions (`W is expr(V)`).
			// Note: subtraction with V on the right (c - V) reverses direction,
			// while standard monotone steps (V + c, V * pct, etc.) keep direction.
			for _, a := range r.Body {
				if a.Pred != "is" || a.Expr == nil || len(a.Terms) == 0 {
					continue
				}
				outVar, ok := a.Terms[0].(datalog.Variable)
				if !ok {
					continue
				}
				outName := string(outVar)
				if info, tainted := exprLatticeInfo(a.Expr, latVars); tainted {
					if _, already := latVars[outName]; !already {
						latVars[outName] = info
					}
				}
			}

			// Validate every constraint, join, builtin, and head term using a tainted var.
			for ai, a := range r.Body {
				if a.Pred == "is" {
					continue
				}
				if isConstraint(a) {
					if err := checkConstraintMonotonicity(r.Head.Pred, a, latVars); err != nil {
						return err
					}
					continue
				}
				if isBindBuiltin(a, builtins) || isMultiBindBuiltin(a, multiBuiltins) {
					for _, t := range a.Terms {
						if v, ok := t.(datalog.Variable); ok {
							if info, tainted := latVars[string(v)]; tainted {
								return fmt.Errorf(
									"non-monotone lattice use in rule %s: builtin %s consumes provisional lattice column %s(%s) in the same stratum",
									r.Head.Pred, a.Pred, info.srcPred, info.srcCol,
								)
							}
						}
					}
					continue
				}
				// Positive or negated relational atom: a lattice variable cannot
				// appear in any other atom (implicit equality join!).
				for _, t := range a.Terms {
					v, ok := t.(datalog.Variable)
					if !ok {
						continue
					}
					if info, tainted := latVars[string(v)]; tainted && ai != info.atomIdx {
						return fmt.Errorf(
							"non-monotone lattice use in rule %s: provisional lattice variable %s from %s(%s) cannot join against %s in the same stratum",
							r.Head.Pred, string(v), info.srcPred, info.srcCol, a.Pred,
						)
					}
				}
			}

			// Head check: a lattice-tainted variable cannot appear in a KEY
			// position of the head (or a lattice column with the opposite op).
			if headIsLat {
				for pos, col := range headLat.Columns {
					v, ok := r.Head.Terms[pos].(datalog.Variable)
					if !ok {
						continue
					}
					info, tainted := latVars[string(v)]
					if !tainted {
						continue
					}
					if col.Op == syntax.LatticeKey {
						return fmt.Errorf(
							"non-monotone lattice use in rule %s: provisional lattice variable %s from %s(%s) cannot populate key column %s in the same stratum",
							r.Head.Pred, string(v), info.srcPred, info.srcCol, col.Name,
						)
					}
					if col.Op != info.op {
						return fmt.Errorf(
							"non-monotone lattice use in rule %s: %s column %s(%s) cannot feed %s column %s(%s) in the same stratum",
							r.Head.Pred, info.op.String(), info.srcPred, info.srcCol, col.Op.String(), r.Head.Pred, col.Name,
						)
					}
				}
			}
		}
	}

	return nil
}

func exprLatticeInfo(expr syntax.Expr, latVars map[string]latVarInfo) (latVarInfo, bool) {
	var zero latVarInfo
	switch e := expr.(type) {
	case syntax.TermExpr:
		if v, ok := e.Term.(datalog.Variable); ok {
			if info, exists := latVars[string(v)]; exists {
				return info, true
			}
		}
	case syntax.BinExpr:
		if info, ok := exprLatticeInfo(e.Left, latVars); ok {
			return info, true
		}
		if info, ok := exprLatticeInfo(e.Right, latVars); ok {
			return info, true
		}
	}
	return zero, false
}

func checkConstraintMonotonicity(headPred string, a syntax.Atom, latVars map[string]latVarInfo) error {
	if len(a.Terms) < 2 {
		return nil
	}
	v0, isV0 := a.Terms[0].(datalog.Variable)
	v1, isV1 := a.Terms[1].(datalog.Variable)
	info0, t0 := latVarInfo{}, false
	info1, t1 := latVarInfo{}, false
	if isV0 {
		info0, t0 = latVars[string(v0)]
	}
	if isV1 {
		info1, t1 = latVars[string(v1)]
	}
	if !t0 && !t1 {
		return nil
	}

	// Equality, inequality, and string constraints are never monotone on a
	// provisional lattice value.
	switch a.Pred {
	case "=", "!=", "@contains", "@starts_with", "@ends_with", "@regex_match":
		src := info0
		if !t0 {
			src = info1
		}
		return fmt.Errorf(
			"non-monotone constraint %q on provisional lattice column %s(%s) in rule %s; move this check to a later stratum",
			a.Pred, src.srcPred, src.srcCol, headPred,
		)
	}

	// Comparing two tainted variables against each other in the same stratum is
	// non-monotone unless opposite directions; reject conservatively.
	if t0 && t1 {
		return fmt.Errorf(
			"non-monotone constraint %q comparing two provisional lattice values in rule %s; move this check to a later stratum",
			a.Pred, headPred,
		)
	}

	// Normalize to: tainted variable on LHS with effective operator effOp.
	effOp := a.Pred
	src := info0
	if t1 {
		src = info1
		switch a.Pred {
		case "<":
			effOp = ">"
		case "<=":
			effOp = ">="
		case ">":
			effOp = "<"
		case ">=":
			effOp = "<="
		}
	}

	// For min (values decrease as they improve): L < X and L <= X are monotone;
	// L > X and L >= X are anti-monotone!
	// For max (values increase as they improve): L > X and L >= X are monotone;
	// L < X and L <= X are anti-monotone!
	switch src.op {
	case syntax.LatticeMin:
		if effOp == ">" || effOp == ">=" {
			return fmt.Errorf(
				"non-monotone constraint (%s) on min lattice column %s(%s) in rule %s; move lower-bound checks on min lattices to a later stratum",
				a.String(), src.srcPred, src.srcCol, headPred,
			)
		}
	case syntax.LatticeMax:
		if effOp == "<" || effOp == "<=" {
			return fmt.Errorf(
				"non-monotone constraint (%s) on max lattice column %s(%s) in rule %s; move upper-bound checks on max lattices to a later stratum",
				a.String(), src.srcPred, src.srcCol, headPred,
			)
		}
	}
	return nil
}

// --- Keyed Lattice Runtime Store ---

type latticeScalarFamily uint8

const (
	latFamUnset latticeScalarFamily = iota
	latFamNumeric
	latFamString
)

func classifyLatticeValue(pred, col string, v any) (latticeScalarFamily, bool, error) {
	switch tv := v.(type) {
	case datalog.Null:
		// Decision #3: skip/ignore Null rows cleanly during lattice upsert.
		return latFamUnset, true, nil
	case int64, uint64:
		return latFamNumeric, false, nil
	case float64:
		if math.IsNaN(tv) {
			return latFamUnset, false, latticeValueError{
				pred: pred,
				col:  col,
				err:  fmt.Errorf("NaN is not allowed in a lattice column"),
			}
		}
		return latFamNumeric, false, nil
	case string:
		return latFamString, false, nil
	default:
		return latFamUnset, false, latticeValueError{
			pred: pred,
			col:  col,
			err:  fmt.Errorf("unsupported lattice scalar type %T (expected integer, uint, float, or string)", v),
		}
	}
}

type latticeEntry struct {
	fact     interned.InternedFact
	factKey  uint64
	families [interned.MaxFactArity]latticeScalarFamily
	dirty    bool // improved during current iteration (needs delta emission)
}

type latticeRel struct {
	predID  uint64
	arity   int
	decl    syntax.LatticeDecl
	keyPos  []int
	latPos  []int
	latOps  []syntax.LatticeOp
	buckets map[uint64][]*latticeEntry
	entries []*latticeEntry // insertion-order live entries for deterministic flush
	dirty   []*latticeEntry // entries improved in the current iteration
}

func newLatticeRel(predID uint64, decl syntax.LatticeDecl) *latticeRel {
	rel := &latticeRel{
		predID:  predID,
		arity:   decl.Arity(),
		decl:    decl,
		buckets: make(map[uint64][]*latticeEntry),
	}
	for i, c := range decl.Columns {
		if c.Op == syntax.LatticeKey {
			rel.keyPos = append(rel.keyPos, i)
		} else {
			rel.latPos = append(rel.latPos, i)
			rel.latOps = append(rel.latOps, c.Op)
		}
	}
	return rel
}

func (r *latticeRel) hashKey(fact *interned.InternedFact) uint64 {
	h := uint64(interned.FNVOffset64)
	for _, pos := range r.keyPos {
		h ^= fact.Values[pos]
		h *= interned.FNVPrime64
	}
	return h
}

func (r *latticeRel) keysEqual(a, b *interned.InternedFact) bool {
	for _, pos := range r.keyPos {
		if a.Values[pos] != b.Values[pos] {
			return false
		}
	}
	return true
}

// upsert merges fact into the keyed lattice relation.
// Returns (winningFact, winningFK, oldFK, improved, err).
// If any lattice column holds Null, the row is skipped with improved=false, err=nil.
func (r *latticeRel) upsert(fact interned.InternedFact, dict *interned.Dict) (winning interned.InternedFact, winningFK uint64, oldFK uint64, improved bool, err error) {
	var fams [interned.MaxFactArity]latticeScalarFamily
	var resolved [interned.MaxFactArity]any

	for _, pos := range r.latPos {
		v := dict.Resolve(fact.Values[pos])
		fam, isNull, cerr := classifyLatticeValue(r.decl.Pred, r.decl.Columns[pos].Name, v)
		if cerr != nil {
			return interned.InternedFact{}, 0, 0, false, cerr
		}
		if isNull {
			return interned.InternedFact{}, 0, 0, false, nil
		}
		fams[pos] = fam
		resolved[pos] = v
	}

	kh := r.hashKey(&fact)
	bucket := r.buckets[kh]
	for _, e := range bucket {
		if !r.keysEqual(&e.fact, &fact) {
			continue
		}
		// Existing key found: compare component-wise across all lattice columns.
		merged := e.fact
		anyImproved := false
		for idx, pos := range r.latPos {
			if e.families[pos] != fams[pos] {
				return interned.InternedFact{}, 0, 0, false, latticeValueError{
					pred: r.decl.Pred,
					col:  r.decl.Columns[pos].Name,
					err:  fmt.Errorf("cannot mix incompatible scalar types (%T and %T) in lattice column", dict.Resolve(e.fact.Values[pos]), resolved[pos]),
				}
			}
			curVal := dict.Resolve(e.fact.Values[pos])
			c, ok := compareValues(resolved[pos], curVal)
			if !ok {
				return interned.InternedFact{}, 0, 0, false, latticeValueError{
					pred: r.decl.Pred,
					col:  r.decl.Columns[pos].Name,
					err:  fmt.Errorf("incomparable values %v and %v", resolved[pos], curVal),
				}
			}
			switch r.latOps[idx] {
			case syntax.LatticeMin:
				if c < 0 {
					merged.Values[pos] = fact.Values[pos]
					anyImproved = true
				}
			case syntax.LatticeMax:
				if c > 0 {
					merged.Values[pos] = fact.Values[pos]
					anyImproved = true
				}
			}
		}
		if !anyImproved {
			return e.fact, e.factKey, 0, false, nil
		}
		oldFK = e.factKey
		e.fact = merged
		e.factKey = interned.InternedFactHash(merged)
		if !e.dirty {
			e.dirty = true
			r.dirty = append(r.dirty, e)
		}
		return e.fact, e.factKey, oldFK, true, nil
	}

	// New key: insert entry.
	fk := interned.InternedFactHash(fact)
	e := &latticeEntry{
		fact:     fact,
		factKey:  fk,
		families: fams,
		dirty:    true,
	}
	r.buckets[kh] = append(bucket, e)
	r.entries = append(r.entries, e)
	r.dirty = append(r.dirty, e)
	return fact, fk, 0, true, nil
}

// latticeStore manages all lattice relations active in one stratum evaluation.
type latticeStore struct {
	rels  map[interned.PredArityI]*latticeRel
	order []*latticeRel
}

func newLatticeStore(stratumPreds map[string]bool, lattices map[latticeKey]syntax.LatticeDecl, dict *interned.Dict) *latticeStore {
	if len(lattices) == 0 {
		return nil
	}
	var st *latticeStore
	for lk, decl := range lattices {
		if !stratumPreds[lk.pred] {
			continue
		}
		if st == nil {
			st = &latticeStore{rels: make(map[interned.PredArityI]*latticeRel)}
		}
		predID := dict.Intern(lk.pred)
		rel := newLatticeRel(predID, decl)
		st.rels[interned.PredArityI{Pred: predID, Arity: lk.arity}] = rel
		st.order = append(st.order, rel)
	}
	return st
}

func (s *latticeStore) relFor(pred uint64, arity int) *latticeRel {
	if s == nil {
		return nil
	}
	return s.rels[interned.PredArityI{Pred: pred, Arity: arity}]
}

// seedFromExisting loads any pre-existing base/asserted facts for this
// stratum's lattice predicates into the keyed store and deduplicates existing
// to retain only the winning tuple per key.
func (s *latticeStore) seedFromExisting(existing interned.InternedFactSet, dict *interned.Dict) error {
	if s == nil {
		return nil
	}
	for _, rel := range s.order {
		prior := existing.Get(rel.predID, rel.arity)
		if len(prior) == 0 {
			continue
		}
		for _, f := range prior {
			if _, _, _, _, err := rel.upsert(f, dict); err != nil {
				return err
			}
		}
		// Reset dirty flags after seeding (iteration 0 scans full existing).
		for _, e := range rel.dirty {
			e.dirty = false
		}
		rel.dirty = rel.dirty[:0]

		live := make([]interned.InternedFact, len(rel.entries))
		for i, e := range rel.entries {
			live[i] = e.fact
		}
		existing.ReplacePred(rel.predID, rel.arity, live)
	}
	return nil
}

// hasDirty reports whether any lattice relation in this stratum improved during
// the current iteration.
func (s *latticeStore) hasDirty() bool {
	if s == nil {
		return false
	}
	for _, rel := range s.order {
		if len(rel.dirty) > 0 {
			return true
		}
	}
	return false
}

// flushToExistingAndDelta replaces each modified lattice predicate's rows in
// existing with its current live winners and populates nextDelta with ONLY the
// entries that strictly improved during this iteration.
func (s *latticeStore) flushToExistingAndDelta(existing, nextDelta interned.InternedFactSet) {
	if s == nil {
		return
	}
	for _, rel := range s.order {
		if len(rel.dirty) == 0 {
			continue
		}
		live := make([]interned.InternedFact, len(rel.entries))
		for i, e := range rel.entries {
			live[i] = e.fact
		}
		existing.ReplacePred(rel.predID, rel.arity, live)

		for _, e := range rel.dirty {
			e.dirty = false
			nextDelta.AddUnchecked(e.fact, e.factKey)
		}
		rel.dirty = rel.dirty[:0]
	}
}
