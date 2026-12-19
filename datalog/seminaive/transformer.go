package seminaive

import (
	"context"
	"fmt"
	"iter"
	"sort"
	"strings"
	"time"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	_ "swdunlop.dev/pkg/datalog/memory" // register interned.Memory hook
	"swdunlop.dev/pkg/datalog/syntax"
)

// declArityKey builds a map key combining a predicate name and its arity, for
// deduping declarations the same way datalog.DeclarationSet is keyed (see
// datalog.go's declKey): by (name, arity), not name alone, so a predicate
// declared at two distinct arities (p/1 and p/2) is never collapsed to just
// one of them.
func declArityKey(name string, arity int) string {
	return fmt.Sprintf("%s\x00%d", name, arity)
}

// headKey identifies a rule head by (name, arity) for term-name/doc
// assembly, keyed the same way as declArityKey but kept as a struct so
// assembleHeadDocs can build an ordered result without re-parsing the
// string key.
type headKey struct {
	name  string
	arity int
}

// assembledHead accumulates the term-name and doc assembly state for one
// rule head (name, arity) across every rule/aggregate rule that derives it.
// See assembleHeadDocs.
type assembledHead struct {
	arity    int
	names    []string // names[i] is the agreed variable name at position i, "" if unnamed
	conflict []bool   // conflict[i] true once position i has seen two different names (or a non-variable)
	seen     []bool   // seen[i] true once position i has been observed at least once
	docs     []string // one entry per rule/aggregate rule with a non-empty Doc, in rule order
}

// assembleHeadDocs derives predicate-level DocOnly declarations for every
// rule and aggregate-rule head in rules/aggRules, per doc/features/predicate-docs.md:
//
//   - Terms: if every rule for a head (same name+arity) uses the same
//     variable name at position i, that name becomes Terms[i].Name,
//     lower-cased to match the jsonfacts convention. A position that ever
//     holds a non-variable term, or holds different variable names across
//     rules, stays unnamed ("").
//   - Use: the concatenation of that head's rule docs (Rule.Doc /
//     AggregateRule.Doc), one paragraph per documented rule, in rule
//     order, separated by a blank line ("\n\n"). Undocumented rules
//     contribute nothing to Use; a head whose rules are all undocumented
//     gets an empty Use (term names only).
//
// The returned declarations are always DocOnly: true -- this is assembly
// from rule shape, never a type constraint (see Declaration's doc comment
// on why DocOnly must never become an arity-0 schema). The result is
// ordered by each head's first occurrence across rules then aggRules, so
// callers get deterministic iteration without re-deriving that order.
// Callers merge these in *after* explicit declarations and must skip any
// (name, arity) -- or, at the Declarations() call site, any name at any
// arity -- an explicit declaration already covers, so the operator's
// schema always wins outright; see the seen/seenDecl checks at each call
// site.
func assembleHeadDocs(rules []syntax.Rule, aggRules []syntax.AggregateRule, lattices []syntax.LatticeDecl) []datalog.Declaration {
	heads := map[headKey]*assembledHead{}
	latByKey := map[headKey]syntax.LatticeDecl{}
	var keyOrder []headKey
	get := func(name string, arity int) *assembledHead {
		k := headKey{name, arity}
		h, ok := heads[k]
		if !ok {
			h = &assembledHead{
				arity:    arity,
				names:    make([]string, arity),
				conflict: make([]bool, arity),
				seen:     make([]bool, arity),
			}
			heads[k] = h
			keyOrder = append(keyOrder, k)
		}
		return h
	}
	observe := func(h *assembledHead, terms []datalog.Term, doc string) {
		for i, term := range terms {
			v, isVar := term.(datalog.Variable)
			if !isVar {
				h.conflict[i] = true
				h.seen[i] = true
				continue
			}
			// Compare the ORIGINAL variable name case-sensitively -- Src and
			// SRC are distinct variables in the language, so two rules using
			// them at the same position genuinely disagree and the position
			// must stay unnamed rather than silently merging to one lower-cased
			// name. Lower-casing is a display convention applied to the AGREED
			// name only (below), not the agreement key.
			name := string(v)
			if !h.seen[i] {
				h.seen[i] = true
				h.names[i] = name
			} else if h.names[i] != name {
				h.conflict[i] = true
			}
		}
		if doc != "" {
			h.docs = append(h.docs, doc)
		}
	}

	// Register .lattice declarations first so their %% doc and column names
	// lead the assembled declaration even when rules use different variable names.
	for _, l := range lattices {
		k := headKey{l.Pred, l.Arity()}
		latByKey[k] = l
		h := get(l.Pred, l.Arity())
		if l.Doc != "" {
			h.docs = append(h.docs, l.Doc)
		}
	}

	for _, r := range rules {
		h := get(r.Head.Pred, len(r.Head.Terms))
		observe(h, r.Head.Terms, r.Doc)
	}
	for _, ar := range aggRules {
		h := get(ar.Head.Pred, len(ar.Head.Terms))
		observe(h, ar.Head.Terms, ar.Doc)
	}

	out := make([]datalog.Declaration, 0, len(keyOrder))
	for _, k := range keyOrder {
		h := heads[k]
		terms := make([]datalog.TermDeclaration, h.arity)
		if l, isLat := latByKey[k]; isLat {
			for i, col := range l.Columns {
				td := datalog.TermDeclaration{Name: col.Name}
				switch col.Op {
				case syntax.LatticeMin:
					td.Use = "lattice min"
				case syntax.LatticeMax:
					td.Use = "lattice max"
				}
				terms[i] = td
			}
		} else {
			for i := range terms {
				if h.seen[i] && !h.conflict[i] {
					// Lower-case the agreed name for display, matching the
					// jsonfacts term-name convention (the agreement check above
					// used the original case).
					terms[i] = datalog.TermDeclaration{Name: strings.ToLower(h.names[i])}
				}
			}
		}
		out = append(out, datalog.Declaration{
			Name:    k.name,
			Use:     strings.Join(h.docs, "\n\n"),
			Terms:   terms,
			DocOnly: true,
		})
	}
	return out
}

// transformer implements datalog.Transformer using semi-naive evaluation.
type transformer struct {
	rules          []syntax.Rule
	ruleOrigIdx    []int // index of each rules[i] in the original syntax.Ruleset.Rules passed to Compile
	aggRules       []syntax.AggregateRule
	aggRuleOrigIdx []int // index of each aggRules[i] in the original syntax.Ruleset.AggRules passed to Compile
	lattices       map[latticeKey]syntax.LatticeDecl
	latticeList   []syntax.LatticeDecl
	strata        []stratum // computed at compile time from rules and aggRules
	facts         []datalog.Fact
	maxIter       int
	factLimit     int
	builtins      map[string]BuiltinFunc
	multiBuiltins map[string]multiBuiltin
	externals     map[string]externalPredicate
	profile       func([]StratumStats)
	provenance    bool
}

var _ datalog.Transformer = (*transformer)(nil)

// Declarations returns the merged set of input and derived predicate declarations.
func (t *transformer) Declarations(ctx context.Context, input datalog.Database) iter.Seq[datalog.Declaration] {
	if input == nil {
		input = datalog.Empty{}
	}
	// Collect input declarations, deduped by (Name, arity) so a predicate
	// legitimately declared at two arities (p/1 and p/2) is not collapsed
	// to just the first one seen -- that would silently drop a real
	// declaration, matching how datalog.DeclarationSet itself is keyed.
	seen := map[string]bool{}      // any declaration exists for this name (used to gate the DocOnly bookkeeping below)
	seenArity := map[string]bool{} // (name, arity) pair already emitted, encoded as name+"\x00"+arity
	var decls []datalog.Declaration
	for d := range input.Declarations() {
		seen[d.Name] = true
		k := declArityKey(d.Name, len(d.Terms))
		if !seenArity[k] {
			seenArity[k] = true
			decls = append(decls, d)
		}
	}

	// Add assembled DocOnly declarations (term names from head variables,
	// Use from concatenated rule docs -- see assembleHeadDocs) for rule-head
	// predicates not already EXPLICITLY declared at any arity, purely so the
	// predicate appears in Declarations() for schema display. DocOnly
	// ensures these never constrain arity/type checking (see
	// datalog.NewDeclarationSet); an explicit declaration for the name at
	// ANY arity wins outright and suppresses assembly for every arity of
	// that name (matching the pre-assembly bare-marker precedence this
	// replaces), but two DISTINCT arities of the same rule-derived head
	// (e.g. p/1 and p/2, both only rule-derived) must both survive -- so
	// this gates on `seen` (explicit declarations only), never re-marking
	// `seen` for an assembled entry, unlike the explicit-declaration loop
	// above.
	for _, d := range assembleHeadDocs(t.rules, t.aggRules, t.latticeList) {
		if !seen[d.Name] {
			decls = append(decls, d)
		}
	}

	return func(yield func(datalog.Declaration) bool) {
		for _, d := range decls {
			if !yield(d) {
				return
			}
		}
	}
}

// Transform reads facts from the input database, applies rules via semi-naive
// evaluation, and returns a new database containing all input and derived facts.
func (t *transformer) Transform(ctx context.Context, input datalog.Database) (datalog.Database, error) {
	if input == nil {
		input = datalog.Empty{}
	}
	pdb, isPushdown := input.(datalog.PushdownDatabase)
	var (
		dict     *interned.Dict
		existing interned.InternedFactSet
		decls    []datalog.Declaration
		err      error
		ps       *pushdownState
	)
	if isPushdown {
		dict, existing, decls, err = t.loadFromPushdown(ctx, pdb)
		if err != nil {
			return nil, err
		}
		ps = t.initPushdownState(pdb)
	} else {
		dict, existing, decls, err = t.loadInput(ctx, input)
		if err != nil {
			return nil, err
		}
	}

	// rec accumulates witnesses for this Transform call only; it is
	// installed into t.provenance (making it visible to callers) at the very
	// end, after every stratum has evaluated without error -- see
	// Provenance.install's doc comment for why a partial rec must never
	// reach the caller-visible Provenance. When t.provenance is nil
	// (WithProvenance not used), rec stays nil throughout and every
	// evaluator/emit-seam check on it is a single nil comparison -- no
	// allocation, no bookkeeping.
	var rec *recorder
	if t.provenance {
		rec = newRecorder()
	}

	// Fold any pre-existing / ruleset-asserted facts belonging to .lattice
	// predicates up front (covers fact-only lattices with no defining rules,
	// and deduplicates base seeds before any stratum reads them).
	if len(t.lattices) > 0 {
		allPreds := make(map[string]bool, len(t.lattices))
		for lk := range t.lattices {
			allPreds[lk.pred] = true
		}
		st := newLatticeStore(allPreds, t.lattices, dict)
		if err := st.seedFromExisting(existing, dict); err != nil {
			return nil, err
		}
	}

	// Run evaluation if we have rules. Strata were computed at compile time.
	if len(t.strata) > 0 {
		strata := t.strata

		if len(t.externals) > 0 {
			if err := t.fetchExternals(ctx, ps, dict, existing); err != nil {
				return nil, fmt.Errorf("external predicates: %w", err)
			}
		}

		ev := &evaluator{ctx: ctx, dict: dict, maxIter: t.maxIter, factLimit: t.factLimit, builtins: t.builtins, multiBuiltins: t.multiBuiltins, lattices: t.lattices, rec: rec}

		var stats []StratumStats
		if t.profile != nil {
			stats = make([]StratumStats, 0, len(strata))
		}

		for _, s := range strata {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			var ss StratumStats
			if stats != nil {
				predSet := make(map[string]struct{}, len(s.rules)+len(s.aggRules))
				for _, r := range s.rules {
					predSet[r.Head.Pred] = struct{}{}
				}
				for _, ar := range s.aggRules {
					predSet[ar.Head.Pred] = struct{}{}
				}
				preds := make([]string, 0, len(predSet))
				for p := range predSet {
					preds = append(preds, p)
				}
				sort.Strings(preds)
				ss.Predicates = preds
				ss.RuleCount = len(s.rules)
				ss.AggCount = len(s.aggRules)
			}

			var stratumStart time.Time
			if stats != nil {
				stratumStart = time.Now()
			}

			// Name the stratum so an error from either half (the plain-rule
			// fixpoint or the aggregate pass) identifies the offending
			// predicates the same way; %w keeps errors.Is working for
			// context cancellation in both cases.
			stratumErr := func(err error) error {
				preds := make([]string, 0, len(s.predicates))
				for p := range s.predicates {
					preds = append(preds, p)
				}
				sort.Strings(preds)
				return fmt.Errorf("stratum [%s]: %w", strings.Join(preds, " "), err)
			}

			evalStratum := s
			var recursiveEDB []datalog.PredArity
			var stratumFetched map[datalog.PredArity]bool
			if ps != nil && (len(s.rules) > 0 || len(s.aggRules) > 0) {
				var serr error
				evalStratum, serr = t.rewriteStratumSubqueries(ctx, ps, s, dict, existing)
				if serr != nil {
					return nil, stratumErr(serr)
				}
				var merr error
				recursiveEDB, stratumFetched, merr = t.materializeStratumEDB(ctx, ps, evalStratum, dict, existing)
				if merr != nil {
					return nil, stratumErr(merr)
				}
			}

			if len(evalStratum.rules) > 0 {
				var onIter func(int, interned.InternedFactSet) error
				if len(recursiveEDB) > 0 {
					onIter = func(iter int, delta interned.InternedFactSet) error {
						return t.probeRecursiveStratumEDB(ctx, ps, evalStratum, recursiveEDB, stratumFetched, iter, dict, existing, delta)
					}
				}
				factCount, iterations, err := ev.evalRulesWithHook(ctx, evalStratum.rules, evalStratum.ruleIdx, existing, t.maxIter, onIter)
				if err != nil {
					return nil, stratumErr(err)
				}
				if stats != nil {
					ss.FactCount += factCount
					ss.Iterations = iterations
				}
			}

			if len(s.aggRules) > 0 {
				// s.aggRuleIdx mirrors s.ruleIdx for aggregate rules: it
				// names each aggregate rule's index into t.aggRules (the
				// flat, Compile-order list), the same numbering pattern
				// evalRules uses for plain rules -- see
				// Provenance.aggRuleText.
				aggDerived, err := ev.evalAggregates(ctx, s.aggRules, s.aggRuleIdx, existing)
				if err != nil {
					return nil, stratumErr(err)
				}
				if stats != nil {
					ss.FactCount += len(aggDerived.Index)
				}
				existing.Merge(aggDerived)
			}

			if ps != nil {
				for _, r := range s.rules {
					pa := datalog.PredArity{Name: r.Head.Pred, Arity: len(r.Head.Terms)}
					ps.derivedDone[pa] = true
					if !ps.edbPreds[pa] || ps.fullLoaded[pa] {
						ps.readyPreds[pa] = true
					}
				}
				for _, ar := range s.aggRules {
					pa := datalog.PredArity{Name: ar.Head.Pred, Arity: len(ar.Head.Terms)}
					ps.derivedDone[pa] = true
					if !ps.edbPreds[pa] || ps.fullLoaded[pa] {
						ps.readyPreds[pa] = true
					}
				}
			}

			if stats != nil && (len(s.rules) > 0 || len(s.aggRules) > 0) {
				ss.Duration = time.Since(stratumStart)
				stats = append(stats, ss)
			}
		}

		if t.profile != nil {
			t.profile(stats)
		}
	}

	// Merge assembled declarations for derived predicates (term names from
	// head variables, Use from concatenated rule docs -- see
	// assembleHeadDocs). seenDecl tracks "an EXPLICIT declaration exists for
	// this name" (decls here is loadInput's output, entirely explicit
	// declarations -- assembly hasn't happened yet) -- sufficient to skip
	// adding the assembled DocOnly declaration below, since an explicit
	// declaration for the name at ANY arity wins outright and suppresses
	// assembly for every arity of that name. It must NOT be updated as
	// assembled entries are appended below, or a second rule-derived arity
	// of the same name (e.g. p/1 and p/2, both only rule-derived) would be
	// silently suppressed by the first.
	seenDecl := map[string]bool{}
	for _, d := range decls {
		seenDecl[d.Name] = true
	}
	for _, d := range assembleHeadDocs(t.rules, t.aggRules, t.latticeList) {
		if !seenDecl[d.Name] {
			decls = append(decls, d)
		}
	}
	sort.Slice(decls, func(i, j int) bool { return decls[i].Name < decls[j].Name })

	// Every stratum evaluated without error (any error above already
	// returned), so this Transform succeeded: publish rec as the new
	// visible state of t.provenance. dict is frozen/immutable from this
	// point on in the sense that matters for provenance -- callers only
	// read it via Provenance.Explain/ExplainTree after Transform has
	// returned, and interned.Dict's own clone-before-publish discipline
	// means nothing else retains a mutable alias to this dict afterward.
	var prov *Provenance
	if t.provenance {
		var edbFallback datalog.Database
		if isPushdown {
			edbFallback = pdb
		} else if hasExplainableBackend(input) {
			edbFallback = input
		}
		prov = newProvenanceSnapshot(t.rules, t.ruleOrigIdx, t.aggRules, t.aggRuleOrigIdx, t.lattices, dict, rec.witnesses, existing, edbFallback)
	}

	if isPushdown {
		memFacts := filterOutPureEDB(dict, existing, ps.pureEDB)
		return &layeredDatabase{
			mem:        interned.Memory.Wrap(dict, memFacts, decls),
			edb:        pdb,
			pureEDB:    ps.pureEDB,
			mixedPreds: ps.mixedPreds,
			decls:      decls,
			prov:       prov,
		}, nil
	}

	out := interned.Memory.Wrap(dict, existing, decls)
	if prov != nil {
		return &provenanceDB{Database: out, prov: prov}, nil
	}
	return out, nil
}

// loadInput reads facts from the input database into a dict and interned fact set.
// When the input is already a memory.Database, it reuses the dict and clones the
// facts directly via the interned.Memory hook, avoiding re-interning overhead.
func (t *transformer) loadInput(ctx context.Context, input datalog.Database) (*interned.Dict, interned.InternedFactSet, []datalog.Declaration, error) {
	if err := ctx.Err(); err != nil {
		return nil, interned.InternedFactSet{}, nil, err
	}
	if pdb, ok := input.(*provenanceDB); ok {
		input = pdb.Database
	}
	// Fast path: reuse internals from a memory database.
	if srcDict, srcFacts, _, ok := interned.Memory.Unwrap(input); ok {
		return t.loadFromInterned(ctx, srcDict, srcFacts, input)
	}
	return t.loadFromGeneric(ctx, input)
}

// loadFromInterned clones the dict and facts from an interned database, then adds
// ruleset facts and constants. Avoids re-interning existing facts entirely.
func (t *transformer) loadFromInterned(ctx context.Context, srcDict *interned.Dict, srcFacts interned.InternedFactSet, input datalog.Database) (*interned.Dict, interned.InternedFactSet, []datalog.Declaration, error) {
	if err := ctx.Err(); err != nil {
		return nil, interned.InternedFactSet{}, nil, err
	}
	dict := srcDict.Clone()
	existing := srcFacts.Clone()

	// Collect declarations.
	var decls []datalog.Declaration
	for d := range input.Declarations() {
		decls = append(decls, d)
	}

	// Intern ground facts from the ruleset.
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

	// Intern constants from rules so they're in the dict before evaluation.
	// No freeze needed -- we inherit the source dict's frozen ordering and
	// append new values (from ruleset facts/constants) at the end.
	t.internRuleConstants(dict)

	return dict, existing, decls, nil
}

// loadFromGeneric reads facts from an arbitrary Database implementation via iterators.
func (t *transformer) loadFromGeneric(ctx context.Context, input datalog.Database) (*interned.Dict, interned.InternedFactSet, []datalog.Declaration, error) {
	dict := interned.NewDict()
	existing := interned.NewInternedFactSet()

	// Collect declarations, deduped by (Name, arity) -- not Name alone -- so
	// a predicate legitimately declared at two arities (p/1 and p/2) is not
	// silently collapsed to just the first one seen. See declArityKey.
	var decls []datalog.Declaration
	seenArity := map[string]bool{}
	for d := range input.Declarations() {
		k := declArityKey(d.Name, len(d.Terms))
		if !seenArity[k] {
			seenArity[k] = true
			decls = append(decls, d)
		}
	}

	// internFact is a helper to intern and add a fact, returning any error.
	internFact := func(fact datalog.Fact) error {
		ifact, err := dict.InternFact(fact)
		if err != nil {
			return err
		}
		existing.Add(ifact)
		return nil
	}

	// Load every predicate the input reports, so the output carries all
	// input facts regardless of whether rules reference them — matching
	// the memory.Database fast path, which clones the whole fact set.
	predArities := map[string]map[int]bool{}
	for pred, arity := range input.Predicates() {
		if predArities[pred] == nil {
			predArities[pred] = map[int]bool{}
		}
		predArities[pred][arity] = true
	}
	for pred, arities := range predArities {
		for arity := range arities {
			if err := ctx.Err(); err != nil {
				return nil, interned.InternedFactSet{}, nil, err
			}
			for row, err := range input.Facts(ctx, pred, arity) {
				if err != nil {
					return nil, interned.InternedFactSet{}, nil, err
				}
				if err := ctx.Err(); err != nil {
					return nil, interned.InternedFactSet{}, nil, err
				}
				if err := internFact(datalog.Fact{Name: pred, Terms: row}); err != nil {
					return nil, interned.InternedFactSet{}, nil, err
				}
			}
		}
	}

	// Load facts for rule-referenced predicates the input did not report,
	// in case a Database implementation under-reports Predicates.
	loadUndeclaredPred := func(a syntax.Atom) error {
		if isConstraint(a) || isBindBuiltin(a, t.builtins) || isMultiBindBuiltin(a, t.multiBuiltins) || a.Pred == "is" || isExternalPred(a, t.externals) {
			return nil
		}
		arity := len(a.Terms)
		if predArities[a.Pred] != nil && predArities[a.Pred][arity] {
			return nil
		}
		for row, err := range input.Facts(ctx, a.Pred, arity) {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := internFact(datalog.Fact{Name: a.Pred, Terms: row}); err != nil {
				return err
			}
		}
		if predArities[a.Pred] == nil {
			predArities[a.Pred] = map[int]bool{}
		}
		predArities[a.Pred][arity] = true
		return nil
	}
	for _, r := range t.rules {
		for _, a := range r.Body {
			if err := loadUndeclaredPred(a); err != nil {
				return nil, interned.InternedFactSet{}, nil, err
			}
		}
	}
	for _, ar := range t.aggRules {
		for _, a := range ar.Body {
			if err := loadUndeclaredPred(a); err != nil {
				return nil, interned.InternedFactSet{}, nil, err
			}
		}
	}

	// Intern ground facts from the ruleset.
	for _, f := range t.facts {
		if err := ctx.Err(); err != nil {
			return nil, interned.InternedFactSet{}, nil, err
		}
		if err := internFact(f); err != nil {
			return nil, interned.InternedFactSet{}, nil, err
		}
	}

	// Freeze dict for deterministic ordering, remap facts.
	remap := dict.Freeze()
	if remap != nil {
		existing = existing.Remap(remap)
	}

	return dict, existing, decls, nil
}

// fetchExternals performs semi-join reduction to materialize external predicate facts
// into existing before rule evaluation begins. For each external predicate referenced
// in rules, it collects all possible pushdown values from input facts and constants,
// calls the external function once with the complete set, and adds results to existing.
func (t *transformer) fetchExternals(ctx context.Context, ps *pushdownState, dict *interned.Dict, existing interned.InternedFactSet) error {
	// derivedHeads collects every predicate that appears as the head of a
	// rule or aggregate rule. fetchExternals runs before any stratum is
	// evaluated, so facts for these predicates are not known yet — even if
	// the predicate also has base (EDB) facts loaded into existing. Using
	// such a predicate as a pushdown anchor would collect only the
	// pre-evaluation facts and, worse, an empty BoundTerm.Values (meaning
	// "no candidates") when it has no EDB facts at all — which the external
	// function reads as "nothing matches" rather than "unknown, don't
	// restrict". So anchors on derived predicates must be left unbound.
	derivedHeads := map[string]bool{}
	for _, r := range t.rules {
		derivedHeads[r.Head.Pred] = true
	}
	for _, ar := range t.aggRules {
		derivedHeads[ar.Head.Pred] = true
	}

	// For each external predicate, collect pushdown values per position.
	//
	// unbounded marks a position that some *occurrence* of the external
	// predicate leaves without any anchor to bound it (a free variable no
	// other atom in that occurrence's body constrains, e.g. `user(N, R)`
	// with R appearing nowhere else). One external call serves every rule
	// that references the predicate, so positions.get(pos) is the union of
	// candidate values across all occurrences -- but a position an
	// unconstrained occurrence needs the *entire* domain for, and pushing
	// down any restriction (even one a different occurrence's anchor
	// legitimately narrows to) would silently starve that unconstrained
	// occurrence of every non-matching value. So unbounded is a veto that
	// dominates: if set for a position, that position is never pushed down,
	// no matter what candidate values other occurrences collected for it.
	type pushdownInfo struct {
		ep        externalPredicate
		positions map[int]map[uint64]bool // position → set of interned value IDs
		unbounded map[int]bool            // position → some occurrence has no anchor here
	}
	pushdowns := map[string]*pushdownInfo{}

	collectFromBody := func(body []syntax.Atom) {
		for _, a := range body {
			ep, ok := t.externals[a.Pred]
			if !ok {
				continue
			}

			pd, exists := pushdowns[a.Pred]
			if !exists {
				pd = &pushdownInfo{ep: ep, positions: map[int]map[uint64]bool{}, unbounded: map[int]bool{}}
				pushdowns[a.Pred] = pd
			}

			// Collect constants in this external atom.
			for i, term := range a.Terms {
				if c, ok := term.(datalog.Constant); ok {
					if pd.positions[i] == nil {
						pd.positions[i] = map[uint64]bool{}
					}
					pd.positions[i][dict.InternConstant(c)] = true
				}
			}

			// Collect values from anchor atoms via shared variables. A
			// position whose term is a variable is bounded by this
			// occurrence only if some other atom in the SAME rule body
			// anchors that variable; otherwise this occurrence needs the
			// position left unbound (see unbounded's doc comment above).
			for i, term := range a.Terms {
				v, ok := term.(datalog.Variable)
				if !ok {
					continue
				}
				varName := string(v)
				anchored := false
				for _, other := range body {
					if isConstraint(other) || other.Pred == "is" || other.Negated {
						continue
					}
					if isBindBuiltin(other, t.builtins) || isMultiBindBuiltin(other, t.multiBuiltins) {
						continue
					}
					if _, isExt := t.externals[other.Pred]; isExt {
						continue
					}
					if derivedHeads[other.Pred] {
						// Anchor predicate is (at least partially) derived by a
						// rule; its facts aren't materialized yet at this point
						// in evaluation, so we cannot safely collect a bounded
						// candidate set. Leave this position unbound rather than
						// pushing down a partial (or empty) set.
						continue
					}
					if ps != nil {
						otherPA := datalog.PredArity{Name: other.Pred, Arity: len(other.Terms)}
						if ps.edbPreds[otherPA] && !ps.fullLoaded[otherPA] {
							// Pushdown EDB predicate has not been materialized yet.
							continue
						}
					}
					for j, ot := range other.Terms {
						if ov, ok := ot.(datalog.Variable); ok && string(ov) == varName {
							anchored = true
							predID := dict.Intern(other.Pred)
							facts := existing.Get(predID, len(other.Terms))
							if pd.positions[i] == nil {
								pd.positions[i] = map[uint64]bool{}
							}
							for k := range facts {
								pd.positions[i][facts[k].Values[j]] = true
							}
							// facts may legitimately be empty (the anchor
							// predicate currently has zero rows): that's a
							// real, sound restriction for THIS occurrence
							// alone (its join can never match anything, so it
							// needs no candidate values), not a veto. Only
							// the absence of any anchor at all is a veto.
						}
					}
				}
				if !anchored {
					pd.unbounded[i] = true
				}
			}
		}
	}

	for _, r := range t.rules {
		collectFromBody(r.Body)
	}
	for _, ar := range t.aggRules {
		collectFromBody(ar.Body)
	}

	// Call each external function and materialize results.
	for predName, pd := range pushdowns {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := Bindings{Arity: pd.ep.arity}
		for pos, ids := range pd.positions {
			if pd.unbounded[pos] {
				// Some occurrence of this external needs every value at pos;
				// the veto dominates regardless of what other occurrences
				// collected here (see unbounded's doc comment above).
				continue
			}
			bt := datalog.BoundTerm{Position: pos}
			for id := range ids {
				bt.Values = append(bt.Values, dict.ResolveConstant(id))
			}
			b.Bound = append(b.Bound, bt)
		}

		predID := dict.Intern(predName)
		for tuple, err := range pd.ep.fn(ctx, b) {
			if err != nil {
				return fmt.Errorf("external predicate %s: %w", predName, err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(tuple) != pd.ep.arity {
				return fmt.Errorf("external predicate %s: expected tuples of arity %d, got %d", predName, pd.ep.arity, len(tuple))
			}
			var fact interned.InternedFact
			fact.Pred = predID
			fact.Arity = pd.ep.arity
			for j, v := range tuple {
				id, err := dict.InternUser(v)
				if err != nil {
					return fmt.Errorf("external predicate %s: %w", predName, err)
				}
				fact.Values[j] = id
			}
			existing.Add(fact)
		}
	}

	return nil
}

// internRuleConstants ensures all constants appearing in rules are interned
// in the dict before evaluation begins.
func (t *transformer) internRuleConstants(dict *interned.Dict) {
	internTerms := func(terms []datalog.Term) {
		for _, term := range terms {
			if c, ok := term.(datalog.Constant); ok {
				dict.InternConstant(c)
			}
		}
	}
	for _, r := range t.rules {
		internTerms(r.Head.Terms)
		for _, a := range r.Body {
			internTerms(a.Terms)
		}
	}
	for _, ar := range t.aggRules {
		internTerms(ar.Head.Terms)
		for _, a := range ar.Body {
			internTerms(a.Terms)
		}
		if ar.AggTerm != nil {
			if c, ok := ar.AggTerm.(datalog.Constant); ok {
				dict.InternConstant(c)
			}
		}
	}
}
