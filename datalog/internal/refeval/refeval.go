// Package refeval provides a tiny, unoptimized naive bottom-up Datalog
// reference evaluator used solely for differential testing against seminaive.
//
// It intentionally avoids semi-naive delta tracking, column indexing, join
// reordering, and pushdown so its semantics are straightforward to audit.
package refeval

import (
	"cmp"
	"fmt"
	"strings"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/syntax"
)

// Eval evaluates positive and stratified-negation rules over baseFacts to
// fixpoint and returns the canonical sorted set of "pred(t0, t1, ...)" fact
// strings. Strata are provided by the caller or computed by simple dependency
// ordering; maxIter bounds recursive fixpoint iterations.
func Eval(baseFacts []datalog.Fact, rules []syntax.Rule, maxIter int) (map[string]struct{}, error) {
	facts := make(map[string]datalog.Fact, len(baseFacts))
	byPred := make(map[datalog.PredArity][]datalog.Fact)
	add := func(f datalog.Fact) bool {
		k := factKey(f)
		if _, exists := facts[k]; exists {
			return false
		}
		facts[k] = f
		pa := datalog.PredArity{Name: f.Name, Arity: len(f.Terms)}
		byPred[pa] = append(byPred[pa], f)
		return true
	}

	for _, f := range baseFacts {
		add(f)
	}
	var nonFacts []syntax.Rule
	for _, r := range rules {
		if f, ok := r.ToFact(); ok {
			add(f)
		} else {
			nonFacts = append(nonFacts, r)
		}
	}

	// Partition rules into strata by negative dependencies (simple Bellman-Ford
	// on head predicates: positive dep <=, negative dep <).
	stratumOf := make(map[string]int)
	for _, r := range nonFacts {
		stratumOf[r.Head.Pred] = 0
	}
	limit := len(stratumOf) + 1
	for range limit {
		changed := false
		for _, r := range nonFacts {
			hs := stratumOf[r.Head.Pred]
			for _, a := range r.Body {
				if isComparePred(a.Pred) {
					continue
				}
				bs := stratumOf[a.Pred]
				need := bs
				if a.Negated {
					need = bs + 1
				}
				if need > hs {
					stratumOf[r.Head.Pred] = need
					hs = need
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}
	maxStratum := 0
	for _, s := range stratumOf {
		if s > maxStratum {
			maxStratum = s
		}
	}

	for s := 0; s <= maxStratum; s++ {
		var sRules []syntax.Rule
		for _, r := range nonFacts {
			if stratumOf[r.Head.Pred] == s {
				sRules = append(sRules, r)
			}
		}
		if len(sRules) == 0 {
			continue
		}
		converged := false
		for range maxIter {
			addedAny := false
			var roundNew []datalog.Fact
			for _, r := range sRules {
				var pos, neg, cmps []syntax.Atom
				for _, a := range r.Body {
					switch {
					case a.Negated:
						neg = append(neg, a)
					case isComparePred(a.Pred):
						cmps = append(cmps, a)
					default:
						pos = append(pos, a)
					}
				}
				evalPositive(byPred, pos, 0, map[string]datalog.Constant{}, func(sub map[string]datalog.Constant) {
					for _, c := range cmps {
						if !evalCompare(c, sub) {
							return
						}
					}
					for _, n := range neg {
						if matchNegated(byPred, n, sub) {
							return
						}
					}
					headTerms := make([]datalog.Constant, len(r.Head.Terms))
					for i, t := range r.Head.Terms {
						c, ok := resolveTerm(t, sub)
						if !ok {
							return
						}
						headTerms[i] = c
					}
					roundNew = append(roundNew, datalog.Fact{Name: r.Head.Pred, Terms: headTerms})
				})
			}
			for _, f := range roundNew {
				if add(f) {
					addedAny = true
				}
			}
			if !addedAny {
				converged = true
				break
			}
		}
		if !converged {
			return nil, fmt.Errorf("refeval: stratum %d did not converge in %d iterations", s, maxIter)
		}
	}

	out := make(map[string]struct{}, len(facts))
	for k := range facts {
		out[k] = struct{}{}
	}
	return out, nil
}

func evalPositive(
	byPred map[datalog.PredArity][]datalog.Fact,
	pos []syntax.Atom,
	idx int,
	sub map[string]datalog.Constant,
	emit func(map[string]datalog.Constant),
) {
	if idx == len(pos) {
		emit(sub)
		return
	}
	a := pos[idx]
	pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
	for _, f := range byPred[pa] {
		next, ok := unifyAtom(a.Terms, f.Terms, sub)
		if !ok {
			continue
		}
		evalPositive(byPred, pos, idx+1, next, emit)
	}
}

func matchNegated(byPred map[datalog.PredArity][]datalog.Fact, a syntax.Atom, sub map[string]datalog.Constant) bool {
	pa := datalog.PredArity{Name: a.Pred, Arity: len(a.Terms)}
	for _, f := range byPred[pa] {
		if _, ok := unifyAtom(a.Terms, f.Terms, sub); ok {
			return true
		}
	}
	return false
}

func unifyAtom(terms []datalog.Term, vals []datalog.Constant, sub map[string]datalog.Constant) (map[string]datalog.Constant, bool) {
	if len(terms) != len(vals) {
		return nil, false
	}
	var next map[string]datalog.Constant
	for i, t := range terms {
		switch tv := t.(type) {
		case datalog.Constant:
			if tv != vals[i] {
				return nil, false
			}
		case datalog.Variable:
			name := string(tv)
			cur := sub
			if next != nil {
				cur = next
			}
			if bound, ok := cur[name]; ok {
				if bound != vals[i] {
					return nil, false
				}
			} else {
				if next == nil {
					next = make(map[string]datalog.Constant, len(sub)+1)
					for k, v := range sub {
						next[k] = v
					}
				}
				next[name] = vals[i]
			}
		}
	}
	if next == nil {
		return sub, true
	}
	return next, true
}

func resolveTerm(t datalog.Term, sub map[string]datalog.Constant) (datalog.Constant, bool) {
	switch tv := t.(type) {
	case datalog.Constant:
		return tv, true
	case datalog.Variable:
		c, ok := sub[string(tv)]
		return c, ok
	}
	return nil, false
}

func isComparePred(p string) bool {
	switch p {
	case "=", "!=", "<", "<=", ">", ">=":
		return true
	}
	return false
}

func evalCompare(a syntax.Atom, sub map[string]datalog.Constant) bool {
	if len(a.Terms) != 2 {
		return false
	}
	l, ok1 := resolveTerm(a.Terms[0], sub)
	r, ok2 := resolveTerm(a.Terms[1], sub)
	if !ok1 || !ok2 {
		return false
	}
	switch a.Pred {
	case "=":
		return l == r
	case "!=":
		return l != r
	}
	c, ok := compareScalars(l, r)
	if !ok {
		return false
	}
	switch a.Pred {
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	case ">=":
		return c >= 0
	}
	return false
}

func compareScalars(a, b datalog.Constant) (int, bool) {
	switch l := a.(type) {
	case datalog.Integer:
		if r, ok := b.(datalog.Integer); ok {
			return cmp.Compare(l, r), true
		}
	case datalog.String:
		if r, ok := b.(datalog.String); ok {
			return strings.Compare(string(l), string(r)), true
		}
	}
	return 0, false
}

func factKey(f datalog.Fact) string {
	var b strings.Builder
	b.WriteString(f.Name)
	b.WriteByte('(')
	for i, t := range f.Terms {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(t.String())
	}
	b.WriteByte(')')
	return b.String()
}
