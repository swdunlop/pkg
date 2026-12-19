package syntax

import (
	"fmt"
	"strconv"
	"strings"

	"swdunlop.dev/pkg/datalog"
)

// ResolveNamedArgs desugars every atom using named-column syntax (Atom.NamedArgs)
// across Rules, AggRules, and Queries into positional Atom.Terms using column names
// from decls (plus any .lattice declarations in rs as fallback column schemas).
// Unspecified columns are filled with fresh anonymous variables (?N) that do not
// collide with any variable already present in the enclosing rule or query.
//
// Returns rs unchanged when no atom uses named arguments.
func ResolveNamedArgs(rs Ruleset, decls datalog.DeclarationSet) (Ruleset, error) {
	if !rulesetHasNamedArgs(rs) {
		return rs, nil
	}

	byName := indexDeclarationsByName(decls, rs.Lattices)

	out := rs
	if len(rs.Rules) > 0 {
		out.Rules = make([]Rule, len(rs.Rules))
		for i, r := range rs.Rules {
			rr, err := resolveRuleNamedArgs(r, byName)
			if err != nil {
				return Ruleset{}, err
			}
			out.Rules[i] = rr
		}
	}
	if len(rs.AggRules) > 0 {
		out.AggRules = make([]AggregateRule, len(rs.AggRules))
		for i, ar := range rs.AggRules {
			rar, err := resolveAggRuleNamedArgs(ar, byName)
			if err != nil {
				return Ruleset{}, err
			}
			out.AggRules[i] = rar
		}
	}
	if len(rs.Queries) > 0 {
		out.Queries = make([]Query, len(rs.Queries))
		for i, q := range rs.Queries {
			rq, err := resolveQueryNamedArgs(q, byName)
			if err != nil {
				return Ruleset{}, err
			}
			out.Queries[i] = rq
		}
	}
	return out, nil
}

// ResolveQueryNamedArgs resolves named-column atoms in a single Query against decls.
func ResolveQueryNamedArgs(q Query, decls datalog.DeclarationSet) (Query, error) {
	hasNamed := false
	for _, a := range q.Body {
		if len(a.NamedArgs) > 0 {
			hasNamed = true
			break
		}
	}
	if !hasNamed {
		return q, nil
	}
	byName := indexDeclarationsByName(decls, nil)
	return resolveQueryNamedArgs(q, byName)
}

func rulesetHasNamedArgs(rs Ruleset) bool {
	for _, r := range rs.Rules {
		if len(r.Head.NamedArgs) > 0 {
			return true
		}
		for _, a := range r.Body {
			if len(a.NamedArgs) > 0 {
				return true
			}
		}
	}
	for _, ar := range rs.AggRules {
		if len(ar.Head.NamedArgs) > 0 {
			return true
		}
		for _, a := range ar.Body {
			if len(a.NamedArgs) > 0 {
				return true
			}
		}
	}
	for _, q := range rs.Queries {
		for _, a := range q.Body {
			if len(a.NamedArgs) > 0 {
				return true
			}
		}
	}
	return false
}

func indexDeclarationsByName(decls datalog.DeclarationSet, lattices []LatticeDecl) map[string][]datalog.Declaration {
	byName := make(map[string][]datalog.Declaration)
	seen := make(map[datalog.PredArity]bool)
	for d := range decls.All() {
		pa := datalog.PredArity{Name: d.Name, Arity: len(d.Terms)}
		seen[pa] = true
		byName[d.Name] = append(byName[d.Name], d)
	}
	for _, l := range lattices {
		pa := datalog.PredArity{Name: l.Pred, Arity: len(l.Columns)}
		if seen[pa] {
			continue
		}
		terms := make([]datalog.TermDeclaration, len(l.Columns))
		for i, c := range l.Columns {
			terms[i] = datalog.TermDeclaration{Name: c.Name}
		}
		seen[pa] = true
		byName[l.Pred] = append(byName[l.Pred], datalog.Declaration{Name: l.Pred, Terms: terms})
	}
	return byName
}

func resolveRuleNamedArgs(r Rule, byName map[string][]datalog.Declaration) (Rule, error) {
	if len(r.Head.NamedArgs) > 0 {
		return Rule{}, fmt.Errorf("rule %s: named arguments are not allowed in rule heads", r.Head.Pred)
	}
	used := collectStatementVars(&r.Head, nil, r.Body)
	nextAnon := 0
	body := make([]Atom, len(r.Body))
	for i, a := range r.Body {
		ra, err := resolveAtom(a, byName, used, &nextAnon)
		if err != nil {
			return Rule{}, fmt.Errorf("rule %s: %w", r.Head.Pred, err)
		}
		body[i] = ra
	}
	r.Body = body
	return r, nil
}

func resolveAggRuleNamedArgs(ar AggregateRule, byName map[string][]datalog.Declaration) (AggregateRule, error) {
	if len(ar.Head.NamedArgs) > 0 {
		return AggregateRule{}, fmt.Errorf("aggregate rule %s: named arguments are not allowed in rule heads", ar.Head.Pred)
	}
	used := collectStatementVars(&ar.Head, ar.AggTerm, ar.Body)
	nextAnon := 0
	body := make([]Atom, len(ar.Body))
	for i, a := range ar.Body {
		ra, err := resolveAtom(a, byName, used, &nextAnon)
		if err != nil {
			return AggregateRule{}, fmt.Errorf("aggregate rule %s: %w", ar.Head.Pred, err)
		}
		body[i] = ra
	}
	ar.Body = body
	return ar, nil
}

func resolveQueryNamedArgs(q Query, byName map[string][]datalog.Declaration) (Query, error) {
	used := collectStatementVars(nil, nil, q.Body)
	nextAnon := 0
	body := make([]Atom, len(q.Body))
	for i, a := range q.Body {
		ra, err := resolveAtom(a, byName, used, &nextAnon)
		if err != nil {
			return Query{}, err
		}
		body[i] = ra
	}
	q.Body = body
	return q, nil
}

func resolveAtom(a Atom, byName map[string][]datalog.Declaration, used map[string]bool, nextAnon *int) (Atom, error) {
	if len(a.NamedArgs) == 0 {
		return a, nil
	}
	candidates := byName[a.Pred]
	if len(candidates) == 0 {
		return Atom{}, fmt.Errorf("named arguments on %s require a predicate declaration with named columns (pass seminaive.WithDeclarations)", a.Pred)
	}

	// Find all declarations for a.Pred that define every referenced column name.
	var matches []datalog.Declaration
	var matchMaps []map[string]int
	for _, d := range candidates {
		colIdx := make(map[string]int, len(d.Terms))
		for idx, td := range d.Terms {
			if td.Name != "" {
				colIdx[td.Name] = idx
			}
		}
		allFound := true
		for _, na := range a.NamedArgs {
			if _, ok := colIdx[na.Name]; !ok {
				allFound = false
				break
			}
		}
		if allFound {
			matches = append(matches, d)
			matchMaps = append(matchMaps, colIdx)
		}
	}

	if len(matches) == 0 {
		// Build a helpful error naming the unknown column(s) and available columns.
		var avail []string
		for _, d := range candidates {
			var cols []string
			for _, td := range d.Terms {
				if td.Name != "" {
					cols = append(cols, td.Name)
				}
			}
			avail = append(avail, fmt.Sprintf("%s/%d(%s)", d.Name, len(d.Terms), strings.Join(cols, ", ")))
		}
		var req []string
		for _, na := range a.NamedArgs {
			req = append(req, na.Name)
		}
		return Atom{}, fmt.Errorf("named arguments (%s) do not match any declaration for %s (declared: %s)",
			strings.Join(req, ", "), a.Pred, strings.Join(avail, "; "))
	}
	if len(matches) > 1 {
		var arities []string
		for _, d := range matches {
			arities = append(arities, fmt.Sprintf("%s/%d", d.Name, len(d.Terms)))
		}
		return Atom{}, fmt.Errorf("ambiguous named arguments on %s: matches multiple declared arities (%s)",
			a.Pred, strings.Join(arities, ", "))
	}

	decl := matches[0]
	colIdx := matchMaps[0]
	terms := make([]datalog.Term, len(decl.Terms))
	seen := make(map[string]bool, len(a.NamedArgs))
	for _, na := range a.NamedArgs {
		if seen[na.Name] {
			return Atom{}, fmt.Errorf("duplicate named argument %q in atom %s", na.Name, a.Pred)
		}
		seen[na.Name] = true
		terms[colIdx[na.Name]] = na.Term
	}
	for i := range terms {
		if terms[i] == nil {
			terms[i] = nextFreshAnon(used, nextAnon)
		}
	}
	return Atom{
		Pred:    a.Pred,
		Terms:   terms,
		Negated: a.Negated,
	}, nil
}

func collectStatementVars(head *Atom, aggTerm datalog.Term, body []Atom) map[string]bool {
	used := make(map[string]bool)
	addTerm := func(t datalog.Term) {
		if v, ok := t.(datalog.Variable); ok {
			used[string(v)] = true
		}
	}
	var addExpr func(e Expr)
	addExpr = func(e Expr) {
		switch ex := e.(type) {
		case TermExpr:
			addTerm(ex.Term)
		case BinExpr:
			addExpr(ex.Left)
			addExpr(ex.Right)
		}
	}
	if head != nil {
		for _, t := range head.Terms {
			addTerm(t)
		}
	}
	if aggTerm != nil {
		addTerm(aggTerm)
	}
	for _, a := range body {
		for _, t := range a.Terms {
			addTerm(t)
		}
		for _, na := range a.NamedArgs {
			addTerm(na.Term)
		}
		if a.Expr != nil {
			addExpr(a.Expr)
		}
	}
	return used
}

func nextFreshAnon(used map[string]bool, nextAnon *int) datalog.Variable {
	for {
		name := "?" + strconv.Itoa(*nextAnon)
		*nextAnon++
		if !used[name] {
			used[name] = true
			return datalog.Variable(name)
		}
	}
}

// HasNamedArgs reports whether any atom in rs uses named-column syntax.
func HasNamedArgs(rs Ruleset) bool {
	return rulesetHasNamedArgs(rs)
}
