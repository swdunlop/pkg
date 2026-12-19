package syntax

import (
	"fmt"
	"strings"

	"swdunlop.dev/pkg/datalog"
)

// NamedArg binds a single declared column name to a term in a named-argument atom:
//
//	sec_event(kind: "service_installed", event_id: 7045, object_key: SvcKey)
type NamedArg struct {
	Name string
	Term datalog.Term
}

// Atom is a predicate applied to a list of terms, possibly negated.
// When Pred is "is", Terms holds the single LHS variable and Expr holds the RHS arithmetic expression.
// When NamedArgs is non-empty, the atom uses named-column syntax and must be desugared
// against a [datalog.DeclarationSet] via [ResolveNamedArgs] before evaluation.
type Atom struct {
	Pred      string
	Terms     []datalog.Term
	NamedArgs []NamedArg
	Negated   bool
	Expr      Expr // non-nil only when Pred == "is"
}

// Arity returns the number of terms in the atom.
func (a Atom) Arity() int {
	if len(a.NamedArgs) > 0 {
		return len(a.NamedArgs)
	}
	return len(a.Terms)
}

func (a Atom) String() string {
	if a.Pred == "is" && len(a.Terms) == 1 && a.Expr != nil {
		return a.Terms[0].String() + " is " + a.Expr.String()
	}
	if isComparisonPred(a.Pred) && len(a.Terms) == 2 {
		return a.Terms[0].String() + " " + a.Pred + " " + a.Terms[1].String()
	}
	var buf strings.Builder
	if a.Negated {
		buf.WriteString("not ")
	}
	buf.WriteString(a.Pred)
	buf.WriteByte('(')
	if len(a.NamedArgs) > 0 {
		for i, na := range a.NamedArgs {
			if i > 0 {
				buf.WriteString(", ")
			}
			buf.WriteString(na.Name)
			buf.WriteString(": ")
			buf.WriteString(na.Term.String())
		}
	} else {
		for i, t := range a.Terms {
			if i > 0 {
				buf.WriteString(", ")
			}
			buf.WriteString(t.String())
		}
	}
	buf.WriteByte(')')
	return buf.String()
}

func isComparisonPred(pred string) bool {
	switch pred {
	case "=", "!=", "<", ">", "<=", ">=":
		return true
	}
	return false
}

// writeDoc renders doc (the canonical internal form: doc-comment lines
// joined by '\n', no trailing newline, "" meaning no doc) as a '%%'-prefixed
// block immediately above a statement, one "%% " + line per line, each
// followed by a newline -- the exact inverse of the parser's lexer, which
// strips the "%%" marker and one leading space from each line and
// newline-joins the result (syntax/parse.go, lexer.skipWhitespace and
// parser.takeDoc). Print->reparse is therefore an exact identity for any doc
// the parser itself produced: a doc line that happened to start with a second
// space keeps it (only one leading space is stripped/added), and an empty
// line round-trips to a bare "%%" line. (The one thing that cannot survive is
// a doc line ending in '\r' -- writeDoc prints it as "...\r\n", which the next
// parse reads as a CRLF line terminator -- so the lexer strips every trailing
// '\r' from each doc line at parse time, guaranteeing no parser-produced doc
// ever ends in '\r'.) Writes nothing if doc is "".
func writeDoc(buf *strings.Builder, doc string) {
	if doc == "" {
		return
	}
	for _, line := range strings.Split(doc, "\n") {
		buf.WriteString("%% ")
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
}

// Rule is a datalog rule: Head :- Body.
// A fact is a rule with an empty body whose head is fully ground.
type Rule struct {
	Head Atom
	Body []Atom

	// Doc is an optional doc comment attached to this rule/fact: the
	// content of a contiguous '%%' comment block that immediately
	// preceded it in source, newline-joined with the '%%' markers and one
	// leading space per line stripped. "" means no doc comment. See
	// writeDoc for the canonical round-trip form.
	Doc string

	// Source is the file path this rule was loaded from (populated by
	// [LoadFile] and [LoadFS], or set by callers); empty when parsed from an
	// unnamed string.
	Source string

	// Line is the 1-based line number of this rule's head in its source
	// text, or 0 if constructed programmatically.
	Line int
}

func (r Rule) String() string {
	var buf strings.Builder
	writeDoc(&buf, r.Doc)
	buf.WriteString(r.Head.String())
	if len(r.Body) > 0 {
		buf.WriteString(" :- ")
		for i, a := range r.Body {
			if i > 0 {
				buf.WriteString(", ")
			}
			buf.WriteString(a.String())
		}
	}
	buf.WriteByte('.')
	return buf.String()
}

// Statement is a single parsed Datalog statement: [*Rule], [*Query],
// [*AggregateRule], [*LatticeDecl], or [*IncludeDecl]. This interface is sealed.
type Statement interface {
	isStatement()
	String() string
}

// IsFact returns true if this rule has no body and all head terms are ground.
func (r Rule) IsFact() bool {
	return len(r.Body) == 0 && IsGround(r.Head.Terms)
}

func (Rule) isStatement() {}

// ToFact converts a ground fact rule into a [datalog.Fact].
// Returns (Fact{}, false) if the rule has a body or non-constant head terms.
func (r Rule) ToFact() (datalog.Fact, bool) {
	if !r.IsFact() {
		return datalog.Fact{}, false
	}
	terms := make([]datalog.Constant, len(r.Head.Terms))
	for i, t := range r.Head.Terms {
		terms[i] = t.(datalog.Constant)
	}
	return datalog.Fact{Name: r.Head.Pred, Terms: terms}, true
}

// Query is a datalog query: body?
type Query struct {
	Body []Atom

	// Doc is an optional doc comment attached to this query. See Rule.Doc.
	Doc string
}

func (Query) isStatement() {}

func (q Query) String() string {
	var buf strings.Builder
	writeDoc(&buf, q.Doc)
	for i, a := range q.Body {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(a.String())
	}
	buf.WriteByte('?')
	return buf.String()
}

// AggregateKind enumerates supported aggregates.
type AggregateKind int

const (
	AggCount AggregateKind = iota
	AggSum
	AggMin
	AggMax
)

func (k AggregateKind) String() string {
	switch k {
	case AggCount:
		return "count"
	case AggSum:
		return "sum"
	case AggMin:
		return "min"
	case AggMax:
		return "max"
	default:
		return fmt.Sprintf("agg(%d)", int(k))
	}
}

// AggregateRule represents: Head :- ResultVar = kind(AggTerm) : Body.
type AggregateRule struct {
	Head      Atom
	ResultVar datalog.Variable // variable in Head that receives the aggregate
	Kind      AggregateKind    // count, sum, min, max
	AggTerm   datalog.Term     // term to aggregate over (ignored for count)
	Body      []Atom           // body to evaluate

	// Doc is an optional doc comment attached to this aggregate rule. See
	// Rule.Doc.
	Doc string

	// Source is the file path this aggregate rule was loaded from (populated
	// by [LoadFile] and [LoadFS], or set by callers).
	Source string

	// Line is the 1-based line number of this rule's head in its source
	// text, or 0 if constructed programmatically.
	Line int
}

func (AggregateRule) isStatement() {}

func (ar AggregateRule) String() string {
	var buf strings.Builder
	writeDoc(&buf, ar.Doc)
	buf.WriteString(ar.Head.String())
	buf.WriteString(" :- ")
	buf.WriteString(string(ar.ResultVar))
	buf.WriteString(" = ")
	buf.WriteString(ar.Kind.String())
	if ar.Kind != AggCount {
		fmt.Fprintf(&buf, "(%s)", ar.AggTerm.String())
	}
	buf.WriteString(" : ")
	for i, a := range ar.Body {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(a.String())
	}
	buf.WriteByte('.')
	return buf.String()
}

// Expr is an arithmetic expression used as the right-hand side of an "is" atom.
type Expr interface {
	isExpr()
	String() string
}

// BinExpr is a binary arithmetic operation.
type BinExpr struct {
	Op    string // "+", "-", "*", "/", "mod"
	Left  Expr
	Right Expr
}

func (b BinExpr) isExpr() {}
func (b BinExpr) String() string {
	return "(" + b.Left.String() + " " + b.Op + " " + b.Right.String() + ")"
}

// TermExpr wraps a Term (variable or constant) as an Expr leaf.
type TermExpr struct {
	Term datalog.Term
}

func (t TermExpr) isExpr()        {}
func (t TermExpr) String() string { return t.Term.String() }

// LatticeOp specifies the merge mode of a column in a .lattice declaration.
type LatticeOp int

const (
	LatticeKey LatticeOp = iota // key column (not merged)
	LatticeMin                  // scalar min lattice column
	LatticeMax                  // scalar max lattice column
)

func (op LatticeOp) String() string {
	switch op {
	case LatticeMin:
		return "min"
	case LatticeMax:
		return "max"
	default:
		return ""
	}
}

// LatticeColumn describes one term position in a .lattice declaration.
type LatticeColumn struct {
	Name string
	Op   LatticeOp
}

func (c LatticeColumn) String() string {
	switch c.Op {
	case LatticeMin:
		return "min(" + c.Name + ")"
	case LatticeMax:
		return "max(" + c.Name + ")"
	default:
		return c.Name
	}
}

// LatticeDecl represents a scalar min/max lattice predicate declaration:
//
//	.lattice pred(key1, min(col2), max(col3)).
type LatticeDecl struct {
	Pred    string
	Columns []LatticeColumn
	Doc     string
	Source  string
	Line    int
}

func (LatticeDecl) isStatement() {}

// Arity returns the number of term positions declared on this lattice predicate.
func (l LatticeDecl) Arity() int { return len(l.Columns) }

func (l LatticeDecl) String() string {
	var buf strings.Builder
	writeDoc(&buf, l.Doc)
	buf.WriteString(".lattice ")
	buf.WriteString(l.Pred)
	buf.WriteByte('(')
	for i, c := range l.Columns {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(c.String())
	}
	buf.WriteString(").")
	return buf.String()
}

// IncludeDecl represents a multi-file ruleset inclusion directive:
//
//	.include "mitre_ref.dl".
//
// IncludeDecl statements are parsed into Ruleset.Includes by ParseAll (which
// performs no filesystem I/O) and resolved by LoadFile or LoadFS before Compile.
type IncludeDecl struct {
	Path string
	Doc  string
}

func (IncludeDecl) isStatement() {}

func (inc IncludeDecl) String() string {
	var buf strings.Builder
	writeDoc(&buf, inc.Doc)
	buf.WriteString(".include ")
	buf.WriteString(datalog.String(inc.Path).String())
	buf.WriteByte('.')
	return buf.String()
}

// Ruleset collects the output of parsing a Datalog program.
type Ruleset struct {
	Rules    []Rule
	AggRules []AggregateRule
	Lattices []LatticeDecl
	Includes []IncludeDecl
	Queries  []Query

	// Warnings holds non-fatal parse diagnostics -- currently just
	// detached '%%' doc-comment blocks (a block that was not immediately
	// followed by a statement, due to a blank line, a plain '%' comment,
	// or end of input; see Rule.Doc and the parser's takeDoc/
	// recordDetachedDoc). Populated by ParseAll only; a detached doc block
	// is never an error, just a dropped comment the author probably meant
	// to attach.
	Warnings []string
}

// IsGround returns true if all terms are non-nil constants.
func IsGround(terms []datalog.Term) bool {
	for _, t := range terms {
		if _, ok := t.(datalog.Constant); !ok {
			return false
		}
	}
	return true
}

// An Engine produces a transformer from a set of rules, this is typically semi-naive.
type Engine interface {
	Compile(ruleset Ruleset) (datalog.Transformer, error)
}

// Parse consumes a datalog string and yields either a transform that applies the supplied clauses to extend a
// database with new facts and declarations, or an error indicating some defect.
func Parse(engine Engine, str string) (datalog.Transformer, error) {
	ruleset, err := ParseAll(str)
	if err != nil {
		return nil, err
	}
	return engine.Compile(ruleset)
}
