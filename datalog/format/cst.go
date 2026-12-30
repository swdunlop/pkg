package format

// Comment represents a single '%' or '%%' comment line.
type commentLine struct {
	text        string // canonical comment text (no trailing whitespace or newline)
	isDoc       bool   // true for '%%' doc-comment lines, false for plain '%'
	blankBefore bool   // at least one blank line preceded this comment
}

// File is the root CST node for a Datalog source file.
type fileNode struct {
	stmts           []stmtNode
	trailingComment []commentLine // standalone comments after the last statement (at EOF)
}

type stmtKind int

const (
	stmtFact stmtKind = iota
	stmtRule
	stmtAggRule
	stmtQuery
	stmtLattice
	stmtInclude
)

type stmtNode struct {
	kind stmtKind

	leading     []commentLine // standalone comments immediately before this statement
	blankBefore bool          // at least one blank line between previous item/comment and this statement

	// Fact, Rule, AggregateRule:
	head atomNode

	// Rule, AggregateRule:
	impliesTrailing string // trailing inline comment on ':-'

	// AggregateRule:
	aggResultVar   string
	aggResultLead  []commentLine
	aggKind        string // "count", "sum", "min", "max"
	aggTerm        *termNode
	aggColonTrail  string // trailing inline comment on ':'
	aggHasInnerCmt bool   // any comment inside Result = kind(Term)

	// Rule, AggregateRule, Query:
	body []bodyItemNode

	// LatticeDecl:
	latticePred      string
	latticeCols      []latticeColNode
	latticeInnerCmts bool
	latticeCloseLead []commentLine

	// IncludeDecl:
	includePath     string // raw quoted string literal
	includePathLead []commentLine

	// Statement terminator ('.' or '?'):
	endLeading  []commentLine // standalone comments before '.' or '?'
	endTrailing string        // trailing inline comment after '.' or '?'
}

type latticeColNode struct {
	name     string
	op       string // "", "min", "max"
	leading  []commentLine
	trailing string
}

type bodyItemNode struct {
	leading     []commentLine // standalone comments before this body atom
	blankBefore bool          // blank line before this item (relevant when leading comments exist)
	atom        atomNode
	trailing    string // trailing inline comment on this atom or its following ','
}

type atomKind int

const (
	atomPred atomKind = iota
	atomCompare
	atomIs
)

type atomNode struct {
	kind    atomKind
	negated bool
	negLead []commentLine // comments between 'not' and pred (rare)

	// atomPred:
	pred         string
	args         []argNode
	namedArgs    []namedArgNode
	closeLead    []commentLine // comments before ')'
	hasArgsInner bool          // true if any comment appeared inside '(...)'
	hasInner     bool          // true if any comment appeared inside this atom (including negLead)

	// atomCompare:
	compLeft  termNode
	compOp    string
	compRight termNode

	// atomIs:
	isLHS  string
	isExpr exprNode
}

type argNode struct {
	leading     []commentLine
	trailing    string
	term        *termNode
	pattern     *patternNode
	hasInnerCmt bool
}

type namedArgNode struct {
	leading     []commentLine
	trailing    string
	name        string
	term        *termNode
	pattern     *patternNode
	hasInnerCmt bool
}

type termNode struct {
	raw      string // exact canonical representation: ident, "str", 42, -5, 3.14, true, false, null, ?, _
	leading  []commentLine
	trailing string
}

type patternKind int

const (
	patternObject patternKind = iota
	patternArray
)

type patternNode struct {
	kind patternKind

	// patternObject:
	fields []objectFieldNode

	// patternArray:
	elems    []argNode
	rest     *termNode // non-nil for [H | T]
	restLead []commentLine

	closeLead []commentLine
	hasInner  bool
}

type objectFieldNode struct {
	leading     []commentLine
	trailing    string
	keyRaw      string // unquoted ident or raw quoted string literal
	term        *termNode
	pattern     *patternNode
	hasInnerCmt bool
}

type exprKind int

const (
	exprTerm exprKind = iota
	exprBin
	exprUnary
	exprParen
)

type exprNode struct {
	kind exprKind

	// exprTerm:
	term termNode

	// exprBin:
	op         string // "+", "-", "*", "/", "mod"
	opTrailing string
	left       *exprNode
	right      *exprNode

	// exprUnary:
	inner *exprNode

	// exprParen:
	closeLead []commentLine

	leading  []commentLine
	trailing string
	hasInner bool
}
