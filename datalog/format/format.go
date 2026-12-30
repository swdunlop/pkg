package format

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxSingleLineWidth = 80
	tabWidth           = 4
)

// Source formats Datalog source code into canonical form.
// If src contains a syntax error, Source returns a positioned error.
func Source(src []byte) ([]byte, error) {
	out, err := String(string(src))
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}

// String formats Datalog source code into canonical form.
// If src contains a syntax error, String returns a positioned error.
func String(src string) (string, error) {
	f, err := parseFile(src)
	if err != nil {
		return "", err
	}
	return printFile(f), nil
}

type printer struct {
	buf      strings.Builder
	wroteAny bool
}

func printFile(f fileNode) string {
	if len(f.stmts) == 0 && len(f.trailingComment) == 0 {
		return ""
	}
	var pr printer
	for i := 0; i < len(f.stmts); {
		if isPlainSingleLineFact(f.stmts[i]) {
			j := i + 1
			for j < len(f.stmts) && canGroupFactWith(f.stmts[i], f.stmts[j]) {
				j++
			}
			if j-i >= 2 {
				pr.writeFactGroup(f.stmts[i:j])
				i = j
				continue
			}
		}
		pr.writeStmt(f.stmts[i])
		i++
	}
	if len(f.trailingComment) > 0 {
		pr.writeCommentBlock(f.trailingComment, 0, true)
	}
	return pr.buf.String()
}

func isPlainSingleLineFact(s stmtNode) bool {
	return s.kind == stmtFact && !s.head.hasInner && len(s.endLeading) == 0
}

func canGroupFactWith(first, next stmtNode) bool {
	if !isPlainSingleLineFact(next) {
		return false
	}
	if next.blankBefore || len(next.leading) > 0 {
		return false
	}
	return first.head.pred == next.head.pred && len(first.head.args) == len(next.head.args)
}

func (pr *printer) writeIndent(level int) {
	for i := 0; i < level; i++ {
		pr.buf.WriteByte('\t')
	}
}

func (pr *printer) writeCommentBlock(comments []commentLine, indent int, respectBlank bool) {
	for _, c := range comments {
		if pr.wroteAny && respectBlank && c.blankBefore {
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
		pr.wroteAny = true
	}
}

func (pr *printer) writeFactGroup(facts []stmtNode) {
	first := facts[0]
	pr.writeCommentBlock(first.leading, 0, true)
	if pr.wroteAny && first.blankBefore {
		pr.buf.WriteByte('\n')
	}

	arity := len(first.head.args)
	argText := make([][]string, len(facts))
	var colWidths []int
	if arity >= 2 {
		colWidths = make([]int, arity-1)
	}

	for r, f := range facts {
		row := make([]string, arity)
		for c, a := range f.head.args {
			s := formatArgInline(a)
			row[c] = s
			if c < arity-1 {
				w := utf8.RuneCountInString(s)
				if w > colWidths[c] {
					colWidths[c] = w
				}
			}
		}
		argText[r] = row
	}

	codes := make([]string, len(facts))
	for r, f := range facts {
		var b strings.Builder
		b.WriteString(f.head.pred)
		b.WriteByte('(')
		for c, s := range argText[r] {
			if c > 0 {
				pad := 1 + (colWidths[c-1] - utf8.RuneCountInString(argText[r][c-1]))
				for k := 0; k < pad; k++ {
					b.WriteByte(' ')
				}
			}
			b.WriteString(s)
			if c < arity-1 {
				b.WriteByte(',')
			}
		}
		b.WriteString(").")
		codes[r] = b.String()
	}

	// Align trailing inline comments across contiguous sub-runs of rows that have them.
	for r := 0; r < len(facts); {
		if facts[r].endTrailing == "" {
			pr.buf.WriteString(codes[r])
			pr.buf.WriteByte('\n')
			pr.wroteAny = true
			r++
			continue
		}
		end := r + 1
		maxW := utf8.RuneCountInString(codes[r])
		for end < len(facts) && facts[end].endTrailing != "" {
			if w := utf8.RuneCountInString(codes[end]); w > maxW {
				maxW = w
			}
			end++
		}
		for k := r; k < end; k++ {
			pr.buf.WriteString(codes[k])
			pad := 1
			if end-r >= 2 {
				pad = 1 + (maxW - utf8.RuneCountInString(codes[k]))
			}
			for p := 0; p < pad; p++ {
				pr.buf.WriteByte(' ')
			}
			pr.buf.WriteString(facts[k].endTrailing)
			pr.buf.WriteByte('\n')
			pr.wroteAny = true
		}
		r = end
	}
}

func (pr *printer) writeStmt(s stmtNode) {
	pr.writeCommentBlock(s.leading, 0, true)
	if pr.wroteAny && s.blankBefore {
		pr.buf.WriteByte('\n')
	}

	switch s.kind {
	case stmtFact:
		pr.writeAtom(s.head, 0)
		pr.writeStmtEnd(".", 0, s.endLeading, s.endTrailing)
	case stmtRule:
		pr.writeRule(s)
	case stmtAggRule:
		pr.writeAggRule(s)
	case stmtQuery:
		pr.writeQuery(s)
	case stmtLattice:
		pr.writeLattice(s)
	case stmtInclude:
		pr.writeInclude(s)
	}
	pr.wroteAny = true
}

func (pr *printer) writeStmtEnd(term string, indent int, endLeading []commentLine, endTrailing string) {
	if len(endLeading) == 0 {
		pr.buf.WriteString(term)
		if endTrailing != "" {
			pr.buf.WriteByte(' ')
			pr.buf.WriteString(endTrailing)
		}
		pr.buf.WriteByte('\n')
		return
	}
	pr.buf.WriteByte('\n')
	for _, c := range endLeading {
		pr.writeIndent(indent)
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
	}
	pr.writeIndent(indent)
	pr.buf.WriteString(term)
	if endTrailing != "" {
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(endTrailing)
	}
	pr.buf.WriteByte('\n')
}

func (pr *printer) writeInclude(s stmtNode) {
	if len(s.includePathLead) == 0 {
		pr.buf.WriteString(".include ")
		pr.buf.WriteString(s.includePath)
		pr.writeStmtEnd(".", 0, s.endLeading, s.endTrailing)
		return
	}
	pr.buf.WriteString(".include\n")
	for _, c := range s.includePathLead {
		pr.writeIndent(1)
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
	}
	pr.writeIndent(1)
	pr.buf.WriteString(s.includePath)
	pr.writeStmtEnd(".", 1, s.endLeading, s.endTrailing)
}

func (pr *printer) writeLattice(s stmtNode) {
	pr.buf.WriteString(".lattice ")
	pr.buf.WriteString(s.latticePred)
	pr.buf.WriteByte('(')
	if !s.latticeInnerCmts {
		for i, col := range s.latticeCols {
			if i > 0 {
				pr.buf.WriteString(", ")
			}
			writeLatticeColInline(&pr.buf, col)
		}
		pr.buf.WriteByte(')')
		pr.writeStmtEnd(".", 0, s.endLeading, s.endTrailing)
		return
	}
	pr.buf.WriteByte('\n')
	for i, col := range s.latticeCols {
		for _, c := range col.leading {
			pr.writeIndent(1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(1)
		writeLatticeColInline(&pr.buf, col)
		if i < len(s.latticeCols)-1 {
			pr.buf.WriteByte(',')
		}
		if col.trailing != "" {
			pr.buf.WriteByte(' ')
			pr.buf.WriteString(col.trailing)
		}
		pr.buf.WriteByte('\n')
	}
	for _, c := range s.latticeCloseLead {
		pr.writeIndent(1)
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
	}
	pr.buf.WriteByte(')')
	pr.writeStmtEnd(".", 0, s.endLeading, s.endTrailing)
}

func writeLatticeColInline(b *strings.Builder, col latticeColNode) {
	if col.op != "" {
		b.WriteString(col.op)
		b.WriteByte('(')
		b.WriteString(col.name)
		b.WriteByte(')')
		return
	}
	b.WriteString(col.name)
}

func (pr *printer) writeRule(s stmtNode) {
	if len(s.body) == 1 &&
		!s.head.hasInner &&
		s.impliesTrailing == "" &&
		len(s.endLeading) == 0 &&
		len(s.body[0].leading) == 0 &&
		s.body[0].trailing == "" &&
		!s.body[0].atom.hasInner {
		headStr := formatAtomInline(s.head)
		bodyStr := formatAtomInline(s.body[0].atom)
		line := headStr + " :- " + bodyStr + "."
		if utf8.RuneCountInString(line) <= maxSingleLineWidth {
			pr.buf.WriteString(line)
			if s.endTrailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(s.endTrailing)
			}
			pr.buf.WriteByte('\n')
			return
		}
	}

	pr.writeAtom(s.head, 0)
	pr.buf.WriteString(" :-")
	if s.impliesTrailing != "" {
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(s.impliesTrailing)
	}
	pr.buf.WriteByte('\n')
	pr.writeBody(s.body, 1, ".", s.endLeading, s.endTrailing)
}

func (pr *printer) writeAggRule(s stmtNode) {
	aggHeader := s.aggResultVar + " = " + s.aggKind
	if s.aggKind != "count" && s.aggTerm != nil {
		aggHeader += "(" + s.aggTerm.raw + ")"
	}

	singleBodyClean := len(s.body) == 1 &&
		!s.aggHasInnerCmt &&
		len(s.endLeading) == 0 &&
		len(s.body[0].leading) == 0 &&
		s.body[0].trailing == "" &&
		!s.body[0].atom.hasInner

	if singleBodyClean && !s.head.hasInner && s.impliesTrailing == "" {
		headStr := formatAtomInline(s.head)
		bodyStr := formatAtomInline(s.body[0].atom)
		line := headStr + " :- " + aggHeader + " : " + bodyStr + "."
		if utf8.RuneCountInString(line) <= maxSingleLineWidth {
			pr.buf.WriteString(line)
			if s.endTrailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(s.endTrailing)
			}
			pr.buf.WriteByte('\n')
			return
		}
	}

	if singleBodyClean {
		bodyStr := formatAtomInline(s.body[0].atom)
		line2 := aggHeader + " : " + bodyStr + "."
		if tabWidth+utf8.RuneCountInString(line2) <= maxSingleLineWidth {
			pr.writeAtom(s.head, 0)
			pr.buf.WriteString(" :-")
			if s.impliesTrailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(s.impliesTrailing)
			}
			pr.buf.WriteByte('\n')
			pr.writeIndent(1)
			pr.buf.WriteString(line2)
			if s.endTrailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(s.endTrailing)
			}
			pr.buf.WriteByte('\n')
			return
		}
	}

	pr.writeAtom(s.head, 0)
	pr.buf.WriteString(" :-")
	if s.impliesTrailing != "" {
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(s.impliesTrailing)
	}
	pr.buf.WriteByte('\n')

	for _, c := range s.aggResultLead {
		pr.writeIndent(1)
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
	}
	pr.writeIndent(1)
	pr.buf.WriteString(aggHeader)
	pr.buf.WriteString(" :")
	if s.aggColonTrail != "" {
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(s.aggColonTrail)
	}
	pr.buf.WriteByte('\n')
	pr.writeBody(s.body, 2, ".", s.endLeading, s.endTrailing)
}

func (pr *printer) writeQuery(s stmtNode) {
	if len(s.body) == 1 && len(s.body[0].leading) == 0 && s.body[0].trailing == "" && len(s.endLeading) == 0 {
		pr.writeAtom(s.body[0].atom, 0)
		pr.writeStmtEnd("?", 0, nil, s.endTrailing)
		return
	}
	pr.writeBody(s.body, 0, "?", s.endLeading, s.endTrailing)
}

func (pr *printer) writeBody(items []bodyItemNode, indent int, term string, endLeading []commentLine, endTrailing string) {
	for i, item := range items {
		for ci, c := range item.leading {
			if (i > 0 || ci > 0) && c.blankBefore {
				pr.buf.WriteByte('\n')
			}
			pr.writeIndent(indent)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.writeAtom(item.atom, indent)
		if i < len(items)-1 {
			pr.buf.WriteByte(',')
			if item.trailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(item.trailing)
			}
			pr.buf.WriteByte('\n')
		} else {
			pr.writeStmtEnd(term, indent, endLeading, endTrailing)
		}
	}
}

func formatAtomInline(a atomNode) string {
	var pr printer
	pr.writeAtom(a, 0)
	return pr.buf.String()
}

func (pr *printer) writeAtom(a atomNode, indent int) {
	switch a.kind {
	case atomCompare:
		for _, c := range a.compLeft.leading {
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
			pr.writeIndent(indent)
		}
		pr.buf.WriteString(a.compLeft.raw)
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(a.compOp)
		if len(a.compRight.leading) == 0 {
			pr.buf.WriteByte(' ')
			pr.buf.WriteString(a.compRight.raw)
			return
		}
		pr.buf.WriteByte('\n')
		for _, c := range a.compRight.leading {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent + 1)
		pr.buf.WriteString(a.compRight.raw)

	case atomIs:
		pr.buf.WriteString(a.isLHS)
		pr.buf.WriteString(" is")
		if len(a.isExpr.leading) == 0 {
			pr.buf.WriteByte(' ')
			pr.writeExpr(a.isExpr, indent)
			return
		}
		pr.buf.WriteByte('\n')
		for _, c := range a.isExpr.leading {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent + 1)
		e := a.isExpr
		e.leading = nil
		pr.writeExpr(e, indent+1)

	case atomPred:
		if a.negated {
			pr.buf.WriteString("not")
			if len(a.negLead) == 0 {
				pr.buf.WriteByte(' ')
			} else {
				pr.buf.WriteByte('\n')
				for _, c := range a.negLead {
					pr.writeIndent(indent + 1)
					pr.buf.WriteString(c.text)
					pr.buf.WriteByte('\n')
				}
				pr.writeIndent(indent + 1)
			}
		}
		pr.buf.WriteString(a.pred)
		pr.buf.WriteByte('(')
		if !a.hasArgsInner {
			if len(a.namedArgs) > 0 {
				for i, na := range a.namedArgs {
					if i > 0 {
						pr.buf.WriteString(", ")
					}
					pr.buf.WriteString(na.name)
					pr.buf.WriteString(": ")
					pr.writeArgValue(na.term, na.pattern, indent)
				}
			} else {
				for i, arg := range a.args {
					if i > 0 {
						pr.buf.WriteString(", ")
					}
					pr.writeArgValue(arg.term, arg.pattern, indent)
				}
			}
			pr.buf.WriteByte(')')
			return
		}

		// Multi-line atom args because comments appear inside '('.
		pr.buf.WriteByte('\n')
		if len(a.namedArgs) > 0 {
			for i, na := range a.namedArgs {
				for _, c := range na.leading {
					pr.writeIndent(indent + 1)
					pr.buf.WriteString(c.text)
					pr.buf.WriteByte('\n')
				}
				pr.writeIndent(indent + 1)
				pr.buf.WriteString(na.name)
				pr.buf.WriteString(": ")
				pr.writeArgValue(na.term, na.pattern, indent+1)
				if i < len(a.namedArgs)-1 {
					pr.buf.WriteByte(',')
				}
				if na.trailing != "" {
					pr.buf.WriteByte(' ')
					pr.buf.WriteString(na.trailing)
				}
				pr.buf.WriteByte('\n')
			}
		} else {
			for i, arg := range a.args {
				for _, c := range arg.leading {
					pr.writeIndent(indent + 1)
					pr.buf.WriteString(c.text)
					pr.buf.WriteByte('\n')
				}
				pr.writeIndent(indent + 1)
				pr.writeArgValue(arg.term, arg.pattern, indent+1)
				if i < len(a.args)-1 {
					pr.buf.WriteByte(',')
				}
				if arg.trailing != "" {
					pr.buf.WriteByte(' ')
					pr.buf.WriteString(arg.trailing)
				}
				pr.buf.WriteByte('\n')
			}
		}
		for _, c := range a.closeLead {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.buf.WriteByte(')')
	}
}

func formatArgInline(a argNode) string {
	var pr printer
	pr.writeArgValue(a.term, a.pattern, 0)
	return pr.buf.String()
}

func (pr *printer) writeArgValue(t *termNode, p *patternNode, indent int) {
	if t != nil {
		pr.buf.WriteString(t.raw)
		return
	}
	if p != nil {
		pr.writePattern(*p, indent)
	}
}

func (pr *printer) writePattern(p patternNode, indent int) {
	switch p.kind {
	case patternObject:
		pr.buf.WriteByte('{')
		if !p.hasInner {
			for i, f := range p.fields {
				if i > 0 {
					pr.buf.WriteString(", ")
				}
				pr.buf.WriteString(f.keyRaw)
				pr.buf.WriteString(": ")
				pr.writeArgValue(f.term, f.pattern, indent)
			}
			pr.buf.WriteByte('}')
			return
		}
		pr.buf.WriteByte('\n')
		for i, f := range p.fields {
			for _, c := range f.leading {
				pr.writeIndent(indent + 1)
				pr.buf.WriteString(c.text)
				pr.buf.WriteByte('\n')
			}
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(f.keyRaw)
			pr.buf.WriteString(": ")
			pr.writeArgValue(f.term, f.pattern, indent+1)
			if i < len(p.fields)-1 {
				pr.buf.WriteByte(',')
			}
			if f.trailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(f.trailing)
			}
			pr.buf.WriteByte('\n')
		}
		for _, c := range p.closeLead {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.buf.WriteByte('}')

	case patternArray:
		pr.buf.WriteByte('[')
		if !p.hasInner {
			for i, elem := range p.elems {
				if i > 0 {
					pr.buf.WriteString(", ")
				}
				pr.writeArgValue(elem.term, elem.pattern, indent)
			}
			if p.rest != nil {
				pr.buf.WriteString(" | ")
				pr.buf.WriteString(p.rest.raw)
			}
			pr.buf.WriteByte(']')
			return
		}
		pr.buf.WriteByte('\n')
		for i, elem := range p.elems {
			for _, c := range elem.leading {
				pr.writeIndent(indent + 1)
				pr.buf.WriteString(c.text)
				pr.buf.WriteByte('\n')
			}
			pr.writeIndent(indent + 1)
			pr.writeArgValue(elem.term, elem.pattern, indent+1)
			if i < len(p.elems)-1 {
				pr.buf.WriteByte(',')
			}
			if elem.trailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(elem.trailing)
			}
			pr.buf.WriteByte('\n')
		}
		if p.rest != nil {
			for _, c := range p.restLead {
				pr.writeIndent(indent + 1)
				pr.buf.WriteString(c.text)
				pr.buf.WriteByte('\n')
			}
			pr.writeIndent(indent + 1)
			pr.buf.WriteString("| ")
			pr.buf.WriteString(p.rest.raw)
			if p.rest.trailing != "" {
				pr.buf.WriteByte(' ')
				pr.buf.WriteString(p.rest.trailing)
			}
			pr.buf.WriteByte('\n')
		}
		for _, c := range p.closeLead {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.buf.WriteByte(']')
	}
}

func (pr *printer) writeExpr(e exprNode, indent int) {
	for _, c := range e.leading {
		pr.buf.WriteString(c.text)
		pr.buf.WriteByte('\n')
		pr.writeIndent(indent)
	}
	switch e.kind {
	case exprTerm:
		pr.buf.WriteString(e.term.raw)

	case exprParen:
		pr.buf.WriteByte('(')
		if !e.hasInner {
			pr.writeExpr(*e.inner, indent)
			pr.buf.WriteByte(')')
			return
		}
		pr.buf.WriteByte('\n')
		for _, c := range e.inner.leading {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent + 1)
		inner := *e.inner
		inner.leading = nil
		pr.writeExpr(inner, indent+1)
		pr.buf.WriteByte('\n')
		for _, c := range e.closeLead {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent)
		pr.buf.WriteByte(')')

	case exprUnary:
		if !e.hasInner {
			switch e.inner.kind {
			case exprTerm:
				raw := e.inner.term.raw
				if strings.HasPrefix(raw, "-") {
					pr.buf.WriteString("-(")
					pr.buf.WriteString(raw)
					pr.buf.WriteByte(')')
					return
				}
				if len(raw) > 0 && ((raw[0] >= '0' && raw[0] <= '9') || raw[0] == '.') {
					if canNegateNumberLiteral(raw) {
						pr.buf.WriteByte('-')
						pr.buf.WriteString(raw)
					} else {
						pr.buf.WriteString("-(")
						pr.buf.WriteString(raw)
						pr.buf.WriteByte(')')
					}
					return
				}
				pr.buf.WriteByte('-')
				pr.buf.WriteString(raw)
				return
			case exprUnary:
				pr.buf.WriteString("-(")
				pr.writeExpr(*e.inner, indent)
				pr.buf.WriteByte(')')
				return
			default:
				pr.buf.WriteByte('-')
				pr.writeExpr(*e.inner, indent)
				return
			}
		}
		pr.buf.WriteString("-\n")
		for _, c := range e.inner.leading {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent + 1)
		inner := *e.inner
		inner.leading = nil
		pr.writeExpr(inner, indent+1)

	case exprBin:
		pr.writeExpr(*e.left, indent)
		pr.buf.WriteByte(' ')
		pr.buf.WriteString(e.op)
		if e.opTrailing == "" && len(e.right.leading) == 0 {
			pr.buf.WriteByte(' ')
			pr.writeExpr(*e.right, indent)
			return
		}
		if e.opTrailing != "" {
			pr.buf.WriteByte(' ')
			pr.buf.WriteString(e.opTrailing)
		}
		pr.buf.WriteByte('\n')
		for _, c := range e.right.leading {
			pr.writeIndent(indent + 1)
			pr.buf.WriteString(c.text)
			pr.buf.WriteByte('\n')
		}
		pr.writeIndent(indent + 1)
		r := *e.right
		r.leading = nil
		pr.writeExpr(r, indent+1)
	}
}

func canNegateNumberLiteral(raw string) bool {
	if _, err := strconv.ParseInt("-"+raw, 10, 64); err == nil {
		return true
	}
	if strings.ContainsAny(raw, ".eE") {
		if _, err := strconv.ParseFloat("-"+raw, 64); err == nil {
			return true
		}
	}
	return false
}
