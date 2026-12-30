package format

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// tokenKind represents a Datalog lexer token type.
type tokenKind int

const (
	tokEOF tokenKind = iota
	tokError
	tokUnterminatedString
	tokInvalidEscape
	tokIdent
	tokAnon
	tokString
	tokInt
	tokFloat
	tokLParen
	tokRParen
	tokComma
	tokDot
	tokImplies
	tokNot
	tokIs
	tokEquals
	tokNotEquals
	tokLT
	tokGT
	tokLE
	tokGE
	tokPlus
	tokMinus
	tokStar
	tokSlash
	tokColon
	tokLBrace
	tokRBrace
	tokLBracket
	tokRBracket
	tokPipe
)

type token struct {
	kind        tokenKind
	val         string // decoded value for strings; source text for everything else
	raw         string // exact source text (for strings, preserves escapes/quotes)
	pos         int
	leading     []commentLine
	blankBefore bool
	trailing    string // same-line comment immediately following this token
}

type lexer struct {
	input    string
	pos      int
	prevKind tokenKind
	hasPrev  bool // tracks expression context for '-' disambiguation; reset at statement end
	started  bool // true once any token or comment has been scanned; never reset
}

func newLexer(input string) *lexer {
	return &lexer{input: input}
}

func (l *lexer) peek() byte {
	if l.pos >= len(l.input) {
		return 0
	}
	return l.input[l.pos]
}

func (l *lexer) advance() byte {
	b := l.input[l.pos]
	l.pos++
	return b
}

func canEndExpr(k tokenKind) bool {
	switch k {
	case tokIdent, tokAnon, tokString, tokInt, tokFloat, tokRParen, tokRBracket, tokRBrace:
		return true
	}
	return false
}

// canonicalComment formats a raw comment (starting at '%', excluding '\n').
func canonicalComment(raw string) (text string, isDoc bool) {
	raw = strings.TrimRight(raw, " \t\r")
	if strings.HasPrefix(raw, "%%") {
		rest := raw[2:]
		if rest == "" {
			return "%%", true
		}
		if rest[0] == '%' {
			// Banner/multi-% comment like "%%%" or "%%%% ...": preserve verbatim.
			return "%%" + rest, true
		}
		if rest[0] == ' ' {
			return "%%" + rest, true
		}
		// Normalize "%%foo" to "%% foo" (identical Doc in syntax.ParseAll).
		return "%% " + rest, true
	}
	return raw, false
}

// skipWhitespaceAndComments consumes whitespace and standalone comments before
// the next token, returning any standalone comment lines and whether a blank
// line immediately preceded the upcoming token.
func (l *lexer) skipWhitespaceAndComments() ([]commentLine, bool) {
	var comments []commentLine
	newlines := 0
	seenAny := l.started // at start of file, leading blank lines are ignored

	for l.pos < len(l.input) {
		b := l.input[l.pos]
		switch b {
		case ' ', '\t', '\r':
			l.pos++
		case '\n':
			l.pos++
			newlines++
		case '%':
			start := l.pos
			for l.pos < len(l.input) && l.input[l.pos] != '\n' {
				l.pos++
			}
			text, isDoc := canonicalComment(l.input[start:l.pos])
			blank := seenAny && newlines >= 2
			comments = append(comments, commentLine{
				text:        text,
				isDoc:       isDoc,
				blankBefore: blank,
			})
			newlines = 0
			seenAny = true
			l.started = true
		default:
			return comments, seenAny && newlines >= 2
		}
	}
	return comments, seenAny && newlines >= 2
}

// readTrailingComment checks for a comment on the SAME line immediately after
// a scanned token (separated only by spaces/tabs).
func (l *lexer) readTrailingComment() string {
	saved := l.pos
	for l.pos < len(l.input) {
		b := l.input[l.pos]
		if b == ' ' || b == '\t' || b == '\r' {
			l.pos++
			continue
		}
		if b == '%' {
			start := l.pos
			for l.pos < len(l.input) && l.input[l.pos] != '\n' {
				l.pos++
			}
			text, _ := canonicalComment(l.input[start:l.pos])
			return text
		}
		break
	}
	l.pos = saved
	return ""
}

func (l *lexer) next() token {
	leading, blankBefore := l.skipWhitespaceAndComments()
	tok := l.nextRawInner()
	tok.leading = leading
	tok.blankBefore = blankBefore
	if tok.kind != tokEOF && !isErrorTok(tok.kind) {
		tok.trailing = l.readTrailingComment()
	}
	l.prevKind = tok.kind
	l.hasPrev = true
	l.started = true
	return tok
}

func (l *lexer) nextRawInner() token {
	if l.pos >= len(l.input) {
		return token{kind: tokEOF, pos: l.pos}
	}

	startPos := l.pos
	b := l.peek()

	switch {
	case b == '(':
		l.advance()
		return token{kind: tokLParen, val: "(", raw: "(", pos: startPos}
	case b == ')':
		l.advance()
		return token{kind: tokRParen, val: ")", raw: ")", pos: startPos}
	case b == '{':
		l.advance()
		return token{kind: tokLBrace, val: "{", raw: "{", pos: startPos}
	case b == '}':
		l.advance()
		return token{kind: tokRBrace, val: "}", raw: "}", pos: startPos}
	case b == '[':
		l.advance()
		return token{kind: tokLBracket, val: "[", raw: "[", pos: startPos}
	case b == ']':
		l.advance()
		return token{kind: tokRBracket, val: "]", raw: "]", pos: startPos}
	case b == '|':
		l.advance()
		return token{kind: tokPipe, val: "|", raw: "|", pos: startPos}
	case b == ',':
		l.advance()
		return token{kind: tokComma, val: ",", raw: ",", pos: startPos}
	case b == '!':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokNotEquals, val: "!=", raw: "!=", pos: startPos}
		}
		l.advance()
		return token{kind: tokError, val: "!", raw: "!", pos: startPos}
	case b == '=':
		l.advance()
		return token{kind: tokEquals, val: "=", raw: "=", pos: startPos}
	case b == '<':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokLE, val: "<=", raw: "<=", pos: startPos}
		}
		l.advance()
		return token{kind: tokLT, val: "<", raw: "<", pos: startPos}
	case b == '>':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokGE, val: ">=", raw: ">=", pos: startPos}
		}
		l.advance()
		return token{kind: tokGT, val: ">", raw: ">", pos: startPos}
	case b == '+':
		l.advance()
		return token{kind: tokPlus, val: "+", raw: "+", pos: startPos}
	case b == '*':
		l.advance()
		return token{kind: tokStar, val: "*", raw: "*", pos: startPos}
	case b == '/':
		l.advance()
		return token{kind: tokSlash, val: "/", raw: "/", pos: startPos}
	case b == ':':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '-' {
			l.pos += 2
			return token{kind: tokImplies, val: ":-", raw: ":-", pos: startPos}
		}
		l.advance()
		return token{kind: tokColon, val: ":", raw: ":", pos: startPos}
	case b == '?':
		l.advance()
		if l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
			start := l.pos
			for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
				l.pos++
			}
			v := "?" + l.input[start:l.pos]
			return token{kind: tokIdent, val: v, raw: v, pos: startPos}
		}
		return token{kind: tokAnon, val: "?", raw: "?", pos: startPos}
	case b == '.':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' {
			return l.readNumber()
		}
		l.advance()
		return token{kind: tokDot, val: ".", raw: ".", pos: startPos}
	case b == '"':
		return l.readString()
	case b == '-':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' &&
			(!l.hasPrev || !canEndExpr(l.prevKind)) {
			return l.readNumber()
		}
		l.advance()
		return token{kind: tokMinus, val: "-", raw: "-", pos: startPos}
	case b >= '0' && b <= '9':
		return l.readNumber()
	case b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z'):
		return l.readIdent()
	case b == '@':
		l.advance()
		if l.pos < len(l.input) && isIdentChar(l.input[l.pos]) {
			tok := l.readIdent()
			tok.val = "@" + tok.val
			tok.raw = tok.val
			tok.pos = startPos
			tok.kind = tokIdent
			return tok
		}
		return token{kind: tokError, val: "@", raw: "@", pos: startPos}
	default:
		l.advance()
		return token{kind: tokError, val: string(b), raw: string(b), pos: startPos}
	}
}

func isIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func (l *lexer) readIdent() token {
	start := l.pos
	for l.pos < len(l.input) && isIdentChar(l.input[l.pos]) {
		l.pos++
	}
	val := l.input[start:l.pos]
	if val == "not" {
		return token{kind: tokNot, val: val, raw: val, pos: start}
	}
	if val == "is" {
		return token{kind: tokIs, val: val, raw: val, pos: start}
	}
	return token{kind: tokIdent, val: val, raw: val, pos: start}
}

func (l *lexer) readString() token {
	start := l.pos
	l.advance() // skip opening "
	var buf strings.Builder
	for l.pos < len(l.input) {
		b := l.advance()
		if b == '"' {
			return token{kind: tokString, val: buf.String(), raw: l.input[start:l.pos], pos: start}
		}
		if b == '\n' {
			return token{kind: tokUnterminatedString, val: l.input[start:l.pos], pos: start}
		}
		if b == '\\' && l.pos < len(l.input) {
			escStart := l.pos - 1
			next := l.advance()
			switch next {
			case 'n':
				buf.WriteByte('\n')
			case 't':
				buf.WriteByte('\t')
			case 'r':
				buf.WriteByte('\r')
			case 'a':
				buf.WriteByte('\a')
			case 'b':
				buf.WriteByte('\b')
			case 'f':
				buf.WriteByte('\f')
			case 'v':
				buf.WriteByte('\v')
			case '\\':
				buf.WriteByte('\\')
			case '"':
				buf.WriteByte('"')
			case 'x':
				v, ok := l.readHexDigits(2)
				if !ok {
					return token{kind: tokInvalidEscape, val: `\x escape requires 2 hex digits`, pos: escStart}
				}
				buf.WriteByte(byte(v))
			case 'u':
				v, ok := l.readHexDigits(4)
				if !ok {
					return token{kind: tokInvalidEscape, val: `\u escape requires 4 hex digits`, pos: escStart}
				}
				r := rune(v)
				if !utf8.ValidRune(r) {
					return token{kind: tokInvalidEscape, val: fmt.Sprintf(`\u%04x is not a valid unicode code point`, v), pos: escStart}
				}
				buf.WriteRune(r)
			case 'U':
				v, ok := l.readHexDigits(8)
				if !ok {
					return token{kind: tokInvalidEscape, val: `\U escape requires 8 hex digits`, pos: escStart}
				}
				if v > utf8.MaxRune {
					return token{kind: tokInvalidEscape, val: fmt.Sprintf(`\U%08x exceeds the maximum unicode code point`, v), pos: escStart}
				}
				r := rune(v)
				if !utf8.ValidRune(r) {
					return token{kind: tokInvalidEscape, val: fmt.Sprintf(`\U%08x is not a valid unicode code point`, v), pos: escStart}
				}
				buf.WriteRune(r)
			default:
				return token{kind: tokInvalidEscape, val: fmt.Sprintf(`unknown escape sequence \%c`, next), pos: escStart}
			}
			continue
		}
		buf.WriteByte(b)
	}
	return token{kind: tokUnterminatedString, val: l.input[start:l.pos], pos: start}
}

func (l *lexer) readHexDigits(n int) (uint32, bool) {
	if l.pos+n > len(l.input) {
		return 0, false
	}
	var v uint32
	for i := 0; i < n; i++ {
		h, ok := hexDigitVal(l.input[l.pos+i])
		if !ok {
			return 0, false
		}
		v = v<<4 | uint32(h)
	}
	l.pos += n
	return v, true
}

func hexDigitVal(b byte) (uint32, bool) {
	switch {
	case b >= '0' && b <= '9':
		return uint32(b - '0'), true
	case b >= 'a' && b <= 'f':
		return uint32(b-'a') + 10, true
	case b >= 'A' && b <= 'F':
		return uint32(b-'A') + 10, true
	}
	return 0, false
}

func (l *lexer) readNumber() token {
	start := l.pos
	if l.peek() == '-' {
		l.advance()
	}
	for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
		l.advance()
	}
	isFloat := false
	if l.pos < len(l.input) && l.input[l.pos] == '.' {
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' {
			isFloat = true
			l.advance()
			for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
				l.advance()
			}
		}
	}
	if l.pos < len(l.input) && (l.input[l.pos] == 'e' || l.input[l.pos] == 'E') {
		isFloat = true
		l.advance()
		if l.pos < len(l.input) && (l.input[l.pos] == '+' || l.input[l.pos] == '-') {
			l.advance()
		}
		for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
			l.advance()
		}
	}
	val := l.input[start:l.pos]
	if isFloat {
		return token{kind: tokFloat, val: val, raw: val, pos: start}
	}
	return token{kind: tokInt, val: val, raw: val, pos: start}
}

type parser struct {
	lex        *lexer
	current    token
	prev       token
	hasPattern bool
	patternPos int
}

func newParser(input string) *parser {
	p := &parser{lex: newLexer(input)}
	p.advance()
	return p
}

func (p *parser) advance() token {
	p.prev = p.current
	p.current = p.lex.next()
	return p.prev
}

func (p *parser) expect(kind tokenKind) (token, error) {
	if isErrorTok(p.current.kind) {
		return token{}, p.errorTok(p.current)
	}
	if p.current.kind != kind {
		return token{}, p.errorf(p.current.pos, "expected %v, got %q", kindName(kind), p.current.val)
	}
	return p.advance(), nil
}

func (p *parser) expectStatementEnd(kind tokenKind) (token, error) {
	if isErrorTok(p.current.kind) {
		return token{}, p.errorTok(p.current)
	}
	if p.current.kind != kind {
		return token{}, p.errorf(p.current.pos, "expected %v, got %q", kindName(kind), p.current.val)
	}
	// Reset expression-context tracking before scanning the next statement's first token.
	p.lex.hasPrev = false
	return p.advance(), nil
}

func isErrorTok(k tokenKind) bool {
	return k == tokError || k == tokUnterminatedString || k == tokInvalidEscape
}

func (p *parser) errorTok(tok token) error {
	switch tok.kind {
	case tokUnterminatedString:
		return p.errorf(tok.pos, "unterminated string")
	case tokInvalidEscape:
		return p.errorf(tok.pos, "%s", tok.val)
	}
	return p.errorf(tok.pos, "unrecognized character %q", tok.val)
}

func (p *parser) errorf(pos int, format string, args ...any) error {
	input := p.lex.input
	if pos > len(input) {
		pos = len(input)
	}
	line := 1 + strings.Count(input[:pos], "\n")
	start := strings.LastIndexByte(input[:pos], '\n') + 1
	end := strings.IndexByte(input[pos:], '\n')
	if end < 0 {
		end = len(input)
	} else {
		end += pos
	}
	src := input[start:end]
	byteCol := pos - start
	prefix := src[:byteCol]
	runeCol := utf8.RuneCountInString(prefix)

	caret := make([]byte, 0, runeCol+1)
	for _, r := range prefix {
		if r == '\t' {
			caret = append(caret, '\t')
		} else {
			caret = append(caret, ' ')
		}
	}
	caret = append(caret, '^')

	return fmt.Errorf("line %d, column %d: %s\n\t%s\n\t%s",
		line, runeCol+1, fmt.Sprintf(format, args...), src, caret)
}

func kindName(k tokenKind) string {
	switch k {
	case tokEOF:
		return "end of input"
	case tokError:
		return "unrecognized character"
	case tokUnterminatedString:
		return "unterminated string"
	case tokIdent:
		return "identifier"
	case tokAnon:
		return "'?'"
	case tokString:
		return "string"
	case tokInt:
		return "integer"
	case tokFloat:
		return "float"
	case tokLParen:
		return "'('"
	case tokRParen:
		return "')'"
	case tokComma:
		return "','"
	case tokDot:
		return "'.'"
	case tokImplies:
		return "':-'"
	case tokNot:
		return "'not'"
	case tokIs:
		return "'is'"
	case tokPlus:
		return "'+'"
	case tokMinus:
		return "'-'"
	case tokStar:
		return "'*'"
	case tokSlash:
		return "'/'"
	case tokEquals:
		return "'='"
	case tokNotEquals:
		return "'!='"
	case tokLT:
		return "'<'"
	case tokGT:
		return "'>'"
	case tokLE:
		return "'<='"
	case tokGE:
		return "'>='"
	case tokColon:
		return "':'"
	case tokLBrace:
		return "'{'"
	case tokRBrace:
		return "'}'"
	case tokLBracket:
		return "'['"
	case tokRBracket:
		return "']'"
	case tokPipe:
		return "'|'"
	default:
		return "unknown"
	}
}

func isComparisonOp(k tokenKind) bool {
	switch k {
	case tokEquals, tokNotEquals, tokLT, tokGT, tokLE, tokGE:
		return true
	}
	return false
}

func isAggKind(name string) bool {
	switch name {
	case "count", "sum", "min", "max":
		return true
	}
	return false
}

func parseFile(input string) (fileNode, error) {
	p := newParser(input)
	var f fileNode
	for p.current.kind != tokEOF {
		stmt, err := p.parseStatement()
		if err != nil {
			return f, err
		}
		f.stmts = append(f.stmts, stmt)
	}
	f.trailingComment = p.current.leading
	return f, nil
}

func (p *parser) parseStatement() (stmtNode, error) {
	leading := p.current.leading
	blankBefore := p.current.blankBefore
	// Clear leading on current so inner parsers don't double-emit top-level comments.
	p.current.leading = nil
	p.current.blankBefore = false

	if p.current.kind == tokDot {
		stmt, err := p.parseDirective()
		if err != nil {
			return stmtNode{}, err
		}
		stmt.leading = leading
		stmt.blankBefore = blankBefore
		return stmt, nil
	}

	headPos := p.current.pos
	p.hasPattern = false
	head, headTrail, err := p.parseAtom()
	if err != nil {
		return stmtNode{}, err
	}
	headHasPattern := p.hasPattern
	headPatternPos := p.patternPos
	p.hasPattern = false

	switch p.current.kind {
	case tokDot:
		if headHasPattern {
			return stmtNode{}, p.errorf(headPatternPos, "patterns are not allowed in rule heads")
		}
		if err := p.validateHeadAtom(head, headPos); err != nil {
			return stmtNode{}, err
		}
		dotTok, err := p.expectStatementEnd(tokDot)
		if err != nil {
			return stmtNode{}, err
		}
		endLead, endTrail := mergeAtomAndTermComments(headTrail, dotTok.leading, dotTok.trailing)
		return stmtNode{
			kind:        stmtFact,
			leading:     leading,
			blankBefore: blankBefore,
			head:        head,
			endLeading:  endLead,
			endTrailing: endTrail,
		}, nil

	case tokAnon:
		qTok, err := p.expectStatementEnd(tokAnon)
		if err != nil {
			return stmtNode{}, err
		}
		endLead, endTrail := mergeAtomAndTermComments(headTrail, qTok.leading, qTok.trailing)
		return stmtNode{
			kind:        stmtQuery,
			leading:     leading,
			blankBefore: blankBefore,
			body:        []bodyItemNode{{atom: head}},
			endLeading:  endLead,
			endTrailing: endTrail,
		}, nil

	case tokComma:
		var items []bodyItemNode
		first := bodyItemNode{atom: head, trailing: headTrail}
		items = append(items, first)
		for p.current.kind == tokComma {
			commaTok := p.advance()
			prev := &items[len(items)-1]
			var carried []commentLine
			if len(commaTok.leading) > 0 {
				carried = append(carried, commaTok.leading...)
			}
			if commaTok.trailing != "" {
				if prev.trailing == "" {
					prev.trailing = commaTok.trailing
				} else {
					carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
				}
			}
			itemLead := append(carried, p.current.leading...)
			itemBlank := p.current.blankBefore
			p.current.leading = nil
			p.current.blankBefore = false
			a, aTrail, err := p.parseAtom()
			if err != nil {
				return stmtNode{}, err
			}
			items = append(items, bodyItemNode{
				leading:     itemLead,
				blankBefore: itemBlank,
				atom:        a,
				trailing:    aTrail,
			})
		}
		qTok, err := p.expectStatementEnd(tokAnon)
		if err != nil {
			return stmtNode{}, err
		}
		last := &items[len(items)-1]
		endLead, endTrail := mergeAtomAndTermComments(last.trailing, qTok.leading, qTok.trailing)
		last.trailing = ""
		return stmtNode{
			kind:        stmtQuery,
			leading:     leading,
			blankBefore: blankBefore,
			body:        items,
			endLeading:  endLead,
			endTrailing: endTrail,
		}, nil
	}

	if headHasPattern {
		return stmtNode{}, p.errorf(headPatternPos, "patterns are not allowed in rule heads")
	}
	if err := p.validateHeadAtom(head, headPos); err != nil {
		return stmtNode{}, err
	}
	if p.current.kind != tokImplies {
		if isErrorTok(p.current.kind) {
			return stmtNode{}, p.errorTok(p.current)
		}
		return stmtNode{}, p.errorf(p.current.pos,
			"expected '.', '?', ',', or ':-', got %q", p.current.val)
	}
	impTok := p.advance()
	impTrail := impTok.trailing
	var preBodyComments []commentLine
	if headTrail != "" {
		if impTrail == "" {
			impTrail = headTrail
		} else {
			preBodyComments = append(preBodyComments, commentLine{text: headTrail, isDoc: strings.HasPrefix(headTrail, "%%")})
		}
	}
	if len(impTok.leading) > 0 {
		preBodyComments = append(preBodyComments, impTok.leading...)
	}

	// Lookahead for aggregate rule: Var = aggKind('('|':') ...
	if p.current.kind == tokIdent {
		savedLex := *p.lex
		savedCurrent := p.current
		savedPrev := p.prev

		varTok := p.advance()
		if p.current.kind == tokEquals {
			eqTok := p.advance()
			if p.current.kind == tokIdent && isAggKind(p.current.val) {
				aggTok := p.advance()
				if p.current.kind == tokColon || p.current.kind == tokLParen {
					switch varTok.val {
					case "true", "false", "null":
						return stmtNode{}, p.errorf(varTok.pos, "expected variable on left of aggregate '=', got reserved literal %q", varTok.val)
					}
					return p.parseAggregateBody(head, leading, blankBefore, impTrail, preBodyComments, varTok, eqTok, aggTok)
				}
			}
		}

		*p.lex = savedLex
		p.current = savedCurrent
		p.prev = savedPrev
	}

	body, err := p.parseBodyList(preBodyComments)
	if err != nil {
		return stmtNode{}, err
	}
	dotTok, err := p.expectStatementEnd(tokDot)
	if err != nil {
		return stmtNode{}, err
	}
	last := &body[len(body)-1]
	endLead, endTrail := mergeAtomAndTermComments(last.trailing, dotTok.leading, dotTok.trailing)
	last.trailing = ""
	return stmtNode{
		kind:            stmtRule,
		leading:         leading,
		blankBefore:     blankBefore,
		head:            head,
		impliesTrailing: impTrail,
		body:            body,
		endLeading:      endLead,
		endTrailing:     endTrail,
	}, nil
}

func mergeAtomAndTermComments(atomTrail string, termLead []commentLine, termTrail string) ([]commentLine, string) {
	lead := append([]commentLine(nil), termLead...)
	if atomTrail != "" {
		if termTrail == "" && len(lead) == 0 {
			return nil, atomTrail
		}
		lead = append([]commentLine{{text: atomTrail, isDoc: strings.HasPrefix(atomTrail, "%%")}}, lead...)
	}
	return lead, termTrail
}

func (p *parser) parseAggregateBody(
	head atomNode,
	leading []commentLine,
	blankBefore bool,
	impTrail string,
	preComments []commentLine,
	varTok, eqTok, aggTok token,
) (stmtNode, error) {
	var resultLead []commentLine
	resultLead = append(resultLead, preComments...)
	resultLead = append(resultLead, varTok.leading...)
	hasInner := false
	var extraLead []commentLine
	collectTokComments := func(t token) {
		if len(t.leading) > 0 {
			hasInner = true
			extraLead = append(extraLead, t.leading...)
		}
		if t.trailing != "" {
			hasInner = true
			extraLead = append(extraLead, commentLine{text: t.trailing, isDoc: strings.HasPrefix(t.trailing, "%%")})
		}
	}
	if varTok.trailing != "" {
		hasInner = true
		extraLead = append(extraLead, commentLine{text: varTok.trailing, isDoc: strings.HasPrefix(varTok.trailing, "%%")})
	}
	collectTokComments(eqTok)
	collectTokComments(aggTok)

	var aggTerm *termNode
	if aggTok.val != "count" {
		lpTok, err := p.expect(tokLParen)
		if err != nil {
			return stmtNode{}, err
		}
		collectTokComments(lpTok)
		t, err := p.parseTerm()
		if err != nil {
			return stmtNode{}, err
		}
		if len(t.leading) > 0 {
			hasInner = true
			extraLead = append(extraLead, t.leading...)
			t.leading = nil
		}
		if t.trailing != "" {
			hasInner = true
			extraLead = append(extraLead, commentLine{text: t.trailing, isDoc: strings.HasPrefix(t.trailing, "%%")})
			t.trailing = nilTrailing()
		}
		aggTerm = &t
		rpTok, err := p.expect(tokRParen)
		if err != nil {
			return stmtNode{}, err
		}
		collectTokComments(rpTok)
	}

	colonTok, err := p.expect(tokColon)
	if err != nil {
		return stmtNode{}, err
	}
	if len(colonTok.leading) > 0 {
		hasInner = true
		extraLead = append(extraLead, colonTok.leading...)
	}
	colonTrail := colonTok.trailing
	if len(extraLead) > 0 {
		resultLead = append(resultLead, extraLead...)
	}

	body, err := p.parseBodyList(nil)
	if err != nil {
		return stmtNode{}, err
	}
	dotTok, err := p.expectStatementEnd(tokDot)
	if err != nil {
		return stmtNode{}, err
	}
	last := &body[len(body)-1]
	endLead, endTrail := mergeAtomAndTermComments(last.trailing, dotTok.leading, dotTok.trailing)
	last.trailing = ""
	return stmtNode{
		kind:            stmtAggRule,
		leading:         leading,
		blankBefore:     blankBefore,
		head:            head,
		impliesTrailing: impTrail,
		aggResultVar:    varTok.val,
		aggResultLead:   resultLead,
		aggKind:         aggTok.val,
		aggTerm:         aggTerm,
		aggColonTrail:   colonTrail,
		aggHasInnerCmt:  hasInner || len(resultLead) > 0 || colonTrail != "",
		body:            body,
		endLeading:      endLead,
		endTrailing:     endTrail,
	}, nil
}

func nilTrailing() string { return "" }

func (p *parser) parseBodyList(preComments []commentLine) ([]bodyItemNode, error) {
	var items []bodyItemNode
	firstLead := append(preComments, p.current.leading...)
	firstBlank := p.current.blankBefore
	p.current.leading = nil
	p.current.blankBefore = false

	a, aTrail, err := p.parseAtom()
	if err != nil {
		return nil, err
	}
	items = append(items, bodyItemNode{
		leading:     firstLead,
		blankBefore: firstBlank,
		atom:        a,
		trailing:    aTrail,
	})

	for p.current.kind == tokComma {
		commaTok := p.advance()
		prev := &items[len(items)-1]
		var carried []commentLine
		if len(commaTok.leading) > 0 {
			carried = append(carried, commaTok.leading...)
		}
		if commaTok.trailing != "" {
			if prev.trailing == "" {
				prev.trailing = commaTok.trailing
			} else {
				carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
			}
		}
		nextLead := append(carried, p.current.leading...)
		nextBlank := p.current.blankBefore
		p.current.leading = nil
		p.current.blankBefore = false

		a, aTrail, err := p.parseAtom()
		if err != nil {
			return nil, err
		}
		items = append(items, bodyItemNode{
			leading:     nextLead,
			blankBefore: nextBlank,
			atom:        a,
			trailing:    aTrail,
		})
	}
	return items, nil
}

func (p *parser) validateHeadAtom(head atomNode, pos int) error {
	if head.negated {
		return p.errorf(pos, "negated atoms are not allowed as a rule or fact head")
	}
	if head.kind == atomIs {
		return p.errorf(pos, "'is' expressions are not allowed as a rule or fact head")
	}
	if head.kind == atomCompare {
		return p.errorf(pos, "comparisons are not allowed as a rule or fact head")
	}
	if len(head.namedArgs) > 0 {
		return p.errorf(pos, "named arguments are not allowed in rule or fact heads")
	}
	if strings.HasPrefix(head.pred, "@") {
		return p.errorf(pos, "builtin predicate %q is not allowed as a rule or fact head", head.pred)
	}
	return nil
}

func (p *parser) parseDirective() (stmtNode, error) {
	dotPos := p.current.pos
	dotStart := p.advance() // consume '.'
	dirTok, err := p.expect(tokIdent)
	if err != nil {
		return stmtNode{}, err
	}
	var preLead []commentLine
	if dotStart.trailing != "" {
		preLead = append(preLead, commentLine{text: dotStart.trailing, isDoc: strings.HasPrefix(dotStart.trailing, "%%")})
	}
	preLead = append(preLead, dirTok.leading...)
	if dirTok.trailing != "" {
		preLead = append(preLead, commentLine{text: dirTok.trailing, isDoc: strings.HasPrefix(dirTok.trailing, "%%")})
	}

	switch dirTok.val {
	case "include":
		pathTok, err := p.expect(tokString)
		if err != nil {
			return stmtNode{}, err
		}
		if pathTok.val == "" {
			return stmtNode{}, p.errorf(pathTok.pos, ".include path cannot be empty")
		}
		preLead = append(preLead, pathTok.leading...)
		endDot, err := p.expectStatementEnd(tokDot)
		if err != nil {
			return stmtNode{}, err
		}
		endLead, endTrail := mergeAtomAndTermComments(pathTok.trailing, endDot.leading, endDot.trailing)
		return stmtNode{
			kind:            stmtInclude,
			includePath:     pathTok.raw,
			includePathLead: preLead,
			endLeading:      endLead,
			endTrailing:     endTrail,
		}, nil

	case "lattice":
		// handled below
	default:
		return stmtNode{}, p.errorf(dotPos, "unknown directive .%s (supported: .lattice, .include)", dirTok.val)
	}

	predTok, err := p.expect(tokIdent)
	if err != nil {
		return stmtNode{}, err
	}
	if strings.HasPrefix(predTok.val, "@") {
		return stmtNode{}, p.errorf(predTok.pos, "lattice predicate name %q cannot start with '@'", predTok.val)
	}
	preLead = append(preLead, predTok.leading...)
	if predTok.trailing != "" {
		preLead = append(preLead, commentLine{text: predTok.trailing, isDoc: strings.HasPrefix(predTok.trailing, "%%")})
	}
	lpTok, err := p.expect(tokLParen)
	if err != nil {
		return stmtNode{}, err
	}
	innerCmts := len(preLead) > 0 || len(lpTok.leading) > 0 || lpTok.trailing != ""
	var carried []commentLine
	carried = append(carried, preLead...)
	carried = append(carried, lpTok.leading...)
	if lpTok.trailing != "" {
		carried = append(carried, commentLine{text: lpTok.trailing, isDoc: strings.HasPrefix(lpTok.trailing, "%%")})
	}

	var cols []latticeColNode
	hasLatticeCol := false
	for {
		colTok, err := p.expect(tokIdent)
		if err != nil {
			return stmtNode{}, err
		}
		colLead := append(carried, colTok.leading...)
		carried = nil
		if len(colLead) > 0 {
			innerCmts = true
		}

		var col latticeColNode
		col.leading = colLead
		if p.current.kind == tokLParen {
			if colTok.val != "min" && colTok.val != "max" {
				return stmtNode{}, p.errorf(colTok.pos, "unknown lattice operator %q (expected min or max)", colTok.val)
			}
			col.op = colTok.val
			if colTok.trailing != "" {
				innerCmts = true
				col.leading = append(col.leading, commentLine{text: colTok.trailing, isDoc: strings.HasPrefix(colTok.trailing, "%%")})
			}
			opLP := p.advance()
			if len(opLP.leading) > 0 {
				innerCmts = true
				col.leading = append(col.leading, opLP.leading...)
			}
			if opLP.trailing != "" {
				innerCmts = true
				col.leading = append(col.leading, commentLine{text: opLP.trailing, isDoc: strings.HasPrefix(opLP.trailing, "%%")})
			}
			nameTok, err := p.expect(tokIdent)
			if err != nil {
				return stmtNode{}, err
			}
			if len(nameTok.leading) > 0 {
				innerCmts = true
				col.leading = append(col.leading, nameTok.leading...)
			}
			if nameTok.trailing != "" {
				innerCmts = true
				col.leading = append(col.leading, commentLine{text: nameTok.trailing, isDoc: strings.HasPrefix(nameTok.trailing, "%%")})
			}
			opRP, err := p.expect(tokRParen)
			if err != nil {
				return stmtNode{}, err
			}
			if len(opRP.leading) > 0 {
				innerCmts = true
				col.leading = append(col.leading, opRP.leading...)
			}
			col.name = nameTok.val
			col.trailing = opRP.trailing
			if col.trailing != "" {
				innerCmts = true
			}
			hasLatticeCol = true
		} else {
			col.name = colTok.val
			col.trailing = colTok.trailing
			if col.trailing != "" {
				innerCmts = true
			}
		}

		cols = append(cols, col)
		if p.current.kind == tokComma {
			commaTok := p.advance()
			if len(commaTok.leading) > 0 {
				innerCmts = true
				carried = append(carried, commaTok.leading...)
			}
			if commaTok.trailing != "" {
				innerCmts = true
				if cols[len(cols)-1].trailing == "" {
					cols[len(cols)-1].trailing = commaTok.trailing
				} else {
					carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
				}
			}
			continue
		}
		break
	}

	rpTok, err := p.expect(tokRParen)
	if err != nil {
		return stmtNode{}, err
	}
	closeLead := append(carried, rpTok.leading...)
	if len(closeLead) > 0 {
		innerCmts = true
	}
	endDot, err := p.expectStatementEnd(tokDot)
	if err != nil {
		return stmtNode{}, err
	}
	if !hasLatticeCol {
		return stmtNode{}, p.errorf(predTok.pos, ".lattice %s must declare at least one min(...) or max(...) column", predTok.val)
	}
	endLead, endTrail := mergeAtomAndTermComments(rpTok.trailing, endDot.leading, endDot.trailing)
	return stmtNode{
		kind:             stmtLattice,
		latticePred:      predTok.val,
		latticeCols:      cols,
		latticeInnerCmts: innerCmts,
		latticeCloseLead: closeLead,
		endLeading:       endLead,
		endTrailing:      endTrail,
	}, nil
}

func (p *parser) parseAtom() (atomNode, string, error) {
	negated := false
	var negLead []commentLine
	if p.current.kind == tokNot {
		negated = true
		notTok := p.advance()
		if notTok.trailing != "" {
			negLead = append(negLead, commentLine{text: notTok.trailing, isDoc: strings.HasPrefix(notTok.trailing, "%%")})
		}
	}

	if !negated {
		switch p.current.kind {
		case tokString, tokInt, tokFloat, tokMinus:
			return p.parseComparisonAtom()
		case tokIdent:
			savedLex := *p.lex
			savedCurrent := p.current
			savedPrev := p.prev
			p.advance()
			nextKind := p.current.kind
			if nextKind == tokIs {
				*p.lex = savedLex
				p.current = savedCurrent
				p.prev = savedPrev
				return p.parseIsAtom()
			}
			if isComparisonOp(nextKind) {
				*p.lex = savedLex
				p.current = savedCurrent
				p.prev = savedPrev
				return p.parseComparisonAtom()
			}
			predTok := p.prev
			return p.parseAtomTerms(predTok, false, nil)
		}
	}

	if isErrorTok(p.current.kind) {
		return atomNode{}, "", p.errorTok(p.current)
	}
	if p.current.kind != tokIdent {
		return atomNode{}, "", p.errorf(p.current.pos, "expected predicate name, got %q", p.current.val)
	}
	predTok := p.advance()
	if len(predTok.leading) > 0 {
		negLead = append(negLead, predTok.leading...)
	}
	return p.parseAtomTerms(predTok, negated, negLead)
}

func (p *parser) isNamedArgAhead() bool {
	if p.current.kind != tokIdent {
		return false
	}
	savedLex := *p.lex
	savedCurrent := p.current
	savedPrev := p.prev
	p.advance()
	ok := p.current.kind == tokColon
	*p.lex = savedLex
	p.current = savedCurrent
	p.prev = savedPrev
	return ok
}

func (p *parser) parseAtomTerms(predTok token, negated bool, negLead []commentLine) (atomNode, string, error) {
	lpTok, err := p.expect(tokLParen)
	if err != nil {
		return atomNode{}, "", err
	}
	hasArgsInner := predTok.trailing != "" || len(lpTok.leading) > 0 || lpTok.trailing != ""
	var carried []commentLine
	if predTok.trailing != "" {
		carried = append(carried, commentLine{text: predTok.trailing, isDoc: strings.HasPrefix(predTok.trailing, "%%")})
	}
	carried = append(carried, lpTok.leading...)
	if lpTok.trailing != "" {
		carried = append(carried, commentLine{text: lpTok.trailing, isDoc: strings.HasPrefix(lpTok.trailing, "%%")})
	}

	if p.current.kind == tokRParen {
		rpTok := p.advance()
		closeLead := append(carried, rpTok.leading...)
		if len(closeLead) > 0 {
			hasArgsInner = true
		}
		return atomNode{
			kind:         atomPred,
			negated:      negated,
			negLead:      negLead,
			pred:         predTok.val,
			closeLead:    closeLead,
			hasArgsInner: hasArgsInner,
			hasInner:     hasArgsInner || len(negLead) > 0,
		}, rpTok.trailing, nil
	}

	if p.isNamedArgAhead() {
		if strings.HasPrefix(predTok.val, "@") {
			return atomNode{}, "", p.errorf(p.current.pos, "named arguments are not allowed on builtin %s", predTok.val)
		}
		var named []namedArgNode
		seen := make(map[string]bool)
		for {
			if !p.isNamedArgAhead() {
				return atomNode{}, "", p.errorf(p.current.pos, "cannot mix named and positional arguments in atom %s", predTok.val)
			}
			colTok := p.advance()
			if seen[colTok.val] {
				return atomNode{}, "", p.errorf(colTok.pos, "duplicate named argument %q in atom %s", colTok.val, predTok.val)
			}
			seen[colTok.val] = true
			naLead := append(carried, colTok.leading...)
			carried = nil
			if colTok.trailing != "" {
				naLead = append(naLead, commentLine{text: colTok.trailing, isDoc: strings.HasPrefix(colTok.trailing, "%%")})
			}
			colonTok := p.advance() // ':'
			naLead = append(naLead, colonTok.leading...)
			if colonTok.trailing != "" {
				naLead = append(naLead, commentLine{text: colonTok.trailing, isDoc: strings.HasPrefix(colonTok.trailing, "%%")})
			}
			arg, err := p.parseArgValue(negated)
			if err != nil {
				return atomNode{}, "", err
			}
			naLead = append(naLead, arg.leading...)
			naHasInner := len(naLead) > 0 || arg.trailing != "" || arg.hasInnerCmt
			if naHasInner {
				hasArgsInner = true
			}
			named = append(named, namedArgNode{
				leading:     naLead,
				trailing:    arg.trailing,
				name:        colTok.val,
				term:        arg.term,
				pattern:     arg.pattern,
				hasInnerCmt: naHasInner,
			})
			if p.current.kind == tokComma {
				commaTok := p.advance()
				if len(commaTok.leading) > 0 {
					hasArgsInner = true
					carried = append(carried, commaTok.leading...)
				}
				if commaTok.trailing != "" {
					hasArgsInner = true
					if named[len(named)-1].trailing == "" {
						named[len(named)-1].trailing = commaTok.trailing
					} else {
						carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
					}
				}
				continue
			}
			break
		}
		rpTok, err := p.expect(tokRParen)
		if err != nil {
			return atomNode{}, "", err
		}
		closeLead := append(carried, rpTok.leading...)
		if len(closeLead) > 0 {
			hasArgsInner = true
		}
		return atomNode{
			kind:         atomPred,
			negated:      negated,
			negLead:      negLead,
			pred:         predTok.val,
			namedArgs:    named,
			closeLead:    closeLead,
			hasArgsInner: hasArgsInner,
			hasInner:     hasArgsInner || len(negLead) > 0,
		}, rpTok.trailing, nil
	}

	var args []argNode
	for {
		if len(args) > 0 && p.isNamedArgAhead() {
			return atomNode{}, "", p.errorf(p.current.pos, "cannot mix positional and named arguments in atom %s", predTok.val)
		}
		arg, err := p.parseArgValue(negated)
		if err != nil {
			return atomNode{}, "", err
		}
		arg.leading = append(carried, arg.leading...)
		carried = nil
		if len(arg.leading) > 0 || arg.trailing != "" || arg.hasInnerCmt {
			hasArgsInner = true
		}
		args = append(args, arg)
		if p.current.kind == tokComma {
			commaTok := p.advance()
			if len(commaTok.leading) > 0 {
				hasArgsInner = true
				carried = append(carried, commaTok.leading...)
			}
			if commaTok.trailing != "" {
				hasArgsInner = true
				if args[len(args)-1].trailing == "" {
					args[len(args)-1].trailing = commaTok.trailing
				} else {
					carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
				}
			}
			continue
		}
		break
	}
	rpTok, err := p.expect(tokRParen)
	if err != nil {
		return atomNode{}, "", err
	}
	closeLead := append(carried, rpTok.leading...)
	if len(closeLead) > 0 {
		hasArgsInner = true
	}
	return atomNode{
		kind:         atomPred,
		negated:      negated,
		negLead:      negLead,
		pred:         predTok.val,
		args:         args,
		closeLead:    closeLead,
		hasArgsInner: hasArgsInner,
		hasInner:     hasArgsInner || len(negLead) > 0,
	}, rpTok.trailing, nil
}

func (p *parser) parseArgValue(negated bool) (argNode, error) {
	if p.current.kind != tokLBrace && p.current.kind != tokLBracket {
		t, err := p.parseTerm()
		if err != nil {
			return argNode{}, err
		}
		lead := t.leading
		trail := t.trailing
		t.leading = nil
		t.trailing = ""
		return argNode{
			leading:     lead,
			trailing:    trail,
			term:        &t,
			hasInnerCmt: len(lead) > 0 || trail != "",
		}, nil
	}
	if negated {
		return argNode{}, p.errorf(p.current.pos, "patterns are not allowed under negation (yet)")
	}
	if !p.hasPattern {
		p.hasPattern = true
		p.patternPos = p.current.pos
	}
	pat, lead, trail, err := p.parsePattern()
	if err != nil {
		return argNode{}, err
	}
	return argNode{
		leading:     lead,
		trailing:    trail,
		pattern:     &pat,
		hasInnerCmt: pat.hasInner || len(lead) > 0 || trail != "",
	}, nil
}

func (p *parser) parsePattern() (patternNode, []commentLine, string, error) {
	switch p.current.kind {
	case tokLBrace:
		return p.parseObjectPattern()
	case tokLBracket:
		return p.parseArrayPattern()
	}
	return patternNode{}, nil, "", p.errorf(p.current.pos, "expected pattern, got %q", p.current.val)
}

func (p *parser) parseObjectPattern() (patternNode, []commentLine, string, error) {
	lbTok, err := p.expect(tokLBrace)
	if err != nil {
		return patternNode{}, nil, "", err
	}
	outerLead := lbTok.leading
	hasInner := lbTok.trailing != ""
	var carried []commentLine
	if lbTok.trailing != "" {
		carried = append(carried, commentLine{text: lbTok.trailing, isDoc: strings.HasPrefix(lbTok.trailing, "%%")})
	}

	var fields []objectFieldNode
	for p.current.kind != tokRBrace {
		var keyTok token
		switch p.current.kind {
		case tokIdent:
			if c := p.current.val[0]; c >= 'A' && c <= 'Z' {
				return patternNode{}, nil, "", p.errorf(p.current.pos, "variable keys are not allowed in patterns; quote the key or enumerate with @json_items")
			}
			keyTok = p.advance()
		case tokString:
			keyTok = p.advance()
		default:
			return patternNode{}, nil, "", p.errorf(p.current.pos, "expected field key, got %q", p.current.val)
		}
		fLead := append(carried, keyTok.leading...)
		carried = nil
		if keyTok.trailing != "" {
			fLead = append(fLead, commentLine{text: keyTok.trailing, isDoc: strings.HasPrefix(keyTok.trailing, "%%")})
		}
		colonTok, err := p.expect(tokColon)
		if err != nil {
			return patternNode{}, nil, "", err
		}
		fLead = append(fLead, colonTok.leading...)
		if colonTok.trailing != "" {
			fLead = append(fLead, commentLine{text: colonTok.trailing, isDoc: strings.HasPrefix(colonTok.trailing, "%%")})
		}
		val, err := p.parseArgValue(false)
		if err != nil {
			return patternNode{}, nil, "", err
		}
		fLead = append(fLead, val.leading...)
		fHasInner := len(fLead) > 0 || val.trailing != "" || val.hasInnerCmt
		if fHasInner {
			hasInner = true
		}
		fields = append(fields, objectFieldNode{
			leading:     fLead,
			trailing:    val.trailing,
			keyRaw:      keyTok.raw,
			term:        val.term,
			pattern:     val.pattern,
			hasInnerCmt: fHasInner,
		})
		if p.current.kind != tokComma {
			break
		}
		commaTok := p.advance()
		if len(commaTok.leading) > 0 {
			hasInner = true
			carried = append(carried, commaTok.leading...)
		}
		if commaTok.trailing != "" {
			hasInner = true
			if fields[len(fields)-1].trailing == "" {
				fields[len(fields)-1].trailing = commaTok.trailing
			} else {
				carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
			}
		}
	}
	rbTok, err := p.expect(tokRBrace)
	if err != nil {
		return patternNode{}, nil, "", err
	}
	closeLead := append(carried, rbTok.leading...)
	if len(closeLead) > 0 {
		hasInner = true
	}
	return patternNode{
		kind:      patternObject,
		fields:    fields,
		closeLead: closeLead,
		hasInner:  hasInner,
	}, outerLead, rbTok.trailing, nil
}

func (p *parser) parseArrayPattern() (patternNode, []commentLine, string, error) {
	lbTok, err := p.expect(tokLBracket)
	if err != nil {
		return patternNode{}, nil, "", err
	}
	outerLead := lbTok.leading
	hasInner := lbTok.trailing != ""
	var carried []commentLine
	if lbTok.trailing != "" {
		carried = append(carried, commentLine{text: lbTok.trailing, isDoc: strings.HasPrefix(lbTok.trailing, "%%")})
	}

	var elems []argNode
	var rest *termNode
	var restLead []commentLine
	for p.current.kind != tokRBracket && rest == nil {
		elem, err := p.parseArgValue(false)
		if err != nil {
			return patternNode{}, nil, "", err
		}
		elem.leading = append(carried, elem.leading...)
		carried = nil
		if len(elem.leading) > 0 || elem.trailing != "" || elem.hasInnerCmt {
			hasInner = true
		}
		elems = append(elems, elem)
		switch p.current.kind {
		case tokComma:
			commaTok := p.advance()
			if len(commaTok.leading) > 0 {
				hasInner = true
				carried = append(carried, commaTok.leading...)
			}
			if commaTok.trailing != "" {
				hasInner = true
				if elems[len(elems)-1].trailing == "" {
					elems[len(elems)-1].trailing = commaTok.trailing
				} else {
					carried = append(carried, commentLine{text: commaTok.trailing, isDoc: strings.HasPrefix(commaTok.trailing, "%%")})
				}
			}
		case tokPipe:
			pipeTok := p.advance()
			restLead = append(carried, pipeTok.leading...)
			carried = nil
			if pipeTok.trailing != "" {
				restLead = append(restLead, commentLine{text: pipeTok.trailing, isDoc: strings.HasPrefix(pipeTok.trailing, "%%")})
			}
			t, err := p.parseTerm()
			if err != nil {
				return patternNode{}, nil, "", err
			}
			restLead = append(restLead, t.leading...)
			t.leading = nil
			if len(restLead) > 0 || t.trailing != "" {
				hasInner = true
			}
			rest = &t
		case tokRBracket:
			// done
		default:
			return patternNode{}, nil, "", p.errorf(p.current.pos, "expected ',', '|', or ']' in array pattern, got %q", p.current.val)
		}
	}
	rbTok, err := p.expect(tokRBracket)
	if err != nil {
		return patternNode{}, nil, "", err
	}
	closeLead := append(carried, rbTok.leading...)
	if len(closeLead) > 0 {
		hasInner = true
	}
	return patternNode{
		kind:      patternArray,
		elems:     elems,
		rest:      rest,
		restLead:  restLead,
		closeLead: closeLead,
		hasInner:  hasInner,
	}, outerLead, rbTok.trailing, nil
}

func (p *parser) parseComparisonAtom() (atomNode, string, error) {
	lhs, err := p.parseTerm()
	if err != nil {
		return atomNode{}, "", err
	}
	if !isComparisonOp(p.current.kind) {
		return atomNode{}, "", p.errorf(p.current.pos, "expected comparison operator, got %q", p.current.val)
	}
	opTok := p.advance()
	rhs, err := p.parseTerm()
	if err != nil {
		return atomNode{}, "", err
	}
	hasInner := len(lhs.leading) > 0 || lhs.trailing != "" || len(opTok.leading) > 0 || opTok.trailing != "" || len(rhs.leading) > 0
	var rhsLead []commentLine
	if lhs.trailing != "" {
		rhsLead = append(rhsLead, commentLine{text: lhs.trailing, isDoc: strings.HasPrefix(lhs.trailing, "%%")})
		lhs.trailing = ""
	}
	rhsLead = append(rhsLead, opTok.leading...)
	if opTok.trailing != "" {
		rhsLead = append(rhsLead, commentLine{text: opTok.trailing, isDoc: strings.HasPrefix(opTok.trailing, "%%")})
	}
	rhsLead = append(rhsLead, rhs.leading...)
	rhs.leading = rhsLead
	trail := rhs.trailing
	rhs.trailing = ""
	return atomNode{
		kind:      atomCompare,
		compLeft:  lhs,
		compOp:    opTok.val,
		compRight: rhs,
		hasInner:  hasInner,
	}, trail, nil
}

func (p *parser) parseIsAtom() (atomNode, string, error) {
	if p.current.kind != tokIdent {
		return atomNode{}, "", p.errorf(p.current.pos, "expected variable on left of 'is'")
	}
	varTok := p.advance()
	switch varTok.val {
	case "true", "false", "null":
		return atomNode{}, "", p.errorf(varTok.pos, "expected variable on left of 'is', got reserved literal %q", varTok.val)
	}
	isTok, err := p.expect(tokIs)
	if err != nil {
		return atomNode{}, "", err
	}
	expr, err := p.parseExpr()
	if err != nil {
		return atomNode{}, "", err
	}
	var preExpr []commentLine
	if varTok.trailing != "" {
		preExpr = append(preExpr, commentLine{text: varTok.trailing, isDoc: strings.HasPrefix(varTok.trailing, "%%")})
	}
	preExpr = append(preExpr, isTok.leading...)
	if isTok.trailing != "" {
		preExpr = append(preExpr, commentLine{text: isTok.trailing, isDoc: strings.HasPrefix(isTok.trailing, "%%")})
	}
	if len(preExpr) > 0 {
		expr.leading = append(preExpr, expr.leading...)
		expr.hasInner = true
	}
	trail := expr.trailing
	expr.trailing = ""
	return atomNode{
		kind:     atomIs,
		isLHS:    varTok.val,
		isExpr:   expr,
		hasInner: expr.hasInner || len(expr.leading) > 0,
	}, trail, nil
}

func (p *parser) parseExpr() (exprNode, error) {
	left, err := p.parseMulExpr()
	if err != nil {
		return exprNode{}, err
	}
	for p.current.kind == tokPlus || p.current.kind == tokMinus {
		opTok := p.advance()
		right, err := p.parseMulExpr()
		if err != nil {
			return exprNode{}, err
		}
		l := left
		r := right
		opTrail := opTok.trailing
		if l.trailing != "" {
			if opTrail == "" && len(opTok.leading) == 0 {
				opTrail = l.trailing
			} else {
				r.leading = append([]commentLine{{text: l.trailing, isDoc: strings.HasPrefix(l.trailing, "%%")}}, r.leading...)
			}
			l.trailing = ""
		}
		if len(opTok.leading) > 0 {
			r.leading = append(opTok.leading, r.leading...)
		}
		trail := r.trailing
		r.trailing = ""
		hasInner := l.hasInner || r.hasInner || opTrail != "" || len(r.leading) > 0
		left = exprNode{
			kind:       exprBin,
			op:         opTok.val,
			opTrailing: opTrail,
			left:       &l,
			right:      &r,
			trailing:   trail,
			hasInner:   hasInner,
		}
	}
	return left, nil
}

func (p *parser) parseMulExpr() (exprNode, error) {
	left, err := p.parsePrimaryExpr()
	if err != nil {
		return exprNode{}, err
	}
	for p.current.kind == tokStar || p.current.kind == tokSlash ||
		(p.current.kind == tokIdent && p.current.val == "mod") {
		opTok := p.advance()
		right, err := p.parsePrimaryExpr()
		if err != nil {
			return exprNode{}, err
		}
		l := left
		r := right
		opTrail := opTok.trailing
		if l.trailing != "" {
			if opTrail == "" && len(opTok.leading) == 0 {
				opTrail = l.trailing
			} else {
				r.leading = append([]commentLine{{text: l.trailing, isDoc: strings.HasPrefix(l.trailing, "%%")}}, r.leading...)
			}
			l.trailing = ""
		}
		if len(opTok.leading) > 0 {
			r.leading = append(opTok.leading, r.leading...)
		}
		trail := r.trailing
		r.trailing = ""
		hasInner := l.hasInner || r.hasInner || opTrail != "" || len(r.leading) > 0
		left = exprNode{
			kind:       exprBin,
			op:         opTok.val,
			opTrailing: opTrail,
			left:       &l,
			right:      &r,
			trailing:   trail,
			hasInner:   hasInner,
		}
	}
	return left, nil
}

func (p *parser) parsePrimaryExpr() (exprNode, error) {
	if p.current.kind == tokLParen {
		lpTok := p.advance()
		inner, err := p.parseExpr()
		if err != nil {
			return exprNode{}, err
		}
		rpTok, err := p.expect(tokRParen)
		if err != nil {
			return exprNode{}, err
		}
		if lpTok.trailing != "" {
			inner.leading = append([]commentLine{{text: lpTok.trailing, isDoc: strings.HasPrefix(lpTok.trailing, "%%")}}, inner.leading...)
		}
		closeLead := rpTok.leading
		if inner.trailing != "" {
			closeLead = append([]commentLine{{text: inner.trailing, isDoc: strings.HasPrefix(inner.trailing, "%%")}}, closeLead...)
			inner.trailing = ""
		}
		hasInner := inner.hasInner || len(inner.leading) > 0 || len(closeLead) > 0
		return exprNode{
			kind:      exprParen,
			inner:     &inner,
			leading:   lpTok.leading,
			closeLead: closeLead,
			trailing:  rpTok.trailing,
			hasInner:  hasInner,
		}, nil
	}
	if p.current.kind == tokMinus {
		minusTok := p.advance()
		inner, err := p.parsePrimaryExpr()
		if err != nil {
			return exprNode{}, err
		}
		if minusTok.trailing != "" {
			inner.leading = append([]commentLine{{text: minusTok.trailing, isDoc: strings.HasPrefix(minusTok.trailing, "%%")}}, inner.leading...)
		}
		trail := inner.trailing
		inner.trailing = ""
		return exprNode{
			kind:     exprUnary,
			inner:    &inner,
			leading:  minusTok.leading,
			trailing: trail,
			hasInner: inner.hasInner || len(inner.leading) > 0,
		}, nil
	}
	t, err := p.parseTerm()
	if err != nil {
		return exprNode{}, err
	}
	lead := t.leading
	trail := t.trailing
	t.leading = nil
	t.trailing = ""
	return exprNode{
		kind:     exprTerm,
		term:     t,
		leading:  lead,
		trailing: trail,
	}, nil
}

func (p *parser) parseTerm() (termNode, error) {
	switch p.current.kind {
	case tokError, tokUnterminatedString, tokInvalidEscape:
		return termNode{}, p.errorTok(p.current)
	case tokIdent:
		tok := p.advance()
		return termNode{raw: tok.raw, leading: tok.leading, trailing: tok.trailing}, nil
	case tokAnon:
		tok := p.advance()
		return termNode{raw: "?", leading: tok.leading, trailing: tok.trailing}, nil
	case tokString:
		tok := p.advance()
		return termNode{raw: tok.raw, leading: tok.leading, trailing: tok.trailing}, nil
	case tokInt:
		tok := p.advance()
		if _, err := strconv.ParseInt(tok.val, 10, 64); err != nil {
			if _, uerr := strconv.ParseUint(tok.val, 10, 64); uerr != nil {
				return termNode{}, p.errorf(tok.pos, "invalid integer %q: %v", tok.val, err)
			}
		}
		return termNode{raw: tok.raw, leading: tok.leading, trailing: tok.trailing}, nil
	case tokFloat:
		tok := p.advance()
		if _, err := strconv.ParseFloat(tok.val, 64); err != nil {
			return termNode{}, p.errorf(tok.pos, "invalid float %q: %v", tok.val, err)
		}
		return termNode{raw: tok.raw, leading: tok.leading, trailing: tok.trailing}, nil
	case tokMinus:
		minusTok := p.advance()
		switch p.current.kind {
		case tokInt:
			numTok := p.advance()
			if strings.HasPrefix(numTok.val, "-") {
				return termNode{}, p.errorf(minusTok.pos, "unexpected double '-' before integer")
			}
			if _, err := strconv.ParseInt("-"+numTok.val, 10, 64); err != nil {
				return termNode{}, p.errorf(numTok.pos, "invalid integer %q: %v", "-"+numTok.val, err)
			}
			lead := append([]commentLine(nil), minusTok.leading...)
			if minusTok.trailing != "" {
				lead = append(lead, commentLine{text: minusTok.trailing, isDoc: strings.HasPrefix(minusTok.trailing, "%%")})
			}
			lead = append(lead, numTok.leading...)
			return termNode{raw: "-" + numTok.raw, leading: lead, trailing: numTok.trailing}, nil
		case tokFloat:
			numTok := p.advance()
			if strings.HasPrefix(numTok.val, "-") {
				return termNode{}, p.errorf(minusTok.pos, "unexpected double '-' before float")
			}
			if _, err := strconv.ParseFloat("-"+numTok.val, 64); err != nil {
				return termNode{}, p.errorf(numTok.pos, "invalid float %q: %v", "-"+numTok.val, err)
			}
			lead := append([]commentLine(nil), minusTok.leading...)
			if minusTok.trailing != "" {
				lead = append(lead, commentLine{text: minusTok.trailing, isDoc: strings.HasPrefix(minusTok.trailing, "%%")})
			}
			lead = append(lead, numTok.leading...)
			return termNode{raw: "-" + numTok.raw, leading: lead, trailing: numTok.trailing}, nil
		default:
			return termNode{}, p.errorf(p.current.pos, "expected number after '-'")
		}
	default:
		return termNode{}, p.errorf(p.current.pos, "expected term, got %q", p.current.val)
	}
}
