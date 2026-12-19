package syntax

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"swdunlop.dev/pkg/datalog"
)

// tokenKind represents a lexer token type.
type tokenKind int

const (
	tokEOF                tokenKind = iota
	tokError                        // unrecognized or incomplete token; val holds the offending text
	tokUnterminatedString           // "... with no closing quote before EOF; pos is where the string started
	tokInvalidEscape                // "...\x..." with a malformed or unknown escape; val holds a message
	tokIdent                        // identifier (predicate name or variable, depending on context)
	tokAnon                         // ? (anonymous variable)
	tokString                       // "quoted string"
	tokInt                          // integer literal
	tokFloat                        // float literal
	tokLParen                       // (
	tokRParen                       // )
	tokComma                        // ,
	tokDot                          // .
	tokImplies                      // :-
	tokNot                          // not
	tokIs                           // is
	tokEquals                       // =
	tokNotEquals                    // !=
	tokLT                           // <
	tokGT                           // >
	tokLE                           // <=
	tokGE                           // >=
	tokPlus                         // +
	tokMinus                        // -
	tokStar                         // *
	tokSlash                        // /
	tokColon                        // :
	tokLBrace                       // {
	tokRBrace                       // }
	tokLBracket                     // [
	tokRBracket                     // ]
	tokPipe                         // |
)

type token struct {
	kind tokenKind
	val  string
	pos  int

	// doc holds the '%%' doc-comment lines (marker-stripped, one string
	// per line) that immediately precede this token with no blank line or
	// plain '%' comment breaking the run -- nil if none. Populated once,
	// at the moment the token is lexed, so it survives the parser's
	// one-token lookahead (p.current is fetched before parseStatement
	// runs, so the doc block for a statement lives on its head token, not
	// on lexer state read later).
	doc []string

	// detachedDoc holds any '%%' doc block(s) that were seen in the
	// whitespace run before this token but broken (by a blank line or a
	// plain '%' comment) before reaching it -- surfaced by the parser as a
	// warning rather than silently discarded.
	detachedDoc []string
}

// lexer tokenizes datalog input.
type lexer struct {
	input    string
	pos      int
	anonID   int       // counter for anonymous variables
	prevKind tokenKind // kind of the last token returned by next(), for '-' disambiguation
	hasPrev  bool

	// docLines accumulates the raw (marker-stripped) content of a
	// contiguous run of '%%' doc-comment lines that immediately precedes
	// l.pos, with no blank line or plain '%' comment breaking the run. It
	// is reset to nil the moment a blank line, a plain '%' comment, or a
	// non-comment/non-blank line is seen, so that by the time
	// skipWhitespace returns, docLines holds exactly the block (if any)
	// that is immediately attached to the upcoming token. See takeDoc.
	docLines []string

	// detachedDoc records doc blocks that were seen but broken (by a
	// blank line or a plain '%' comment) before reaching the next real
	// token, for the parser to surface as a warning rather than silently
	// dropping them. Cleared by takeDetachedDoc.
	detachedDoc []string
}

func newLexer(input string) *lexer {
	return &lexer{input: input, anonID: reservedAnonID(input)}
}

// reservedAnonID pre-scans the entire input for explicit ?N variable names
// (as printed by Rule.String for desugared patterns) and returns one past
// the largest N found, so that freshVar allocations later in the same
// lexer's lifetime can never collide with an explicit ?N written anywhere
// in the input -- including ones that appear after the fresh variable's
// position, such as in "p(_, ?0)?". The scan uses a real lexer so string
// and comment contents (which may contain "?0"-looking text) are properly
// skipped rather than matched by a raw scan.
func reservedAnonID(input string) int {
	scan := &lexer{input: input}
	max := 0
	for {
		tok := scan.nextRaw()
		if tok.kind == tokEOF || isErrorTok(tok.kind) {
			// A lexical error (including an unterminated string) will be
			// reported properly once the real parser reaches it; stop
			// scanning rather than risk looping on a token that doesn't
			// advance the position forever, or misreading trailing input.
			return max
		}
		if tok.kind == tokIdent && len(tok.val) > 1 && tok.val[0] == '?' {
			if n, err := strconv.Atoi(tok.val[1:]); err == nil && n+1 > max {
				max = n + 1
			}
		}
	}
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

// skipWhitespace advances past whitespace and comments, maintaining
// l.docLines as the run of '%%' doc-comment lines (if any) that ends up
// immediately attached to whatever real token follows -- see the doc on
// docLines. A blank line, a plain '%' comment, or any gap before a '%%'
// block all break attachment; a broken, non-empty block is appended to
// l.detachedDoc so the parser can warn about it instead of losing it
// silently.
func (l *lexer) skipWhitespace() {
	atLineStart := true   // true when l.pos is at the first byte of a source line
	blankPending := false // an empty line was just seen; a second consecutive newline confirms it

	breakDoc := func() {
		if len(l.docLines) > 0 {
			l.detachedDoc = append(l.detachedDoc, l.docLines...)
		}
		l.docLines = nil
	}

	for l.pos < len(l.input) {
		b := l.input[l.pos]
		switch {
		case b == '%' && l.pos+1 < len(l.input) && l.input[l.pos+1] == '%':
			// '%%' doc-comment line: capture its content (everything after
			// the two markers, with exactly one leading space stripped if
			// present -- the canonical form that Rule.String etc. re-emit
			// as "%% "+line) up to the newline or EOF.
			start := l.pos + 2
			for l.pos < len(l.input) && l.input[l.pos] != '\n' {
				l.pos++
			}
			// Strip EVERY trailing '\r' first (not just one) so CRLF-terminated
			// input does not bake a stray carriage return into the doc content
			// (which would then persist through every render/reparse cycle and
			// leak into describe/provenance output). A trailing '\r' also cannot
			// survive a print->reparse round trip at all: writeDoc re-emits the
			// content as "%% "+line+"\n", so a content-final '\r' is printed as
			// "...\r\n" and the next parse re-reads it as a CRLF line terminator
			// and strips it -- silent doc-content loss (found by FuzzParseAll on
			// "%%\r\r\n..."). Normalizing all trailing '\r' away at lex time is
			// the only round-trip-stable canonical form. A '\r' in the MIDDLE of
			// the content is not a line-ending artifact and round-trips fine, so
			// it is left intact. Then strip one leading space, the inverse of
			// writeDoc's "%% "+line form.
			raw := strings.TrimRight(l.input[start:l.pos], "\r")
			content := strings.TrimPrefix(raw, " ")
			l.docLines = append(l.docLines, content)
			atLineStart, blankPending = false, false
			continue
		case b == '%':
			// plain '%' comment: discarded as before, but it breaks any
			// doc block that was accumulating.
			breakDoc()
			for l.pos < len(l.input) && l.input[l.pos] != '\n' {
				l.pos++
			}
			atLineStart, blankPending = false, false
			continue
		case b == '\n':
			if atLineStart {
				// Two consecutive line breaks with nothing but horizontal
				// whitespace between them: a blank line, which breaks doc
				// attachment.
				blankPending = true
			}
			if blankPending {
				breakDoc()
			}
			l.pos++
			atLineStart = true
			continue
		case b == ' ' || b == '\t' || b == '\r':
			l.pos++
			continue
		}
		break
	}
}

// next returns the next token, updating prevKind so a subsequent '-' can be
// disambiguated between a numeric sign and a subtraction operator.
func (l *lexer) next() token {
	tok := l.nextRaw()
	l.prevKind = tok.kind
	l.hasPrev = true
	return tok
}

// canEndExpr reports whether a token of kind k can be the last token of a
// complete term or expression (number, string, identifier/variable, or a
// closing paren/bracket/brace). If the previous token cannot end an
// expression, a following '-' must be a numeric sign rather than
// subtraction; otherwise it is the subtraction/minus operator.
func canEndExpr(k tokenKind) bool {
	switch k {
	case tokIdent, tokAnon, tokString, tokInt, tokFloat, tokRParen, tokRBracket, tokRBrace:
		return true
	}
	return false
}

// nextRaw returns the next token, attaching any '%%' doc block that
// immediately precedes it (and any detached doc block seen along the way)
// via nextRawInner -- see the token.doc/detachedDoc field docs. This is the
// single chokepoint every return path through nextRawInner passes through,
// so no future token kind can be added there without also picking up its
// doc attachment for free.
func (l *lexer) nextRaw() token {
	l.skipWhitespace()
	doc, detached := l.docLines, l.detachedDoc
	l.docLines, l.detachedDoc = nil, nil
	tok := l.nextRawInner()
	tok.doc = doc
	tok.detachedDoc = detached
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
		return token{kind: tokLParen, val: "(", pos: startPos}
	case b == ')':
		l.advance()
		return token{kind: tokRParen, val: ")", pos: startPos}
	case b == '{':
		l.advance()
		return token{kind: tokLBrace, val: "{", pos: startPos}
	case b == '}':
		l.advance()
		return token{kind: tokRBrace, val: "}", pos: startPos}
	case b == '[':
		l.advance()
		return token{kind: tokLBracket, val: "[", pos: startPos}
	case b == ']':
		l.advance()
		return token{kind: tokRBracket, val: "]", pos: startPos}
	case b == '|':
		l.advance()
		return token{kind: tokPipe, val: "|", pos: startPos}
	case b == ',':
		l.advance()
		return token{kind: tokComma, val: ",", pos: startPos}
	case b == '!':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokNotEquals, val: "!=", pos: startPos}
		}
		l.advance()
		return token{kind: tokError, val: "!", pos: startPos}
	case b == '=':
		l.advance()
		return token{kind: tokEquals, val: "=", pos: startPos}
	case b == '<':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokLE, val: "<=", pos: startPos}
		}
		l.advance()
		return token{kind: tokLT, val: "<", pos: startPos}
	case b == '>':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '=' {
			l.pos += 2
			return token{kind: tokGE, val: ">=", pos: startPos}
		}
		l.advance()
		return token{kind: tokGT, val: ">", pos: startPos}
	case b == '+':
		l.advance()
		return token{kind: tokPlus, val: "+", pos: startPos}
	case b == '*':
		l.advance()
		return token{kind: tokStar, val: "*", pos: startPos}
	case b == '/':
		l.advance()
		return token{kind: tokSlash, val: "/", pos: startPos}
	case b == ':':
		if l.pos+1 < len(l.input) && l.input[l.pos+1] == '-' {
			l.pos += 2
			return token{kind: tokImplies, val: ":-", pos: startPos}
		}
		l.advance()
		return token{kind: tokColon, val: ":", pos: startPos}
	case b == '?':
		l.advance()
		// An explicit ?N names a parser-generated variable (as printed by
		// Rule.String for desugared patterns), letting rules round-trip.
		// reservedAnonID already scanned the whole input up front so anonID
		// starts past every explicit ?N regardless of where it appears.
		if l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
			start := l.pos
			for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
				l.pos++
			}
			return token{kind: tokIdent, val: "?" + l.input[start:l.pos], pos: startPos}
		}
		return token{kind: tokAnon, val: "?", pos: startPos}
	case b == '.':
		// check if it's a float like .5
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' {
			return l.readNumber()
		}
		l.advance()
		return token{kind: tokDot, val: ".", pos: startPos}
	case b == '"':
		return l.readString()
	case b == '-':
		// '-' is a numeric sign only when it cannot be read as subtraction:
		// i.e. when the previous token could not end an expression (start of
		// input, after an operator, '(', ',', ':-', etc). Otherwise it is
		// the subtraction/minus operator, so "1-2" lexes as 1, -, 2 while
		// "p(-5)" still lexes -5 as a negative literal.
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' &&
			(!l.hasPrev || !canEndExpr(l.prevKind)) {
			return l.readNumber()
		}
		l.advance()
		return token{kind: tokMinus, val: "-", pos: startPos}
	case b >= '0' && b <= '9':
		return l.readNumber()
	case b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z'):
		// ASCII-only on purpose: bytes >= 0x80 must not be widened to a
		// rune here (0xC5 would pass unicode.IsUpper as 'Å') because
		// readIdent only consumes isIdentChar bytes -- a non-ASCII byte
		// would yield a zero-length token that never advances the lexer.
		return l.readIdent()
	case b == '@':
		// Sigil for engine builtins: @contains, @starts_with, etc.
		l.advance()
		if l.pos < len(l.input) && isIdentChar(l.input[l.pos]) {
			tok := l.readIdent()
			tok.val = "@" + tok.val
			tok.pos = startPos
			tok.kind = tokIdent
			return tok
		}
		return token{kind: tokError, val: "@", pos: startPos}
	default:
		l.advance()
		return token{kind: tokError, val: string(b), pos: startPos}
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
		return token{kind: tokNot, val: val, pos: start}
	}
	if val == "is" {
		return token{kind: tokIs, val: val, pos: start}
	}
	return token{kind: tokIdent, val: val, pos: start}
}

func (l *lexer) readString() token {
	start := l.pos
	l.advance() // skip opening "
	var buf strings.Builder
	for l.pos < len(l.input) {
		b := l.advance()
		if b == '"' {
			return token{kind: tokString, val: buf.String(), pos: start}
		}
		// A raw, unescaped newline means the statement ended (or a new one
		// began) before the string was closed. Without this check, a
		// missing closing quote would keep scanning across statement and
		// even line boundaries until it happened to find some later,
		// unrelated '"' to pair with -- e.g. `p(").\np(").` would lex as
		// one giant string spanning both lines instead of two errors.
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
				// \xHH: exactly two hex digits, a raw byte. This is what
				// strconv.Quote (and so datalog.String.String, which prints
				// with %q) emits for a byte that is not valid, printable
				// UTF-8 -- including bytes >= 0x80 that are themselves
				// invalid UTF-8, so writing the raw byte back (rather than
				// encoding it as a rune) is required to round-trip a String
				// that holds invalid UTF-8.
				v, ok := l.readHexDigits(2)
				if !ok {
					return token{kind: tokInvalidEscape, val: `\x escape requires 2 hex digits`, pos: escStart}
				}
				buf.WriteByte(byte(v))
			case 'u':
				// \uNNNN: exactly four hex digits naming a Unicode code point.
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
				// \UNNNNNNNN: exactly eight hex digits naming a Unicode code point.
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
				// Every other backslash sequence is rejected rather than
				// passed through literally: silently keeping "\q" as the two
				// characters '\' 'q' means a value containing a real "\q"
				// and a value containing an unrecognized escape both parse
				// to the same string, and it lets any escape this lexer
				// doesn't know about corrupt round-tripped values (bug: a
				// datalog.String printed via %q and re-parsed must produce
				// the original value byte-for-byte).
				return token{kind: tokInvalidEscape, val: fmt.Sprintf(`unknown escape sequence \%c`, next), pos: escStart}
			}
			continue
		}
		buf.WriteByte(b)
	}
	// Ran off the end of input without a closing quote; report the error at
	// the position where the string started so callers can find the
	// dangling '"' rather than pairing it with a later, unrelated quote.
	return token{kind: tokUnterminatedString, val: l.input[start:l.pos], pos: start}
}

// readHexDigits reads exactly n hexadecimal digits starting at l.pos and
// returns their value, advancing l.pos past them. ok is false (and l.pos is
// left unchanged) if fewer than n hex digits are available.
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
		// check next char is a digit (not end of statement)
		if l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9' {
			isFloat = true
			l.advance() // skip .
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
		return token{kind: tokFloat, val: val, pos: start}
	}
	return token{kind: tokInt, val: val, pos: start}
}

// parser is a recursive descent parser for datalog statements.
type parser struct {
	lex     *lexer
	current token
	prev    token

	// getters accumulates atoms desugared from destructuring patterns in
	// the most recently parsed atom; patternPos records where the first
	// pattern began, for error reporting when patterns are not allowed.
	getters    []Atom
	patternPos int

	// warnings accumulates non-fatal diagnostics -- currently just
	// detached '%%' doc blocks (see recordDetachedDoc) -- gathered while
	// parsing a program. ParseAll surfaces these on Ruleset.Warnings;
	// ParseStatement has no ruleset to attach them to, so its callers
	// (single-statement REPL/MCP ingest) do not see them, which matches
	// this feature's scope of documenting rules/facts/queries stored in a
	// program document rather than one-off interactive statements.
	warnings []string
}

// recordDetachedDoc appends a warning for each detached '%%' doc block
// found in tok's detachedDoc (populated by the lexer whenever a doc block
// was broken by a blank line or a plain '%' comment before reaching tok, or
// orphaned at end of input). Called once per token consumed as a
// statement's leading token, so a detached block is reported exactly once
// regardless of how many times lookahead re-reads the surrounding tokens.
func (p *parser) recordDetachedDoc(tok token) {
	if len(tok.detachedDoc) > 0 {
		line := 1 + strings.Count(p.lex.input[:tok.pos], "\n")
		p.warnings = append(p.warnings, fmt.Sprintf(
			"line %d: detached %%%% doc comment (blank line or plain %% comment before the next statement) is not attached to any statement and will be dropped",
			line))
	}
	// A doc block attached to the end-of-input token precedes no
	// statement at all -- it is orphaned, not attached, so it gets the
	// same warning as an ordinary detached block rather than silently
	// vanishing.
	if tok.kind == tokEOF && len(tok.doc) > 0 {
		line := 1 + strings.Count(p.lex.input[:tok.pos], "\n")
		p.warnings = append(p.warnings, fmt.Sprintf(
			"line %d: detached %%%% doc comment at end of input is not attached to any statement and will be dropped",
			line))
	}
}

// takeGetters returns and clears the getter atoms desugared from patterns
// in the last-parsed atom.
func (p *parser) takeGetters() []Atom {
	g := p.getters
	p.getters = nil
	return g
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

// expectStatementEnd is like expect, but for the token that terminates a
// statement (the '.' closing a fact/rule/aggregate, or the '?' closing a
// query). It resets the lexer's expression-context tracking before lexing
// the token that follows, so that tracking -- which canEndExpr consults to
// decide whether a following '-' is a subtraction operator or a numeric
// sign -- cannot leak across a statement boundary.
//
// Without this, "p(1)? -2 < X?" fails to parse: the lexer only ever tracks
// the kind of the immediately preceding token, and tokAnon (the query
// terminator '?') is also the token kind used for an anonymous variable
// inside an expression, which canEndExpr says can end an expression. So the
// '-' immediately after the first query's terminating '?' was read as a
// binary minus rather than a numeric sign, even though nothing survives
// from the finished statement to subtract from. A fresh statement must
// always start in the same "start of expression" context as the very
// beginning of the input.
func (p *parser) expectStatementEnd(kind tokenKind) (token, error) {
	if isErrorTok(p.current.kind) {
		return token{}, p.errorTok(p.current)
	}
	if p.current.kind != kind {
		return token{}, p.errorf(p.current.pos, "expected %v, got %q", kindName(kind), p.current.val)
	}
	p.lex.hasPrev = false
	return p.advance(), nil
}

// isErrorTok reports whether a token kind represents a lexical error that
// should short-circuit parsing with a positioned error.
func isErrorTok(k tokenKind) bool {
	return k == tokError || k == tokUnterminatedString || k == tokInvalidEscape
}

// errorTok reports a lexer error token (an unrecognized/incomplete
// character sequence, an unterminated string, or a malformed string escape)
// as a positioned parse error.
func (p *parser) errorTok(tok token) error {
	switch tok.kind {
	case tokUnterminatedString:
		return p.errorf(tok.pos, "unterminated string")
	case tokInvalidEscape:
		return p.errorf(tok.pos, "%s", tok.val)
	}
	return p.errorf(tok.pos, "unrecognized character %q", tok.val)
}

// errorf formats a parse error with the 1-based line and column of pos,
// followed by the offending source line and a caret marking the column.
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

	// Mirror tabs in the caret line so it aligns under the source line.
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

// ParseStatement parses a single datalog statement and rejects trailing tokens.
// Returns one of: [*Rule] (fact or rule), [*Query], [*AggregateRule],
// [*LatticeDecl], or [*IncludeDecl].
func ParseStatement(input string) (Statement, error) {
	p := newParser(input)
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	if p.current.kind != tokEOF {
		return nil, p.errorf(p.current.pos, "unexpected trailing %s after statement", kindName(p.current.kind))
	}
	return stmt, nil
}

// ParseAll parses a Datalog program consisting of multiple statements and returns a Ruleset.
func ParseAll(input string) (Ruleset, error) {
	p := newParser(input)
	var rs Ruleset
	for p.current.kind != tokEOF {
		stmt, err := p.parseStatement()
		if err != nil {
			return rs, err
		}
		switch v := stmt.(type) {
		case *Rule:
			rs.Rules = append(rs.Rules, *v)
		case *AggregateRule:
			rs.AggRules = append(rs.AggRules, *v)
		case *LatticeDecl:
			rs.Lattices = append(rs.Lattices, *v)
		case *IncludeDecl:
			rs.Includes = append(rs.Includes, *v)
		case *Query:
			rs.Queries = append(rs.Queries, *v)
		}
	}
	// A '%%' block at the very end of input, after the last statement, is
	// attached to nothing (the EOF token carries it as .doc, since it is
	// the token immediately following the block) -- report it the same way
	// as any other detached block rather than silently dropping it.
	p.recordDetachedDoc(p.current)
	rs.Warnings = p.warnings
	return rs, nil
}

// takeDoc returns the doc-comment block (if any) attached to the upcoming
// statement's head token, joined into the canonical internal Doc form: doc
// lines newline-joined, with no trailing newline. It also records a warning
// for any detached block seen along the way (recordDetachedDoc), so the
// check happens exactly once per statement, at the point the parser commits
// to starting it -- before parseAtom's own internal lookahead/backtracking
// re-lexes any of this span.
func (p *parser) takeDoc() string {
	p.recordDetachedDoc(p.current)
	if len(p.current.doc) == 0 {
		return ""
	}
	return strings.Join(p.current.doc, "\n")
}

func (p *parser) lineOf(pos int) int {
	if pos > len(p.lex.input) {
		pos = len(p.lex.input)
	}
	return 1 + strings.Count(p.lex.input[:pos], "\n")
}

func (p *parser) parseStatement() (Statement, error) {
	doc := p.takeDoc()

	if p.current.kind == tokDot {
		return p.parseDirective(doc)
	}

	// Could be a rule, fact, aggregate rule, or query. Patterns are parsed
	// permissively here because the first atom may turn out to be a query
	// body atom; they are rejected below once it proves to be a head.
	headPos := p.current.pos
	head, err := p.parseAtom()
	if err != nil {
		return nil, err
	}
	headGetters := p.takeGetters()
	headPatternPos := p.patternPos

	switch p.current.kind {
	case tokDot:
		// fact: atom.
		if len(headGetters) > 0 {
			return nil, p.errorf(headPatternPos, "patterns are not allowed in rule heads")
		}
		if err := p.validateHeadAtom(head, headPos); err != nil {
			return nil, err
		}
		if _, err := p.expectStatementEnd(tokDot); err != nil {
			return nil, err
		}
		return &Rule{Head: head, Doc: doc, Line: p.lineOf(headPos)}, nil
	case tokAnon:
		// single-atom query: atom?
		if _, err := p.expectStatementEnd(tokAnon); err != nil {
			return nil, err
		}
		return &Query{Body: append([]Atom{head}, headGetters...), Doc: doc}, nil
	case tokComma:
		// multi-atom query: atom, atom, ...?
		atoms := append([]Atom{head}, headGetters...)
		for p.current.kind == tokComma {
			p.advance()
			a, err := p.parseAtom()
			if err != nil {
				return nil, err
			}
			atoms = append(atoms, a)
			atoms = append(atoms, p.takeGetters()...)
		}
		if _, err := p.expectStatementEnd(tokAnon); err != nil {
			return nil, err
		}
		return &Query{Body: atoms, Doc: doc}, nil
	}

	// rule or aggregate: atom :- ...
	if len(headGetters) > 0 {
		return nil, p.errorf(headPatternPos, "patterns are not allowed in rule heads")
	}
	if err := p.validateHeadAtom(head, headPos); err != nil {
		return nil, err
	}
	if p.current.kind != tokImplies {
		if isErrorTok(p.current.kind) {
			return nil, p.errorTok(p.current)
		}
		return nil, p.errorf(p.current.pos,
			"expected '.', '?', ',', or ':-', got %q", p.current.val)
	}
	p.advance()

	// Check for aggregate pattern: Var = aggKind(...) : body
	if p.current.kind == tokIdent {
		savedLex := *p.lex
		savedCurrent := p.current
		savedPrev := p.prev

		varTok := p.advance()
		if p.current.kind == tokEquals {
			p.advance()
			if p.current.kind == tokIdent {
				aggName := p.current.val
				kind, ok := parseAggKind(aggName)
				if ok {
					p.advance() // consume aggName to peek the following token
					// Only commit to aggregate syntax when followed by ':' (count)
					// or '(' (sum/min/max, or malformed count(X)). Otherwise this
					// is an ordinary equality comparison such as `X = count, p(count).`.
					if p.current.kind == tokColon || p.current.kind == tokLParen {
						switch varTok.val {
						case "true", "false", "null":
							// Same reserved constant literals as parseTerm and
							// parseIsAtom: the aggregate result variable is a
							// binding position, and `true = count : ...` makes
							// no more sense than `true is 1+1`. Without this
							// guard the reserved word is silently accepted as a
							// (discarded) result-variable name, the one place a
							// bare `true`/`false`/`null` from source text does
							// not flow through parseTerm.
							return nil, p.errorf(varTok.pos, "expected variable on left of aggregate '=', got reserved literal %q", varTok.val)
						}
						return p.parseAggregateBody(head, varTok.val, kind, doc, p.lineOf(headPos))
					}
				}
			}
		}

		// Not an aggregate (no Var = aggkind shape), restore state and
		// parse as a normal rule body, which may be a comparison like
		// R = X.
		*p.lex = savedLex
		p.current = savedCurrent
		p.prev = savedPrev
		p.getters = nil // drop getters from a partially parsed aggregate body
	}

	body, err := p.parseAtomList()
	if err != nil {
		return nil, err
	}
	if _, err := p.expectStatementEnd(tokDot); err != nil {
		return nil, err
	}
	return &Rule{Head: head, Body: body, Doc: doc, Line: p.lineOf(headPos)}, nil
}

// validateHeadAtom rejects atoms that cannot legally stand as a rule/fact
// head: negated atoms (ToFact would silently drop the negation), comparison
// or "is" pseudo-atoms (built-in predicates, not user relations), and
// "@"-prefixed engine builtins (none of which are ever defined as rule
// heads; grepping the codebase's example rules and tests finds "@..." used
// only in bodies).
func (p *parser) validateHeadAtom(head Atom, pos int) error {
	if head.Negated {
		return p.errorf(pos, "negated atoms are not allowed as a rule or fact head")
	}
	if head.Pred == "is" {
		return p.errorf(pos, "'is' expressions are not allowed as a rule or fact head")
	}
	if isComparisonPred(head.Pred) {
		return p.errorf(pos, "comparisons are not allowed as a rule or fact head")
	}
	if len(head.NamedArgs) > 0 {
		return p.errorf(pos, "named arguments are not allowed in rule or fact heads")
	}
	if strings.HasPrefix(head.Pred, "@") {
		return p.errorf(pos, "builtin predicate %q is not allowed as a rule or fact head", head.Pred)
	}
	return nil
}

func (p *parser) parseAggregateBody(head Atom, resultVar string, kind AggregateKind, doc string, line int) (*AggregateRule, error) {
	var aggTerm datalog.Term
	if kind != AggCount {
		if _, err := p.expect(tokLParen); err != nil {
			return nil, err
		}
		t, err := p.parseTerm()
		if err != nil {
			return nil, err
		}
		aggTerm = t
		if _, err := p.expect(tokRParen); err != nil {
			return nil, err
		}
	}
	if _, err := p.expect(tokColon); err != nil {
		return nil, err
	}
	body, err := p.parseAtomList()
	if err != nil {
		return nil, err
	}
	if _, err := p.expectStatementEnd(tokDot); err != nil {
		return nil, err
	}
	return &AggregateRule{
		Head:      head,
		ResultVar: datalog.Variable(resultVar),
		Kind:      kind,
		AggTerm:   aggTerm,
		Body:      body,
		Doc:       doc,
		Line:      line,
	}, nil
}

func parseAggKind(name string) (AggregateKind, bool) {
	switch name {
	case "count":
		return AggCount, true
	case "sum":
		return AggSum, true
	case "min":
		return AggMin, true
	case "max":
		return AggMax, true
	default:
		return 0, false
	}
}

func (p *parser) parseAtomList() ([]Atom, error) {
	var atoms []Atom
	a, err := p.parseAtom()
	if err != nil {
		return nil, err
	}
	atoms = append(atoms, a)
	atoms = append(atoms, p.takeGetters()...)
	for p.current.kind == tokComma {
		p.advance()
		a, err := p.parseAtom()
		if err != nil {
			return nil, err
		}
		atoms = append(atoms, a)
		atoms = append(atoms, p.takeGetters()...)
	}
	return atoms, nil
}

func isComparisonOp(k tokenKind) bool {
	switch k {
	case tokEquals, tokNotEquals, tokLT, tokGT, tokLE, tokGE:
		return true
	}
	return false
}

func (p *parser) parseComparisonAtom() (Atom, error) {
	lhs, err := p.parseTerm()
	if err != nil {
		return Atom{}, err
	}
	if !isComparisonOp(p.current.kind) {
		return Atom{}, p.errorf(p.current.pos, "expected comparison operator, got %q", p.current.val)
	}
	op := p.advance().val
	rhs, err := p.parseTerm()
	if err != nil {
		return Atom{}, err
	}
	return Atom{Pred: op, Terms: []datalog.Term{lhs, rhs}}, nil
}

func (p *parser) parseDirective(doc string) (Statement, error) {
	dotPos := p.current.pos
	p.advance() // consume '.'
	dirTok, err := p.expect(tokIdent)
	if err != nil {
		return nil, err
	}
	switch dirTok.val {
	case "include":
		pathTok, err := p.expect(tokString)
		if err != nil {
			return nil, err
		}
		if pathTok.val == "" {
			return nil, p.errorf(pathTok.pos, ".include path cannot be empty")
		}
		if _, err := p.expectStatementEnd(tokDot); err != nil {
			return nil, err
		}
		return &IncludeDecl{Path: pathTok.val, Doc: doc}, nil
	case "lattice":
		// handled below
	default:
		return nil, p.errorf(dotPos, "unknown directive .%s (supported: .lattice, .include)", dirTok.val)
	}

	predTok, err := p.expect(tokIdent)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(predTok.val, "@") {
		return nil, p.errorf(predTok.pos, "lattice predicate name %q cannot start with '@'", predTok.val)
	}
	if _, err := p.expect(tokLParen); err != nil {
		return nil, err
	}

	var cols []LatticeColumn
	hasLatticeCol := false
	for {
		colTok, err := p.expect(tokIdent)
		if err != nil {
			return nil, err
		}
		if p.current.kind == tokLParen {
			var op LatticeOp
			switch colTok.val {
			case "min":
				op = LatticeMin
			case "max":
				op = LatticeMax
			default:
				return nil, p.errorf(colTok.pos, "unknown lattice operator %q (expected min or max)", colTok.val)
			}
			p.advance() // consume '('
			nameTok, err := p.expect(tokIdent)
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(tokRParen); err != nil {
				return nil, err
			}
			cols = append(cols, LatticeColumn{Name: nameTok.val, Op: op})
			hasLatticeCol = true
		} else {
			cols = append(cols, LatticeColumn{Name: colTok.val, Op: LatticeKey})
		}

		if p.current.kind == tokComma {
			p.advance()
			continue
		}
		break
	}

	if _, err := p.expect(tokRParen); err != nil {
		return nil, err
	}
	if _, err := p.expectStatementEnd(tokDot); err != nil {
		return nil, err
	}
	if !hasLatticeCol {
		return nil, p.errorf(predTok.pos, ".lattice %s must declare at least one min(...) or max(...) column", predTok.val)
	}
	return &LatticeDecl{
		Pred:    predTok.val,
		Columns: cols,
		Doc:     doc,
		Line:    p.lineOf(dotPos),
	}, nil
}

func (p *parser) parseAtom() (Atom, error) {
	negated := false
	if p.current.kind == tokNot {
		negated = true
		p.advance()
	}

	// Detect inline constraint or is-expression: T1 op T2, or Var is Expr
	if !negated {
		switch p.current.kind {
		case tokString, tokInt, tokFloat, tokMinus:
			return p.parseComparisonAtom()
		case tokIdent:
			// Peek ahead to distinguish predicate(args) from variable comparisons/is-expressions.
			savedLex := *p.lex
			savedCurrent := p.current
			savedPrev := p.prev
			p.advance() // consume ident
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
			// Not is/comparison -- continue with the ident as the predicate name.
			pred := p.prev.val
			return p.parseAtomTerms(pred, negated)
		}
	}

	if isErrorTok(p.current.kind) {
		return Atom{}, p.errorTok(p.current)
	}
	if p.current.kind != tokIdent {
		return Atom{}, p.errorf(p.current.pos, "expected predicate name, got %q", p.current.val)
	}
	pred := p.advance().val
	return p.parseAtomTerms(pred, negated)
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

func (p *parser) parseAtomTerms(pred string, negated bool) (Atom, error) {
	if _, err := p.expect(tokLParen); err != nil {
		return Atom{}, err
	}
	if p.current.kind == tokRParen {
		p.advance()
		return Atom{Pred: pred, Negated: negated}, nil
	}

	if p.isNamedArgAhead() {
		if strings.HasPrefix(pred, "@") {
			return Atom{}, p.errorf(p.current.pos, "named arguments are not allowed on builtin %s", pred)
		}
		var named []NamedArg
		seen := make(map[string]bool)
		for {
			if !p.isNamedArgAhead() {
				return Atom{}, p.errorf(p.current.pos, "cannot mix named and positional arguments in atom %s", pred)
			}
			colTok := p.advance()
			if seen[colTok.val] {
				return Atom{}, p.errorf(colTok.pos, "duplicate named argument %q in atom %s", colTok.val, pred)
			}
			seen[colTok.val] = true
			p.advance() // consume ':'
			t, err := p.parseArgTerm(negated)
			if err != nil {
				return Atom{}, err
			}
			named = append(named, NamedArg{Name: colTok.val, Term: t})
			if p.current.kind == tokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(tokRParen); err != nil {
			return Atom{}, err
		}
		return Atom{Pred: pred, NamedArgs: named, Negated: negated}, nil
	}

	var terms []datalog.Term
	t, err := p.parseArgTerm(negated)
	if err != nil {
		return Atom{}, err
	}
	terms = append(terms, t)
	for p.current.kind == tokComma {
		p.advance()
		if p.isNamedArgAhead() {
			return Atom{}, p.errorf(p.current.pos, "cannot mix positional and named arguments in atom %s", pred)
		}
		t, err := p.parseArgTerm(negated)
		if err != nil {
			return Atom{}, err
		}
		terms = append(terms, t)
	}
	if _, err := p.expect(tokRParen); err != nil {
		return Atom{}, err
	}
	return Atom{Pred: pred, Terms: terms, Negated: negated}, nil
}

// parseArgTerm parses one atom argument: a plain term, or a destructuring
// pattern that desugars into a fresh variable plus getter atoms.
func (p *parser) parseArgTerm(negated bool) (datalog.Term, error) {
	if p.current.kind != tokLBrace && p.current.kind != tokLBracket {
		return p.parseTerm()
	}
	if negated {
		return nil, p.errorf(p.current.pos, "patterns are not allowed under negation (yet)")
	}
	if len(p.getters) == 0 {
		p.patternPos = p.current.pos
	}
	fresh := p.freshVar()
	if err := p.parsePatternInto(fresh); err != nil {
		return nil, err
	}
	return fresh, nil
}

// freshVar allocates a parser-generated anonymous variable (?0, ?1, ...).
func (p *parser) freshVar() datalog.Variable {
	name := fmt.Sprintf("?%d", p.lex.anonID)
	p.lex.anonID++
	return datalog.Variable(name)
}

// parsePatternInto parses an object or array pattern and appends getter
// atoms binding the pattern's parts of obj to p.getters.
func (p *parser) parsePatternInto(obj datalog.Term) error {
	switch p.current.kind {
	case tokLBrace:
		return p.parseObjectPattern(obj)
	case tokLBracket:
		return p.parseArrayPattern(obj)
	}
	return p.errorf(p.current.pos, "expected pattern, got %q", p.current.val)
}

// parseObjectPattern parses { field: value, ... } — open matching: the
// object may have keys beyond those named. Each field desugars to
// @json_get(obj, "key", value).
func (p *parser) parseObjectPattern(obj datalog.Term) error {
	if _, err := p.expect(tokLBrace); err != nil {
		return err
	}
	if p.current.kind == tokRBrace {
		// {} has no fields to desugar into @json_get getters, but it must
		// still constrain obj to actually be an object -- otherwise it
		// desugars to no constraint atoms at all and matches any value,
		// the same way [] would match any value if it didn't emit
		// @json_len(obj, 0) below. @json_type is the general is-a-kind
		// builtin (@json_type(V, "object"|"array"|"string"|...)), so reuse
		// it here rather than inventing a dedicated is-object builtin.
		p.getters = append(p.getters, Atom{
			Pred:  "@json_type",
			Terms: []datalog.Term{obj, datalog.String("object")},
		})
	}
	for p.current.kind != tokRBrace {
		var key string
		switch p.current.kind {
		case tokIdent:
			if c := p.current.val[0]; c >= 'A' && c <= 'Z' {
				return p.errorf(p.current.pos, "variable keys are not allowed in patterns; quote the key or enumerate with @json_items")
			}
			key = p.advance().val
		case tokString:
			key = p.advance().val
		default:
			return p.errorf(p.current.pos, "expected field key, got %q", p.current.val)
		}
		if _, err := p.expect(tokColon); err != nil {
			return err
		}
		err := p.parsePatternValue(func(val datalog.Term) {
			p.getters = append(p.getters, Atom{
				Pred:  "@json_get",
				Terms: []datalog.Term{obj, datalog.String(key), val},
			})
		})
		if err != nil {
			return err
		}
		if p.current.kind != tokComma {
			break
		}
		p.advance()
	}
	_, err := p.expect(tokRBrace)
	return err
}

// parseArrayPattern parses [ e0, e1, ... ] or [ e0, ... | Rest ]. Fixed
// arrays desugar to @json_len plus indexed @json_get atoms; a | tail
// desugars to @json_slice, which strictly shrinks and so terminates
// under recursion.
func (p *parser) parseArrayPattern(obj datalog.Term) error {
	if _, err := p.expect(tokLBracket); err != nil {
		return err
	}
	idx := int64(0)
	var rest datalog.Term
	for p.current.kind != tokRBracket && rest == nil {
		err := p.parsePatternValue(func(val datalog.Term) {
			p.getters = append(p.getters, Atom{
				Pred:  "@json_get",
				Terms: []datalog.Term{obj, datalog.Integer(idx), val},
			})
		})
		if err != nil {
			return err
		}
		idx++
		switch p.current.kind {
		case tokComma:
			p.advance()
		case tokPipe:
			p.advance()
			t, err := p.parseTerm()
			if err != nil {
				return err
			}
			rest = t
		case tokRBracket:
			// loop condition below ends the loop; nothing to consume.
		default:
			// Anything else (e.g. a second element with no separating
			// comma, as in [X Y]) must be rejected rather than silently
			// accepted as the next element -- an omitted comma is a typo,
			// not an alternate array syntax.
			return p.errorf(p.current.pos, "expected ',', '|', or ']' in array pattern, got %q", p.current.val)
		}
	}
	if _, err := p.expect(tokRBracket); err != nil {
		return err
	}
	if rest != nil {
		p.getters = append(p.getters, Atom{
			Pred:  "@json_slice",
			Terms: []datalog.Term{obj, datalog.Integer(idx), rest},
		})
	} else {
		p.getters = append(p.getters, Atom{
			Pred:  "@json_len",
			Terms: []datalog.Term{obj, datalog.Integer(idx)},
		})
	}
	return nil
}

// parsePatternValue parses a field or element position inside a pattern:
// either a plain term or a nested pattern via a fresh intermediate variable.
// emit receives the value term before any nested pattern's getters are
// appended, so getters bind each intermediate before it is used.
func (p *parser) parsePatternValue(emit func(val datalog.Term)) error {
	if p.current.kind == tokLBrace || p.current.kind == tokLBracket {
		fresh := p.freshVar()
		emit(fresh)
		return p.parsePatternInto(fresh)
	}
	t, err := p.parseTerm()
	if err != nil {
		return err
	}
	emit(t)
	return nil
}

func (p *parser) parseIsAtom() (Atom, error) {
	if p.current.kind != tokIdent {
		return Atom{}, p.errorf(p.current.pos, "expected variable on left of 'is'")
	}
	varTok := p.advance()
	switch varTok.val {
	case "true", "false", "null":
		// Same reserved constant literals as parseTerm — "true is 1+1"
		// makes no more sense than assigning to any other constant.
		return Atom{}, p.errorf(varTok.pos, "expected variable on left of 'is', got reserved literal %q", varTok.val)
	}
	if _, err := p.expect(tokIs); err != nil {
		return Atom{}, err
	}
	expr, err := p.parseExpr()
	if err != nil {
		return Atom{}, err
	}
	lhs := datalog.Variable(varTok.val)
	if varTok.val == "_" {
		lhs = p.freshVar() // "_ is Expr" evaluates and discards, as in Prolog
	}
	return Atom{
		Pred:  "is",
		Terms: []datalog.Term{lhs},
		Expr:  expr,
	}, nil
}

// parseExpr parses an arithmetic expression: additive precedence level.
func (p *parser) parseExpr() (Expr, error) {
	left, err := p.parseMulExpr()
	if err != nil {
		return nil, err
	}
	for p.current.kind == tokPlus || p.current.kind == tokMinus {
		op := p.advance().val
		right, err := p.parseMulExpr()
		if err != nil {
			return nil, err
		}
		left = BinExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

// parseMulExpr parses a multiplicative-precedence expression.
func (p *parser) parseMulExpr() (Expr, error) {
	left, err := p.parsePrimaryExpr()
	if err != nil {
		return nil, err
	}
	for p.current.kind == tokStar || p.current.kind == tokSlash ||
		(p.current.kind == tokIdent && p.current.val == "mod") {
		op := p.advance().val
		right, err := p.parsePrimaryExpr()
		if err != nil {
			return nil, err
		}
		left = BinExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

// parsePrimaryExpr parses a parenthesized expression, unary minus, or term leaf.
func (p *parser) parsePrimaryExpr() (Expr, error) {
	if p.current.kind == tokLParen {
		p.advance()
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(tokRParen); err != nil {
			return nil, err
		}
		return expr, nil
	}
	if p.current.kind == tokMinus {
		p.advance()
		inner, err := p.parsePrimaryExpr()
		if err != nil {
			return nil, err
		}
		return BinExpr{
			Op:    "-",
			Left:  TermExpr{Term: datalog.Integer(0)},
			Right: inner,
		}, nil
	}
	t, err := p.parseTerm()
	if err != nil {
		return nil, err
	}
	return TermExpr{Term: t}, nil
}

func (p *parser) parseTerm() (datalog.Term, error) {
	switch p.current.kind {
	case tokError, tokUnterminatedString, tokInvalidEscape:
		return nil, p.errorTok(p.current)
	case tokIdent:
		name := p.advance().val
		// A bare "_" is anonymous per occurrence, as in Prolog — writing
		// foo(_, _) must not unify the two positions. It cannot be handled
		// in the lexer because tokAnon doubles as the query terminator.
		if name == "_" {
			return p.freshVar(), nil
		}
		// true/false/null are reserved constant literals, not variable
		// names — this is the one chokepoint every bare identifier that
		// reaches a term position passes through (facts, rule bodies,
		// expressions/constraints, aggregates, queries), so mapping them
		// here covers all of those contexts at once. The keyword steal is
		// deliberate: no public users, and known rulesets don't use these
		// as variable names (see doc/features/provenance.md).
		switch name {
		case "true":
			return datalog.Bool(true), nil
		case "false":
			return datalog.Bool(false), nil
		case "null":
			return datalog.Null{}, nil
		}
		return datalog.Variable(name), nil
	case tokAnon:
		p.advance()
		name := fmt.Sprintf("?%d", p.lex.anonID)
		p.lex.anonID++
		return datalog.Variable(name), nil
	case tokString:
		val := p.advance().val
		return datalog.String(val), nil
	case tokInt:
		val := p.advance().val
		n, err := strconv.ParseInt(val, 10, 64)
		if err == nil {
			return datalog.Integer(n), nil
		}
		if u, uerr := strconv.ParseUint(val, 10, 64); uerr == nil {
			return datalog.Uint(u), nil
		}
		return nil, p.errorf(p.prev.pos, "invalid integer %q: %v", val, err)
	case tokFloat:
		val := p.advance().val
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return nil, p.errorf(p.prev.pos, "invalid float %q: %v", val, err)
		}
		return datalog.Float(f), nil
	case tokMinus:
		// Unary minus for negative literal constants.
		minusPos := p.current.pos
		p.advance()
		switch p.current.kind {
		case tokInt:
			val := p.advance().val
			if strings.HasPrefix(val, "-") {
				return nil, p.errorf(minusPos, "unexpected double '-' before integer")
			}
			n, err := strconv.ParseInt("-"+val, 10, 64)
			if err != nil {
				return nil, p.errorf(p.prev.pos, "invalid integer %q: %v", "-"+val, err)
			}
			return datalog.Integer(n), nil
		case tokFloat:
			val := p.advance().val
			if strings.HasPrefix(val, "-") {
				return nil, p.errorf(minusPos, "unexpected double '-' before float")
			}
			f, err := strconv.ParseFloat("-"+val, 64)
			if err != nil {
				return nil, p.errorf(p.prev.pos, "invalid float %q: %v", "-"+val, err)
			}
			return datalog.Float(f), nil
		default:
			return nil, p.errorf(p.current.pos, "expected number after '-'")
		}
	default:
		return nil, p.errorf(p.current.pos, "expected term, got %q", p.current.val)
	}
}
