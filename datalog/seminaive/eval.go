package seminaive

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/bits"
	"regexp"
	"strings"
	"sync"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
	"swdunlop.dev/pkg/datalog/syntax"
)

// regexCacheCap bounds the number of distinct compiled @regex_match patterns
// kept in regexCache across the process's lifetime, so a long-running
// process evaluating many different (e.g. data-driven or generated)
// patterns over time can't grow the cache without bound. Once full, caching
// a new pattern evicts the oldest still-cached one (FIFO via regexCacheOrder
// below) -- simpler than true LRU and sufficient here: the intended working
// set is the small, fixed set of @regex_match patterns appearing in a
// process's compiled rule text, not an unbounded adversarial stream: a
// stream that exceeds the cap just falls back to recompiling on a miss,
// same as if there were no cache at all for the evicted entries.
const regexCacheCap = 512

// regexCache caches compiled regular expressions for regex_match, shared by
// every Engine/evaluation in the process (matching the retired unbounded
// sync.Map's cross-call reuse), bounded to regexCacheCap entries via a
// mutex-guarded map plus a FIFO ring of insertion order. Mutex rather than
// sync.Map because eviction needs a consistent view across the "is it
// already cached", "record the new entry", and "evict the oldest entry"
// steps -- sync.Map has no atomic compound operation for that.
var (
	regexCacheMu    sync.Mutex
	regexCache      = make(map[string]*regexp.Regexp)
	regexCacheOrder [regexCacheCap]string // ring of inserted keys; "" = empty slot
	regexCacheNext  int                   // next ring slot to write (and, if occupied, to evict)
)

// constraintBuiltinNames is the single source of truth for the string
// constraint predicates (@contains, @starts_with, @ends_with, @regex_match):
// isConstraint below, checkConstraintV's evaluation switch, and
// Compile's rejection of WithBuiltin/WithMultiBuiltin overrides on these
// names all consult this set, so there is exactly one place that lists them.
//
// These four are boolean predicates over two already-bound arguments, not
// binding builtins: unlike a BuiltinFunc (whose last atom argument is an
// output position it binds) a constraint like @contains(Str, "password")
// takes both arguments as inputs and produces no new binding. That shape
// mismatch is why they can't be expressed as an ordinary BuiltinFunc and
// registered through WithBuiltin -- doing so would require checkRuleSafety
// and compileBody to treat the last argument as unbound-and-bindable, which
// is wrong for these predicates and would silently change rule safety
// semantics. Compile rejects any attempt to override these names via
// WithBuiltin/WithMultiBuiltin with a clear error instead.
var constraintBuiltinNames = map[string]bool{
	"@contains":       true,
	"@starts_with":    true,
	"@ends_with":      true,
	"@regex_match":    true,
	"@ci_contains":    true,
	"@ci_starts_with": true,
	"@ci_ends_with":   true,
}

// constraintBuiltinArity is the authoritative expected total-arity table for
// the string constraint predicates, all of which take exactly two
// already-bound arguments (see constraintBuiltinNames's doc comment). Driven
// by checkBodyBuiltins (engine.go) so a wrong-arity call like
// @contains(X) -- which checkConstraintV's `len(terms) < 2` guard would
// otherwise just silently evaluate to false, forever -- fails at Compile
// instead of compiling clean and never firing.
var constraintBuiltinArity = map[string]int{
	"@contains":       2,
	"@starts_with":    2,
	"@ends_with":      2,
	"@regex_match":    2,
	"@ci_contains":    2,
	"@ci_starts_with": 2,
	"@ci_ends_with":   2,
}

// isConstraint reports whether an atom is an inline constraint (comparison or string builtin).
func isConstraint(a syntax.Atom) bool {
	switch a.Pred {
	case "=", "!=", "<", ">", "<=", ">=":
		return true
	}
	return constraintBuiltinNames[a.Pred]
}

// isBindBuiltin reports whether an atom is a binding builtin (produces a new variable binding).
// Convention: all args except the last are inputs; the last is the output.
func isBindBuiltin(a syntax.Atom, builtins map[string]BuiltinFunc) bool {
	if builtins == nil {
		return false
	}
	_, ok := builtins[a.Pred]
	return ok
}

// isMultiBindBuiltin reports whether an atom is a multi-result binding builtin.
// Convention: the last N args (N declared at registration) are outputs; the rest are inputs.
func isMultiBindBuiltin(a syntax.Atom, multiBuiltins map[string]multiBuiltin) bool {
	if multiBuiltins == nil {
		return false
	}
	_, ok := multiBuiltins[a.Pred]
	return ok
}

// isExternalPred reports whether an atom references a registered external predicate.
func isExternalPred(a syntax.Atom, externals map[string]externalPredicate) bool {
	if externals == nil {
		return false
	}
	_, ok := externals[a.Pred]
	return ok
}

func cachedRegexp(pattern string) (*regexp.Regexp, error) {
	regexCacheMu.Lock()
	re, ok := regexCache[pattern]
	regexCacheMu.Unlock()
	if ok {
		return re, nil
	}

	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}

	regexCacheMu.Lock()
	defer regexCacheMu.Unlock()
	if existing, ok := regexCache[pattern]; ok {
		// Lost a race with another goroutine compiling the same pattern
		// between the unlocked check above and this store; keep the entry
		// already cached (and its ring slot) rather than double-inserting.
		return existing, nil
	}
	if evict := regexCacheOrder[regexCacheNext]; evict != "" {
		delete(regexCache, evict)
	}
	regexCache[pattern] = re
	regexCacheOrder[regexCacheNext] = pattern
	regexCacheNext = (regexCacheNext + 1) % regexCacheCap
	return re, nil
}

// resolveCompiledTermID returns the interned ID for a compiled term under a VarSub.
func resolveCompiledTermID(t interned.CompiledTerm, sub *interned.VarSub) (uint64, bool) {
	if t.VarIdx >= 0 {
		if sub.Mask>>uint(t.VarIdx)&1 != 0 {
			return sub.Vals[t.VarIdx], true
		}
		return 0, false
	}
	if t.VarIdx == interned.WildcardVarIdx {
		return 0, false
	}
	return t.ConstID, true
}

// resolveCompiledTermValue returns the actual value for a compiled term under a VarSub.
func resolveCompiledTermValue(t interned.CompiledTerm, sub *interned.VarSub, dict *interned.Dict) (any, bool) {
	if t.VarIdx >= 0 {
		if sub.Mask>>uint(t.VarIdx)&1 != 0 {
			return dict.Resolve(sub.Vals[t.VarIdx]), true
		}
		return nil, false
	}
	if t.VarIdx == interned.WildcardVarIdx {
		return nil, false
	}
	return dict.Resolve(t.ConstID), true
}

// checkConstraintV evaluates a constraint using pre-compiled terms and a VarSub.
func checkConstraintV(pred string, terms []interned.CompiledTerm, sub *interned.VarSub, dict *interned.Dict) bool {
	if len(terms) < 2 {
		return false
	}
	ct0, ct1 := terms[0], terms[1]
	switch pred {
	case "=", "!=":
		lid, lok := resolveCompiledTermID(ct0, sub)
		rid, rok := resolveCompiledTermID(ct1, sub)
		if !lok || !rok {
			return false
		}
		if lid == rid {
			return pred == "="
		}
		// Identical interned IDs cover exact matches (including equal
		// strings/atoms); mixed int64/float64 constants intern to distinct
		// IDs even when numerically equal, so fall back to a numeric
		// comparison in that case.
		lhs, rhs := dict.Resolve(lid), dict.Resolve(rid)
		if c, ok := compareValues(lhs, rhs); ok {
			return (c == 0) == (pred == "=")
		}
		// Unorderable (e.g. a NaN operand): "=" is false, "!=" is true,
		// matching IEEE 754's "NaN != anything" for ordering purposes even
		// though interned identity (the lid == rid branch above) already
		// treats two NaNs as equal.
		return pred == "!="
	case "@contains":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.Contains(ls, rs)
	case "@starts_with":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.HasPrefix(ls, rs)
	case "@ends_with":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.HasSuffix(ls, rs)
	case "@ci_contains":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.Contains(strings.ToLower(ls), strings.ToLower(rs))
	case "@ci_starts_with":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.HasPrefix(strings.ToLower(ls), strings.ToLower(rs))
	case "@ci_ends_with":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		ls, lOk := lhs.(string)
		rs, rOk := rhs.(string)
		return lOk && rOk && strings.HasSuffix(strings.ToLower(ls), strings.ToLower(rs))
	case "@regex_match":
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		s, sOk := lhs.(string)
		pattern, pOk := rhs.(string)
		if !sOk || !pOk {
			return false
		}
		re, err := cachedRegexp(pattern)
		if err != nil {
			return false
		}
		return re.MatchString(s)
	default:
		lhs, lok := resolveCompiledTermValue(ct0, sub, dict)
		rhs, rok := resolveCompiledTermValue(ct1, sub, dict)
		if !lok || !rok {
			return false
		}
		c, ok := compareValues(lhs, rhs)
		if !ok {
			return false
		}
		switch pred {
		case "<":
			return c < 0
		case ">":
			return c > 0
		case "<=":
			return c <= 0
		case ">=":
			return c >= 0
		}
	}
	return false
}

// evalBindBuiltinV evaluates a binding builtin and returns the interned
// result ID. It resolves the builtin's input terms directly from a VarSub
// via pre-compiled term slots, without allocating an InternedSub or doing
// string-keyed lookups -- mirrors evalBindMulti's use of
// resolveCompiledTermValue.
//
// A BuiltinFunc that returns a value Dict.InternUser rejects (e.g. an
// unsupported type) is a programming error in the builtin, not a data miss
// -- unlike an (nil, false) return, which just means "no result for these
// inputs" and is handled by the ok=false path here. evalBindBuiltinV has no
// error return (it is called from evalBodyRecursiveV's hot recursive loop,
// which threads no error out either), so a bad type panics with
// builtinValueError; the panic is recovered by recoverEvalError at the
// entry points that do have an error return, evalRules and
// queryInternedFacts, like the evalCancelled sentinel used for
// ctx-cancellation unwinding.
func evalBindBuiltinV(item bodyItem, sub *interned.VarSub, dict *interned.Dict, builtins map[string]BuiltinFunc) (uint64, bool) {
	fn, ok := builtins[item.atom.Pred]
	if !ok {
		return 0, false
	}
	nIn := item.ca.Arity - 1
	if nIn < 0 {
		return 0, false
	}
	inputs := make([]datalog.Constant, nIn)
	for i := range nIn {
		id, ok := resolveCompiledTermID(item.ca.Terms[i], sub)
		if !ok {
			return 0, false
		}
		inputs[i] = dict.ResolveConstant(id)
	}
	result, ok := fn(inputs)
	if !ok {
		return 0, false
	}
	id, err := dict.InternUser(result)
	if err != nil {
		panic(builtinValueError{pred: item.atom.Pred, err: err})
	}
	return id, true
}

// builtinValueError is panicked by evalBindBuiltinV and evalBindMulti when a
// user-supplied BuiltinFunc/MultiBuiltinFunc yields a value Dict.InternUser
// rejects. It unwinds through evalBodyRecursiveV (which has no error return)
// to be recovered by a caller that does: evalRules or queryInternedFacts.
type builtinValueError struct {
	pred string
	err  error
}

func (e builtinValueError) Error() string {
	return fmt.Sprintf("builtin %s: %s", e.pred, e.err)
}

// arithmeticOverflowError is panicked by applyBinOp when an int64 +, -, or *
// overflows, mirroring the overflow policy AggSum settles on (error rather
// than silent wrap). It unwinds through evalBodyRecursiveV (which has no
// error return) to be recovered by recoverEvalError at evalRules or
// queryInternedFacts, so an over-overflow `is`-atom surfaces as a Transform
// error instead of deriving a wrapped, wrong value that joins downstream.
type arithmeticOverflowError struct {
	op  string
	a   any
	b   any
	err error
}

func (e arithmeticOverflowError) Error() string {
	return fmt.Sprintf("is-expression %v %s %v: %v", e.a, e.op, e.b, e.err)
}

// Unwrap exposes the shared errInt64Overflow reason so errors.Is matches
// both arithmetic overflow surfaces (is-expression and AggSum) without the
// caller branching on which surface produced the error.
func (e arithmeticOverflowError) Unwrap() error {
	return e.err
}

// errInt64Overflow and errUint64Overflow are the shared overflow reasons for
// checked arithmetic in applyBinOp and AggSum.
var (
	errInt64Overflow  = fmt.Errorf("integer overflow: result exceeds int64 range")
	errUint64Overflow = fmt.Errorf("integer overflow: result exceeds uint64 range")
)

// compareValues compares two values, mirroring the int/float mixing that
// applyBinOp supports for arithmetic. Mixed int64/float64 operands are
// compared numerically rather than rejected outright, so that (for example)
// an integer literal threshold matches a fact field that happens to decode
// as a float (or vice versa).
//
// NaN is unordered, per IEEE 754: any comparison involving a NaN operand
// returns ok=false, so ordering constraints (<, >, <=, >=) evaluate false
// against it and "!=" (which falls back to "true when unorderable") holds.
// NaN can reach a comparison through the Go API (datalog.Float(math.NaN())
// facts) or a user builtin returning NaN; the dict interns all NaN payloads
// to one ID (see interned.Dict), so "=" on two NaNs is true by interned
// identity before this function is consulted -- a deliberate deviation from
// IEEE ("NaN != NaN") that keeps equality consistent with interning, joins,
// and fact deduplication, which all treat the interned NaN as one value.
func compareValues(lhs, rhs any) (int, bool) {
	switch l := lhs.(type) {
	case int64:
		switch r := rhs.(type) {
		case int64:
			return cmp.Compare(l, r), true
		case uint64:
			if l < 0 {
				return -1, true
			}
			return cmp.Compare(uint64(l), r), true
		case float64:
			if math.IsNaN(r) {
				return 0, false
			}
			return compareInt64Float64(l, r), true
		}
	case uint64:
		switch r := rhs.(type) {
		case uint64:
			return cmp.Compare(l, r), true
		case int64:
			if r < 0 {
				return 1, true
			}
			return cmp.Compare(l, uint64(r)), true
		case float64:
			if math.IsNaN(r) {
				return 0, false
			}
			return compareUint64Float64(l, r), true
		}
	case float64:
		if math.IsNaN(l) {
			return 0, false
		}
		switch r := rhs.(type) {
		case float64:
			if math.IsNaN(r) {
				return 0, false
			}
			return cmp.Compare(l, r), true
		case int64:
			return -compareInt64Float64(r, l), true
		case uint64:
			return -compareUint64Float64(r, l), true
		}
	case string:
		if r, ok := rhs.(string); ok {
			return cmp.Compare(l, r), true
		}
	}
	return 0, false
}

// compareUint64Float64 compares a uint64 and a non-NaN float64 exactly without
// losing precision beyond 2^53.
func compareUint64Float64(l uint64, r float64) int {
	if r < 0 {
		return 1
	}
	const maxUint64BoundAsFloat = 18446744073709551616.0 // 2^64, exact in float64
	if r >= maxUint64BoundAsFloat {
		return -1
	}
	rFloor := math.Floor(r)
	ru := uint64(rFloor)
	switch {
	case l < ru:
		return -1
	case l > ru:
		return 1
	default:
		if r > rFloor {
			return -1
		}
		return 0
	}
}

// compareInt64Float64 compares an int64 and a float64 exactly, without
// losing precision for int64 magnitudes beyond 2^53 (where float64 can no
// longer represent every integer exactly). r must not be NaN -- NaN is
// unordered and callers (compareValues) filter it out before ordering.
func compareInt64Float64(l int64, r float64) int {
	rFloor := math.Floor(r)
	// Compare the integral part of r against l using integer arithmetic when
	// rFloor is within int64 range; otherwise r's magnitude alone decides.
	if rFloor >= -9223372036854775808.0 && rFloor < 9223372036854775808.0 {
		ri := int64(rFloor)
		switch {
		case l < ri:
			return -1
		case l > ri:
			return 1
		default:
			// l == floor(r); any positive fractional part makes r larger.
			if r > rFloor {
				return -1
			}
			return 0
		}
	}
	if r < 0 {
		return 1
	}
	return -1
}

// resolveTermID returns the interned ID for a term under a substitution.
func resolveTermID(t datalog.Term, sub interned.InternedSub, dict *interned.Dict) (uint64, bool) {
	switch v := t.(type) {
	case datalog.Variable:
		return sub.Get(string(v))
	case datalog.Constant:
		return dict.InternConstant(v), true
	}
	return 0, false
}

// resolveTermValue returns the actual value for a term under a substitution.
func resolveTermValue(t datalog.Term, sub interned.InternedSub, dict *interned.Dict) (any, bool) {
	switch v := t.(type) {
	case datalog.Variable:
		id, ok := sub.Get(string(v))
		if !ok {
			return nil, false
		}
		return dict.Resolve(id), true
	case datalog.Constant:
		return interned.ConstantToAny(v), true
	}
	return nil, false
}

// evalExpr evaluates an arithmetic expression under an interned substitution.
func evalExpr(expr syntax.Expr, sub interned.InternedSub, dict *interned.Dict) (uint64, bool) {
	switch e := expr.(type) {
	case syntax.TermExpr:
		return resolveTermID(e.Term, sub, dict)
	case syntax.BinExpr:
		lval, lok := evalExprValue(e.Left, sub, dict)
		rval, rok := evalExprValue(e.Right, sub, dict)
		if !lok || !rok {
			return 0, false
		}
		result, ok := applyBinOp(e.Op, lval, rval)
		if !ok {
			return 0, false
		}
		return dict.Intern(result), true
	}
	return 0, false
}

// evalExprValue evaluates an expression and returns the raw value (for arithmetic).
func evalExprValue(expr syntax.Expr, sub interned.InternedSub, dict *interned.Dict) (any, bool) {
	switch e := expr.(type) {
	case syntax.TermExpr:
		return resolveTermValue(e.Term, sub, dict)
	case syntax.BinExpr:
		lval, lok := evalExprValue(e.Left, sub, dict)
		rval, rok := evalExprValue(e.Right, sub, dict)
		if !lok || !rok {
			return nil, false
		}
		return applyBinOp(e.Op, lval, rval)
	}
	return nil, false
}

// applyBinOp evaluates a binary arithmetic op on two resolved operand values.
// Int64 +, -, and * route through the same checked-arithmetic helpers the
// aggregate path uses (addInt64Checked/subInt64Checked/mulInt64Checked) so the
// two paths share one overflow policy: overflow panics arithmeticOverflowError,
// which recoverEvalError converts to a Transform error — matching AggSum's
// loud failure rather than silently wrapping a wrong value that joins and
// derives phantom facts. Division/mod by zero returns (nil, false) (no result
// for these inputs), as before. Float operands dispatch to applyBinOpFloat.
func applyBinOp(op string, lhs, rhs any) (any, bool) {
	switch l := lhs.(type) {
	case int64:
		switch r := rhs.(type) {
		case int64:
			switch op {
			case "+":
				sum, overflow := addInt64Checked(l, r)
				if overflow {
					panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
				}
				return sum, true
			case "-":
				diff, overflow := subInt64Checked(l, r)
				if overflow {
					panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
				}
				return diff, true
			case "*":
				prod, overflow := mulInt64Checked(l, r)
				if overflow {
					panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
				}
				return prod, true
			case "/":
				if r == 0 {
					return nil, false
				}
				quot, overflow := divInt64Checked(l, r)
				if overflow {
					panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
				}
				return quot, true
			case "mod":
				if r == 0 {
					return nil, false
				}
				return l % r, true
			}
		case uint64:
			if l >= 0 {
				return applyBinOpUint64(op, uint64(l), r)
			}
			return applyBinOpMixedNegIntUint(op, l, r)
		case float64:
			return applyBinOpFloat(op, float64(l), r)
		}
	case uint64:
		switch r := rhs.(type) {
		case uint64:
			return applyBinOpUint64(op, l, r)
		case int64:
			if r >= 0 {
				return applyBinOpUint64(op, l, uint64(r))
			}
			return applyBinOpMixedUintNegInt(op, l, r)
		case float64:
			return applyBinOpFloat(op, float64(l), r)
		}
	case float64:
		switch r := rhs.(type) {
		case float64:
			return applyBinOpFloat(op, l, r)
		case int64:
			return applyBinOpFloat(op, l, float64(r))
		case uint64:
			return applyBinOpFloat(op, l, float64(r))
		}
	}
	return nil, false
}

// applyBinOpUint64 evaluates a binary op on two uint64 operands using checked
// unsigned arithmetic, returning an int64 when subtraction yields a negative
// result that fits in int64, or panicking arithmeticOverflowError on overflow.
func applyBinOpUint64(op string, l, r uint64) (any, bool) {
	switch op {
	case "+":
		sum, carry := bits.Add64(l, r, 0)
		if carry != 0 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		return sum, true
	case "-":
		if l >= r {
			return l - r, true
		}
		diff := r - l
		if diff == uint64(math.MaxInt64)+1 {
			return int64(math.MinInt64), true
		}
		if diff > math.MaxInt64 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		return -int64(diff), true
	case "*":
		hi, lo := bits.Mul64(l, r)
		if hi != 0 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		return lo, true
	case "/":
		if r == 0 {
			return nil, false
		}
		return l / r, true
	case "mod":
		if r == 0 {
			return nil, false
		}
		return l % r, true
	}
	return nil, false
}

// applyBinOpMixedUintNegInt handles l (uint64) op r (int64 < 0).
func applyBinOpMixedUintNegInt(op string, l uint64, r int64) (any, bool) {
	absR := uint64(-(r + 1)) + 1 // exact |r| even for math.MinInt64
	switch op {
	case "+":
		return applyBinOpUint64("-", l, absR)
	case "-":
		return applyBinOpUint64("+", l, absR)
	case "*":
		if l == 0 {
			return int64(0), true
		}
		hi, lo := bits.Mul64(l, absR)
		if hi != 0 || lo > uint64(math.MaxInt64)+1 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		if lo == uint64(math.MaxInt64)+1 {
			return int64(math.MinInt64), true
		}
		return -int64(lo), true
	case "/":
		q := l / absR
		if q == uint64(math.MaxInt64)+1 {
			return int64(math.MinInt64), true
		}
		if q > math.MaxInt64 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		return -int64(q), true
	case "mod":
		return l % absR, true
	}
	return nil, false
}

// applyBinOpMixedNegIntUint handles l (int64 < 0) op r (uint64).
func applyBinOpMixedNegIntUint(op string, l int64, r uint64) (any, bool) {
	absL := uint64(-(l + 1)) + 1 // exact |l| even for math.MinInt64
	switch op {
	case "+":
		return applyBinOpUint64("-", r, absL)
	case "-":
		sum, carry := bits.Add64(absL, r, 0)
		if carry != 0 || sum > uint64(math.MaxInt64)+1 {
			panic(arithmeticOverflowError{op: op, a: l, b: r, err: errInt64Overflow})
		}
		if sum == uint64(math.MaxInt64)+1 {
			return int64(math.MinInt64), true
		}
		return -int64(sum), true
	case "*":
		return applyBinOpMixedUintNegInt("*", r, l)
	case "/":
		if r == 0 {
			return nil, false
		}
		q := absL / r
		if q == uint64(math.MaxInt64)+1 {
			return int64(math.MinInt64), true
		}
		return -int64(q), true
	case "mod":
		if r == 0 {
			return nil, false
		}
		rem := absL % r
		return -int64(rem), true
	}
	return nil, false
}

// applyBinOpFloat evaluates a binary op on two float64 operands. mod uses
// math.Mod so a non-integer float operand binds a result instead of silently
// failing (the integer int64 path keeps its own % branch above). +, -, * on
// floats follow Go's float semantics (no overflow check: float64 overflow is
// ±Inf, a defined value, not a wrap). Division by zero returns (nil, false).
func applyBinOpFloat(op string, l, r float64) (any, bool) {
	switch op {
	case "+":
		return l + r, true
	case "-":
		return l - r, true
	case "*":
		return l * r, true
	case "/":
		if r == 0 {
			return nil, false
		}
		return l / r, true
	case "mod":
		if r == 0 {
			return nil, false
		}
		return math.Mod(l, r), true
	}
	return nil, false
}

// bodyItemKind classifies a step in the ordered rule body evaluation sequence.
type bodyItemKind int

const (
	bodyItemJoin      bodyItemKind = iota // match atom against facts
	bodyItemIs                            // evaluate arithmetic expression, bind variable
	bodyItemCompare                       // check comparison/string constraint
	bodyItemBind                          // evaluate binding builtin
	bodyItemBindMulti                     // evaluate multi-result binding builtin
)

// compiledExpr is a pre-compiled arithmetic expression using VarSub indices.
type compiledExpr interface {
	compiledExpr()
}

type compiledTermExpr struct {
	term interned.CompiledTerm
}

func (compiledTermExpr) compiledExpr() {}

type compiledBinExpr struct {
	op    string
	left  compiledExpr
	right compiledExpr
}

func (compiledBinExpr) compiledExpr() {}

// compileExpr pre-compiles an expression using the variable index map.
func compileExpr(expr syntax.Expr, dict *interned.Dict, varMap map[string]int8) compiledExpr {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case syntax.TermExpr:
		return compiledTermExpr{term: compileTermV(e.Term, dict, varMap)}
	case syntax.BinExpr:
		return compiledBinExpr{
			op:    e.Op,
			left:  compileExpr(e.Left, dict, varMap),
			right: compileExpr(e.Right, dict, varMap),
		}
	}
	return nil
}

// compileTermV compiles a single term using the variable index map.
func compileTermV(t datalog.Term, dict *interned.Dict, varMap map[string]int8) interned.CompiledTerm {
	switch v := t.(type) {
	case datalog.Variable:
		name := string(v)
		idx := int8(-1)
		if varMap != nil {
			if existing, ok := varMap[name]; ok {
				idx = existing
			}
		}
		return interned.CompiledTerm{VarName: name, VarIdx: idx}
	case datalog.Constant:
		return interned.CompiledTerm{VarIdx: -1, ConstID: dict.InternConstant(v)}
	}
	return interned.CompiledTerm{VarIdx: -1}
}

// evalExprIDV evaluates a compiled expression under a VarSub, returning an interned ID.
func evalExprIDV(expr compiledExpr, sub *interned.VarSub, dict *interned.Dict) (uint64, bool) {
	switch e := expr.(type) {
	case compiledTermExpr:
		return resolveCompiledTermID(e.term, sub)
	case compiledBinExpr:
		lval, lok := evalExprValueV(e.left, sub, dict)
		rval, rok := evalExprValueV(e.right, sub, dict)
		if !lok || !rok {
			return 0, false
		}
		result, ok := applyBinOp(e.op, lval, rval)
		if !ok {
			return 0, false
		}
		return dict.Intern(result), true
	}
	return 0, false
}

// evalExprValueV evaluates a compiled expression under a VarSub, returning the raw value.
func evalExprValueV(expr compiledExpr, sub *interned.VarSub, dict *interned.Dict) (any, bool) {
	switch e := expr.(type) {
	case compiledTermExpr:
		return resolveCompiledTermValue(e.term, sub, dict)
	case compiledBinExpr:
		lval, lok := evalExprValueV(e.left, sub, dict)
		rval, rok := evalExprValueV(e.right, sub, dict)
		if !lok || !rok {
			return nil, false
		}
		return applyBinOp(e.op, lval, rval)
	}
	return nil, false
}

// bodyItem is a single step in the rule body evaluation sequence.
type bodyItem struct {
	kind      bodyItemKind
	atom      syntax.Atom           // original atom (for is/comparison -- needs Terms/Expr)
	ca        interned.CompiledAtom // pre-compiled atom (for joins and negation)
	cExpr     compiledExpr          // pre-compiled expression (for bodyItemIs)
	joinIdx   int                   // for bodyItemJoin: index among join items (delta tracking)
	outVarIdx int8                  // for bodyItemIs/bodyItemBind: VarSub index of output variable (-1 if unused)
	multiOut  int                   // for bodyItemBindMulti: number of output positions (the atom's last multiOut terms)
}

// compileBody classifies each atom in a rule/query body into a bodyItem,
// assigning per-body variable indices as it goes. It is the single atom
// classification path shared by evalRules (plain rules) and evalAggregates
// (aggregate rule bodies), so both pipelines agree on how "is", constraints,
// binding builtins, and joins are compiled.
//
// Negated atoms are collected into a separate negativeBody slice rather than
// left inline: negation is stratified (its predicates are always fully
// decided in a strictly lower stratum, or -- for aggregate bodies -- fully
// decided before the aggregate body scan begins), so deferring every
// negation check to the end of the body is both sound and order-independent.
// This matters because rule bodies are free to write negated atoms before
// the positive atoms that bind their variables (see checkRuleSafety, which
// allows negated atoms' variables to be bound by *any* positive atom in the
// body, not just ones preceding it lexically); checking negation at its
// lexical position instead would spuriously fail on unbound variables or
// (worse) silently match everything via matchesAnyV's "no bound args"
// fallback.
//
// joinCount counts the positive join atoms (bodyItemJoin), which the caller
// uses both for delta-based semi-naive iteration and to detect join-free
// bodies.
//
// compileBody returns an error if any atom in body compiles to more than
// interned.MaxFactArity terms. checkRuleArity in Engine.Compile already
// rejects such atoms earlier, with a friendlier message naming the rule; this
// is the backstop for a compile path (or test) that reaches compileBody
// without going through checkRuleArity first -- see CompileAtomV's doc
// comment for why the bounds check belongs there rather than at each of its
// call sites.
func compileBody(body []syntax.Atom, dict *interned.Dict, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin) (items []bodyItem, negativeBody []interned.CompiledAtom, joinCount int, varMap map[string]int8, err error) {
	return compileBodyWithWildcards(body, dict, builtins, multiBuiltins, nil)
}

func compileBodyWithWildcards(body []syntax.Atom, dict *interned.Dict, builtins map[string]BuiltinFunc, multiBuiltins map[string]multiBuiltin, wildcards map[string]bool) (items []bodyItem, negativeBody []interned.CompiledAtom, joinCount int, varMap map[string]int8, err error) {
	varMap = make(map[string]int8, len(wildcards))
	for w := range wildcards {
		varMap[w] = interned.WildcardVarIdx
	}
	items = make([]bodyItem, 0, len(body))

	for _, a := range body {
		switch {
		case isConstraint(a):
			ca, err := interned.CompileAtomV(a.Pred, a.Terms, dict, varMap)
			if err != nil {
				return nil, nil, 0, nil, err
			}
			items = append(items, bodyItem{kind: bodyItemCompare, atom: a, ca: ca})
		case a.Negated:
			ca, err := interned.CompileAtomV(a.Pred, a.Terms, dict, varMap)
			if err != nil {
				return nil, nil, 0, nil, err
			}
			negativeBody = append(negativeBody, ca)
		case a.Pred == "is":
			registerExprVars(a.Expr, varMap)
			outVarIdx := interned.ConstVarIdx
			if v, ok := a.Terms[0].(datalog.Variable); ok {
				name := string(v)
				if idx, exists := varMap[name]; exists {
					outVarIdx = idx
				} else {
					outVarIdx = interned.NextVarIdx(varMap)
					varMap[name] = outVarIdx
				}
			}
			ce := compileExpr(a.Expr, dict, varMap)
			items = append(items, bodyItem{kind: bodyItemIs, atom: a, cExpr: ce, outVarIdx: outVarIdx})
		case isBindBuiltin(a, builtins):
			registerAtomVars(a, varMap)
			outVarIdx := interned.ConstVarIdx
			if v, ok := a.Terms[len(a.Terms)-1].(datalog.Variable); ok {
				name := string(v)
				if idx, exists := varMap[name]; exists {
					outVarIdx = idx
				} else {
					outVarIdx = interned.NextVarIdx(varMap)
					varMap[name] = outVarIdx
				}
			}
			ca, err := interned.CompileAtomV(a.Pred, a.Terms, dict, varMap)
			if err != nil {
				return nil, nil, 0, nil, err
			}
			items = append(items, bodyItem{kind: bodyItemBind, atom: a, ca: ca, outVarIdx: outVarIdx})
		case isMultiBindBuiltin(a, multiBuiltins):
			registerAtomVars(a, varMap)
			ca, err := interned.CompileAtomV(a.Pred, a.Terms, dict, varMap)
			if err != nil {
				return nil, nil, 0, nil, err
			}
			items = append(items, bodyItem{kind: bodyItemBindMulti, atom: a, ca: ca, multiOut: multiBuiltins[a.Pred].outputs})
		default:
			ca, err := interned.CompileAtomV(a.Pred, a.Terms, dict, varMap)
			if err != nil {
				return nil, nil, 0, nil, err
			}
			items = append(items, bodyItem{kind: bodyItemJoin, ca: ca, joinIdx: joinCount})
			joinCount++
		}
	}
	return items, negativeBody, joinCount, varMap, nil
}

// buildVarNames projects only non-wildcard (idx >= 0) variable slots from varMap.
func buildVarNames(varMap map[string]int8) []string {
	varNames := make([]string, int(interned.NextVarIdx(varMap)))
	for name, idx := range varMap {
		if idx >= 0 {
			varNames[idx] = name
		}
	}
	return varNames
}

// evaluator holds per-evaluation state.
type evaluator struct {
	dict          *interned.Dict
	maxIter       int
	builtins      map[string]BuiltinFunc
	multiBuiltins map[string]multiBuiltin
	lattices      map[latticeKey]syntax.LatticeDecl

	// ctx and steps implement cancellation for the shared body evaluator.
	// evalBodyRecursiveV is the innermost hot loop of every pipeline (plain
	// rules, queries, and aggregate bodies) and threads no error return, so
	// ctx is set once, at construction (transformer.go's Transform, which
	// already has ctx in scope when it builds the evaluator), and countStep
	// samples it every evalStepsPerCheck scanned join tuples, unwinding via
	// the evalCancelled sentinel to a recoverEvalError defer. Sampling at the
	// tuple scan -- not once per solution or per iteration -- is what makes a
	// single huge cross-product body (many tuples, few or many solutions)
	// abort promptly instead of running to completion. Every evaluator entry
	// point (evalRules, queryInternedFacts, evalAggregates) receives its own
	// ctx parameter too, for the coarser per-iteration/per-rule checks that
	// don't go through countStep; that parameter must always be the same ctx
	// the evaluator was constructed with -- there is exactly one evaluator
	// per Transform call, so this is not a place two different contexts could
	// legitimately disagree.
	ctx   context.Context
	steps uint

	// factLimit and factsDerived implement WithFactLimit. There is exactly
	// one evaluator per Transform call (see ctx's doc comment above), so
	// factsDerived is a running total across every stratum, rule, and
	// aggregate in the run -- not reset per stratum or per evalRules/
	// evalAggregates call -- which is what makes the limit apply across
	// strata and across plain-rule/aggregate evaluation alike.
	factLimit    int
	factsDerived int

	// rec is the per-Transform witness recorder, or nil when provenance is
	// disabled (WithProvenance not used). evalRules' emit closure checks it
	// once per newly derived fact -- see the emit closure's doc comment --
	// so the disabled path costs exactly one nil check there and touches
	// nothing else in join, reorder, or delta bookkeeping.
	rec *recorder
}

// checkFactLimit counts one fact actually added to a result set against the
// evaluator's configured WithFactLimit and panics FactLimitError once the
// count exceeds it, mirroring countStep's unwind-via-panic for context
// cancellation (see evalCancelled). Callers place it at the exact point a
// fact is derived -- evalRules' emit closure, once per newly derived fact,
// and evalAggregates, once per output group -- not on a sampled interval,
// so the check is an exact O(1) increment-and-compare per emitted fact and a
// runaway rule halts as soon as it crosses the limit rather than after
// finishing its scan or materializing every derived fact.
func (ev *evaluator) checkFactLimit() {
	if ev.factLimit <= 0 {
		return // unlimited
	}
	ev.factsDerived++
	if ev.factsDerived > ev.factLimit {
		panic(FactLimitError{Limit: ev.factLimit})
	}
}

// evalCancelled is a sentinel panicked by evaluator.countStep to unwind
// evalBodyRecursiveV's recursion on context cancellation without threading
// an abort value through every recursive call and join loop.
var evalCancelled = new(int)

// evalStepsPerCheck bounds how often the evaluator samples ctx.Err(): once
// every N scanned join tuples (and, in evalAggregates, once every N groups),
// rather than paying a syscall-ish Err() call on every tuple.
const evalStepsPerCheck = 1024

// countStep counts one unit of evaluation work (a scanned join tuple) and
// samples ctx every evalStepsPerCheck steps, panicking evalCancelled when
// the context has ended. Callers must have a recoverEvalError defer between
// themselves and the recursion (evalRules and queryInternedFacts do).
func (ev *evaluator) countStep() {
	ev.steps++
	if ev.steps%evalStepsPerCheck == 0 {
		if ev.ctx.Err() != nil {
			panic(evalCancelled)
		}
	}
}

// recoverEvalError converts the sentinel panics that unwind
// evalBodyRecursiveV -- evalCancelled (context ended, see countStep),
// builtinValueError (a user builtin returned an unsupported value),
// arithmeticOverflowError (an int64 is-expression +, -, or * overflowed),
// and FactLimitError (WithFactLimit exceeded, see checkFactLimit) -- into
// ordinary errors at an entry point that has an error return. Any other
// panic is re-raised. Must be installed with defer at every evaluator entry
// point that runs the shared recursion.
func recoverEvalError(ctx context.Context, err *error) {
	switch r := recover(); r {
	case nil:
	case evalCancelled:
		*err = ctx.Err()
	default:
		if bve, ok := r.(builtinValueError); ok {
			*err = bve
			return
		}
		if aoe, ok := r.(arithmeticOverflowError); ok {
			*err = aoe
			return
		}
		if fle, ok := r.(FactLimitError); ok {
			*err = fle
			return
		}
		if lve, ok := r.(latticeValueError); ok {
			*err = lve
			return
		}
		panic(r)
	}
}

// evalRules runs semi-naive evaluation for a set of rules to fixpoint.
// It returns an error if the fixpoint is not reached within maxIter
// iterations, the context is cancelled mid-evaluation, a builtin yields
// a value of an unsupported type (see builtinValueError), an int64
// is-expression +, -, or * overflows (see arithmeticOverflowError), or the
// evaluator's WithFactLimit is exceeded (see checkFactLimit); the
// partial results are discarded in any case.
//
// ruleIdx[i] is rules[i]'s index in the compiled Transformer's flat rule
// list (see stratify.go's stratum.ruleIdx and Provenance.rules) -- carried
// alongside rules purely so a recorded witness (see the emit closure below)
// can name which rule fired in a way that survives stratification's
// regrouping. It is unused when ev.rec is nil.
func (ev *evaluator) evalRules(ctx context.Context, rules []syntax.Rule, ruleIdx []int, existing interned.InternedFactSet, maxIter int) (factCount int, iterations int, err error) {
	return ev.evalRulesWithHook(ctx, rules, ruleIdx, existing, maxIter, nil)
}

func (ev *evaluator) evalRulesWithHook(ctx context.Context, rules []syntax.Rule, ruleIdx []int, existing interned.InternedFactSet, maxIter int, onIter func(iter int, delta interned.InternedFactSet) error) (factCount int, iterations int, err error) {
	defer recoverEvalError(ctx, &err)

	var latStore *latticeStore
	if len(ev.lattices) > 0 {
		stratumHeads := make(map[string]bool, len(rules))
		for _, r := range rules {
			stratumHeads[r.Head.Pred] = true
		}
		latStore = newLatticeStore(stratumHeads, ev.lattices, ev.dict)
		if err := latStore.seedFromExisting(existing, ev.dict); err != nil {
			return 0, 0, err
		}
	}

	emitted := interned.NewLightInternedFactSet()
	delta := interned.NewLightInternedFactSet()

	// Pre-compile all rules once, assigning per-rule variable indices.
	type compiledRule struct {
		head         interned.CompiledAtom
		body         []bodyItem   // iteration-0 order: no atom forced first, full existing/emitted scan
		bodyByDelta  [][]bodyItem // joinIdx -> body reordered with that join forced outermost (see reorderBody)
		negativeBody []interned.CompiledAtom
		joinCount    int
		joinAtoms    []interned.CompiledAtom // joinIdx -> compiled atom, precomputed once (was a per-iteration linear scan of body)
		varNames     []string

		// sourceItems and flatIdx exist only to support witness capture
		// (ev.rec != nil): sourceItems is the body in original source order
		// (unlike cr.body/bodyByDelta, which are reordered for join
		// selectivity), so detail lines render in the order the rule author
		// wrote them; flatIdx is this rule's index into Provenance.rules.
		// Computing them is cheap (a slice header copy and an int) and
		// happens once per rule regardless of whether provenance is enabled,
		// so there is no separate "provenance compile path" to keep in sync
		// with the ordinary one.
		sourceItems []bodyItem
		flatIdx     int
	}
	compiled := make([]compiledRule, 0, len(rules))
	for ri, rule := range rules {
		var cr compiledRule
		if ruleIdx != nil {
			cr.flatIdx = ruleIdx[ri]
		}
		wildcards := wildcardVarSet(countVarOccurrences(&rule.Head, nil, rule.Body), true)
		items, negativeBody, joinCount, varMap, err := compileBodyWithWildcards(rule.Body, ev.dict, ev.builtins, ev.multiBuiltins, wildcards)
		if err != nil {
			return 0, 0, err
		}
		cr.head, err = interned.CompileAtomV(rule.Head.Pred, rule.Head.Terms, ev.dict, varMap)
		if err != nil {
			return 0, 0, err
		}
		cr.negativeBody = negativeBody
		cr.joinCount = joinCount
		if ev.rec != nil {
			cr.sourceItems = items
		}
		// A rule with no positive join atom (body is only is-atoms, bind
		// builtins, constraints, and/or negation) can't grow across
		// iterations: negation is already fully decided (stratified), and
		// is/builtins/constraints are deterministic given their inputs, so
		// one pass with the empty substitution on iteration 0 is sound and
		// complete. It is still compiled and reordered like any other rule;
		// only the per-iteration dispatch below (see "iterations == 0"
		// below) treats it specially, running it once and never again.
		cr.body = reorderBody(items, -1)
		cr.varNames = buildVarNames(varMap)
		// Precompute joinIdx -> CompiledAtom once from the unordered items;
		// stable regardless of any particular reordering, so it doesn't need
		// to be rebuilt per iteration or per delta-designated join.
		if joinCount > 0 {
			cr.joinAtoms = make([]interned.CompiledAtom, joinCount)
			for _, item := range items {
				if item.kind == bodyItemJoin {
					cr.joinAtoms[item.joinIdx] = item.ca
				}
			}
			// Standard semi-naive join ordering: for each join atom, a body
			// order with that atom forced outermost, so a round designating
			// it the delta scans only this round's new facts for that atom
			// and probes every other atom's Scan index with the resulting
			// bindings, instead of the fixed compile-time order (tuned for
			// boundedness at iteration 0) leaving the delta atom buried
			// behind a full unindexed scan of a large "existing" relation on
			// later rounds. Computed once per rule at compile time, not per
			// iteration -- reorderBody is a pure function of (items,
			// forceFirstJoinIdx).
			cr.bodyByDelta = make([][]bodyItem, joinCount)
			for j := range joinCount {
				cr.bodyByDelta[j] = reorderBody(items, j)
			}
		}
		compiled = append(compiled, cr)
	}

	// A stratum is recursive only if some body join atom references a head
	// (pred, arity) produced by a rule in this stratum. Non-recursive strata
	// converge completely on iteration 0 and need not run a second confirmation
	// pass (allowing WithMaxIterations(1) on non-recursive programs).
	stratumHeadPA := make(map[interned.PredArityI]bool, len(compiled))
	for _, cr := range compiled {
		stratumHeadPA[interned.PredArityI{Pred: cr.head.Pred, Arity: cr.head.Arity}] = true
	}
	recursive := false
	for _, cr := range compiled {
		for _, ja := range cr.joinAtoms {
			if stratumHeadPA[interned.PredArityI{Pred: ja.Pred, Arity: ja.Arity}] {
				recursive = true
				break
			}
		}
		if recursive {
			break
		}
	}

	for iterations = range maxIter {
		if err := ctx.Err(); err != nil {
			return factCount, iterations, err
		}
		if iterations > 0 {
			existing.Merge(emitted)
			delta = emitted
			emitted = interned.NewLightInternedFactSet()
			latStore.flushToExistingAndDelta(existing, delta)
		}
		if onIter != nil {
			probeSource := delta
			if iterations == 0 {
				probeSource = existing
			}
			if perr := onIter(iterations, probeSource); perr != nil {
				return factCount, iterations, perr
			}
		}

		for _, cr := range compiled {
			headLatRel := latStore.relFor(cr.head.Pred, cr.head.Arity)
			var matched []interned.InternedFact
			if ev.rec != nil && cr.joinCount > 0 {
				matched = make([]interned.InternedFact, cr.joinCount)
			}
			emit := func(sub *interned.VarSub) {
				fact, fk, ok := interned.HashAndGroundV(cr.head, sub)
				if !ok {
					return
				}
				if headLatRel != nil {
					_, winFK, oldFK, improved, uerr := headLatRel.upsert(fact, ev.dict)
					if uerr != nil {
						panic(uerr)
					}
					if !improved {
						return
					}
					factCount++
					ev.checkFactLimit()
					if ev.rec != nil {
						ev.rec.replace(oldFK, winFK, buildWitness(cr.flatIdx, cr.sourceItems, cr.negativeBody, sub, matched, ev.dict))
					}
					return
				}
				if _, exists := existing.Index[fk]; exists {
					return
				}
				if _, exists := emitted.Index[fk]; exists {
					return
				}
				emitted.AddUnchecked(fact, fk)
				factCount++
				ev.checkFactLimit()
				// First witness wins: this closure only reaches here once per
				// fk (the existing.Index/emitted.Index checks above already
				// dedup), so recording unconditionally here matches "first
				// emission" without a separate presence check -- see
				// recorder.record's doc comment for the belt-and-suspenders
				// guard against a future caller that breaks that invariant.
				// The disabled path (ev.rec == nil) costs exactly this one
				// nil check.
				if ev.rec != nil {
					ev.rec.record(fk, buildWitness(cr.flatIdx, cr.sourceItems, cr.negativeBody, sub, matched, ev.dict))
				}
			}

			var sub interned.VarSub
			if iterations == 0 {
				ev.evalBodyRecursiveV(cr.body, cr.negativeBody, cr.varNames,
					-1, delta, existing, emitted, &sub, matched, 0, emit)
			} else if cr.joinCount > 0 {
				// Join-free rules (joinCount == 0) were already fully
				// evaluated on iteration 0 above -- their derivations don't
				// depend on the delta, so re-running them here would either
				// no-op (facts already in existing/emitted) or, worse,
				// re-derive nothing new while wasting a full body scan every
				// iteration. Skip them entirely once iteration 0 has run.
				for deltaJoinIdx := range cr.joinCount {
					deltaCA := cr.joinAtoms[deltaJoinIdx]
					if len(delta.Get(deltaCA.Pred, deltaCA.Arity)) == 0 {
						continue
					}
					sub = interned.VarSub{}
					ev.evalBodyRecursiveV(cr.bodyByDelta[deltaJoinIdx], cr.negativeBody, cr.varNames,
						deltaJoinIdx, delta, existing, emitted,
						&sub, matched, 0, emit)
				}
			}
		}

		if !recursive {
			if err := ctx.Err(); err != nil {
				return factCount, 1, err
			}
			existing.Merge(emitted)
			latStore.flushToExistingAndDelta(existing, delta)
			return factCount, 1, nil
		}

		if len(emitted.Index) == 0 && !latStore.hasDirty() {
			break
		}
	}

	// The loop only leaves emitted or latStore dirty when it ran out of
	// iterations, which means the results are incomplete, not converged.
	if len(emitted.Index) != 0 || latStore.hasDirty() {
		return factCount, iterations + 1, MaxIterationsError{Limit: maxIter}
	}

	existing.Merge(emitted)
	iterations++
	return factCount, iterations, nil
}

// registerAtomVars ensures all variables in an atom have indices in varMap.
func registerAtomVars(a syntax.Atom, varMap map[string]int8) {
	for _, t := range a.Terms {
		if v, ok := t.(datalog.Variable); ok {
			name := string(v)
			if _, exists := varMap[name]; !exists {
				varMap[name] = interned.NextVarIdx(varMap)
			}
		}
	}
}

// registerExprVars ensures all variables in an expression have indices in varMap.
func registerExprVars(expr syntax.Expr, varMap map[string]int8) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case syntax.TermExpr:
		if v, ok := e.Term.(datalog.Variable); ok {
			name := string(v)
			if _, exists := varMap[name]; !exists {
				varMap[name] = interned.NextVarIdx(varMap)
			}
		}
	case syntax.BinExpr:
		registerExprVars(e.Left, varMap)
		registerExprVars(e.Right, varMap)
	}
}

// varSubToInternedSub converts a VarSub to an InternedSub for use at
// constraint/builtin boundaries.
func varSubToInternedSub(vs *interned.VarSub, names []string) interned.InternedSub {
	s := make(interned.InternedSub, 0, len(names))
	for i, name := range names {
		if vs.Mask>>uint(i)&1 != 0 {
			s = append(s, interned.InternedSubEntry{Name: name, Value: vs.Vals[i]})
		}
	}
	return s
}

// evalBindMulti evaluates a multi-result builtin item. For each yielded
// output tuple it binds (or compare-checks) the output positions and calls
// next; the substitution mask is restored between tuples and on return.
func (ev *evaluator) evalBindMulti(item bodyItem, sub *interned.VarSub, next func()) {
	mb, ok := ev.multiBuiltins[item.atom.Pred]
	if !ok {
		return
	}
	nOut := item.multiOut
	nIn := item.ca.Arity - nOut
	if nIn < 0 {
		return
	}
	inputs := make([]datalog.Constant, nIn)
	for i := range nIn {
		id, ok := resolveCompiledTermID(item.ca.Terms[i], sub)
		if !ok {
			return
		}
		inputs[i] = ev.dict.ResolveConstant(id)
	}
	outTerms := item.ca.Terms[nIn:]
	savedMask := sub.Mask
	for outputs := range mb.fn(inputs) {
		// A MultiBuiltinFunc can stream an unbounded number of tuples with no
		// join scan of its own to sample ctx from (see countStep's doc); this
		// is the only place that yield loop's cancellation is checked.
		ev.countStep()
		if len(outputs) != nOut {
			continue
		}
		matched := true
		for j, t := range outTerms {
			valID, err := ev.dict.InternUser(outputs[j])
			if err != nil {
				panic(builtinValueError{pred: item.atom.Pred, err: err})
			}
			if t.VarIdx == interned.WildcardVarIdx {
				continue
			}
			if t.VarIdx < 0 {
				// Constant output position acts as a filter.
				if t.ConstID != valID {
					matched = false
					break
				}
				continue
			}
			if sub.Mask>>uint(t.VarIdx)&1 != 0 {
				// Already-bound output gets equality semantics.
				if sub.Vals[t.VarIdx] != valID {
					matched = false
					break
				}
			} else {
				sub.Set(int(t.VarIdx), valID)
			}
		}
		if matched {
			next()
		}
		sub.Mask = savedMask
	}
	sub.Mask = savedMask
}

// evalBodyRecursiveV evaluates a rule body using nested-loop join.
func (ev *evaluator) evalBodyRecursiveV(
	body []bodyItem,
	negativeBody []interned.CompiledAtom,
	varNames []string,
	deltaJoinIdx int,
	delta interned.InternedFactSet,
	existing interned.InternedFactSet,
	emitted interned.InternedFactSet,
	sub *interned.VarSub,
	matched []interned.InternedFact,
	bodyIdx int,
	emit func(*interned.VarSub),
) {
	if bodyIdx == len(body) {
		for _, neg := range negativeBody {
			if ev.matchesAnyV(neg, sub, existing, emitted) {
				return
			}
		}
		emit(sub)
		return
	}

	item := body[bodyIdx]
	switch item.kind {
	case bodyItemCompare:
		ok := checkConstraintV(item.atom.Pred, item.ca.Terms, sub, ev.dict)
		if item.atom.Negated {
			ok = !ok
		}
		if ok {
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
		}

	case bodyItemIs:
		var valID uint64
		var ok bool
		if item.cExpr != nil {
			valID, ok = evalExprIDV(item.cExpr, sub, ev.dict)
		} else {
			isub := varSubToInternedSub(sub, varNames)
			valID, ok = evalExpr(item.atom.Expr, isub, ev.dict)
		}
		if !ok {
			return
		}
		idx := item.outVarIdx
		if idx == interned.WildcardVarIdx {
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			return
		}
		if idx < 0 {
			return
		}
		if sub.Mask>>uint(idx)&1 != 0 {
			if sub.Vals[idx] == valID {
				ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			}
		} else {
			sub.Set(int(idx), valID)
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			sub.Clear(int(idx))
		}

	case bodyItemBind:
		valID, ok := evalBindBuiltinV(item, sub, ev.dict, ev.builtins)
		if !ok {
			return
		}
		idx := item.outVarIdx
		if idx == interned.WildcardVarIdx {
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			return
		}
		if idx < 0 {
			// Constant output position acts as a filter.
			if last := item.ca.Terms[item.ca.Arity-1]; last.VarIdx == interned.ConstVarIdx && last.ConstID == valID {
				ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			}
			return
		}
		if sub.Mask>>uint(idx)&1 != 0 {
			if sub.Vals[idx] == valID {
				ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			}
		} else {
			sub.Set(int(idx), valID)
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
			sub.Clear(int(idx))
		}

	case bodyItemBindMulti:
		ev.evalBindMulti(item, sub, func() {
			ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
		})

	case bodyItemJoin:
		ca := item.ca
		if item.joinIdx == deltaJoinIdx {
			if interned.AllTermsBoundV(ca, sub) {
				fact, ok := interned.GroundV(ca, sub)
				if ok {
					fk := interned.InternedFactHash(fact)
					if _, exists := delta.Index[fk]; exists {
						if matched != nil {
							matched[item.joinIdx] = fact
						}
						ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					}
				}
				return
			}
			dbs := interned.BoundArgsV(ca, sub)
			savedMask := sub.Mask
			deltaFacts := delta.Get(ca.Pred, ca.Arity)
			for i := range deltaFacts {
				ev.countStep()
				fact := &deltaFacts[i]
				if !interned.MatchesBound(&dbs, fact) {
					continue
				}
				if interned.UnifyV(ca, fact, sub) {
					if matched != nil {
						matched[item.joinIdx] = *fact
					}
					ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					sub.Mask = savedMask
				}
			}
		} else {
			if interned.AllTermsBoundV(ca, sub) {
				fact, ok := interned.GroundV(ca, sub)
				if ok {
					fk := interned.InternedFactHash(fact)
					if _, exists := existing.Index[fk]; exists {
						if matched != nil {
							matched[item.joinIdx] = fact
						}
						ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					} else if _, exists := emitted.Index[fk]; exists {
						if matched != nil {
							matched[item.joinIdx] = fact
						}
						ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					}
				}
				return
			}
			bs := interned.BoundArgsV(ca, sub)
			savedMask := sub.Mask
			existScan := existing.Scan(ca.Pred, ca.Arity, &bs)
			for i := range existScan.Len() {
				ev.countStep()
				fact := existScan.Fact(i)
				if !interned.MatchesBound(&bs, fact) {
					continue
				}
				if interned.UnifyV(ca, fact, sub) {
					if matched != nil {
						matched[item.joinIdx] = *fact
					}
					ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					sub.Mask = savedMask
				}
			}
			emitScan := emitted.Scan(ca.Pred, ca.Arity, &bs)
			for i := range emitScan.Len() {
				ev.countStep()
				fact := emitScan.Fact(i)
				if !interned.MatchesBound(&bs, fact) {
					continue
				}
				if interned.UnifyV(ca, fact, sub) {
					if matched != nil {
						matched[item.joinIdx] = *fact
					}
					ev.evalBodyRecursiveV(body, negativeBody, varNames, deltaJoinIdx, delta, existing, emitted, sub, matched, bodyIdx+1, emit)
					sub.Mask = savedMask
				}
			}
		}

	}
}

// matchesAnyV checks if a compiled (negated) atom matches any fact using VarSub.
// The VarSub is not modified on return (mask is saved/restored).
func (ev *evaluator) matchesAnyV(ca interned.CompiledAtom, sub *interned.VarSub, existing interned.InternedFactSet, emitted interned.InternedFactSet) bool {
	if interned.AllTermsBoundV(ca, sub) {
		fact, ok := interned.GroundV(ca, sub)
		if !ok {
			return false
		}
		fk := interned.InternedFactHash(fact)
		if _, exists := existing.Index[fk]; exists {
			return true
		}
		if _, exists := emitted.Index[fk]; exists {
			return true
		}
		return false
	}
	bs := interned.BoundArgsV(ca, sub)
	savedMask := sub.Mask
	existScan := existing.Scan(ca.Pred, ca.Arity, &bs)
	for i := range existScan.Len() {
		ev.countStep()
		fact := existScan.Fact(i)
		if !interned.MatchesBound(&bs, fact) {
			continue
		}
		if interned.UnifyV(ca, fact, sub) {
			sub.Mask = savedMask
			return true
		}
	}
	emitScan := emitted.Scan(ca.Pred, ca.Arity, &bs)
	for i := range emitScan.Len() {
		ev.countStep()
		fact := emitScan.Fact(i)
		if !interned.MatchesBound(&bs, fact) {
			continue
		}
		if interned.UnifyV(ca, fact, sub) {
			sub.Mask = savedMask
			return true
		}
	}
	return false
}

// reorderBody reorders rule body items for better join selectivity.
// Joins with more bound arguments (constants + already-bound variables)
// are placed first. Constraints and is-atoms are placed as soon as their
// input variables become bound.
//
// forceFirstJoinIdx, when >= 0, seeds the order with the join atom whose
// joinIdx matches it -- standard semi-naive evaluation: the delta-designated
// atom for a given round (see evalRules) only ever holds this round's new
// facts, so scanning it first both bounds its variables for every other atom
// (letting them use InternedFactSet.Scan's column index instead of an
// unindexed full-relation scan) and keeps the outer loop sized to the delta
// rather than to the whole relation. Everything else falls out of the same
// greedy phase-1/phase-2 loop used for the -1 (no forced atom) case, so the
// result is still a safe order: forcing a join first only ever adds bound
// variables before the loop starts, it never lets a constraint/is/bind atom
// run ahead of the positive join that binds its inputs.
func reorderBody(body []bodyItem, forceFirstJoinIdx int) []bodyItem {
	if len(body) <= 1 {
		return body
	}

	n := len(body)
	placed := make([]bool, n)
	result := make([]bodyItem, 0, n)
	boundVars := uint16(0)

	if forceFirstJoinIdx >= 0 {
		for i := range n {
			if body[i].kind == bodyItemJoin && body[i].joinIdx == forceFirstJoinIdx {
				placed[i] = true
				result = append(result, body[i])
				for _, t := range body[i].ca.Terms {
					if t.VarIdx >= 0 {
						boundVars |= 1 << uint(t.VarIdx)
					}
				}
				break
			}
		}
	}

	for len(result) < n {
		// Phase 1: place any ready constraints/is/bind atoms.
		progress := true
		for progress {
			progress = false
			for i := range n {
				if placed[i] {
					continue
				}
				item := body[i]
				switch item.kind {
				case bodyItemCompare:
					if bodyItemVarsBound(item, boundVars) {
						placed[i] = true
						result = append(result, item)
						progress = true
					}
				case bodyItemIs:
					if exprVarsBound(item.cExpr, boundVars) {
						placed[i] = true
						result = append(result, item)
						if item.outVarIdx >= 0 {
							boundVars |= 1 << uint(item.outVarIdx)
						}
						progress = true
					}
				case bodyItemBind:
					if bodyItemInputVarsBound(item, boundVars) {
						placed[i] = true
						result = append(result, item)
						if item.outVarIdx >= 0 {
							boundVars |= 1 << uint(item.outVarIdx)
						}
						progress = true
					}
				case bodyItemBindMulti:
					if multiInputVarsBound(item, boundVars) {
						placed[i] = true
						result = append(result, item)
						for _, t := range item.ca.Terms[item.ca.Arity-item.multiOut:] {
							if t.VarIdx >= 0 {
								boundVars |= 1 << uint(t.VarIdx)
							}
						}
						progress = true
					}
				}
			}
		}

		// Phase 2: pick the best-scoring unplaced join.
		bestIdx := -1
		bestScore := -1.0
		for i := range n {
			if placed[i] || body[i].kind != bodyItemJoin {
				continue
			}
			score := joinSelectivityScore(body[i].ca, boundVars)
			if score > bestScore {
				bestScore = score
				bestIdx = i
			}
		}
		if bestIdx >= 0 {
			placed[bestIdx] = true
			item := body[bestIdx]
			result = append(result, item)
			for _, t := range item.ca.Terms {
				if t.VarIdx >= 0 {
					boundVars |= 1 << uint(t.VarIdx)
				}
			}
		} else {
			// Place any remaining items (shouldn't happen for safe rules).
			for i := range n {
				if !placed[i] {
					placed[i] = true
					result = append(result, body[i])
				}
			}
		}
	}

	return result
}

// joinSelectivityScore estimates how selective a join is given currently bound variables.
// Higher score = more selective = should be evaluated earlier.
func joinSelectivityScore(ca interned.CompiledAtom, boundVars uint16) float64 {
	if ca.Arity == 0 {
		return 1.0
	}
	boundCount := 0
	for i := range ca.Arity {
		t := ca.Terms[i]
		if t.VarIdx == interned.ConstVarIdx {
			boundCount++ // constant
		} else if t.VarIdx >= 0 && boundVars>>uint(t.VarIdx)&1 != 0 {
			boundCount++ // already-bound variable
		}
	}
	return float64(boundCount) / float64(ca.Arity)
}

// bodyItemVarsBound checks if all variable terms in the item's compiled atom are bound.
func bodyItemVarsBound(item bodyItem, boundVars uint16) bool {
	for i := range item.ca.Arity {
		t := item.ca.Terms[i]
		if t.VarIdx >= 0 && boundVars>>uint(t.VarIdx)&1 == 0 {
			return false
		}
	}
	return true
}

// multiInputVarsBound checks if all input variables (all except the last
// multiOut output positions) of a multi-result builtin are bound.
func multiInputVarsBound(item bodyItem, boundVars uint16) bool {
	nIn := item.ca.Arity - item.multiOut
	for i := range nIn {
		t := item.ca.Terms[i]
		if t.VarIdx >= 0 && boundVars>>uint(t.VarIdx)&1 == 0 {
			return false
		}
	}
	return true
}

// bodyItemInputVarsBound checks if all input variables (all except the last/output) are bound.
func bodyItemInputVarsBound(item bodyItem, boundVars uint16) bool {
	if item.ca.Arity <= 1 {
		return true
	}
	for i := range item.ca.Arity - 1 {
		t := item.ca.Terms[i]
		if t.VarIdx >= 0 && boundVars>>uint(t.VarIdx)&1 == 0 {
			return false
		}
	}
	return true
}

// exprVarsBound checks if all variables in a compiled expression are bound.
func exprVarsBound(expr compiledExpr, boundVars uint16) bool {
	if expr == nil {
		return true
	}
	switch e := expr.(type) {
	case compiledTermExpr:
		if e.term.VarIdx >= 0 {
			return boundVars>>uint(e.term.VarIdx)&1 != 0
		}
		return true
	case compiledBinExpr:
		return exprVarsBound(e.left, boundVars) && exprVarsBound(e.right, boundVars)
	}
	return true
}

// queryInternedFacts evaluates a query/aggregate-rule body against a single
// static fact set, returning results as InternedSub for compatibility with
// aggregate grouping. It shares its atom classification (compileBody), body
// reordering (reorderBody), and join/negation evaluation (evalBodyRecursiveV)
// with the plain-rule pipeline in evalRules, so aggregate bodies get the same
// selectivity-driven ordering and the same deferred (order-independent)
// negation semantics as plain rules -- negation checked at the end of the
// body against fully-known facts, not at its lexical position.
//
// memFacts is treated as a single static "existing" fact set with an empty
// delta: aggregate bodies are evaluated once per stratum against the
// fully-converged lower strata (stratify.go requires every predicate an
// aggregate body touches, including transitively via the aggregated
// predicate, to sit in a strictly lower stratum), so there is no
// semi-naive delta to track here -- deltaJoinIdx is always -1 and every join
// scans memFacts directly, mirroring how evalRules itself falls back to a
// full existing/emitted scan on iteration 0.
//
// Cancellation rides the evaluator's shared countStep sampling, which covers
// every shape a body can take: the join scans in evalBodyRecursiveV, the
// yield callback in evalBindMulti (a MultiBuiltinFunc can stream unboundedly
// with no join scan of its own), and matchesAnyV's negation scans (see
// evaluator.ctx). So a large unconstrained join -- e.g. an aggregate body
// that is itself a multi-way cross product, or one dominated by an
// unbounded multi-result builtin -- aborts promptly whether or not it is
// producing solutions.
func (ev *evaluator) queryInternedFacts(ctx context.Context, body []syntax.Atom, memFacts interned.InternedFactSet) (_ []interned.InternedSub, err error) {
	defer recoverEvalError(ctx, &err)

	wildcards := wildcardVarSet(countVarOccurrences(nil, nil, body), false)
	items, negativeBody, _, varNames, err := ev.compileQueryBodyWithWildcards(body, wildcards)
	if err != nil {
		return nil, err
	}

	noDelta := interned.InternedFactSet{}
	noEmitted := interned.InternedFactSet{}

	var results []interned.InternedSub
	var sub interned.VarSub
	ev.evalBodyRecursiveV(items, negativeBody, varNames, -1, noDelta, memFacts, noEmitted, &sub, nil, 0, func(vs *interned.VarSub) {
		results = append(results, varSubToInternedSub(vs, varNames))
	})
	return results, nil
}

// compileQueryBodyWithWildcards compiles and reorders a query/aggregate-rule body,
// shared by queryInternedFacts and evalAggregates (which runs
// evalBodyRecursiveV directly, streaming solutions into aggregate groups
// instead of collecting them into a slice first -- see evalAggregates) so
// both agree on atom classification and join order.
func (ev *evaluator) compileQueryBodyWithWildcards(body []syntax.Atom, wildcards map[string]bool) (items []bodyItem, negativeBody []interned.CompiledAtom, joinCount int, varNames []string, err error) {
	items, negativeBody, joinCount, varMap, err := compileBodyWithWildcards(body, ev.dict, ev.builtins, ev.multiBuiltins, wildcards)
	if err != nil {
		return nil, nil, 0, nil, err
	}
	items = reorderBody(items, -1)
	return items, negativeBody, joinCount, buildVarNames(varMap), nil
}
