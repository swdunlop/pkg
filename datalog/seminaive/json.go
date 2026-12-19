package seminaive

import (
	"iter"
	"strings"

	"swdunlop.dev/pkg/datalog"
)

// registerDefaultBuiltins installs the always-present binding builtins: the
// composite destructuring builtins (which destructuring patterns desugar to)
// and @lower for case-insensitive normalization (e.g. Windows paths and
// registry values). All of them only produce subterms or idempotent,
// size-bounded derivatives of their inputs, preserving Datalog's
// finite-universe termination guarantee.
func registerDefaultBuiltins(e *Engine) {
	WithBuiltin("@json_get", jsonGet)(e)
	WithBuiltin("@json_len", jsonLen)(e)
	WithBuiltin("@json_type", jsonType)(e)
	WithBuiltin("@json_slice", jsonSlice)(e)
	WithMultiBuiltin("@json_each", 1, jsonEach)(e)
	WithMultiBuiltin("@json_items", 2, jsonItems)(e)
	WithBuiltin("@lower", stringLower)(e)
	WithBuiltin("@strip_prefix", stringStripPrefix)(e)
	WithBuiltin("@strip_suffix", stringStripSuffix)(e)
	WithBuiltin("@concat", stringConcat)(e)
}

// builtinBuiltinArity is the authoritative expected total-arity table
// (inputs + output(s)) for the always-registered JSON destructuring
// builtins, each of which hardcodes its own `len(inputs) != N` runtime
// check (see jsonGet et al.) that a wrong-arity call silently fails --
// e.g. @json_get(X, V) with one input instead of two just returns (nil,
// false) forever, indistinguishable from "key not found". Driven by
// checkBodyBuiltins (engine.go) so a wrong-arity call to one of these
// fixed-shape builtins fails at Compile instead of compiling clean and
// never firing. Keyed by the atom's full arity (arg count in rule text,
// matching len(a.Terms)), the same unit constraintBuiltinArity and
// checkRuleArity use -- not the BuiltinFunc's inputs-only count -- so one
// table entry works for both single-output builtins (registered via
// WithBuiltin, whose atom arity is len(inputs)+1) and multi-output builtins
// (registered via WithMultiBuiltin, whose atom arity is len(inputs)+outputs).
//
// User-registered builtins (WithBuiltin/WithMultiBuiltin outside this file)
// have no declared arity anywhere in the Option API -- only multiBuiltin.outputs
// is known, never the input count -- so they cannot be arity-checked at
// compile time by this table; checkBodyBuiltins only validates the names
// this package itself defines.
var builtinBuiltinArity = map[string]int{
	"@json_get":     3, // Obj/Arr, Key/Idx, V
	"@json_len":     2, // ArrOrObj, N
	"@json_type":    2, // V, T
	"@json_slice":   3, // Arr, From, T
	"@json_each":    2, // Arr, Elem
	"@json_items":   3, // Obj, K, V
	"@lower":        2, // Str, Lower
	"@strip_prefix": 3, // Str, Prefix, Rest
	"@strip_suffix": 3, // Str, Suffix, Rest
	"@concat":       3, // A, B, Out
}

// nonRecursiveBuiltins names always-registered binding builtins that can
// construct strictly larger terms (e.g. @concat) and therefore cannot appear
// inside a recursive stratum without risking non-termination.
var nonRecursiveBuiltins = map[string]bool{
	"@concat": true,
}

// stringLower implements @lower(Str, Lower), binding Lower to strings.ToLower(Str).
// Fails on non-string input.
func stringLower(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 1 {
		return nil, false
	}
	s, ok := inputs[0].(datalog.String)
	if !ok {
		return nil, false
	}
	return datalog.String(strings.ToLower(string(s))), true
}

// stringStripPrefix implements @strip_prefix(Str, Prefix, Rest).
// Succeeds when Str begins with Prefix, binding Rest to the remainder.
// Strictly non-growing, preserving finite-universe termination even in recursion.
func stringStripPrefix(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	s, sOk := inputs[0].(datalog.String)
	p, pOk := inputs[1].(datalog.String)
	if !sOk || !pOk {
		return nil, false
	}
	rest, found := strings.CutPrefix(string(s), string(p))
	if !found {
		return nil, false
	}
	return datalog.String(rest), true
}

// stringStripSuffix implements @strip_suffix(Str, Suffix, Rest).
// Succeeds when Str ends with Suffix, binding Rest to the remainder.
// Strictly non-growing, preserving finite-universe termination even in recursion.
func stringStripSuffix(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	s, sOk := inputs[0].(datalog.String)
	suf, sufOk := inputs[1].(datalog.String)
	if !sOk || !sufOk {
		return nil, false
	}
	rest, found := strings.CutSuffix(string(s), string(suf))
	if !found {
		return nil, false
	}
	return datalog.String(rest), true
}

// stringConcat implements @concat(A, B, Out), binding Out to A + B.
// Restricted to non-recursive strata at compile time to preserve termination.
func stringConcat(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	a, aOk := inputs[0].(datalog.String)
	b, bOk := inputs[1].(datalog.String)
	if !aOk || !bOk {
		return nil, false
	}
	return datalog.String(string(a) + string(b)), true
}

// jsonGet implements @json_get(Obj, Key, V) / @json_get(Arr, Idx, V).
// Fails on missing key, out-of-range index, or non-composite input.
func jsonGet(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	c, ok := inputs[0].(*datalog.Composite)
	if !ok {
		return nil, false
	}
	switch c.Kind() {
	case "object":
		key, ok := inputs[1].(datalog.String)
		if !ok {
			return nil, false
		}
		return c.Get(string(key))
	case "array":
		idx, ok := inputs[1].(datalog.Integer)
		if !ok || idx < 0 || idx >= datalog.Integer(c.Len()) {
			return nil, false
		}
		return c.Index(int(idx))
	}
	return nil, false
}

// jsonLen implements @json_len(ArrOrObj, N).
func jsonLen(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 1 {
		return nil, false
	}
	c, ok := inputs[0].(*datalog.Composite)
	if !ok || c.Kind() == "" {
		return nil, false
	}
	return datalog.Integer(c.Len()), true
}

// jsonType implements @json_type(V, T), classifying any constant as
// "object", "array", "string", "integer", "uint", "float", "bool", "null", or "id".
func jsonType(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 1 {
		return nil, false
	}
	switch v := inputs[0].(type) {
	case *datalog.Composite:
		if k := v.Kind(); k != "" {
			return datalog.String(k), true
		}
		return nil, false
	case datalog.String:
		return datalog.String("string"), true
	case datalog.Integer:
		return datalog.String("integer"), true
	case datalog.Uint:
		return datalog.String("uint"), true
	case datalog.Float:
		return datalog.String("float"), true
	case datalog.Bool:
		return datalog.String("bool"), true
	case datalog.Null:
		return datalog.String("null"), true
	case datalog.ID:
		return datalog.String("id"), true
	}
	return nil, false
}

// jsonSlice implements @json_slice(Arr, From, T): the suffix of Arr starting
// at index From. Slices strictly shrink, so list-tail recursion terminates.
func jsonSlice(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	c, ok := inputs[0].(*datalog.Composite)
	if !ok {
		return nil, false
	}
	from, ok := inputs[1].(datalog.Integer)
	if !ok || from < 0 || from > datalog.Integer(c.Len()) {
		return nil, false
	}
	return c.Slice(int(from))
}

// jsonEach implements @json_each(Arr, Elem), yielding each array element.
func jsonEach(inputs []datalog.Constant) iter.Seq[[]datalog.Constant] {
	return func(yield func([]datalog.Constant) bool) {
		if len(inputs) != 1 {
			return
		}
		c, ok := inputs[0].(*datalog.Composite)
		if !ok {
			return
		}
		for elem := range c.Each() {
			if !yield([]datalog.Constant{elem}) {
				return
			}
		}
	}
}

// jsonItems implements @json_items(Obj, K, V), yielding each key/value pair
// in sorted key order.
func jsonItems(inputs []datalog.Constant) iter.Seq[[]datalog.Constant] {
	return func(yield func([]datalog.Constant) bool) {
		if len(inputs) != 1 {
			return
		}
		c, ok := inputs[0].(*datalog.Composite)
		if !ok {
			return
		}
		for k, v := range c.Items() {
			if !yield([]datalog.Constant{datalog.String(k), v}) {
				return
			}
		}
	}
}
