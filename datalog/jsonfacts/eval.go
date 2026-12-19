package jsonfacts

import (
	"github.com/expr-lang/expr"
	"swdunlop.dev/pkg/datalog"
)

// EvalExpr compiles and runs one expr program against a single decoded
// JSONL record, with the same environment ({"value": record}) and builtins
// (fresh_id, assert, match_contains/starts_with/ends_with/regex) an
// imperative mapping expr gets at load time. Asserted facts are normalized
// identically to LoadFS and returned as [datalog.Fact] values instead of being
// loaded anywhere. The fresh_id counter starts at zero on every call, so output
// is deterministic for a given (src, record) pair.
func EvalExpr(src string, record any) (result any, asserted []datalog.Fact, err error) {
	env := map[string]any{"value": record}
	counter := &idCounter{}
	prog, err := compileImperative(src, env, counter, func(pred string, args []any) {
		terms := make([]datalog.Constant, len(args))
		for i, a := range args {
			terms[i] = normalizeToConstant(a)
		}
		asserted = append(asserted, datalog.Fact{Name: pred, Terms: terms})
	})
	if err != nil {
		return nil, nil, err
	}
	result, err = expr.Run(prog, env)
	if err != nil {
		return nil, nil, err
	}
	return result, asserted, nil
}
