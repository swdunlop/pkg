package seminaive

import (
	"math/big"
	"time"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
)

// TimeDiff is a BuiltinFunc that computes the difference between two timestamps
// in seconds. Timestamps may be RFC3339 strings or numeric epoch values
// ([datalog.Integer], [datalog.Uint], or [datalog.Float] seconds since Unix epoch).
// The result is a [datalog.Integer] when both inputs are whole seconds and the
// difference is within int64 range, otherwise [datalog.Float].
func TimeDiff(inputs []datalog.Constant) (datalog.Constant, bool) {
	if len(inputs) != 2 {
		return nil, false
	}
	// Exact integer path: avoids float64 precision loss above 2^53 when both
	// operands are exact integer timestamps (Integer, Uint, or whole-second RFC3339).
	if ai, okA := toExactEpochInt(inputs[0]); okA {
		if bi, okB := toExactEpochInt(inputs[1]); okB {
			var diff big.Int
			diff.Sub(ai, bi)
			if diff.IsInt64() {
				return datalog.Integer(diff.Int64()), true
			}
			f, _ := new(big.Float).SetInt(&diff).Float64()
			return datalog.Float(f), true
		}
	}

	a, ok := toEpoch(inputs[0])
	if !ok {
		return nil, false
	}
	b, ok := toEpoch(inputs[1])
	if !ok {
		return nil, false
	}
	diff := a - b
	switch v := interned.NormalizeNumeric(diff).(type) {
	case int64:
		return datalog.Integer(v), true
	case float64:
		return datalog.Float(v), true
	}
	return datalog.Float(diff), true
}

func toExactEpochInt(c datalog.Constant) (*big.Int, bool) {
	switch t := c.(type) {
	case datalog.Integer:
		return big.NewInt(int64(t)), true
	case datalog.Uint:
		return new(big.Int).SetUint64(uint64(t)), true
	case datalog.String:
		parsed, err := time.Parse(time.RFC3339, string(t))
		if err != nil {
			parsed, err = time.Parse(time.RFC3339Nano, string(t))
			if err != nil {
				return nil, false
			}
		}
		if parsed.Nanosecond() != 0 {
			return nil, false
		}
		return big.NewInt(parsed.Unix()), true
	}
	return nil, false
}

// toEpoch converts a constant to a float64 Unix epoch in seconds.
func toEpoch(c datalog.Constant) (float64, bool) {
	switch t := c.(type) {
	case datalog.Integer:
		return float64(t), true
	case datalog.Uint:
		return float64(t), true
	case datalog.Float:
		return float64(t), true
	case datalog.String:
		parsed, err := time.Parse(time.RFC3339, string(t))
		if err != nil {
			parsed, err = time.Parse(time.RFC3339Nano, string(t))
			if err != nil {
				return 0, false
			}
		}
		return float64(parsed.Unix()) + float64(parsed.Nanosecond())/1e9, true
	}
	return 0, false
}
