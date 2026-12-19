package datalog

import (
	"fmt"
	"iter"
	"sort"
	"strconv"
)

type Float float64

func (val Float) isaConstant()   {}
func (val Float) isaTerm()       {}
func (val Float) String() string { return strconv.FormatFloat(float64(val), 'g', -1, 64) }

type Integer int64

func (val Integer) isaConstant()   {}
func (val Integer) isaTerm()       {}
func (val Integer) String() string { return strconv.FormatInt(int64(val), 10) }

// Uint is an unsigned 64-bit integer constant, supporting forensic and system
// values (such as inodes, addresses, or counters) that exceed math.MaxInt64.
type Uint uint64

func (val Uint) isaConstant()   {}
func (val Uint) isaTerm()       {}
func (val Uint) String() string { return strconv.FormatUint(uint64(val), 10) }

type String string

func (val String) isaConstant()   {}
func (val String) isaTerm()       {}
func (val String) String() string { return fmt.Sprintf(`%q`, string(val)) }

// ID is a synthetic unique identifier generated during JSONL loading.
// IDs serve as join keys between facts derived from the same input record.
type ID uint64

func (val ID) isaConstant()   {}
func (val ID) isaTerm()       {}
func (val ID) String() string { return "#" + strconv.FormatUint(uint64(val), 10) }

// Bool is a boolean constant. It exists so JSON true/false extracted from a
// [Composite] have a scalar representation distinct from the strings "true"
// and "false".
type Bool bool

func (val Bool) isaConstant() {}
func (val Bool) isaTerm()     {}
func (val Bool) String() string {
	if val {
		return "true"
	}
	return "false"
}

// Null is the JSON null constant. It exists so JSON null extracted from a
// [Composite] has a scalar representation distinct from any string.
type Null struct{}

func (Null) isaConstant()   {}
func (Null) isaTerm()       {}
func (Null) String() string { return "null" }

// MarshalJSON encodes Null as the JSON literal null.
func (Null) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

// Composite is a JSON object or array value, treated as an atomic constant.
// Equality is structural, established at interning time via a canonical
// encoding (sorted object keys, normalized numbers). The engine never looks
// inside a composite; it only compares interned IDs.
//
// Composite is always used by pointer. The struct must never be compared
// with ==; cross-instance equality is a.Canonical() == b.Canonical(), and
// inside the engine it is dictionary ID equality.
//
// Callers must not mutate the value returned by [Composite.Value]: the
// decoded form is shared by every holder of the composite.
type Composite struct {
	canon   string // canonical JSON encoding (sorted keys, normalized numbers)
	decoded any    // map[string]any | []any, normalized
}

func (c *Composite) isaConstant() {}
func (c *Composite) isaTerm()     {}

// Value returns the decoded form of the composite: a map[string]any or []any
// whose nested numbers are normalized (int64/uint64 when exact, float64 otherwise).
// Returns nil for a nil or zero-value Composite.
// Callers must not mutate the result.
func (c *Composite) Value() any {
	if c == nil {
		return nil
	}
	return c.decoded
}

// Canonical returns the canonical JSON encoding of the composite. Two
// composites are structurally equal exactly when their canonical forms
// are equal. Returns "" for a nil or zero-value Composite.
func (c *Composite) Canonical() string {
	if c == nil {
		return ""
	}
	return c.canon
}

// String returns the canonical JSON encoding, for term printing.
func (c *Composite) String() string {
	if c == nil || c.canon == "" {
		return "null"
	}
	return c.canon
}

// MarshalJSON emits the canonical JSON encoding (or null for a nil/zero Composite).
func (c *Composite) MarshalJSON() ([]byte, error) {
	if c == nil || c.canon == "" {
		return []byte("null"), nil
	}
	return []byte(c.canon), nil
}

// UnmarshalJSON parses JSON object or array text into c using [ParseComposite].
func (c *Composite) UnmarshalJSON(data []byte) error {
	if c == nil {
		return fmt.Errorf("datalog: UnmarshalJSON on nil *Composite")
	}
	parsed, err := ParseComposite(data)
	if err != nil {
		return err
	}
	*c = *parsed
	return nil
}

// Kind returns "object" for a JSON object composite, "array" for a JSON array
// composite, or "" for a nil or zero-value Composite.
func (c *Composite) Kind() string {
	if c == nil {
		return ""
	}
	switch c.decoded.(type) {
	case map[string]any:
		return "object"
	case []any:
		return "array"
	default:
		return ""
	}
}

// Len returns the number of entries in an object or elements in an array,
// or 0 for a nil or zero-value Composite.
func (c *Composite) Len() int {
	if c == nil {
		return 0
	}
	switch v := c.decoded.(type) {
	case map[string]any:
		return len(v)
	case []any:
		return len(v)
	default:
		return 0
	}
}

// Get looks up key in a JSON object composite and returns its value as a
// [Constant]. Returns (nil, false) if c is nil, not an object, or lacks key.
func (c *Composite) Get(key string) (Constant, bool) {
	if c == nil {
		return nil, false
	}
	obj, ok := c.decoded.(map[string]any)
	if !ok {
		return nil, false
	}
	v, present := obj[key]
	if !present {
		return nil, false
	}
	return normalizedToConstant(v)
}

// Index returns the i-th element of a JSON array composite as a [Constant].
// Returns (nil, false) if c is nil, not an array, or i is out of bounds.
func (c *Composite) Index(i int) (Constant, bool) {
	if c == nil {
		return nil, false
	}
	arr, ok := c.decoded.([]any)
	if !ok || i < 0 || i >= len(arr) {
		return nil, false
	}
	return normalizedToConstant(arr[i])
}

// Slice returns the suffix arr[from:] of a JSON array composite as a new
// [*Composite]. Returns (nil, false) if c is nil, not an array, or from is
// outside [0, len(arr)].
func (c *Composite) Slice(from int) (*Composite, bool) {
	if c == nil {
		return nil, false
	}
	arr, ok := c.decoded.([]any)
	if !ok || from < 0 || from > len(arr) {
		return nil, false
	}
	return newCompositeTrusted(arr[from:]), true
}

// Each iterates over the elements of a JSON array composite as [Constant]
// values. Yields nothing if c is nil or not an array.
func (c *Composite) Each() iter.Seq[Constant] {
	return func(yield func(Constant) bool) {
		if c == nil {
			return
		}
		arr, ok := c.decoded.([]any)
		if !ok {
			return
		}
		for _, elem := range arr {
			v, ok := normalizedToConstant(elem)
			if !ok {
				continue
			}
			if !yield(v) {
				return
			}
		}
	}
}

// Items iterates over the key/value pairs of a JSON object composite in sorted
// key order. Yields nothing if c is nil or not an object.
func (c *Composite) Items() iter.Seq2[string, Constant] {
	return func(yield func(string, Constant) bool) {
		if c == nil {
			return
		}
		obj, ok := c.decoded.(map[string]any)
		if !ok {
			return
		}
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v, ok := normalizedToConstant(obj[k])
			if !ok {
				continue
			}
			if !yield(k, v) {
				return
			}
		}
	}
}

type Variable string

func (ref Variable) isaTerm()       {}
func (ref Variable) String() string { return string(ref) }

// Constant is a ground term (non-variable). This interface is sealed;
// the only implementations are [String], [Integer], [Uint], [Float], [ID],
// [Bool], [Null], and [*Composite].
type Constant interface {
	Term
	isaConstant()
}

// Term represents a value in a Datalog atom — either a [Constant] or a [Variable].
// This interface is sealed; the only implementations are [String], [Integer],
// [Uint], [Float], [ID], [Bool], [Null], [*Composite], and [Variable].
type Term interface {
	isaTerm()
	String() string // returns a string representation of the term.
}
