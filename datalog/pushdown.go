package datalog

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
)

// maxPushdownArity bounds PushdownQuery.Arity during JSON unmarshaling to
// prevent untrusted inputs from triggering huge allocations.
const maxPushdownArity = 1024

// BoundTerm describes a term position constrained to a finite set of candidate
// constant values (semi-join reduction / pushdown).
//
// When a BoundTerm is present in PushdownQuery.Bound with an empty Values slice,
// the anchor relation contained zero matching keys, meaning no rows can satisfy
// the query.
type BoundTerm struct {
	Position int        `json:"position"`
	Values   []Constant `json:"values"`
}

// UnmarshalJSON decodes a JSON-encoded BoundTerm, turning each constant element
// into its typed [Constant] via [ParseJSON] and validating Position >= 0.
func (b *BoundTerm) UnmarshalJSON(data []byte) error {
	var raw struct {
		Position int               `json:"position"`
		Values   []json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Position < 0 {
		return fmt.Errorf("bound term: negative position %d", raw.Position)
	}
	var vals []Constant
	if raw.Values != nil {
		vals = make([]Constant, len(raw.Values))
		for i, elem := range raw.Values {
			c, err := ParseJSON(elem)
			if err != nil {
				return fmt.Errorf("bound term position %d value %d: %w", raw.Position, i, err)
			}
			vals[i] = c
		}
	}
	b.Position = raw.Position
	b.Values = vals
	return nil
}

// BoundTupleSet constrains multiple term positions simultaneously to a finite
// set of exact constant tuples drawn from a join anchor (preserving cross-column
// correlation — for example, composite (PK, SK) keys for DynamoDB BatchGetItem
// without exploding into a Cartesian product of independent BoundTerm lists).
//
// Each tuple in Tuples has length len(Positions) and aligns positionally with
// Positions. When a BoundTupleSet is present with an empty Tuples slice, no row
// can satisfy the query.
type BoundTupleSet struct {
	Positions []int        `json:"positions"`
	Tuples    [][]Constant `json:"tuples"`
}

// UnmarshalJSON decodes a JSON-encoded BoundTupleSet via [ParseJSON],
// validating non-empty unique non-negative Positions and exact tuple lengths.
func (bt *BoundTupleSet) UnmarshalJSON(data []byte) error {
	var raw struct {
		Positions []int               `json:"positions"`
		Tuples    [][]json.RawMessage `json:"tuples"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw.Positions) == 0 {
		return fmt.Errorf("bound tuple set: positions must be non-empty")
	}
	seenPos := make(map[int]bool, len(raw.Positions))
	for _, pos := range raw.Positions {
		if pos < 0 {
			return fmt.Errorf("bound tuple set: negative position %d", pos)
		}
		if seenPos[pos] {
			return fmt.Errorf("bound tuple set: duplicate position %d", pos)
		}
		seenPos[pos] = true
	}
	var tuples [][]Constant
	if raw.Tuples != nil {
		tuples = make([][]Constant, len(raw.Tuples))
		for i, row := range raw.Tuples {
			if row == nil || len(row) != len(raw.Positions) {
				return fmt.Errorf("bound tuple %d: expected %d values for positions %v, got %d",
					i, len(raw.Positions), raw.Positions, len(row))
			}
			t := make([]Constant, len(row))
			for j, elem := range row {
				c, err := ParseJSON(elem)
				if err != nil {
					return fmt.Errorf("bound tuple %d col %d: %w", i, j, err)
				}
				t[j] = c
			}
			tuples[i] = t
		}
	}
	bt.Positions = raw.Positions
	bt.Tuples = tuples
	return nil
}

// RangeTerm describes an ordered range and/or string-prefix constraint on a
// single term position. On JSON transport, omitted or null min/max values
// decode as nil (unbounded).
type RangeTerm struct {
	Position     int      `json:"position"`
	Min          Constant `json:"min,omitempty"` // nil if unbounded below
	MinInclusive bool     `json:"min_inclusive,omitempty"`
	Max          Constant `json:"max,omitempty"` // nil if unbounded above
	MaxInclusive bool     `json:"max_inclusive,omitempty"`
	Prefix       string   `json:"prefix,omitempty"` // non-empty for @starts_with(X, "prefix")
}

// UnmarshalJSON decodes a JSON-encoded RangeTerm via [ParseJSON] and validates
// Position >= 0.
func (r *RangeTerm) UnmarshalJSON(data []byte) error {
	var raw struct {
		Position     int             `json:"position"`
		Min          json.RawMessage `json:"min,omitempty"`
		MinInclusive bool            `json:"min_inclusive,omitempty"`
		Max          json.RawMessage `json:"max,omitempty"`
		MaxInclusive bool            `json:"max_inclusive,omitempty"`
		Prefix       string          `json:"prefix,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Position < 0 {
		return fmt.Errorf("range term: negative position %d", raw.Position)
	}
	var minC, maxC Constant
	if len(raw.Min) > 0 && string(raw.Min) != "null" {
		c, err := ParseJSON(raw.Min)
		if err != nil {
			return fmt.Errorf("range term position %d min: %w", raw.Position, err)
		}
		minC = c
	}
	if len(raw.Max) > 0 && string(raw.Max) != "null" {
		c, err := ParseJSON(raw.Max)
		if err != nil {
			return fmt.Errorf("range term position %d max: %w", raw.Position, err)
		}
		maxC = c
	}
	r.Position = raw.Position
	r.Min = minC
	r.MinInclusive = raw.MinInclusive
	r.Max = maxC
	r.MaxInclusive = raw.MaxInclusive
	r.Prefix = raw.Prefix
	return nil
}

// PushdownQuery describes constraints and column projections pushed down from
// an evaluator into a [PushdownDatabase] for one (Predicate, Arity) pair.
//
// PushdownQuery marshals and unmarshals cleanly as JSON for HTTP/RPC transport,
// validating arity, projection length, and term positions on unmarshal. Note
// that JSON transport shares [Fact.UnmarshalJSON]'s limitations: [ID] constants
// decode as integers and NaN/±Inf [Float] values are not valid JSON numbers.
type PushdownQuery struct {
	Predicate string `json:"predicate"`
	Arity     int    `json:"arity"`

	// Projected, when non-empty (len == Arity), marks which term positions are
	// observed by the caller. Implementations may skip decoding unprojected
	// columns and return Null{} placeholders in those positions. When nil or
	// empty, all positions must be populated.
	Projected []bool `json:"projected,omitempty"`

	// Bound lists exact candidate value sets per position. Distinct positions
	// are ANDed; Values within a single BoundTerm are ORed.
	Bound []BoundTerm `json:"bound,omitempty"`

	// BoundTuples lists correlated multi-column exact candidate tuple sets from
	// join anchors (e.g. composite (PK, SK) keys). Backends that support
	// multi-column key lookups (such as DynamoDB BatchGetItem) should prefer
	// BoundTuples over taking the Cartesian product of per-column Bound entries.
	// Distinct BoundTupleSets are ANDed with Bound and Ranges.
	BoundTuples []BoundTupleSet `json:"bound_tuples,omitempty"`

	// Ranges lists lower/upper/prefix bounds per position (ANDed together).
	Ranges []RangeTerm `json:"ranges,omitempty"`
}

// UnmarshalJSON decodes and validates a JSON-encoded PushdownQuery.
func (q *PushdownQuery) UnmarshalJSON(data []byte) error {
	type alias PushdownQuery
	var raw alias
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.Arity < 0 || raw.Arity > maxPushdownArity {
		return fmt.Errorf("pushdown query %q: arity %d out of range [0, %d]", raw.Predicate, raw.Arity, maxPushdownArity)
	}
	if len(raw.Projected) > 0 && len(raw.Projected) != raw.Arity {
		return fmt.Errorf("pushdown query %q/%d: projected length %d does not match arity", raw.Predicate, raw.Arity, len(raw.Projected))
	}
	seenBound := make(map[int]bool, len(raw.Bound))
	for _, bt := range raw.Bound {
		if bt.Position < 0 || bt.Position >= raw.Arity {
			return fmt.Errorf("pushdown query %q/%d: bound position %d out of range [0, %d)", raw.Predicate, raw.Arity, bt.Position, raw.Arity)
		}
		if seenBound[bt.Position] {
			return fmt.Errorf("pushdown query %q/%d: duplicate bound position %d", raw.Predicate, raw.Arity, bt.Position)
		}
		seenBound[bt.Position] = true
	}
	for _, bts := range raw.BoundTuples {
		for _, pos := range bts.Positions {
			if pos < 0 || pos >= raw.Arity {
				return fmt.Errorf("pushdown query %q/%d: bound_tuples position %d out of range [0, %d)", raw.Predicate, raw.Arity, pos, raw.Arity)
			}
		}
	}
	for _, rt := range raw.Ranges {
		if rt.Position < 0 || rt.Position >= raw.Arity {
			return fmt.Errorf("pushdown query %q/%d: range position %d out of range [0, %d)", raw.Predicate, raw.Arity, rt.Position, raw.Arity)
		}
	}
	*q = PushdownQuery(raw)
	return nil
}

// PushdownDatabase is an optional interface implemented by lazy or remote
// extensional databases (such as Parquet, DynamoDB, or HTTP-backed tables) that
// support semi-join, composite-key, range, and column-projection pushdown.
//
// Evaluators such as seminaive skip eager full-table loading for inputs
// implementing PushdownDatabase, instead calling QueryPushdown lazily per
// stratum and returning a layered output database (and optional provenance
// recorder) that retains input without taking ownership of closing it. Callers
// must keep the PushdownDatabase open for as long as the output database or its
// provenance may still be queried, and remain responsible for closing it.
type PushdownDatabase interface {
	Database

	// QueryPushdown yields facts matching q paired with any I/O or decode error.
	// If a non-nil error is yielded, iteration terminates and the caller
	// propagates the error.
	QueryPushdown(ctx context.Context, q PushdownQuery) iter.Seq2[[]Constant, error]
}

// AccessPattern describes one supported way to query a predicate.
// RequiredBound lists term positions that must be exact-bound in
// [PushdownQuery.Bound] or [PushdownQuery.BoundTuples]. An empty RequiredBound
// slice means an unconstrained scan is permitted. Lower Cost is preferred when
// multiple patterns are satisfied (e.g. point lookup < partition query < scan).
type AccessPattern struct {
	RequiredBound []int `json:"required_bound,omitempty"`
	Cost          int   `json:"cost,omitempty"`
}

// AccessPatternDatabase is an optional interface implemented by databases
// (such as DynamoDB or parameterized HTTP APIs) whose predicates require
// specific term positions to be bound by constants or join anchors before
// querying.
//
// Return (nil, false) when (pred, arity) is unconstrained (any binding or scan
// is permitted). Return (patterns, true) when (pred, arity) is constrained to
// the listed access patterns; returning an empty slice with ok=true means no
// access pattern is currently permitted (fail fast).
//
// Evaluators use AccessPatterns to:
//   - schedule anchor predicates before key-constrained predicates,
//   - group per-occurrence queries by best satisfied index (e.g. Table PK vs GSI),
//   - probe recursive strata incrementally by delta keys, and
//   - fail fast rather than issuing an unintended full table scan when no
//     access pattern can be satisfied.
type AccessPatternDatabase interface {
	AccessPatterns(pred string, arity int) ([]AccessPattern, bool)
}

// PredArity names one predicate/arity pair. Predicates may be overloaded by
// arity, so (Name, Arity) is the canonical key.
type PredArity struct {
	Name  string `json:"name"`
	Arity int    `json:"arity"`
}

// CountedDatabase is an optional interface implemented by databases that can
// report fact counts in O(1) per predicate without scanning every row (e.g.
// memory.Database from slice lengths, or parquetedb from footer metadata).
type CountedDatabase interface {
	// FactCount returns the fact count for (pred, arity), or -1 if an exact
	// count is unavailable without scanning.
	FactCount(pred string, arity int) int64

	// PredicateCounts iterates each known (predicate, arity) pair and its fact
	// count (or -1 if unavailable without scanning).
	PredicateCounts() iter.Seq2[PredArity, int64]
}

// RowEstimator is an optional interface implemented by databases that can
// estimate row counts in O(1) from metadata (such as Parquet footer NumRows or
// DynamoDB DescribeTable ItemCount). Evaluators use it to order intra-stratum
// EDB fetches smallest-first so tiny tables can anchor large tables within a
// single rule.
type RowEstimator interface {
	EstimateRows(pred string, arity int) (int64, bool)
}
