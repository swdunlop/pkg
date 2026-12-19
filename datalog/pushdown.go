package datalog

import (
	"context"
	"iter"
)

// BoundTerm describes a term position constrained to a finite set of candidate
// constant values (semi-join reduction / pushdown).
//
// When a BoundTerm is present in PushdownQuery.Bound with an empty Values slice,
// the anchor relation contained zero matching keys, meaning no rows can satisfy
// the query.
type BoundTerm struct {
	Position int
	Values   []Constant
}

// RangeTerm describes an ordered range and/or string-prefix constraint on a
// single term position.
type RangeTerm struct {
	Position     int
	Min          Constant // nil if unbounded below
	MinInclusive bool
	Max          Constant // nil if unbounded above
	MaxInclusive bool
	Prefix       string // non-empty for @starts_with(X, "prefix")
}

// PushdownQuery describes constraints and column projections pushed down from
// an evaluator into a [PushdownDatabase] for one (Predicate, Arity) pair.
type PushdownQuery struct {
	Predicate string
	Arity     int

	// Projected, when non-empty (len == Arity), marks which term positions are
	// observed by the caller. Implementations may skip decoding unprojected
	// columns and return Null{} placeholders in those positions. When nil or
	// empty, all positions must be populated.
	Projected []bool

	// Bound lists exact candidate value sets per position. Distinct positions
	// are ANDed; Values within a single BoundTerm are ORed.
	Bound []BoundTerm

	// Ranges lists lower/upper/prefix bounds per position (ANDed together).
	Ranges []RangeTerm
}

// PushdownDatabase is an optional interface implemented by lazy or remote
// extensional databases (such as Parquet or object-store-backed tables) that
// support semi-join, range, and column-projection pushdown.
//
// Evaluators such as seminaive skip eager full-table loading for inputs
// implementing PushdownDatabase, instead calling QueryPushdown lazily per
// stratum and returning a layered output database (and optional provenance
// recorder) that retains input and delegates untouched EDB predicates back to
// it. Callers must keep the PushdownDatabase open for as long as the output
// database or its provenance may still be queried.
type PushdownDatabase interface {
	Database

	// QueryPushdown yields facts matching q paired with any I/O or decode error.
	// If a non-nil error is yielded, iteration terminates and the caller
	// propagates the error.
	QueryPushdown(ctx context.Context, q PushdownQuery) iter.Seq2[[]Constant, error]
}

// PredArity names one predicate/arity pair. Predicates may be overloaded by
// arity, so (Name, Arity) is the canonical key.
type PredArity struct {
	Name  string
	Arity int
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
// estimate row counts in O(1) from metadata (such as Parquet footer NumRows).
// Evaluators use it to order intra-stratum EDB fetches smallest-first so tiny
// tables can anchor large tables within a single rule.
type RowEstimator interface {
	EstimateRows(pred string, arity int) (int64, bool)
}
