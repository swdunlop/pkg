package datalog

import (
	"context"
	"fmt"
	"iter"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Federated composes multiple [Database] backends (for example, a local Parquet
// EDB, a DynamoDB EDB, a remote HTTP Datalog EDB, and an in-memory seed
// database) into a single [PushdownDatabase].
//
// Routing: each (Predicate, Arity) pair is snapshotted at construction time
// from every backend's Predicates() and non-DocOnly Declarations(). Lazy or
// initially-empty backends must advertise all servable predicates via
// Predicates() or non-DocOnly Declarations() so Federated can route to them.
// Single-owner predicates delegate directly with zero copy/dedup overhead;
// predicates shared across multiple backends union and deduplicate rows cleanly.
//
// Lifecycle: Federated does not own or close its child databases, so long-lived
// shared backends (such as a DynamoDB client) may be safely composed into
// per-request Federated views alongside short-lived per-host databases. Callers
// must keep all child databases open while the Federated database (or any
// derived output/provenance retaining it) is still in use.
type Federated struct {
	backends  []Database
	byPred    map[PredArity][]Database
	predOrder []PredArity
	decls     []Declaration
}

var (
	_ Database              = (*Federated)(nil)
	_ PushdownDatabase      = (*Federated)(nil)
	_ CountedDatabase       = (*Federated)(nil)
	_ RowEstimator          = (*Federated)(nil)
	_ AccessPatternDatabase = (*Federated)(nil)
)

// NewFederated constructs a [Federated] database composing backends in order.
// Nil entries in backends are ignored. Predicate routing is snapshotted from
// each backend's Predicates() and non-DocOnly Declarations() at construction.
func NewFederated(backends ...Database) *Federated {
	f := &Federated{
		byPred: make(map[PredArity][]Database),
	}

	seenPred := make(map[PredArity]bool)
	declByPA := make(map[PredArity]Declaration)
	var docOnlyDecls []Declaration
	seenDocOnly := make(map[PredArity]bool)

	for _, b := range backends {
		if b == nil {
			continue
		}
		f.backends = append(f.backends, b)

		bPreds := make(map[PredArity]bool)
		for pred, arity := range b.Predicates() {
			bPreds[PredArity{Name: pred, Arity: arity}] = true
		}
		for d := range b.Declarations() {
			pa := PredArity{Name: d.Name, Arity: len(d.Terms)}
			if d.DocOnly {
				if !seenDocOnly[pa] {
					seenDocOnly[pa] = true
					docOnlyDecls = append(docOnlyDecls, d)
				}
				continue
			}
			bPreds[pa] = true
			if _, exists := declByPA[pa]; !exists {
				declByPA[pa] = d
			}
		}

		for pa := range bPreds {
			f.byPred[pa] = append(f.byPred[pa], b)
			if !seenPred[pa] {
				seenPred[pa] = true
				f.predOrder = append(f.predOrder, pa)
			}
		}
	}

	slices.SortFunc(f.predOrder, func(a, b PredArity) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return a.Arity - b.Arity
	})

	for _, pa := range f.predOrder {
		if d, ok := declByPA[pa]; ok {
			f.decls = append(f.decls, d)
		}
	}
	for _, d := range docOnlyDecls {
		// Include DocOnly declaration only if no real declaration exists for d.Name.
		hasReal := false
		for _, pa := range f.predOrder {
			if pa.Name == d.Name {
				if _, ok := declByPA[pa]; ok {
					hasReal = true
					break
				}
			}
		}
		if !hasReal {
			f.decls = append(f.decls, d)
		}
	}

	return f
}

// Backends returns a shallow copy of the child databases in composition order.
func (f *Federated) Backends() []Database {
	return slices.Clone(f.backends)
}

// BackendsFor returns a shallow copy of the child databases owning (pred, arity),
// or nil if no backend exposes that predicate/arity. Evaluators use this to
// inspect optional package-specific interfaces (such as seminaive.SubqueryDatabase
// or seminaive.ExplainableDatabase) on child backends without import cycles.
func (f *Federated) BackendsFor(pred string, arity int) []Database {
	return slices.Clone(f.byPred[PredArity{Name: pred, Arity: arity}])
}

// Predicates implements [Database].
func (f *Federated) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		for _, pa := range f.predOrder {
			if !yield(pa.Name, pa.Arity) {
				return
			}
		}
	}
}

// Declarations implements [Database].
func (f *Federated) Declarations() iter.Seq[Declaration] {
	return func(yield func(Declaration) bool) {
		for _, d := range f.decls {
			if !yield(d) {
				return
			}
		}
	}
}

// Facts implements [Database].
func (f *Federated) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]Constant, error] {
	owners := f.byPred[PredArity{Name: pred, Arity: arity}]
	if len(owners) == 0 {
		return func(yield func([]Constant, error) bool) {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
			}
		}
	}
	if len(owners) == 1 {
		return owners[0].Facts(ctx, pred, arity)
	}
	return func(yield func([]Constant, error) bool) {
		seen := make(map[string]struct{})
		for _, b := range owners {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			for row, err := range b.Facts(ctx, pred, arity) {
				if err != nil {
					yield(nil, err)
					return
				}
				k := tupleDedupKey(row)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				if !yield(row, nil) {
					return
				}
			}
		}
	}
}

// Query implements [Database].
func (f *Federated) Query(ctx context.Context, pred string, terms ...Term) iter.Seq2[[]Constant, error] {
	owners := f.byPred[PredArity{Name: pred, Arity: len(terms)}]
	if len(owners) == 0 {
		return func(yield func([]Constant, error) bool) {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
			}
		}
	}
	if len(owners) == 1 {
		return owners[0].Query(ctx, pred, terms...)
	}
	return func(yield func([]Constant, error) bool) {
		seen := make(map[string]struct{})
		for _, b := range owners {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			for row, err := range b.Query(ctx, pred, terms...) {
				if err != nil {
					yield(nil, err)
					return
				}
				k := tupleDedupKey(row)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				if !yield(row, nil) {
					return
				}
			}
		}
	}
}

// QueryPushdown implements [PushdownDatabase], delegating directly when a
// single backend owns (q.Predicate, q.Arity) and union-deduplicating when
// multiple backends share it. Non-PushdownDatabase child backends (such as
// memory.Database) are transparently filtered in-process against q.
func (f *Federated) QueryPushdown(ctx context.Context, q PushdownQuery) iter.Seq2[[]Constant, error] {
	owners := f.byPred[PredArity{Name: q.Predicate, Arity: q.Arity}]
	if len(owners) == 0 {
		return func(yield func([]Constant, error) bool) {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
			}
		}
	}
	if len(owners) == 1 {
		return QueryPushdown(ctx, owners[0], q)
	}
	maskProj := len(q.Projected) == q.Arity
	return func(yield func([]Constant, error) bool) {
		seen := make(map[string]struct{})
		for _, b := range owners {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			for row, err := range QueryPushdown(ctx, b, q) {
				if err != nil {
					yield(nil, err)
					return
				}
				if maskProj && len(row) == q.Arity {
					masked := make([]Constant, q.Arity)
					for i, keep := range q.Projected {
						if keep {
							masked[i] = row[i]
						} else {
							masked[i] = Null{}
						}
					}
					row = masked
				}
				k := tupleDedupKey(row)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				if !yield(row, nil) {
					return
				}
			}
		}
	}
}

// FactCount implements [CountedDatabase]. Returns -1 if any owning backend does
// not implement CountedDatabase, reports -1, or if multiple backends share the
// predicate (overlapping rows cannot be counted in O(1) without scanning).
func (f *Federated) FactCount(pred string, arity int) int64 {
	owners := f.byPred[PredArity{Name: pred, Arity: arity}]
	if len(owners) == 0 {
		return 0
	}
	if len(owners) == 1 {
		if cdb, ok := owners[0].(CountedDatabase); ok {
			return cdb.FactCount(pred, arity)
		}
		return -1
	}
	return -1
}

// PredicateCounts implements [CountedDatabase].
func (f *Federated) PredicateCounts() iter.Seq2[PredArity, int64] {
	return func(yield func(PredArity, int64) bool) {
		for _, pa := range f.predOrder {
			if !yield(pa, f.FactCount(pa.Name, pa.Arity)) {
				return
			}
		}
	}
}

// EstimateRows implements [RowEstimator], summing estimates across all owning
// backends (falling back to FactCount when a child implements CountedDatabase).
func (f *Federated) EstimateRows(pred string, arity int) (int64, bool) {
	owners := f.byPred[PredArity{Name: pred, Arity: arity}]
	if len(owners) == 0 {
		return 0, false
	}
	var total int64
	for _, b := range owners {
		if re, ok := b.(RowEstimator); ok {
			if n, ok := re.EstimateRows(pred, arity); ok {
				total += n
				continue
			}
		}
		if cdb, ok := b.(CountedDatabase); ok {
			if n := cdb.FactCount(pred, arity); n >= 0 {
				total += n
				continue
			}
		}
		return 0, false
	}
	return total, true
}

// AccessPatterns implements [AccessPatternDatabase]. For a single-owner
// predicate, delegates directly. For a multi-owner predicate, combines patterns
// across all constrained owners so any satisfied pattern satisfies every
// constrained owner; deduplicates identical RequiredBound sets keeping min Cost.
func (f *Federated) AccessPatterns(pred string, arity int) ([]AccessPattern, bool) {
	owners := f.byPred[PredArity{Name: pred, Arity: arity}]
	if len(owners) == 0 {
		return nil, false
	}
	if len(owners) == 1 {
		if apd, ok := owners[0].(AccessPatternDatabase); ok {
			return apd.AccessPatterns(pred, arity)
		}
		return nil, false
	}

	var combined []AccessPattern
	anyConstrained := false
	for _, b := range owners {
		apd, ok := b.(AccessPatternDatabase)
		if !ok {
			continue
		}
		pats, has := apd.AccessPatterns(pred, arity)
		if !has {
			continue
		}
		if len(pats) == 0 {
			// An owner explicitly forbids all access patterns: the combined
			// predicate is likewise unsatisfiable.
			return []AccessPattern{}, true
		}
		if !anyConstrained {
			anyConstrained = true
			combined = slices.Clone(pats)
			continue
		}
		var next []AccessPattern
		for _, p1 := range combined {
			for _, p2 := range pats {
				next = append(next, AccessPattern{
					RequiredBound: unionIntSlices(p1.RequiredBound, p2.RequiredBound),
					Cost:          p1.Cost + p2.Cost,
				})
			}
		}
		combined = dedupAccessPatterns(next)
	}
	if !anyConstrained {
		return nil, false
	}
	return dedupAccessPatterns(combined), true
}

func dedupAccessPatterns(pats []AccessPattern) []AccessPattern {
	if len(pats) <= 1 {
		return pats
	}
	byKey := make(map[string]int, len(pats))
	out := make([]AccessPattern, 0, len(pats))
	for _, p := range pats {
		norm := slices.Clone(p.RequiredBound)
		slices.Sort(norm)
		norm = slices.Compact(norm)
		key := fmt.Sprintf("%v", norm)
		if idx, exists := byKey[key]; exists {
			if p.Cost < out[idx].Cost {
				out[idx].Cost = p.Cost
			}
			continue
		}
		byKey[key] = len(out)
		out = append(out, AccessPattern{RequiredBound: norm, Cost: p.Cost})
	}
	return out
}

func unionIntSlices(a, b []int) []int {
	if len(a) == 0 {
		return slices.Clone(b)
	}
	if len(b) == 0 {
		return slices.Clone(a)
	}
	seen := make(map[int]bool, len(a)+len(b))
	out := make([]int, 0, len(a)+len(b))
	for _, v := range a {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	for _, v := range b {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return out
}

// QueryPushdown executes q against db: directly via [PushdownDatabase.QueryPushdown]
// when db implements [PushdownDatabase], or via Database.Query/Facts plus exact
// in-process filtering against q.Bound, q.BoundTuples, q.Ranges, and q.Projected
// otherwise.
//
// Remote HTTP servers can call QueryPushdown directly against any in-memory or
// derived [Database] to serve [PushdownDatabase.QueryPushdown] requests.
func QueryPushdown(ctx context.Context, db Database, q PushdownQuery) iter.Seq2[[]Constant, error] {
	if db == nil {
		return func(yield func([]Constant, error) bool) {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
			}
		}
	}
	if pdb, ok := db.(PushdownDatabase); ok {
		return pdb.QueryPushdown(ctx, q)
	}
	// Fast exit on empty bound sets, still honoring cancellation.
	for _, bt := range q.Bound {
		if len(bt.Values) == 0 {
			return func(yield func([]Constant, error) bool) {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
				}
			}
		}
	}
	for _, bts := range q.BoundTuples {
		if len(bts.Tuples) == 0 {
			return func(yield func([]Constant, error) bool) {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
				}
			}
		}
	}

	// Push any non-numeric single-value BoundTerm into Database.Query for
	// indexed lookup. Numeric single-value bounds stay in-process so cross-type
	// numeric equality (e.g. Integer(1) == Uint(1) == Float(1.0)) is never lost
	// on backends whose Query matches by exact Go type.
	var terms []Term
	hasSingleConst := false
	for _, bt := range q.Bound {
		if len(bt.Values) == 1 && bt.Position >= 0 && bt.Position < q.Arity && !isNumericConstant(bt.Values[0]) {
			if terms == nil {
				terms = make([]Term, q.Arity)
				for i := range terms {
					terms[i] = Variable(fmt.Sprintf("?%d", i))
				}
			}
			terms[bt.Position] = bt.Values[0]
			hasSingleConst = true
		}
	}

	return func(yield func([]Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		var seq iter.Seq2[[]Constant, error]
		if hasSingleConst {
			seq = db.Query(ctx, q.Predicate, terms...)
		} else {
			seq = db.Facts(ctx, q.Predicate, q.Arity)
		}
		checked := 0
		for row, err := range seq {
			if err != nil {
				yield(nil, err)
				return
			}
			checked++
			if checked&1023 == 0 {
				if cerr := ctx.Err(); cerr != nil {
					yield(nil, cerr)
					return
				}
			}
			if !MatchPushdownRow(row, q) {
				continue
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

func isNumericConstant(c Constant) bool {
	switch c.(type) {
	case Integer, Uint, Float:
		return true
	default:
		return false
	}
}

// MatchPushdownRow reports whether row satisfies every Bound, BoundTuples, and
// Ranges constraint in q (using exact cross-numeric equality and ordering).
func MatchPushdownRow(row []Constant, q PushdownQuery) bool {
	if len(row) != q.Arity {
		return false
	}
	for _, bt := range q.Bound {
		if bt.Position < 0 || bt.Position >= len(row) {
			return false
		}
		matched := false
		for _, v := range bt.Values {
			if constantsEqualPushdown(row[bt.Position], v) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, bts := range q.BoundTuples {
		if len(bts.Tuples) == 0 {
			return false
		}
		matched := false
		for _, tup := range bts.Tuples {
			if len(tup) != len(bts.Positions) {
				continue
			}
			ok := true
			for i, pos := range bts.Positions {
				if pos < 0 || pos >= len(row) || !constantsEqualPushdown(row[pos], tup[i]) {
					ok = false
					break
				}
			}
			if ok {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, rt := range q.Ranges {
		if rt.Position < 0 || rt.Position >= len(row) {
			return false
		}
		if !constantMatchesRange(row[rt.Position], rt) {
			return false
		}
	}
	return true
}

func constantsEqualPushdown(a, b Constant) bool {
	if a == nil || b == nil {
		return a == b
	}
	if isNumericConstant(a) && isNumericConstant(b) {
		if fa, ok := a.(Float); ok && math.IsNaN(float64(fa)) {
			fb, ok := b.(Float)
			return ok && math.IsNaN(float64(fb))
		}
		cmp, ok := compareConstantsForRange(a, b)
		return ok && cmp == 0
	}
	if ca, ok := a.(*Composite); ok {
		cb, ok := b.(*Composite)
		if !ok {
			return false
		}
		if ca == nil || cb == nil {
			return ca == cb
		}
		return ca.Canonical() == cb.Canonical()
	}
	return a == b
}

func constantMatchesRange(c Constant, rt RangeTerm) bool {
	if rt.Min != nil {
		cmp, ok := compareConstantsForRange(c, rt.Min)
		if !ok || cmp < 0 || (cmp == 0 && !rt.MinInclusive) {
			return false
		}
	}
	if rt.Max != nil {
		cmp, ok := compareConstantsForRange(c, rt.Max)
		if !ok || cmp > 0 || (cmp == 0 && !rt.MaxInclusive) {
			return false
		}
	}
	if rt.Prefix != "" {
		s, ok := c.(String)
		if !ok || !strings.HasPrefix(string(s), rt.Prefix) {
			return false
		}
	}
	return true
}

func compareConstantsForRange(a, b Constant) (int, bool) {
	switch va := a.(type) {
	case String:
		vb, ok := b.(String)
		if !ok {
			return 0, false
		}
		return strings.Compare(string(va), string(vb)), true
	case Integer:
		switch vb := b.(type) {
		case Integer:
			return cmpInt64(int64(va), int64(vb)), true
		case Uint:
			if va < 0 {
				return -1, true
			}
			return cmpUint64(uint64(va), uint64(vb)), true
		case Float:
			return compareInt64Float64Exact(int64(va), float64(vb))
		}
	case Uint:
		switch vb := b.(type) {
		case Uint:
			return cmpUint64(uint64(va), uint64(vb)), true
		case Integer:
			if vb < 0 {
				return 1, true
			}
			return cmpUint64(uint64(va), uint64(vb)), true
		case Float:
			return compareUint64Float64Exact(uint64(va), float64(vb))
		}
	case Float:
		switch vb := b.(type) {
		case Float:
			return compareFloat64(float64(va), float64(vb))
		case Integer:
			c, ok := compareInt64Float64Exact(int64(vb), float64(va))
			return -c, ok
		case Uint:
			c, ok := compareUint64Float64Exact(uint64(vb), float64(va))
			return -c, ok
		}
	}
	return 0, false
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func cmpUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func compareFloat64(a, b float64) (int, bool) {
	if math.IsNaN(a) || math.IsNaN(b) {
		return 0, false
	}
	switch {
	case a < b:
		return -1, true
	case a > b:
		return 1, true
	default:
		return 0, true
	}
}

// compareInt64Float64Exact compares int64 i against float64 f without precision
// loss beyond 2^53. Matches seminaive's compareInt64Float64.
func compareInt64Float64Exact(i int64, f float64) (int, bool) {
	if math.IsNaN(f) {
		return 0, false
	}
	const maxInt64Plus1 = 9223372036854775808.0 // 2^63 (exact in float64)
	if f >= maxInt64Plus1 {
		return -1, true
	}
	if f < -maxInt64Plus1 {
		return 1, true
	}
	trunc := math.Trunc(f)
	fi := int64(trunc)
	if i < fi {
		return -1, true
	}
	if i > fi {
		return 1, true
	}
	if f > trunc {
		return -1, true
	}
	if f < trunc {
		return 1, true
	}
	return 0, true
}

// compareUint64Float64Exact compares uint64 u against float64 f without
// precision loss beyond 2^53. Matches seminaive's compareUint64Float64.
func compareUint64Float64Exact(u uint64, f float64) (int, bool) {
	if math.IsNaN(f) {
		return 0, false
	}
	if f < 0 {
		return 1, true
	}
	const maxUint64Plus1 = 18446744073709551616.0 // 2^64 (exact in float64)
	if f >= maxUint64Plus1 {
		return -1, true
	}
	trunc := math.Trunc(f)
	fu := uint64(trunc)
	if u < fu {
		return -1, true
	}
	if u > fu {
		return 1, true
	}
	if f > trunc {
		return -1, true
	}
	return 0, true
}

// tupleDedupKey builds an injective, numerically-normalized dedup key for row.
// Strings are length-prefixed as raw bytes (preserving invalid UTF-8 and NULs
// without collisions), and numeric types normalize Integer/Uint/Float (including
// -0.0 == +0.0) consistently with seminaive evaluation.
func tupleDedupKey(row []Constant) string {
	var b strings.Builder
	for i, c := range row {
		if i > 0 {
			b.WriteByte('|')
		}
		if c == nil {
			b.WriteString("nil")
			continue
		}
		switch v := c.(type) {
		case String:
			b.WriteString("s:")
			b.WriteString(strconv.Itoa(len(v)))
			b.WriteByte(':')
			b.WriteString(string(v))
		case Integer:
			b.WriteString("n:i:")
			b.WriteString(strconv.FormatInt(int64(v), 10))
		case Uint:
			if uint64(v) <= math.MaxInt64 {
				b.WriteString("n:i:")
				b.WriteString(strconv.FormatInt(int64(v), 10))
			} else {
				b.WriteString("n:u:")
				b.WriteString(strconv.FormatUint(uint64(v), 10))
			}
		case Float:
			f := float64(v)
			switch {
			case math.IsNaN(f):
				b.WriteString("n:nan")
			case f == 0:
				b.WriteString("n:i:0")
			case !math.IsInf(f, 0) && math.Trunc(f) == f && f >= -9223372036854775808.0 && f < 9223372036854775808.0:
				b.WriteString("n:i:")
				b.WriteString(strconv.FormatInt(int64(f), 10))
			case !math.IsInf(f, 0) && math.Trunc(f) == f && f >= 9223372036854775808.0 && f < 18446744073709551616.0:
				b.WriteString("n:u:")
				b.WriteString(strconv.FormatUint(uint64(f), 10))
			default:
				b.WriteString("n:f:")
				b.WriteString(strconv.FormatUint(math.Float64bits(f), 16))
			}
		case Bool:
			if v {
				b.WriteString("b:1")
			} else {
				b.WriteString("b:0")
			}
		case ID:
			b.WriteString("id:")
			b.WriteString(strconv.FormatUint(uint64(v), 10))
		case Null:
			b.WriteString("null")
		case *Composite:
			if v == nil {
				b.WriteString("c:nil")
			} else {
				canon := v.Canonical()
				b.WriteString("c:")
				b.WriteString(strconv.Itoa(len(canon)))
				b.WriteByte(':')
				b.WriteString(canon)
			}
		default:
			s := c.String()
			b.WriteString("o:")
			b.WriteString(strconv.Itoa(len(s)))
			b.WriteByte(':')
			b.WriteString(s)
		}
	}
	return b.String()
}
