package datalog

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"sort"
)

// Empty is a Database with no declarations, no facts, nothing to query.
type Empty struct{}

// Predicates implements [Database] by yielding nothing.
func (Empty) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {}
}

// Declarations implements [Database] by declaring nothing.
func (Empty) Declarations() iter.Seq[Declaration] {
	return func(yield func(Declaration) bool) {}
}

// Facts implements [Database] by yielding nothing.
func (Empty) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]Constant, error] {
	return func(yield func([]Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
		}
	}
}

// Query implements [Database] by matching nothing.
func (Empty) Query(ctx context.Context, pred string, terms ...Term) iter.Seq2[[]Constant, error] {
	return func(yield func([]Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
		}
	}
}

var _ Database = Empty{}

// A Database contains facts organized by predicates that may be queried by presenting terms.
type Database interface {
	// Predicates iterates through known predicate name/arity pairs. Eager
	// in-memory databases report predicates with at least one fact; lazy or
	// remote [PushdownDatabase] implementations should advertise every servable
	// (pred, arity) pair (even if currently empty or unopened) so routers like
	// [Federated] and evaluators can dispatch queries without scanning.
	Predicates() iter.Seq2[string, int]

	// Declarations iterates through ordered distinct declarations of predicates.
	Declarations() iter.Seq[Declaration]

	// Facts iterates through ordered distinct facts for a given predicate,
	// yielding a non-nil error and terminating iteration on I/O or context failure.
	Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]Constant, error]

	// Query iterates through facts in the database that match the predicate and terms,
	// yielding a non-nil error and terminating iteration on I/O or context failure.
	// Constants in terms must match exactly; Variables act as independent wildcards
	// (repeated variable names do not enforce equality).
	Query(ctx context.Context, pred string, terms ...Term) iter.Seq2[[]Constant, error]
}

// A Transformer derives a new database from an existing one.
type Transformer interface {
	// Declaration returns the expanded / refined set of declarations.
	Declarations(ctx context.Context, input Database) iter.Seq[Declaration]

	// Transform derives information from the input database to produce an output database.
	//
	// Lifecycle: when input implements [PushdownDatabase] (or, with provenance
	// enabled, implements or wraps an explainable backend such as inside a
	// [*Federated]), the returned output database and any attached provenance
	// recorder retain input without taking ownership of closing it. Callers must
	// keep input (and its child backends) open until all queries and provenance
	// lookups against the returned output database have finished, and remain
	// responsible for closing input afterward.
	Transform(ctx context.Context, input Database) (output Database, err error)
}

// A Fact is a predicated relationship of constants.
type Fact struct {
	Name  string     `json:"name"`
	Terms []Constant `json:"terms"`
}

// UnmarshalJSON decodes a JSON object {"name": "...", "terms": [...]} into f.
// JSON scalars decode to [String], [Integer], [Uint], [Float], [Bool], or [Null];
// nested JSON objects and arrays decode to [*Composite]. Note that [ID] terms
// cannot be distinguished from integers in standard JSON and decode as [Integer]/[Uint].
func (f *Fact) UnmarshalJSON(data []byte) error {
	var raw struct {
		Name  string            `json:"name"`
		Terms []json.RawMessage `json:"terms"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	terms := make([]Constant, len(raw.Terms))
	for i, elem := range raw.Terms {
		c, err := ParseJSON(elem)
		if err != nil {
			return fmt.Errorf("term %d: %w", i, err)
		}
		terms[i] = c
	}
	f.Name = raw.Name
	f.Terms = terms
	return nil
}

// A Declaration describes a predicate by naming its terms.
//
// A Declaration with DocOnly set is documentation-only: it names a
// predicate (optionally with Use text) purely so the predicate appears in
// [Database.Declarations] for schema display/encoding, without asserting
// anything about its arity or term types. [NewDeclarationSet] -- the single
// chokepoint used to build a checking [DeclarationSet] for [DeclarationSet.CheckFact]
// / [DeclarationSet.CheckAtom] -- skips DocOnly declarations entirely, so they
// never constrain or reject facts/atoms of that predicate at any arity.
// Producers that only want a predicate to be listed (e.g. seminaive's
// rule-head bookkeeping, or a jsonfacts config declaration with no Terms)
// must set DocOnly: true so they are structurally prevented from being
// mistaken for an arity-0 schema.
type Declaration struct {
	Name    string            `json:"name"`              // the name of the predicate
	Use     string            `json:"use"`               // markdown text explaining how the predicate is used
	Terms   []TermDeclaration `json:"terms"`             // the defined name of the terms for the predicate
	DocOnly bool              `json:"docOnly,omitempty"` // true if this declaration exists only for documentation/listing, and must not constrain arity or types
}

// TermDeclaration describes the name and use of a term in a declaration.
type TermDeclaration struct {
	Name string   `json:"name"`           // the name of the term, empty for anonymous terms
	Use  string   `json:"use"`            // markdown text explaining the term's meaning.
	Type TermType `json:"type,omitempty"` // optional type constraint: "string", "integer", "uint", "float", "id", "json", "bool", "null", or "" (any)
}

// TermType constrains the expected type of a term in a declaration.
type TermType string

const (
	TermAny     TermType = ""        // matches any constant (default)
	TermString  TermType = "string"  // matches String
	TermInteger TermType = "integer" // matches Integer
	TermUint    TermType = "uint"    // matches Uint or non-negative Integer
	TermFloat   TermType = "float"   // matches Float
	TermID      TermType = "id"      // matches ID
	TermJSON    TermType = "json"    // matches *Composite
	TermBool    TermType = "bool"    // matches Bool
	TermNull    TermType = "null"    // matches Null
)

// CheckConstant reports whether a constant matches the declared type.
// Returns true when typ is empty (any), or when c is [Null] for any valid
// declared type (nullable columns in Parquet/JSON may hold null regardless of
// their non-null element type).
func (typ TermType) CheckConstant(c Constant) bool {
	if _, isNull := c.(Null); isNull {
		switch typ {
		case TermAny, TermString, TermInteger, TermUint, TermFloat, TermID, TermJSON, TermBool, TermNull:
			return true
		default:
			return false
		}
	}
	switch typ {
	case TermAny:
		return true
	case TermString:
		_, ok := c.(String)
		return ok
	case TermInteger:
		_, ok := c.(Integer)
		return ok
	case TermUint:
		switch v := c.(type) {
		case Uint:
			return true
		case Integer:
			return v >= 0
		default:
			return false
		}
	case TermFloat:
		_, ok := c.(Float)
		return ok
	case TermID:
		_, ok := c.(ID)
		return ok
	case TermJSON:
		v, ok := c.(*Composite)
		return ok && v != nil && v.decoded != nil
	case TermBool:
		_, ok := c.(Bool)
		return ok
	case TermNull:
		_, ok := c.(Null)
		return ok
	}
	return false
}

// CheckTerm reports whether a term (if it is a constant) matches the declared type.
// Variables always pass since their types are not statically known.
func (typ TermType) CheckTerm(t Term) bool {
	if typ == TermAny {
		return true
	}
	c, ok := t.(Constant)
	if !ok {
		return true // variables pass
	}
	return typ.CheckConstant(c)
}

// DeclarationSet indexes declarations by predicate name AND arity ([PredArity])
// for type checking. A predicate may have a distinct declaration per arity it
// is used at; declaring name/1 does not affect checking for name/2, and vice
// versa, and both are independently enforced.
//
// A (name, arity) pair with no matching declaration but with a declaration
// for the same name at a DIFFERENT arity is an arity mismatch (CheckFact and
// CheckAtom report it as such). A name with no declaration at any arity is
// simply unchecked. This is also the only "no schema" state: a
// Declaration{Name: "p"} with nil/empty Terms and DocOnly false registers as
// the schema for p/0 (an empty term list, i.e. arity 0) like any other
// declaration -- it does not exempt every arity of p from checking. A caller
// that wants "p exists but I don't want its arity checked" (e.g. seminaive's
// rule-head bookkeeping, which registers a bare
// Declaration{Name: r.Head.Pred, DocOnly: true} purely so the predicate shows
// up in Database.Declarations() for schema display/encoding -- see
// seminaive/transformer.go) sets DocOnly: true; [NewDeclarationSet] skips
// DocOnly declarations entirely, so they cannot flag any arity of that
// predicate as a mismatch.
//
// The zero value of DeclarationSet is valid and empty.
type DeclarationSet struct {
	decls map[PredArity]Declaration
}

// NewDeclarationSet builds a DeclarationSet from declarations, keyed by
// (name, arity), for use with [DeclarationSet.CheckFact] and
// [DeclarationSet.CheckAtom]. Declarations with DocOnly set are skipped --
// they exist only so a predicate is listed in [Database.Declarations] for
// schema display/encoding, and must never participate in checking. Among the
// remaining declarations, the first one seen for a given (name, arity) wins;
// later ones with the same name and arity are ignored. Declarations for the
// same name at different arities are independent and both kept.
func NewDeclarationSet(decls iter.Seq[Declaration]) DeclarationSet {
	var m map[PredArity]Declaration
	for d := range decls {
		if d.DocOnly {
			continue
		}
		if m == nil {
			m = make(map[PredArity]Declaration)
		}
		k := PredArity{Name: d.Name, Arity: len(d.Terms)}
		if _, exists := m[k]; !exists {
			m[k] = d
		}
	}
	return DeclarationSet{decls: m}
}

// Len returns the number of checking declarations in ds.
func (ds DeclarationSet) Len() int {
	return len(ds.decls)
}

// Lookup returns the declaration for (name, arity), if present.
func (ds DeclarationSet) Lookup(name string, arity int) (Declaration, bool) {
	d, ok := ds.decls[PredArity{Name: name, Arity: arity}]
	return d, ok
}

// All iterates over all declarations in ds in deterministic (Name, Arity) order.
func (ds DeclarationSet) All() iter.Seq[Declaration] {
	return func(yield func(Declaration) bool) {
		if len(ds.decls) == 0 {
			return
		}
		keys := make([]PredArity, 0, len(ds.decls))
		for k := range ds.decls {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].Name != keys[j].Name {
				return keys[i].Name < keys[j].Name
			}
			return keys[i].Arity < keys[j].Arity
		})
		for _, k := range keys {
			if !yield(ds.decls[k]) {
				return
			}
		}
	}
}

// declaredArities returns the sorted, distinct arities that have a
// declaration under name, or nil if name has none. Used only to build a
// helpful arity-mismatch message when an exact (name, arity) lookup misses
// but the name is declared under some other arity -- see [DeclarationSet].
func (ds DeclarationSet) declaredArities(name string) []int {
	var arities []int
	for k := range ds.decls {
		if k.Name == name {
			arities = append(arities, k.Arity)
		}
	}
	sort.Ints(arities)
	return arities
}

// CheckFact validates that a fact's terms match the declared types and
// arity. Returns nil if no declaration exists anywhere for f.Name, or if a
// declaration exists for f's exact (name, arity) and all its checks pass.
// Returns an arity-mismatch error if f.Name is declared but only at other
// arities; see [DeclarationSet].
func (ds DeclarationSet) CheckFact(f Fact) error {
	d, ok := ds.decls[PredArity{Name: f.Name, Arity: len(f.Terms)}]
	if !ok {
		if arities := ds.declaredArities(f.Name); len(arities) > 0 {
			return fmt.Errorf("predicate %s: expected arity %v, got %d", f.Name, arities, len(f.Terms))
		}
		return nil
	}
	for i, td := range d.Terms {
		if !td.Type.CheckConstant(f.Terms[i]) {
			return fmt.Errorf("predicate %s term %d (%s): expected %s, got %T", f.Name, i, td.Name, td.Type, f.Terms[i])
		}
	}
	return nil
}

// CheckAtom validates that an atom's constant terms match declared types and
// arity. Variables are not checked. Returns nil if no declaration exists
// anywhere for pred, or if a declaration exists for the exact (pred,
// len(terms)) and all its checks pass. Returns an arity-mismatch error if
// pred is declared but only at other arities; see [DeclarationSet].
func (ds DeclarationSet) CheckAtom(pred string, terms []Term) error {
	d, ok := ds.decls[PredArity{Name: pred, Arity: len(terms)}]
	if !ok {
		if arities := ds.declaredArities(pred); len(arities) > 0 {
			return fmt.Errorf("predicate %s: expected arity %v, got %d", pred, arities, len(terms))
		}
		return nil
	}
	for i, td := range d.Terms {
		if !td.Type.CheckTerm(terms[i]) {
			return fmt.Errorf("predicate %s term %d (%s): expected %s, got %T", pred, i, td.Name, td.Type, terms[i])
		}
	}
	return nil
}
