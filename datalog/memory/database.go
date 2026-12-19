package memory

import (
	"context"
	"iter"
	"sort"
	"sync"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/internal/interned"
)

// Database implements datalog.Database with dictionary-encoded in-memory storage.
type Database struct {
	dict  *interned.Dict
	facts interned.InternedFactSet
	decls []datalog.Declaration

	// scanMu guards facts.Scan, which lazily builds column indexes and
	// therefore mutates the fact set. Query is a public API and may be
	// called concurrently; the results a Scan returns are append-only
	// slices, so only the Scan call itself needs the lock.
	scanMu sync.Mutex
}

var (
	_ datalog.Database        = (*Database)(nil)
	_ datalog.CountedDatabase = (*Database)(nil)
)

func init() {
	interned.Memory = interned.MemoryHook{
		Unwrap: func(db datalog.Database) (*interned.Dict, interned.InternedFactSet, []datalog.Declaration, bool) {
			mdb, ok := db.(*Database)
			if !ok {
				return nil, interned.InternedFactSet{}, nil, false
			}
			return mdb.dict, mdb.facts, mdb.decls, true
		},
		Wrap: func(dict *interned.Dict, facts interned.InternedFactSet, decls []datalog.Declaration) datalog.Database {
			return &Database{dict: dict, facts: facts, decls: decls}
		},
	}
}

// Declarations iterates through ordered distinct declarations of predicates.
func (db *Database) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		if db == nil {
			return
		}
		type declKey struct {
			name    string
			arity   int
			docOnly bool
		}
		seen := make(map[declKey]bool, len(db.decls))
		for _, d := range db.decls {
			k := declKey{name: d.Name, arity: len(d.Terms), docOnly: d.DocOnly}
			if seen[k] {
				continue
			}
			seen[k] = true
			if !yield(d) {
				return
			}
		}
	}
}

// Facts iterates through ordered distinct facts for a given predicate.
func (db *Database) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if db == nil || db.dict == nil {
			return
		}
		predID, ok := db.dict.Has(pred)
		if !ok {
			return
		}
		for i, fact := range db.facts.Get(predID, arity) {
			if i&4095 == 4095 {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
					return
				}
			}
			row := make([]datalog.Constant, arity)
			for j := range arity {
				row[j] = db.dict.ResolveConstant(fact.Values[j])
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

// Query iterates through facts in the database that match the predicate and terms.
// Constants in terms must match exactly; Variables act as independent wildcards.
func (db *Database) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if db == nil || db.dict == nil {
			return
		}
		predID, ok := db.dict.Has(pred)
		if !ok {
			return
		}
		arity := len(terms)
		if arity > interned.MaxFactArity {
			// No fact can have this many terms (interned.MaxFactArity is the
			// hard limit), so a query this wide can never match anything.
			return
		}

		// Build bound set from constant positions.
		var bs interned.BoundSet
		for i, t := range terms {
			if c, ok := t.(datalog.Constant); ok {
				cID, has := db.dict.Has(interned.ConstantToAny(c))
				if !has {
					// Constant not in dict means no facts can match.
					return
				}
				bs.Set(i, cID)
			}
		}

		db.scanMu.Lock()
		scan := db.facts.Scan(predID, arity, &bs)
		db.scanMu.Unlock()
		for i := range scan.Len() {
			if i&4095 == 4095 {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
					return
				}
			}
			fact := scan.Fact(i)
			if !interned.MatchesBound(&bs, fact) {
				continue
			}
			row := make([]datalog.Constant, arity)
			for j := range arity {
				row[j] = db.dict.ResolveConstant(fact.Values[j])
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

// Predicates returns all predicate name/arity pairs that have at least one fact,
// in deterministic (Name, Arity) order.
func (db *Database) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		if db == nil || db.dict == nil {
			return
		}
		pairs := make([]datalog.PredArity, 0, len(db.facts.ByPred))
		for key := range db.facts.ByPred {
			pred := db.dict.Resolve(key.Pred).(string)
			pairs = append(pairs, datalog.PredArity{Name: pred, Arity: key.Arity})
		}
		sort.Slice(pairs, func(i, j int) bool {
			if pairs[i].Name != pairs[j].Name {
				return pairs[i].Name < pairs[j].Name
			}
			return pairs[i].Arity < pairs[j].Arity
		})
		for _, pa := range pairs {
			if !yield(pa.Name, pa.Arity) {
				return
			}
		}
	}
}

// FactCount returns the number of facts stored for one predicate/arity
// pair. It is O(1) — a fact-slice length via the underlying InternedFactSet,
// not a scan — unlike counting by ranging over Facts, which additionally
// resolves every term of every row just to be discarded by the counter.
// Returns 0 for a predicate/arity pair with no facts, whether or not the
// predicate name is known to the database at all.
func (db *Database) FactCount(pred string, arity int) int64 {
	if db == nil || db.dict == nil {
		return 0
	}
	predID, ok := db.dict.Has(pred)
	if !ok {
		return 0
	}
	return int64(len(db.facts.Get(predID, arity)))
}

// PredicateCounts iterates every predicate/arity pair that has at least one
// fact (the same set Predicates enumerates) paired with its fact count,
// in deterministic (Name, Arity) order.
func (db *Database) PredicateCounts() iter.Seq2[datalog.PredArity, int64] {
	return func(yield func(datalog.PredArity, int64) bool) {
		if db == nil || db.dict == nil {
			return
		}
		type entry struct {
			pa    datalog.PredArity
			count int64
		}
		entries := make([]entry, 0, len(db.facts.ByPred))
		for key := range db.facts.ByPred {
			pred := db.dict.Resolve(key.Pred).(string)
			n := int64(len(db.facts.Get(key.Pred, key.Arity)))
			entries = append(entries, entry{
				pa:    datalog.PredArity{Name: pred, Arity: key.Arity},
				count: n,
			})
		}
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].pa.Name != entries[j].pa.Name {
				return entries[i].pa.Name < entries[j].pa.Name
			}
			return entries[i].pa.Arity < entries[j].pa.Arity
		})
		for _, e := range entries {
			if !yield(e.pa, e.count) {
				return
			}
		}
	}
}

// TotalFactCount returns the total number of facts across every predicate
// in db, in O(#predicates) (summing each predicate's O(1) count) rather
// than O(#facts) with every term of every row resolved and discarded.
func (db *Database) TotalFactCount() int64 {
	var total int64
	for _, n := range db.PredicateCounts() {
		total += n
	}
	return total
}

// Extend returns a new database containing all facts from db plus the extra facts.
// The original database is not modified.
func (db *Database) Extend(extra ...datalog.Fact) (*Database, error) {
	var dict *interned.Dict
	var facts interned.InternedFactSet
	var decls []datalog.Declaration
	if db == nil || db.dict == nil {
		dict = interned.NewDict()
		facts = interned.NewInternedFactSet()
	} else {
		dict = db.dict.Clone()
		facts = db.facts.Clone()
		decls = make([]datalog.Declaration, len(db.decls))
		copy(decls, db.decls)
	}
	for _, f := range extra {
		interned, err := dict.InternFact(f)
		if err != nil {
			return nil, err
		}
		facts.Add(interned)
	}
	return &Database{dict: dict, facts: facts, decls: decls}, nil
}

// Builder constructs a Database programmatically.
type Builder struct {
	dict  *interned.Dict
	facts interned.InternedFactSet
	decls []datalog.Declaration
}

// NewBuilder creates a Builder for constructing a Database.
func NewBuilder() *Builder {
	return &Builder{
		dict:  interned.NewDict(),
		facts: interned.NewInternedFactSet(),
	}
}

func (b *Builder) ensureInit() {
	if b.dict == nil {
		b.dict = interned.NewDict()
		b.facts = interned.NewInternedFactSet()
	}
}

// AddDeclaration adds a predicate declaration to the database.
func (b *Builder) AddDeclaration(d datalog.Declaration) {
	b.decls = append(b.decls, d)
}

// AddFact adds a fact to the database.
func (b *Builder) AddFact(f datalog.Fact) error {
	b.ensureInit()
	interned, err := b.dict.InternFact(f)
	if err != nil {
		return err
	}
	b.facts.Add(interned)
	return nil
}

// Build finalizes and returns the constructed Database, resetting the builder
// so subsequent writes to the builder cannot mutate the returned Database.
func (b *Builder) Build() *Database {
	b.ensureInit()
	db := &Database{
		dict:  b.dict,
		facts: b.facts,
		decls: b.decls,
	}
	b.dict = nil
	b.facts = interned.InternedFactSet{}
	b.decls = nil
	return db
}
