package datalog

import (
	"encoding/json"
	"math"
	"testing"
)

// --- DeclarationSet keyed by (name, arity) regression tests ---
//
// DeclarationSet used to be keyed by predicate name alone, while the fact
// store itself keys by name+arity (see internal/interned.PredArityI).
// Declaring both p/1 and p/2 meant the second declaration silently
// overwrote (NewDeclarationSet's first-wins rule: silently lost to) the
// first in the map, so whichever arity survived was enforced against facts
// of the OTHER arity too -- rejecting genuinely valid records. Keying by
// (name, arity) lets both declarations coexist and each is checked
// independently.

// TestDeclarationSetDistinctAritiesBothSurvive is the direct regression test
// for the collision: declaring p/1 and p/2 must not drop either one, and a
// fact must be checked against ITS OWN arity's declaration, not whichever
// one happened to survive under the old name-only key.
func TestDeclarationSetDistinctAritiesBothSurvive(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		if !yield(Declaration{
			Name:  "p",
			Terms: []TermDeclaration{{Name: "a", Type: TermString}},
		}) {
			return
		}
		yield(Declaration{
			Name: "p",
			Terms: []TermDeclaration{
				{Name: "a", Type: TermString},
				{Name: "b", Type: TermInteger},
			},
		})
	})

	// p/1 with a valid String term must pass against the p/1 declaration.
	if err := ds.CheckFact(Fact{Name: "p", Terms: []Constant{String("x")}}); err != nil {
		t.Errorf("p/1: expected no error, got: %v", err)
	}
	// p/2 with valid String+Integer terms must pass against the p/2
	// declaration -- before the fix, this either lost its declaration
	// entirely or was checked against p/1's schema and rejected.
	if err := ds.CheckFact(Fact{Name: "p", Terms: []Constant{String("x"), Integer(5)}}); err != nil {
		t.Errorf("p/2: expected no error, got: %v", err)
	}
	// p/2 with a type violation in its own second term must still be caught.
	if err := ds.CheckFact(Fact{Name: "p", Terms: []Constant{String("x"), String("not an int")}}); err == nil {
		t.Error("p/2: expected type mismatch error for string in integer position")
	}
	// p/3 matches neither declared arity: reported as an arity mismatch,
	// not silently passed.
	if err := ds.CheckFact(Fact{Name: "p", Terms: []Constant{String("x"), Integer(5), Integer(6)}}); err == nil {
		t.Error("p/3: expected arity mismatch error")
	}
}

// TestDeclarationSetCheckAtomDistinctArities mirrors the CheckFact case for
// CheckAtom, including a Variable term (which must pass type checks
// unconditionally) at the position that differs between the two arities.
func TestDeclarationSetCheckAtomDistinctArities(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		if !yield(Declaration{Name: "q", Terms: []TermDeclaration{{Name: "a", Type: TermInteger}}}) {
			return
		}
		yield(Declaration{Name: "q", Terms: []TermDeclaration{
			{Name: "a", Type: TermInteger},
			{Name: "b", Type: TermString},
		}})
	})

	if err := ds.CheckAtom("q", []Term{Integer(1)}); err != nil {
		t.Errorf("q/1: expected no error, got: %v", err)
	}
	if err := ds.CheckAtom("q", []Term{Integer(1), Variable("X")}); err != nil {
		t.Errorf("q/2 with variable: expected no error, got: %v", err)
	}
	if err := ds.CheckAtom("q", []Term{Integer(1), Integer(2)}); err == nil {
		t.Error("q/2: expected type mismatch for integer in string position")
	}
}

// TestDeclarationSetArityMismatchAcrossDeclaredArities checks that a fact
// whose arity doesn't match ANY declared arity for its name still produces
// an arity-mismatch error, rather than silently passing as "undeclared".
// This preserves the pre-existing arity-checking behavior for the common
// case of a single declared arity per predicate.
func TestDeclarationSetArityMismatchAcrossDeclaredArities(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{
			Name: "event",
			Terms: []TermDeclaration{
				{Name: "id", Type: TermString},
				{Name: "severity", Type: TermInteger},
			},
		})
	})

	err := ds.CheckFact(Fact{Name: "event", Terms: []Constant{String("evt1")}})
	if err == nil {
		t.Error("expected arity mismatch error for event/1 when only event/2 is declared")
	}
}

// TestDeclarationSetUndeclaredNamePasses checks that a predicate name with
// no declaration at any arity is left entirely unchecked.
func TestDeclarationSetUndeclaredNamePasses(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{Name: "known", Terms: []TermDeclaration{{Name: "a", Type: TermString}}})
	})
	err := ds.CheckFact(Fact{Name: "unknown", Terms: []Constant{String("anything")}})
	if err != nil {
		t.Errorf("expected no error for undeclared predicate, got: %v", err)
	}
}

// TestDeclarationSetZeroTermsDeclaresArityZeroOnly documents (and pins) the
// resolution to the "zero Terms disables all checking" conflation: a
// Declaration with nil/empty Terms registers as the schema for arity 0 --
// not as a wildcard "no schema, any arity" marker for its name. Facts at
// other arities of the same name remain unchecked only if there is no
// declaration for them specifically.
func TestDeclarationSetZeroTermsDeclaresArityZeroOnly(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{Name: "flag"}) // nil Terms: schema for flag/0
	})

	// flag/0 matches the declared (empty) schema: nothing to check, passes.
	if err := ds.CheckFact(Fact{Name: "flag"}); err != nil {
		t.Errorf("flag/0: expected no error, got: %v", err)
	}
	// flag/2 has no declaration of its own; the only declaration for "flag"
	// is at arity 0, so this is an arity mismatch, not a silent pass.
	if err := ds.CheckFact(Fact{Name: "flag", Terms: []Constant{Integer(1), Integer(2)}}); err == nil {
		t.Error("flag/2: expected arity mismatch error (only flag/0 is declared)")
	}
}

// TestDeclarationSetDocOnlySkipsChecking is the regression test for bug #1:
// a Declaration{Name: "p", DocOnly: true} with nil Terms must not register as
// the schema for p/0 (unlike an ordinary zero-Terms declaration, pinned by
// TestDeclarationSetZeroTermsDeclaresArityZeroOnly above) and must not reject
// facts of p at any real arity. DocOnly declarations exist purely so a
// predicate is listed in Database.Declarations() for schema display (e.g.
// seminaive's rule-head bookkeeping, or a jsonfacts name+use-only config
// declaration) and must never participate in CheckFact/CheckAtom.
func TestDeclarationSetDocOnlySkipsChecking(t *testing.T) {
	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{Name: "p", DocOnly: true})
	})

	if err := ds.CheckFact(Fact{Name: "p", Terms: []Constant{Integer(1), Integer(2), Integer(3)}}); err != nil {
		t.Errorf("p/3: expected no error for DocOnly declaration, got: %v", err)
	}
	if err := ds.CheckFact(Fact{Name: "p"}); err != nil {
		t.Errorf("p/0: expected no error for DocOnly declaration, got: %v", err)
	}
	if err := ds.CheckAtom("p", []Term{Integer(1), Variable("X")}); err != nil {
		t.Errorf("p/2 atom: expected no error for DocOnly declaration, got: %v", err)
	}
}

// --- TermType bool/null regression tests (bug #14) ---
//
// term.go defines Bool and Null as first-class Constant implementations, but
// TermType had no matching values and CheckConstant's switch had no cases
// for them, so there was no way to declare a term's type as bool/null: a
// genuine Bool or Null constant checked against such a declaration fell
// through the switch to the default "false" case and was always rejected.

func TestTermBoolCheckConstant(t *testing.T) {
	if !TermBool.CheckConstant(Bool(true)) {
		t.Error("TermBool.CheckConstant(Bool(true)): expected true")
	}
	if !TermBool.CheckConstant(Bool(false)) {
		t.Error("TermBool.CheckConstant(Bool(false)): expected true")
	}
	if TermBool.CheckConstant(String("x")) {
		t.Error("TermBool.CheckConstant(String(\"x\")): expected false")
	}
}

func TestTermNullCheckConstant(t *testing.T) {
	if !TermNull.CheckConstant(Null{}) {
		t.Error("TermNull.CheckConstant(Null{}): expected true")
	}
	if TermNull.CheckConstant(String("x")) {
		t.Error("TermNull.CheckConstant(String(\"x\")): expected false")
	}
}

func TestNullAndCompositeJSONAndNilGuards(t *testing.T) {
	// Null marshals to JSON null (not {}).
	b, err := json.Marshal(Null{})
	if err != nil || string(b) != "null" {
		t.Fatalf("json.Marshal(Null{}) = %q, %v; want \"null\"", string(b), err)
	}

	// Nil and zero *Composite never panic and produce safe defaults.
	var nilComp *Composite
	if nilComp.Value() != nil || nilComp.Canonical() != "" || nilComp.String() != "null" || nilComp.Kind() != "" || nilComp.Len() != 0 {
		t.Fatalf("unexpected nil *Composite behavior")
	}
	if _, ok := nilComp.Get("a"); ok {
		t.Fatal("nilComp.Get should return false")
	}
	if _, ok := nilComp.Index(0); ok {
		t.Fatal("nilComp.Index should return false")
	}
	if _, ok := nilComp.Slice(0); ok {
		t.Fatal("nilComp.Slice should return false")
	}
	if TermJSON.CheckConstant(nilComp) {
		t.Fatal("TermJSON must reject nil *Composite")
	}
	if data, err := json.Marshal(nilComp); err != nil || string(data) != "null" {
		t.Fatalf("json.Marshal(nilComp) = %q, %v", string(data), err)
	}
	zeroComp := &Composite{}
	if TermJSON.CheckConstant(zeroComp) {
		t.Fatal("TermJSON must reject zero-value *Composite")
	}
	if data, err := json.Marshal(zeroComp); err != nil || string(data) != "null" {
		t.Fatalf("json.Marshal(zeroComp) = %q, %v", string(data), err)
	}

	// Composite UnmarshalJSON + uint64 preservation + safe accessors.
	var c Composite
	raw := []byte(`{"u":18446744073709551615,"arr":[10,{"nested":true},null]}`)
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("Composite.UnmarshalJSON: %v", err)
	}
	if c.Kind() != "object" || c.Len() != 2 {
		t.Fatalf("Kind=%q Len=%d", c.Kind(), c.Len())
	}
	uVal, ok := c.Get("u")
	if !ok || uVal != Uint(math.MaxUint64) {
		t.Fatalf("Get(u) = %T(%v), %v; want Uint(MaxUint64)", uVal, uVal, ok)
	}
	arrVal, ok := c.Get("arr")
	if !ok {
		t.Fatal("Get(arr) missing")
	}
	arrComp := arrVal.(*Composite)
	if arrComp.Kind() != "array" || arrComp.Len() != 3 {
		t.Fatalf("arr Kind=%q Len=%d", arrComp.Kind(), arrComp.Len())
	}
	elem0, ok := arrComp.Index(0)
	if !ok || elem0 != Integer(10) {
		t.Fatalf("Index(0) = %T(%v), %v", elem0, elem0, ok)
	}
	tail, ok := arrComp.Slice(1)
	if !ok || tail.Canonical() != `[{"nested":true},null]` {
		t.Fatalf("Slice(1) = %v, %v", tail, ok)
	}
	var keys []string
	for k := range c.Items() {
		keys = append(keys, k)
	}
	if len(keys) != 2 || keys[0] != "arr" || keys[1] != "u" {
		t.Fatalf("Items keys = %v", keys)
	}

	// Fact JSON round-trip (including Null, Uint, Composite).
	in := Fact{
		Name: "evt",
		Terms: []Constant{
			String("host1"),
			Integer(-5),
			Uint(math.MaxUint64),
			Float(1.5),
			Bool(true),
			Null{},
			&c,
		},
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal Fact: %v", err)
	}
	var out Fact
	if err := json.Unmarshal(encoded, &out); err != nil {
		t.Fatalf("Unmarshal Fact: %v", err)
	}
	if out.Name != in.Name || len(out.Terms) != len(in.Terms) {
		t.Fatalf("Fact round-trip mismatch: %+v vs %+v", out, in)
	}
	if out.Terms[2] != Uint(math.MaxUint64) || out.Terms[5] != (Null{}) {
		t.Fatalf("Fact uint/null mismatch: %#v", out.Terms)
	}
	if out.Terms[6].(*Composite).Canonical() != c.Canonical() {
		t.Fatalf("Fact composite mismatch: %v vs %v", out.Terms[6], &c)
	}
}

func TestDeclarationSetMethods(t *testing.T) {
	var zero DeclarationSet
	if zero.Len() != 0 {
		t.Fatalf("zero.Len() = %d", zero.Len())
	}
	if _, ok := zero.Lookup("p", 1); ok {
		t.Fatal("zero.Lookup should return false")
	}
	if err := zero.CheckFact(Fact{Name: "p", Terms: []Constant{Integer(1)}}); err != nil {
		t.Fatalf("zero.CheckFact: %v", err)
	}

	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{Name: "b", Terms: []TermDeclaration{{Name: "x", Type: TermUint}}})
		yield(Declaration{Name: "a", Terms: []TermDeclaration{{Name: "x", Type: TermString}}})
	})
	if ds.Len() != 2 {
		t.Fatalf("ds.Len() = %d, want 2", ds.Len())
	}
	if d, ok := ds.Lookup("b", 1); !ok || d.Name != "b" {
		t.Fatalf("ds.Lookup(b, 1) = %+v, %v", d, ok)
	}
	var names []string
	for d := range ds.All() {
		names = append(names, d.Name)
	}
	if len(names) != 2 || names[0] != "a" || names[1] != "b" {
		t.Fatalf("ds.All() order = %v, want [a b]", names)
	}
}

func TestTermTypeCheckConstantAllowsNull(t *testing.T) {
	validTypes := []TermType{
		TermAny, TermString, TermInteger, TermUint,
		TermFloat, TermID, TermJSON, TermBool, TermNull,
	}
	for _, typ := range validTypes {
		if !typ.CheckConstant(Null{}) {
			t.Errorf("%q.CheckConstant(Null{}) = false, want true", typ)
		}
		if !typ.CheckTerm(Null{}) {
			t.Errorf("%q.CheckTerm(Null{}) = false, want true", typ)
		}
	}
	if TermType("bogus").CheckConstant(Null{}) {
		t.Errorf("unknown TermType accepted Null{}")
	}
	if TermString.CheckConstant(Integer(1)) {
		t.Errorf("TermString accepted Integer(1)")
	}
	if TermNull.CheckConstant(String("x")) {
		t.Errorf("TermNull accepted String(\"x\")")
	}

	ds := NewDeclarationSet(func(yield func(Declaration) bool) {
		yield(Declaration{
			Name: "autorun_program",
			Terms: []TermDeclaration{
				{Name: "entity_key", Type: TermString},
				{Name: "norm_path", Type: TermString},
				{Name: "pid", Type: TermInteger},
			},
		})
	})
	if err := ds.CheckAtom("autorun_program", []Term{Variable("Key"), Null{}, Null{}}); err != nil {
		t.Errorf("CheckAtom with Null{} on typed columns failed: %v", err)
	}
	if err := ds.CheckFact(Fact{Name: "autorun_program", Terms: []Constant{String("k1"), Null{}, Null{}}}); err != nil {
		t.Errorf("CheckFact with Null{} on typed columns failed: %v", err)
	}
	if err := ds.CheckAtom("autorun_program", []Term{Variable("Key"), String("ok"), String("bad_pid")}); err == nil {
		t.Errorf("CheckAtom with string in TermInteger column unexpectedly succeeded")
	}
}
