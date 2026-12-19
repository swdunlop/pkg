package seminaive

import (
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/syntax"
)

func TestCheckUndefinedPredicates(t *testing.T) {
	b := memory.NewBuilder()
	b.AddDeclaration(datalog.Declaration{
		Name: "autorun",
		Terms: []datalog.TermDeclaration{
			{Name: "entity_key", Type: datalog.TermString},
			{Name: "autorun_kind", Type: datalog.TermString},
			{Name: "norm_path", Type: datalog.TermString},
		},
	})
	_ = b.AddFact(datalog.Fact{
		Name:  "known_fact",
		Terms: []datalog.Constant{datalog.String("a")},
	})
	db := b.Build()

	rs, err := syntax.ParseAll(`
		helper(K, P) :- autorun(entity_key: K, norm_path: P), @ci_contains(P, "evil"), X is 1 + 1, X > 0.
		uses_fact(X) :- known_fact(X).
		uses_wrong_arity(K) :- autorun(K, "oops").
		attack_hit("T1547.014", Key, "oops", Path) :- nosuch(Key, Path), helper(Key, Path).
		cnt(K, R) :- R = count : nosuch_agg(K, P).
		missing_q(X)?
	`)
	if err != nil {
		t.Fatalf("ParseAll: %v", err)
	}

	eng := New(WithDeclarations(db.Declarations()))
	warns := eng.CheckUndefined(rs, db)
	if len(warns) != 4 {
		t.Fatalf("got %d warnings, want 4: %+v", len(warns), warns)
	}

	// 1. Wrong arity for autorun/2 (known arity 3).
	if warns[0].Pred != "autorun" || warns[0].Arity != 2 || len(warns[0].KnownArities) != 1 || warns[0].KnownArities[0] != 3 {
		t.Errorf("warn[0] = %+v, want autorun/2 with known arities [3]", warns[0])
	}
	if !strings.Contains(warns[0].String(), "known arities for autorun: 3") {
		t.Errorf("warn[0].String() = %q, want known arities hint", warns[0].String())
	}

	// 2. Undefined nosuch/2 in attack_hit/4.
	if warns[1].Pred != "nosuch" || warns[1].Arity != 2 || warns[1].RuleHead != "attack_hit" || warns[1].RuleArity != 4 {
		t.Errorf("warn[1] = %+v, want nosuch/2 in attack_hit/4", warns[1])
	}

	// 3. Undefined nosuch_agg/2 in aggregate rule cnt/2.
	if warns[2].Pred != "nosuch_agg" || warns[2].Arity != 2 || warns[2].RuleHead != "cnt" || warns[2].RuleArity != 2 {
		t.Errorf("warn[2] = %+v, want nosuch_agg/2 in cnt/2", warns[2])
	}

	// 4. Undefined missing_q/1 in query.
	if warns[3].Pred != "missing_q" || warns[3].Arity != 1 || warns[3].RuleHead != "" {
		t.Errorf("warn[3] = %+v, want missing_q/1 in query", warns[3])
	}
}
