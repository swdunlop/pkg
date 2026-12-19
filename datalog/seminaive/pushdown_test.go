package seminaive_test

import (
	"context"
	"errors"
	"iter"
	"strings"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

type spyPushdownDB struct {
	tables   map[datalog.PredArity][][]datalog.Constant
	decls    []datalog.Declaration
	rowEst   map[datalog.PredArity]int64
	queries  []datalog.PushdownQuery
	failPred string
	failErr  error
}

var (
	_ datalog.PushdownDatabase = (*spyPushdownDB)(nil)
	_ datalog.CountedDatabase  = (*spyPushdownDB)(nil)
	_ datalog.RowEstimator     = (*spyPushdownDB)(nil)
)

func (s *spyPushdownDB) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		for pa := range s.tables {
			if !yield(pa.Name, pa.Arity) {
				return
			}
		}
	}
}

func (s *spyPushdownDB) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		for _, d := range s.decls {
			if !yield(d) {
				return
			}
		}
	}
}

func (s *spyPushdownDB) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		for _, row := range s.tables[datalog.PredArity{Name: pred, Arity: arity}] {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (s *spyPushdownDB) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		for _, row := range s.tables[datalog.PredArity{Name: pred, Arity: len(terms)}] {
			ok := true
			for i, t := range terms {
				if c, isConst := t.(datalog.Constant); isConst && row[i] != c {
					ok = false
					break
				}
			}
			if ok && !yield(row, nil) {
				return
			}
		}
	}
}

func (s *spyPushdownDB) FactCount(pred string, arity int) int64 {
	return int64(len(s.tables[datalog.PredArity{Name: pred, Arity: arity}]))
}

func (s *spyPushdownDB) PredicateCounts() iter.Seq2[datalog.PredArity, int64] {
	return func(yield func(datalog.PredArity, int64) bool) {
		for pa, rows := range s.tables {
			if !yield(pa, int64(len(rows))) {
				return
			}
		}
	}
}

func (s *spyPushdownDB) EstimateRows(pred string, arity int) (int64, bool) {
	if s.rowEst != nil {
		if n, ok := s.rowEst[datalog.PredArity{Name: pred, Arity: arity}]; ok {
			return n, true
		}
	}
	rows, ok := s.tables[datalog.PredArity{Name: pred, Arity: arity}]
	if !ok {
		return 0, false
	}
	return int64(len(rows)), true
}

func (s *spyPushdownDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	s.queries = append(s.queries, q)
	return func(yield func([]datalog.Constant, error) bool) {
		if s.failPred != "" && q.Predicate == s.failPred {
			yield(nil, s.failErr)
			return
		}
		for _, row := range s.tables[datalog.PredArity{Name: q.Predicate, Arity: q.Arity}] {
			if !spyMatch(row, q) {
				continue
			}
			out := make([]datalog.Constant, len(row))
			for i := range row {
				if len(q.Projected) == len(row) && !q.Projected[i] {
					out[i] = datalog.Null{}
				} else {
					out[i] = row[i]
				}
			}
			if !yield(out, nil) {
				return
			}
		}
	}
}

func spyMatch(row []datalog.Constant, q datalog.PushdownQuery) bool {
	for _, bt := range q.Bound {
		matched := false
		for _, v := range bt.Values {
			if row[bt.Position] == v {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, rt := range q.Ranges {
		if rt.Prefix != "" {
			s, ok := row[rt.Position].(datalog.String)
			if !ok || !strings.HasPrefix(string(s), rt.Prefix) {
				return false
			}
		}
		if rt.Min != nil {
			if li, ok1 := row[rt.Position].(datalog.Integer); ok1 {
				if ri, ok2 := rt.Min.(datalog.Integer); ok2 {
					if li < ri || (li == ri && !rt.MinInclusive) {
						return false
					}
				}
			}
		}
		if rt.Max != nil {
			if li, ok1 := row[rt.Position].(datalog.Integer); ok1 {
				if ri, ok2 := rt.Max.(datalog.Integer); ok2 {
					if li > ri || (li == ri && !rt.MaxInclusive) {
						return false
					}
				}
			}
		}
	}
	return true
}

func TestPushdownPerStratumDerivedAnchorAndLayeredOutput(t *testing.T) {
	edb := &spyPushdownDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "process", Arity: 4}: {
				{datalog.Integer(1), datalog.Integer(0), datalog.String("/usr/bin/sshd"), datalog.String("sshd")},
				{datalog.Integer(2), datalog.Integer(1), datalog.String("/tmp/implant"), datalog.String("implant")},
			},
			{Name: "files", Arity: 3}: {
				{datalog.String("/usr/bin/sshd"), datalog.Integer(50000), datalog.String("hash_sshd")},
				{datalog.String("/tmp/implant"), datalog.Integer(1234), datalog.String("hash_implant")},
				{datalog.String("/etc/passwd"), datalog.Integer(2000), datalog.String("hash_passwd")},
			},
			{Name: "unused_huge", Arity: 2}: {
				{datalog.String("never"), datalog.Integer(1)},
			},
		},
	}

	rulesSrc := `
		implant_path(Path) :- process(?, ?, Path, ?), @starts_with(Path, "/tmp/").
		implant_on_disk(Path, Sha) :- implant_path(Path), files(Path, ?, Sha).
	`
	rs, err := syntax.ParseAll(rulesSrc)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}

	// Verify derived output.
	var got [][]datalog.Constant
	for row, _ := range out.Facts(context.Background(), "implant_on_disk", 2) {
		got = append(got, row)
	}
	if len(got) != 1 || got[0][0] != datalog.String("/tmp/implant") || got[0][1] != datalog.String("hash_implant") {
		t.Fatalf("implant_on_disk = %v", got)
	}

	// Verify pushdown queries issued:
	// 1. unused_huge was NEVER queried.
	// 2. process got Prefix="/tmp/" and Projected=[false, false, true, false].
	// 3. files got Bound[0]=["/tmp/implant"] and Projected=[true, false, true].
	if len(edb.queries) != 2 {
		t.Fatalf("expected 2 pushdown queries, got %d: %+v", len(edb.queries), edb.queries)
	}
	qProc := edb.queries[0]
	if qProc.Predicate != "process" || len(qProc.Ranges) != 1 || qProc.Ranges[0].Prefix != "/tmp/" {
		t.Fatalf("unexpected process pushdown query: %+v", qProc)
	}
	if len(qProc.Projected) != 4 || qProc.Projected[0] || qProc.Projected[1] || !qProc.Projected[2] || qProc.Projected[3] {
		t.Fatalf("unexpected process projection: %v", qProc.Projected)
	}

	qFiles := edb.queries[1]
	if qFiles.Predicate != "files" || len(qFiles.Bound) != 1 || qFiles.Bound[0].Position != 0 ||
		len(qFiles.Bound[0].Values) != 1 || qFiles.Bound[0].Values[0] != datalog.String("/tmp/implant") {
		t.Fatalf("unexpected files pushdown query: %+v", qFiles)
	}
	if len(qFiles.Projected) != 3 || !qFiles.Projected[0] || qFiles.Projected[1] || !qFiles.Projected[2] {
		t.Fatalf("unexpected files projection: %v", qFiles)
	}

	// Verify layered output database serves ALL 3 rows of `files/3` (not just the
	// 1 row pushed down during Transform) and reports O(1) counts!
	filesCount := 0
	for range out.Facts(context.Background(), "files", 3) {
		filesCount++
	}
	if filesCount != 3 {
		t.Fatalf("layered output Facts(files/3) returned %d rows, want 3 (must delegate to full EDB)", filesCount)
	}
	cd, ok := out.(datalog.CountedDatabase)
	if !ok {
		t.Fatalf("layered output should implement CountedDatabase")
	}
	if cd.FactCount("files", 3) != 3 || cd.FactCount("implant_on_disk", 2) != 1 {
		t.Fatalf("FactCount mismatch: files=%d derived=%d", cd.FactCount("files", 3), cd.FactCount("implant_on_disk", 2))
	}
}

func TestPushdownSingleRuleSmallestFirstAndDeltaStrata(t *testing.T) {
	edb := &spyPushdownDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "small_proc", Arity: 1}: {
				{datalog.String("/tmp/a")},
			},
			{Name: "other_proc", Arity: 1}: {
				{datalog.String("/tmp/a")},
				{datalog.String("/tmp/b")},
			},
			{Name: "huge_files", Arity: 2}: {
				{datalog.String("/tmp/a"), datalog.String("ha")},
				{datalog.String("/tmp/b"), datalog.String("hb")},
				{datalog.String("/usr/bin/ls"), datalog.String("hls")},
			},
		},
		rowEst: map[datalog.PredArity]int64{
			{Name: "small_proc", Arity: 1}: 10,
			{Name: "other_proc", Arity: 1}: 20,
			{Name: "huge_files", Arity: 2}: 3_000_000,
		},
	}

	// Single-rule EDB-to-EDB join (small_proc must be fetched BEFORE huge_files),
	// followed by a later stratum probing huge_files with {/tmp/a, /tmp/b}
	// (delta dedup should only fetch /tmp/b!).
	rs, err := syntax.ParseAll(`
		hit1(P, H) :- small_proc(P), huge_files(P, H).
		seed2(P) :- hit1(?, ?), other_proc(P).
		hit2(P, H) :- seed2(P), huge_files(P, H).
	`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}

	var hit2 []string
	for row, _ := range out.Facts(context.Background(), "hit2", 2) {
		hit2 = append(hit2, string(row[1].(datalog.String)))
	}
	if len(hit2) != 2 {
		t.Fatalf("hit2 = %v, want 2 rows", hit2)
	}

	// Check huge_files queries: first bound to ["/tmp/a"], second delta-bound ONLY to ["/tmp/b"]!
	var fileQueries []datalog.PushdownQuery
	for _, q := range edb.queries {
		if q.Predicate == "huge_files" {
			fileQueries = append(fileQueries, q)
		}
	}
	if len(fileQueries) != 2 {
		t.Fatalf("expected 2 huge_files queries, got %d: %+v", len(fileQueries), fileQueries)
	}
	if len(fileQueries[0].Bound) != 1 || len(fileQueries[0].Bound[0].Values) != 1 || fileQueries[0].Bound[0].Values[0] != datalog.String("/tmp/a") {
		t.Fatalf("first huge_files query not anchored by small_proc: %+v", fileQueries[0])
	}
	if len(fileQueries[1].Bound) != 1 || len(fileQueries[1].Bound[0].Values) != 1 || fileQueries[1].Bound[0].Values[0] != datalog.String("/tmp/b") {
		t.Fatalf("second huge_files query did not delta-dedup /tmp/a: %+v", fileQueries[1])
	}
}

func TestPushdownAggregateCountAndProvenanceSafety(t *testing.T) {
	edb := &spyPushdownDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "files", Arity: 3}: {
				{datalog.String("/tmp"), datalog.String("a"), datalog.Integer(10)},
				{datalog.String("/tmp"), datalog.String("b"), datalog.Integer(20)},
				{datalog.String("/etc"), datalog.String("c"), datalog.Integer(30)},
			},
		},
	}

	// Aggregate count with wildcards MUST NOT collapse (dir, "a", 10) and (dir, "b", 20)!
	rs, err := syntax.ParseAll(`
		dir_count(D, N) :- N = count : files(D, ?, ?).
	`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), edb)
	if err != nil {
		t.Fatal(err)
	}
	prov, _ := seminaive.ProvenanceOf(out)

	got := map[string]int64{}
	for row, _ := range out.Facts(context.Background(), "dir_count", 2) {
		got[string(row[0].(datalog.String))] = int64(row[1].(datalog.Integer))
	}
	if got["/tmp"] != 2 || got["/etc"] != 1 {
		t.Fatalf("dir_count = %v, want {/tmp:2, /etc:1}", got)
	}

	// Provenance explains both the derived aggregate fact AND base EDB facts.
	if d, ok := prov.Explain(datalog.Fact{Name: "dir_count", Terms: []datalog.Constant{datalog.String("/tmp"), datalog.Integer(2)}}); !ok || !d.Aggregate {
		t.Fatalf("expected aggregate provenance, got ok=%v %+v", ok, d)
	}
	if d, ok := prov.Explain(datalog.Fact{Name: "files", Terms: []datalog.Constant{datalog.String("/etc"), datalog.String("c"), datalog.Integer(30)}}); !ok || !d.Base {
		t.Fatalf("expected base EDB provenance, got ok=%v %+v", ok, d)
	}
}

func TestPushdownErrorPropagation(t *testing.T) {
	wantErr := errors.New("s3 access denied")
	edb := &spyPushdownDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "files", Arity: 2}: {{datalog.String("/a"), datalog.Integer(1)}},
		},
		failPred: "files",
		failErr:  wantErr,
	}

	rs, err := syntax.ParseAll(`r(P) :- files(P, ?).`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tr.Transform(context.Background(), edb)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected error wrapping %v, got %v", wantErr, err)
	}
}
