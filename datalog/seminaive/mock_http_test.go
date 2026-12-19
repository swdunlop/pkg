package seminaive_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

type ctxMetaKey struct{}

type requestMeta struct {
	Traceparent string
	BearerToken string
}

// mockHTTPEDB exercises the public PushdownDatabase, SubqueryDatabase,
// ExplainableDatabase, and JSON wire codecs over a real httptest.Server,
// demonstrating application-provided HTTPClient and BeforeRequest hooks for
// OTEL trace propagation and per-request auth tokens.
type mockHTTPEDB struct {
	baseURL       string
	locality      string
	client        *http.Client
	beforeRequest func(ctx context.Context, req *http.Request) error
	decls         []datalog.Declaration
}

var (
	_ datalog.Database              = (*mockHTTPEDB)(nil)
	_ datalog.PushdownDatabase      = (*mockHTTPEDB)(nil)
	_ seminaive.SubqueryDatabase    = (*mockHTTPEDB)(nil)
	_ seminaive.ExplainableDatabase = (*mockHTTPEDB)(nil)
)

func (c *mockHTTPEDB) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		for _, d := range c.decls {
			if !yield(d.Name, len(d.Terms)) {
				return
			}
		}
	}
}

func (c *mockHTTPEDB) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		for _, d := range c.decls {
			if !yield(d) {
				return
			}
		}
	}
}

func (c *mockHTTPEDB) Locality(pred string, arity int) string {
	for _, d := range c.decls {
		if d.Name == pred && len(d.Terms) == arity {
			return c.locality
		}
	}
	return ""
}

func (c *mockHTTPEDB) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	return c.QueryPushdown(ctx, datalog.PushdownQuery{Predicate: pred, Arity: arity})
}

func (c *mockHTTPEDB) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	q := datalog.PushdownQuery{Predicate: pred, Arity: len(terms)}
	for i, t := range terms {
		if con, ok := t.(datalog.Constant); ok {
			q.Bound = append(q.Bound, datalog.BoundTerm{Position: i, Values: []datalog.Constant{con}})
		}
	}
	return c.QueryPushdown(ctx, q)
}

func (c *mockHTTPEDB) doJSON(ctx context.Context, path string, reqBody any, respBody any) (int, error) {
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.beforeRequest != nil {
		if err := c.beforeRequest(ctx, req); err != nil {
			return 0, err
		}
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, fmt.Errorf("remote HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if err := json.NewDecoder(resp.Body).Decode(respBody); err != nil {
		return resp.StatusCode, err
	}
	return resp.StatusCode, nil
}

func (c *mockHTTPEDB) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		var wireRows [][]json.RawMessage
		if _, err := c.doJSON(ctx, "/query", q, &wireRows); err != nil {
			yield(nil, err)
			return
		}
		for _, wr := range wireRows {
			row := make([]datalog.Constant, len(wr))
			for i, elem := range wr {
				v, err := datalog.ParseJSON(elem)
				if err != nil {
					yield(nil, err)
					return
				}
				row[i] = v
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (c *mockHTTPEDB) QuerySubquery(ctx context.Context, sq seminaive.Subquery) iter.Seq2[[]datalog.Constant, error] {
	return func(yield func([]datalog.Constant, error) bool) {
		var wireRows [][]json.RawMessage
		if _, err := c.doJSON(ctx, "/subquery", sq, &wireRows); err != nil {
			yield(nil, err)
			return
		}
		for _, wr := range wireRows {
			row := make([]datalog.Constant, len(wr))
			for i, elem := range wr {
				v, err := datalog.ParseJSON(elem)
				if err != nil {
					yield(nil, err)
					return
				}
				row[i] = v
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

func (c *mockHTTPEDB) ExplainFact(ctx context.Context, fact datalog.Fact, opts ...seminaive.TreeOption) (seminaive.Derivation, bool, error) {
	reqPayload := struct {
		Fact   datalog.Fact         `json:"fact"`
		Config seminaive.TreeConfig `json:"config"`
	}{
		Fact:   fact,
		Config: seminaive.ResolveTreeOptions(opts...),
	}
	var resp struct {
		Found      bool                 `json:"found"`
		Derivation seminaive.Derivation `json:"derivation"`
	}
	if _, err := c.doJSON(ctx, "/explain", reqPayload, &resp); err != nil {
		return seminaive.Derivation{}, false, err
	}
	return resp.Derivation, resp.Found, nil
}

// startMockRemoteDatalogServer runs a real httptest.Server backed by a second
// seminaive.Engine + Provenance, verifying auth and OTEL traceparent headers on
// every request and counting endpoint hits.
type mockRemoteServerStats struct {
	mu            sync.Mutex
	queryHits     int
	subqueryHits  int
	explainHits   int
	seenTraces    []string
	lastSubquery  seminaive.Subquery
}

func startMockRemoteDatalogServer(t *testing.T, remoteRulesSrc string, remoteBase datalog.Database, wantToken string) (*httptest.Server, *mockRemoteServerStats) {
	t.Helper()
	rs, err := syntax.ParseAll(remoteRulesSrc)
	if err != nil {
		t.Fatalf("remote ParseAll: %v", err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatalf("remote Compile: %v", err)
	}
	remoteOut, err := tr.Transform(context.Background(), remoteBase)
	if err != nil {
		t.Fatalf("remote Transform: %v", err)
	}
	remoteProv, ok := seminaive.ProvenanceOf(remoteOut)
	if !ok {
		t.Fatal("remote ProvenanceOf returned false")
	}

	stats := &mockRemoteServerStats{}
	mux := http.NewServeMux()

	requireAuthAndTrace := func(w http.ResponseWriter, r *http.Request) bool {
		if got := r.Header.Get("Authorization"); got != "Bearer "+wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return false
		}
		tp := r.Header.Get("Traceparent")
		if tp == "" {
			http.Error(w, "missing traceparent", http.StatusBadRequest)
			return false
		}
		stats.mu.Lock()
		stats.seenTraces = append(stats.seenTraces, tp)
		stats.mu.Unlock()
		return true
	}

	mux.HandleFunc("/query", func(w http.ResponseWriter, r *http.Request) {
		if !requireAuthAndTrace(w, r) {
			return
		}
		var q datalog.PushdownQuery
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stats.mu.Lock()
		stats.queryHits++
		stats.mu.Unlock()

		var rows [][]datalog.Constant
		for row, err := range seminaive.New().QueryPushdown(r.Context(), rs, q, remoteBase) {
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			rows = append(rows, row)
		}
		_ = json.NewEncoder(w).Encode(rows)
	})

	mux.HandleFunc("/subquery", func(w http.ResponseWriter, r *http.Request) {
		if !requireAuthAndTrace(w, r) {
			return
		}
		var sq seminaive.Subquery
		if err := json.NewDecoder(r.Body).Decode(&sq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stats.mu.Lock()
		stats.subqueryHits++
		stats.lastSubquery = sq
		stats.mu.Unlock()

		res, err := seminaive.New().QuerySeeded(r.Context(), rs, sq, remoteBase)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(res.Rows)
	})

	mux.HandleFunc("/explain", func(w http.ResponseWriter, r *http.Request) {
		if !requireAuthAndTrace(w, r) {
			return
		}
		var reqPayload struct {
			Fact   datalog.Fact         `json:"fact"`
			Config seminaive.TreeConfig `json:"config"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqPayload); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stats.mu.Lock()
		stats.explainHits++
		stats.mu.Unlock()

		d, found, err := remoteProv.ExplainTreeContext(r.Context(), reqPayload.Fact, reqPayload.Config.Options()...)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			Found      bool                 `json:"found"`
			Derivation seminaive.Derivation `json:"derivation"`
		}{Found: found, Derivation: d})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, stats
}

func TestMockHTTPRemoteSubqueryPushdownWithHooks(t *testing.T) {
	// Remote server owns remote_proc/3 and remote_alert/3.
	rb := memory.NewBuilder()
	_ = rb.AddFact(datalog.Fact{Name: "remote_proc", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(10), datalog.String("evil.exe")}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_proc", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(20), datalog.String("notepad.exe")}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_proc", Terms: []datalog.Constant{datalog.String("h9"), datalog.Integer(99), datalog.String("other.exe")}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_alert", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(10), datalog.Integer(95)}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_alert", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(20), datalog.Integer(30)}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_alert", Terms: []datalog.Constant{datalog.String("h9"), datalog.Integer(99), datalog.Integer(99)}})

	srv, stats := startMockRemoteDatalogServer(t, "", rb.Build(), "secret-tok")

	remoteClient := &mockHTTPEDB{
		baseURL:  srv.URL,
		locality: "remote-cluster-a",
		client:   srv.Client(),
		beforeRequest: func(ctx context.Context, req *http.Request) error {
			meta, ok := ctx.Value(ctxMetaKey{}).(requestMeta)
			if !ok {
				return errors.New("missing request metadata in context")
			}
			req.Header.Set("Traceparent", meta.Traceparent)
			req.Header.Set("Authorization", "Bearer "+meta.BearerToken)
			return nil
		},
		decls: []datalog.Declaration{
			{Name: "remote_proc", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "pid"}, {Name: "exe"}}},
			{Name: "remote_alert", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "pid"}, {Name: "score"}}},
		},
	}

	// Local DB owns local_host/1.
	lb := memory.NewBuilder()
	_ = lb.AddFact(datalog.Fact{Name: "local_host", Terms: []datalog.Constant{datalog.String("h1")}})

	fed := datalog.NewFederated(lb.Build(), remoteClient)

	rs, err := syntax.ParseAll(`
high_alert(Host, Exe, Score) :-
    local_host(Host),
    remote_proc(Host, Pid, Exe),
    remote_alert(Host, Pid, Score),
    Score >= 80.
`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.WithValue(context.Background(), ctxMetaKey{}, requestMeta{
		Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		BearerToken: "secret-tok",
	})
	out, err := tr.Transform(ctx, fed)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	// Must have executed as ONE /subquery call and ZERO /query calls!
	stats.mu.Lock()
	qHits, sqHits, traces, lastSQ := stats.queryHits, stats.subqueryHits, slices.Clone(stats.seenTraces), stats.lastSubquery
	stats.mu.Unlock()

	if sqHits != 1 || qHits != 0 {
		t.Fatalf("HTTP hits: subquery=%d query=%d, want subquery=1 query=0", sqHits, qHits)
	}
	if !slices.Equal(lastSQ.SeedVars, []string{"Host"}) || len(lastSQ.SeedTuples) != 1 || lastSQ.SeedTuples[0][0] != datalog.String("h1") {
		t.Errorf("lastSubquery seeds = %v / %v, want Host=[[h1]]", lastSQ.SeedVars, lastSQ.SeedTuples)
	}
	// Intermediate Pid must NOT be projected over the wire!
	if slices.Contains(lastSQ.Vars, "Pid") {
		t.Errorf("intermediate variable Pid was projected over the wire: %v", lastSQ.Vars)
	}
	if len(traces) != 1 || traces[0] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Errorf("traces = %v", traces)
	}

	// Verify exact output row AND no leaked synthetic _subq_0 predicate.
	var got []string
	for row, err := range out.Facts(ctx, "high_alert", 3) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s:%s:%v", row[0], row[1], row[2]))
	}
	if !slices.Equal(got, []string{`"h1":"evil.exe":95`}) {
		t.Errorf("high_alert = %v, want [\"h1\":\"evil.exe\":95]", got)
	}
	for pred := range out.Predicates() {
		if strings.HasPrefix(pred, "_subq_") {
			t.Errorf("synthetic predicate %q leaked into output database", pred)
		}
	}

	// Missing auth context must abort inside BeforeRequest before hitting the server.
	if _, err := tr.Transform(context.Background(), fed); err == nil || !strings.Contains(err.Error(), "missing request metadata") {
		t.Errorf("Transform without ctx meta = %v, want BeforeRequest error", err)
	}
}

func TestMockHTTPFederatedProvenanceAndDeduplication(t *testing.T) {
	// Remote server derives fleet_flagged(Hash, Reason) via a documented rule.
	rb := memory.NewBuilder()
	_ = rb.AddFact(datalog.Fact{Name: "ti_feed", Terms: []datalog.Constant{datalog.String("deadbeef"), datalog.String("known_c2")}})
	remoteRules := `
%% Flagged by fleet threat intelligence feed
fleet_flagged(Hash, Reason) :- ti_feed(Hash, Reason).
`
	srv, stats := startMockRemoteDatalogServer(t, remoteRules, rb.Build(), "prov-tok")

	remoteClient := &mockHTTPEDB{
		baseURL:  srv.URL,
		locality: "remote-intel",
		client:   srv.Client(),
		beforeRequest: func(ctx context.Context, req *http.Request) error {
			meta, ok := ctx.Value(ctxMetaKey{}).(requestMeta)
			if !ok {
				return errors.New("missing request metadata")
			}
			req.Header.Set("Traceparent", meta.Traceparent)
			req.Header.Set("Authorization", "Bearer "+meta.BearerToken)
			return nil
		},
		decls: []datalog.Declaration{
			{Name: "fleet_flagged", Terms: []datalog.TermDeclaration{{Name: "hash"}, {Name: "reason"}}},
		},
	}

	// Local DB has TWO files with the SAME flagged hash, joined into one
	// summary fact so the derivation tree references fleet_flagged("deadbeef", "known_c2") TWICE.
	lb := memory.NewBuilder()
	_ = lb.AddFact(datalog.Fact{Name: "local_file", Terms: []datalog.Constant{datalog.String("h1"), datalog.String("deadbeef")}})
	_ = lb.AddFact(datalog.Fact{Name: "local_file", Terms: []datalog.Constant{datalog.String("h2"), datalog.String("deadbeef")}})
	fed := datalog.NewFederated(lb.Build(), remoteClient)

	localRS, err := syntax.ParseAll(`
local_hit(Host, Hash, Reason) :- local_file(Host, Hash), fleet_flagged(Hash, Reason).
shared_campaign(H1, H2, Hash) :- local_hit(H1, Hash, R), local_hit(H2, Hash, R), H1 < H2.
`)
	if err != nil {
		t.Fatal(err)
	}

	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(localRS)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.WithValue(context.Background(), ctxMetaKey{}, requestMeta{
		Traceparent: "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
		BearerToken: "prov-tok",
	})
	out, err := tr.Transform(ctx, fed)
	if err != nil {
		t.Fatalf("Transform with provenance: %v", err)
	}
	prov, ok := seminaive.ProvenanceOf(out)
	if !ok {
		t.Fatal("ProvenanceOf returned false")
	}

	// Explain shared_campaign("h1", "h2", "deadbeef") using a fresh traceparent
	// on ExplainTreeContext: verify remote tree is stitched AND /explain is
	// called ONLY ONCE despite fleet_flagged appearing under both local_hit branches!
	explainCtx := context.WithValue(context.Background(), ctxMetaKey{}, requestMeta{
		Traceparent: "00-cccccccccccccccccccccccccccccccc-dddddddddddddddd-01",
		BearerToken: "prov-tok",
	})
	d, found, err := prov.ExplainTreeContext(explainCtx, datalog.Fact{
		Name: "shared_campaign",
		Terms: []datalog.Constant{
			datalog.String("h1"), datalog.String("h2"), datalog.String("deadbeef"),
		},
	})
	if err != nil || !found {
		t.Fatalf("ExplainTreeContext = (%v, %v), want (true, nil)", found, err)
	}

	stats.mu.Lock()
	expHits := stats.explainHits
	traces := slices.Clone(stats.seenTraces)
	stats.mu.Unlock()

	if expHits != 1 {
		t.Errorf("remote /explain hits = %d, want 1 (second occurrence should dedup as Repeated)", expHits)
	}
	if !slices.Contains(traces, "00-cccccccccccccccccccccccccccccccc-dddddddddddddddd-01") {
		t.Errorf("explain traceparent not propagated: %v", traces)
	}

	rendered := d.Narrative()
	if !strings.Contains(rendered, "Flagged by fleet threat intelligence feed") {
		t.Errorf("stitched narrative missing remote rule doc:\n%s", rendered)
	}
	if !strings.Contains(rendered, "ti_feed(\"deadbeef\", \"known_c2\")") {
		t.Errorf("stitched narrative missing remote base fact leaf:\n%s", rendered)
	}
	if !strings.Contains(rendered, "[see above]") {
		t.Errorf("stitched narrative missing [see above] dedup on second remote occurrence:\n%s", rendered)
	}
}

func TestMockHTTPProvenanceDisablesSubqueryCollapseAndRoundTripsJSON(t *testing.T) {
	// Verify Subquery JSON round-trip directly.
	stmt, err := syntax.ParseStatement(`remote_proc(Host, Pid, Exe), remote_alert(Host, Pid, Score), Score >= 80?`)
	if err != nil {
		t.Fatal(err)
	}
	origSQ := seminaive.Subquery{
		Query:      *stmt.(*syntax.Query),
		Vars:       []string{"Host", "Exe", "Score"},
		SeedVars:   []string{"Host"},
		SeedTuples: [][]datalog.Constant{{datalog.String("h1")}},
	}
	raw, err := json.Marshal(origSQ)
	if err != nil {
		t.Fatalf("Marshal Subquery: %v", err)
	}
	var decodedSQ seminaive.Subquery
	if err := json.Unmarshal(raw, &decodedSQ); err != nil {
		t.Fatalf("Unmarshal Subquery: %v", err)
	}
	if decodedSQ.Query.String() != origSQ.Query.String() ||
		!slices.Equal(decodedSQ.Vars, origSQ.Vars) ||
		!slices.Equal(decodedSQ.SeedVars, origSQ.SeedVars) ||
		len(decodedSQ.SeedTuples) != 1 || decodedSQ.SeedTuples[0][0] != datalog.String("h1") {
		t.Fatalf("Subquery round-trip mismatch: %+v vs %+v", decodedSQ, origSQ)
	}

	// Verify WithProvenance falls back to single-predicate /query (0 /subquery calls)
	// so intermediate remote body facts remain present in ExplainTreeContext.
	rb := memory.NewBuilder()
	_ = rb.AddFact(datalog.Fact{Name: "remote_proc", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(10), datalog.String("evil.exe")}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_alert", Terms: []datalog.Constant{datalog.String("h1"), datalog.Integer(10), datalog.Integer(95)}})
	srv, stats := startMockRemoteDatalogServer(t, "", rb.Build(), "tok2")

	remoteClient := &mockHTTPEDB{
		baseURL:  srv.URL,
		locality: "remote-cluster-b",
		client:   srv.Client(),
		beforeRequest: func(ctx context.Context, req *http.Request) error {
			req.Header.Set("Traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
			req.Header.Set("Authorization", "Bearer tok2")
			return nil
		},
		decls: []datalog.Declaration{
			{Name: "remote_proc", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "pid"}, {Name: "exe"}}},
			{Name: "remote_alert", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "pid"}, {Name: "score"}}},
		},
	}

	rs, err := syntax.ParseAll(`
high_alert(Host, Exe, Score) :-
    remote_proc(Host, Pid, Exe),
    remote_alert(Host, Pid, Score),
    Score >= 80.
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), remoteClient)
	if err != nil {
		t.Fatalf("Transform: %v", err)
	}

	stats.mu.Lock()
	sqHits, qHits := stats.subqueryHits, stats.queryHits
	stats.mu.Unlock()
	if sqHits != 0 || qHits != 2 {
		t.Fatalf("WithProvenance HTTP hits: subquery=%d query=%d, want subquery=0 query=2", sqHits, qHits)
	}

	prov, ok := seminaive.ProvenanceOf(out)
	if !ok {
		t.Fatal("ProvenanceOf returned false")
	}
	d, found, err := prov.ExplainTreeContext(context.Background(), datalog.Fact{
		Name: "high_alert",
		Terms: []datalog.Constant{
			datalog.String("h1"), datalog.String("evil.exe"), datalog.Integer(95),
		},
	})
	if err != nil || !found {
		t.Fatalf("ExplainTreeContext = (%v, %v)", found, err)
	}
	if len(d.Body) != 2 || d.Body[0].Fact.Name != "remote_proc" || d.Body[1].Fact.Name != "remote_alert" {
		t.Errorf("expected both intermediate remote body facts in derivation, got %+v", d.Body)
	}
}

func TestMockHTTPTreeConfigBudgetBaseDedupAndExplainByKey(t *testing.T) {
	// A1 + B1a + B1b + B1c + B3c regression:
	// - TreeConfig MaxDepth/MaxNodes forwarded over /explain
	// - Frontier remote leaves marked Truncated (not false Base) without extra RPCs
	// - Repeated remote base facts issue ONLY 1 /explain call (cached remoteConfirmedBase)
	// - ExplainByKeyContext / ExplainTreeByKeyContext expand remote derivations
	// - Derivation.UnmarshalJSON defaults omitted rule_index to -1
	var dec seminaive.Derivation
	if err := json.Unmarshal([]byte(`{"fact":{"name":"a","terms":["x"]},"base":true}`), &dec); err != nil {
		t.Fatal(err)
	}
	if dec.RuleIndex != -1 {
		t.Errorf("omitted rule_index decoded to %d, want -1", dec.RuleIndex)
	}
	if err := json.Unmarshal([]byte(`{"fact":{"name":"a","terms":["x"]},"rule_index":0}`), &dec); err != nil {
		t.Fatal(err)
	}
	if dec.RuleIndex != 0 {
		t.Errorf("explicit rule_index:0 decoded to %d, want 0", dec.RuleIndex)
	}

	rb := memory.NewBuilder()
	_ = rb.AddFact(datalog.Fact{Name: "leaf_src", Terms: []datalog.Constant{datalog.String("k1")}})
	_ = rb.AddFact(datalog.Fact{Name: "raw_base", Terms: []datalog.Constant{datalog.String("b1")}})
	remoteRules := `
mid(X) :- leaf_src(X).
top_remote(X) :- mid(X).
`
	srv, stats := startMockRemoteDatalogServer(t, remoteRules, rb.Build(), "budget-tok")
	remoteClient := &mockHTTPEDB{
		baseURL:  srv.URL,
		locality: "remote-budget",
		client:   srv.Client(),
		beforeRequest: func(ctx context.Context, req *http.Request) error {
			req.Header.Set("Traceparent", "00-11111111111111111111111111111111-3333333333333333-01")
			req.Header.Set("Authorization", "Bearer budget-tok")
			return nil
		},
		decls: []datalog.Declaration{
			{Name: "top_remote", Terms: []datalog.TermDeclaration{{Name: "x"}}},
			{Name: "raw_base", Terms: []datalog.TermDeclaration{{Name: "x"}}},
		},
	}

	localRS, err := syntax.ParseAll(`
local_wrap(X) :- top_remote(X).
dup_base(X, "a") :- raw_base(X).
dup_base(X, "b") :- raw_base(X).
pair_base(X) :- dup_base(X, "a"), dup_base(X, "b").
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New(seminaive.WithProvenance()).Compile(localRS)
	if err != nil {
		t.Fatal(err)
	}
	out, err := tr.Transform(context.Background(), remoteClient)
	if err != nil {
		t.Fatal(err)
	}
	prov, ok := seminaive.ProvenanceOf(out)
	if !ok {
		t.Fatal("missing provenance")
	}

	// 1. WithMaxDepth(1): local_wrap (depth 0) -> top_remote (depth 1) hits frontier -> Truncated=true, Base=false, 0 /explain RPCs!
	d1, ok, err := prov.ExplainTreeContext(context.Background(), datalog.Fact{
		Name:  "local_wrap",
		Terms: []datalog.Constant{datalog.String("k1")},
	}, seminaive.WithMaxDepth(1))
	if err != nil || !ok {
		t.Fatalf("ExplainTreeContext(MaxDepth=1) = (%v, %v)", ok, err)
	}
	if len(d1.Body) != 1 || !d1.Body[0].Truncated || d1.Body[0].Base {
		t.Errorf("depth-1 frontier leaf = %+v, want Truncated=true Base=false", d1.Body)
	}
	stats.mu.Lock()
	hitsAfterFrontier := stats.explainHits
	stats.mu.Unlock()
	if hitsAfterFrontier != 0 {
		t.Errorf("frontier truncation still made %d /explain RPCs, want 0", hitsAfterFrontier)
	}

	// 2. WithMaxDepth(2): local_wrap (0) -> top_remote (1, expanded on remote with remDepth=1) -> mid (2, truncated on remote)!
	d2, ok, err := prov.ExplainTreeContext(context.Background(), datalog.Fact{
		Name:  "local_wrap",
		Terms: []datalog.Constant{datalog.String("k1")},
	}, seminaive.WithMaxDepth(2))
	if err != nil || !ok {
		t.Fatalf("ExplainTreeContext(MaxDepth=2) = (%v, %v)", ok, err)
	}
	if len(d2.Body) != 1 || len(d2.Body[0].Body) != 1 || !d2.Body[0].Body[0].Truncated {
		t.Errorf("WithMaxDepth(2) did not propagate budget to remote:\n%s", d2.String())
	}

	// 3. ExplainTreeByKeyContext expands remote derivations cleanly!
	fk, hasKey := prov.FactKey(datalog.Fact{Name: "local_wrap", Terms: []datalog.Constant{datalog.String("k1")}})
	if !hasKey {
		t.Fatal("FactKey(local_wrap) returned false")
	}
	dk, ok, err := prov.ExplainTreeByKeyContext(context.Background(), fk)
	if err != nil || !ok || !strings.Contains(dk.String(), "leaf_src(\"k1\")") {
		t.Errorf("ExplainTreeByKeyContext did not expand remote tree: ok=%v err=%v\n%s", ok, err, dk.String())
	}

	// 4. Repeated remote BASE fact raw_base("b1") under two branches must call /explain ONCE (not twice)!
	stats.mu.Lock()
	hitsBeforeBase := stats.explainHits
	stats.mu.Unlock()
	_, ok, err = prov.ExplainTreeContext(context.Background(), datalog.Fact{
		Name:  "pair_base",
		Terms: []datalog.Constant{datalog.String("b1")},
	})
	if err != nil || !ok {
		t.Fatalf("ExplainTreeContext(pair_base) = (%v, %v)", ok, err)
	}
	stats.mu.Lock()
	baseRPCs := stats.explainHits - hitsBeforeBase
	stats.mu.Unlock()
	if baseRPCs != 1 {
		t.Errorf("repeated remote base fact made %d /explain calls, want 1", baseRPCs)
	}
}

func TestMockHTTPHybridDynamoJSONPatternAndSubqueryValidation(t *testing.T) {
	// A6a + A6b + A7c + B3b + A2 regression:
	// 1. Hybrid httpedb + dynamoedb in one rule (remote subquery anchors DynamoDB!)
	// 2. JSON destructuring pattern {name: N} inside collapsed subquery
	// 3. Subquery empty SeedTuples JSON round-trip & untrusted var validation
	// 4. Chained two-stage Transform preserves /subquery collapsing on pureEDB!

	// Subquery JSON empty SeedTuples round-trip & untrusted validation.
	stmt, err := syntax.ParseStatement(`remote_a(X, Y)?`)
	if err != nil {
		t.Fatal(err)
	}
	emptySQ := seminaive.Subquery{
		Query:      *stmt.(*syntax.Query),
		Vars:       []string{"X"},
		SeedVars:   []string{"X"},
		SeedTuples: [][]datalog.Constant{},
	}
	rawEmpty, err := json.Marshal(emptySQ)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawEmpty), `"seed_tuples":[]`) {
		t.Fatalf("empty SeedTuples omitted in JSON: %s", rawEmpty)
	}
	var decEmpty seminaive.Subquery
	if err := json.Unmarshal(rawEmpty, &decEmpty); err != nil {
		t.Fatal(err)
	}
	if decEmpty.SeedTuples == nil || len(decEmpty.SeedTuples) != 0 {
		t.Fatalf("decoded SeedTuples = %#v, want non-nil empty slice", decEmpty.SeedTuples)
	}

	for _, bad := range []string{
		`{"query":"a(X)?","vars":["?0"]}`,
		`{"query":"a(X)?","vars":["_"]}`,
		`{"query":"a(X)?","vars":["true"]}`,
		`{"query":"a(X)?","vars":["X"],"seed_vars":["X","X"],"seed_tuples":[["a","a"]]}`,
		`{"query":"a(X)?","vars":["X"],"seed_tuples":[[]]}`,
	} {
		var badSQ seminaive.Subquery
		if err := json.Unmarshal([]byte(bad), &badSQ); err == nil {
			t.Errorf("Subquery.UnmarshalJSON(%s) succeeded, want validation error", bad)
		}
	}

	// Set up remote HTTP server with JSON payloads + DynamoDB sibling.
	comp1, err := datalog.ParseComposite([]byte(`{"name":"beacon"}`))
	if err != nil {
		t.Fatal(err)
	}
	rb := memory.NewBuilder()
	_ = rb.AddFact(datalog.Fact{Name: "remote_meta", Terms: []datalog.Constant{datalog.String("h1"), comp1}})
	_ = rb.AddFact(datalog.Fact{Name: "remote_tag", Terms: []datalog.Constant{datalog.String("h1"), datalog.String("prod")}})
	srv, stats := startMockRemoteDatalogServer(t, "", rb.Build(), "hybrid-tok")

	remoteClient := &mockHTTPEDB{
		baseURL:  srv.URL,
		locality: "remote-hybrid",
		client:   srv.Client(),
		beforeRequest: func(ctx context.Context, req *http.Request) error {
			req.Header.Set("Traceparent", "00-22222222222222222222222222222222-4444444444444444-01")
			req.Header.Set("Authorization", "Bearer hybrid-tok")
			return nil
		},
		decls: []datalog.Declaration{
			{Name: "remote_meta", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "meta"}}},
			{Name: "remote_tag", Terms: []datalog.TermDeclaration{{Name: "host"}, {Name: "tag"}}},
		},
	}

	dynamo := &mockDynamoDB{
		tables: map[datalog.PredArity][][]datalog.Constant{
			{Name: "dynamo_owner", Arity: 2}: {
				{datalog.String("h1"), datalog.String("secops")},
				{datalog.String("h2"), datalog.String("other")},
			},
		},
		patterns: map[datalog.PredArity][]datalog.AccessPattern{
			{Name: "dynamo_owner", Arity: 2}: {{RequiredBound: []int{0}, Cost: 1}},
		},
	}

	fed := datalog.NewFederated(remoteClient, dynamo)
	rs, err := syntax.ParseAll(`
hybrid_hit(Host, Name, Tag, Owner) :-
    remote_meta(Host, {name: Name}),
    remote_tag(Host, Tag),
    dynamo_owner(Host, Owner).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := seminaive.New().Compile(rs)
	if err != nil {
		t.Fatal(err)
	}
	out1, err := tr.Transform(context.Background(), fed)
	if err != nil {
		t.Fatalf("Hybrid Transform: %v", err)
	}

	var hits []string
	for row, err := range out1.Facts(context.Background(), "hybrid_hit", 4) {
		if err != nil {
			t.Fatal(err)
		}
		hits = append(hits, fmt.Sprintf("%s:%s:%s:%s", row[0], row[1], row[2], row[3]))
	}
	if !slices.Equal(hits, []string{`"h1":"beacon":"prod":"secops"`}) {
		t.Fatalf("hybrid_hit = %v, want [\"h1\":\"beacon\":\"prod\":\"secops\"]", hits)
	}
	stats.mu.Lock()
	sq1 := stats.subqueryHits
	stats.mu.Unlock()
	if sq1 != 1 {
		t.Errorf("Stage 1 hybrid subqueryHits = %d, want 1", sq1)
	}

	// Chained Stage 2 over out1 (*layeredDatabase): multi-atom remote conjunction
	// on pureEDB predicates MUST STILL collapse into /subquery!
	rs2, err := syntax.ParseAll(`
stage2_remote(Host, Tag) :- remote_meta(Host, _), remote_tag(Host, Tag).
`)
	if err != nil {
		t.Fatal(err)
	}
	tr2, err := seminaive.New().Compile(rs2)
	if err != nil {
		t.Fatal(err)
	}
	out2, err := tr2.Transform(context.Background(), out1)
	if err != nil {
		t.Fatalf("Stage 2 Transform: %v", err)
	}
	stats.mu.Lock()
	sq2 := stats.subqueryHits
	stats.mu.Unlock()
	if sq2 != 2 {
		t.Errorf("Stage 2 chained subqueryHits = %d, want 2 (Stage 2 should still collapse pureEDB subqueries)", sq2)
	}
	var s2Count int
	for _, err := range out2.Facts(context.Background(), "stage2_remote", 2) {
		if err != nil {
			t.Fatal(err)
		}
		s2Count++
	}
	if s2Count != 1 {
		t.Errorf("stage2_remote rows = %d, want 1", s2Count)
	}
}
