package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	html "github.com/swdunlop/html-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/cmd/datalog/internal/view"
)

func TestPhase4PipeModeLatticeClearAndDocWarnings(t *testing.T) {
	// Multi-line statement with % comment + .rules + .clear + lattice.
	r := newREPL()
	var outBuf, errBuf bytes.Buffer
	r.out = &outBuf
	script := `
.lattice dist(node, min(hops)).
% comment between lines
dist("a", 10).
dist("a", 3).
.rules
dist("a", X)?
.clear rules
.rules
`
	if err := r.runPipeFrom(strings.NewReader(script), &errBuf); err != nil {
		t.Fatalf("runPipeFrom failed: %v (stderr=%q)", err, errBuf.String())
	}
	if errBuf.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", errBuf.String())
	}
	out := outBuf.String()
	if !strings.Contains(out, ".lattice dist(node, min(hops)).") {
		t.Fatalf(".rules output missing .lattice:\n%s", out)
	}
	if !strings.Contains(out, "No rules defined.") {
		t.Fatalf(".clear rules did not clear lattices/rules:\n%s", out)
	}

	// Error in pipe mode writes to stderr and returns non-nil error.
	outBuf.Reset()
	errBuf.Reset()
	if err := r.runPipeFrom(strings.NewReader("bad((syntax.\n"), &errBuf); err == nil {
		t.Fatal("expected error for malformed pipe input")
	}
	if !strings.Contains(errBuf.String(), "error:") {
		t.Fatalf("expected error on stderr, got %q", errBuf.String())
	}

	// Unterminated trailing buffer at EOF returns error.
	errBuf.Reset()
	if err := r.runPipeFrom(strings.NewReader("p(1)"), &errBuf); err == nil {
		t.Fatal("expected error for unterminated statement at EOF")
	}
	if !strings.Contains(errBuf.String(), "unterminated") {
		t.Fatalf("expected unterminated error on stderr, got %q", errBuf.String())
	}

	// Detached %% doc comment warnings surface from loadProgram and setRulesWithQueries.
	s := &session{}
	_, warnings, err := s.loadProgram("%% orphaned doc\n\np(1).\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings) == 0 {
		t.Fatal("expected detached doc warning from loadProgram")
	}
	_, warnings2, err := s.setRulesWithQueries("%% orphaned doc 2\n\np(1).\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(warnings2) == 0 {
		t.Fatal("expected detached doc warning from setRulesWithQueries")
	}
}

func TestPhase4ParquetInMCPAndServeAndOfflineDatastar(t *testing.T) {
	dir := t.TempDir()
	type hostRow struct {
		Host string `parquet:"host"`
		Port int64  `parquet:"port"`
	}
	if err := parquet.WriteFile(filepath.Join(dir, "hosts.parquet"), []hostRow{
		{Host: "ws01", Port: 443},
		{Host: "ws02", Port: 22},
	}); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "parquet.yaml")
	cfgYAML := `tables:
  - file: hosts.parquet
    predicates:
      - name: svc
        columns: [host, port]
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Synchronous MCP path (datalog mcp).
	h, closeFn, err := newMCPHandlers(dir, cfgPath, nil, "", 10*time.Second, defaultMaxFacts, false, true)
	if err != nil {
		t.Fatalf("newMCPHandlers parquet: %v", err)
	}
	defer closeFn()

	preds, err := h.listPredicates(listPredicatesInput{})
	if err != nil {
		t.Fatalf("listPredicates: %v", err)
	}
	if len(preds.Predicates) != 1 || preds.Predicates[0].Name != "svc" || preds.Predicates[0].Facts != 2 {
		t.Fatalf("preds = %+v, want svc/2 with 2 facts", preds.Predicates)
	}
	qout, err := h.query(context.Background(), queryInput{Query: `svc(H, 443)?`})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if qout.Total != 1 || len(qout.Rows) != 1 || qout.Rows[0][0] != "ws01" {
		t.Fatalf("query output = %+v", qout)
	}

	// 2. Deferred serve path (datalog serve) + offline /datastar.js verification.
	wb, wbClose, err := newWorkbench(dir, cfgPath, nil, "", "tok", agentConfig{}, defaultMaxFacts, 10*time.Second, true)
	if err != nil {
		t.Fatalf("newWorkbench parquet: %v", err)
	}
	defer wbClose()

	// Verify /datastar.js is served locally and Page contains no CDN URL.
	mux := http.NewServeMux()
	wb.routes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/datastar.js", nil))
	if rec.Code != http.StatusOK || len(rec.Body.Bytes()) != len(view.DatastarJS) {
		t.Fatalf("GET /datastar.js: code=%d len=%d want=%d", rec.Code, rec.Body.Len(), len(view.DatastarJS))
	}
	pageHTML := string(html.Append(nil, view.Page{Title: "Test", Left: html.Group{}, Right: html.Group{}}))
	if strings.Contains(pageHTML, "cdn.jsdelivr.net") || !strings.Contains(pageHTML, `/datastar.js`) {
		t.Fatalf("expected self-hosted /datastar.js with no CDN link, got:\n%s", pageHTML)
	}
}

func TestPhase4IDAndCompositeProvenanceByFactKey(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(dataPath, []byte(`{"host":"ws01","meta":{"tag":"alert"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "schema.yaml")
	cfgYAML := `sources:
  - file: events.jsonl
    mappings:
      - expr: 'let id = fresh_id(); assert("ev", [id, value])'
`
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	rulesPath := filepath.Join(dir, "rules.dl")
	rulesDL := `
flagged(Id, Obj) :- ev(Id, Obj), @json_get(Obj, "host", "ws01").
`
	if err := os.WriteFile(rulesPath, []byte(rulesDL), 0o600); err != nil {
		t.Fatal(err)
	}

	h, closeFn, err := newMCPHandlers(dir, cfgPath, []string{rulesPath}, "", 10*time.Second, defaultMaxFacts, false, true)
	if err != nil {
		t.Fatalf("newMCPHandlers: %v", err)
	}
	defer closeFn()

	// Evaluate to populate derivedDB + derivedProv.
	out, prov, err := h.sess.evaluate(context.Background())
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	h.sess.derivedDB = out
	h.sess.derivedProv = prov

	// Locate the derived flagged(ID, Composite) fact and address it by FactKey.
	var flaggedFact datalog.Fact
	for row, err := range out.Facts(context.Background(), "flagged", 2) {
		if err != nil {
			t.Fatal(err)
		}
		flaggedFact = datalog.Fact{Name: "flagged", Terms: row}
	}
	fk, ok := prov.FactKey(flaggedFact)
	if !ok {
		t.Fatalf("FactKey(%v) returned false", flaggedFact)
	}
	fkHex := strconv.FormatUint(fk, 16)

	// explain_fact by FactKey must succeed and return a premise with its own FactKey!
	ef, err := h.explainFact(context.Background(), explainFactInput{FactKey: fkHex})
	if err != nil {
		t.Fatalf("explainFact by key: %v", err)
	}
	if !ef.Exists || ef.Kind != "derived" || len(ef.Premises) != 1 || ef.Premises[0].FactKey == "" {
		t.Fatalf("explainFact = %+v", ef)
	}

	// Follow the premise's FactKey back into explain_fact -> resolves base ev(ID, Composite)!
	efBase, err := h.explainFact(context.Background(), explainFactInput{FactKey: ef.Premises[0].FactKey})
	if err != nil {
		t.Fatalf("explainFact premise by key: %v", err)
	}
	if !efBase.Exists || efBase.Kind != "base" {
		t.Fatalf("premise explainFact = %+v, want base", efBase)
	}

	// explain (full tree) by FactKey must also succeed!
	treeOut, err := h.explain(context.Background(), explainInput{FactKey: fkHex})
	if err != nil {
		t.Fatalf("explain by key: %v", err)
	}
	if !strings.Contains(treeOut.Tree, "flagged(") || !strings.Contains(treeOut.Tree, "ev(") {
		t.Fatalf("unexpected explain tree:\n%s", treeOut.Tree)
	}
}
