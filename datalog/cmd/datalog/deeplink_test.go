package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestWorkbenchDeepLinkQueryParam(t *testing.T) {
	dir := t.TempDir()
	wb := newTestWorkbench(t, dir, "", nil, "test-token")
	mux := http.NewServeMux()
	wb.routes(mux)

	const rawQuery = `user_account(user_name: Name)?`
	// 1. Fresh workbench (no conversations yet): GET /?q=... creates a query
	// conversation and redirects to /c/<id>?q=...
	req := httptest.NewRequest(http.MethodGet, "/?q="+url.QueryEscape(rawQuery), nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("GET /?q=... status = %d, want 302", rec.Code)
	}
	loc := rec.Header().Get("Location")
	if !strings.HasPrefix(loc, "/c/") || !strings.Contains(loc, "?q=") {
		t.Fatalf("redirect Location = %q, want /c/<id>?q=...", loc)
	}

	// 2. Follow the redirect: composer is pre-filled with "? <query>" in both
	// data-signals and <textarea#prompt>, and nothing was auto-executed.
	req2 := httptest.NewRequest(http.MethodGet, loc, nil)
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", loc, rec2.Code)
	}
	body := rec2.Body.String()
	wantPrompt := "? " + rawQuery
	if !strings.Contains(body, `>`+wantPrompt+`</textarea>`) {
		t.Errorf("textarea did not contain pre-filled query %q", wantPrompt)
	}
	if !strings.Contains(body, `&#34;prompt&#34;:&#34;`+wantPrompt+`&#34;`) &&
		!strings.Contains(body, `"prompt":"`+wantPrompt+`"`) {
		t.Errorf("data-signals did not contain pre-filled prompt %q", wantPrompt)
	}
	// Verify query was NOT auto-run (pendingCmds empty).
	wb.cmdMu.Lock()
	totalPending := 0
	for _, cmds := range wb.pendingCmds {
		totalPending += len(cmds)
	}
	wb.cmdMu.Unlock()
	if totalPending != 0 {
		t.Errorf("deep link auto-executed %d commands, want 0", totalPending)
	}

	// 3. Explicit leading '?' is not double-prefixed.
	parsedLoc, _ := url.Parse(loc)
	req3 := httptest.NewRequest(http.MethodGet, parsedLoc.Path+"?q="+url.QueryEscape("? already(X)?"), nil)
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("GET with leading ? status = %d, want 200", rec3.Code)
	}
	if strings.Contains(rec3.Body.String(), "? ? already(X)?") {
		t.Errorf("double-prefixed leading '?' in composer")
	}
	if !strings.Contains(rec3.Body.String(), ">? already(X)?</textarea>") {
		t.Errorf("expected '? already(X)?' in textarea")
	}

	// 4. Subsequent GET /?q=... reuses the existing conversation instead of
	// creating another one.
	req4 := httptest.NewRequest(http.MethodGet, "/?q="+url.QueryEscape("second(X)?"), nil)
	rec4 := httptest.NewRecorder()
	mux.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusFound {
		t.Fatalf("second GET /?q=... status = %d, want 302", rec4.Code)
	}
	loc4 := rec4.Header().Get("Location")
	if !strings.HasPrefix(loc4, parsedLoc.Path+"?q=") {
		t.Errorf("second redirect = %q, want reuse of %s", loc4, parsedLoc.Path)
	}
}
