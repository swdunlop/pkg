package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFmtStdinPipe(t *testing.T) {
	var stdout, stderr bytes.Buffer
	in := strings.NewReader("a(X,Y):-b(X,Z),c(Z,Y).\n")
	code := execFmt(nil, in, &stdout, &stderr, false)
	if code != 0 {
		t.Fatalf("exit code %d, stderr: %s", code, stderr.String())
	}
	want := "a(X, Y) :-\n\tb(X, Z),\n\tc(Z, Y).\n"
	if stdout.String() != want {
		t.Errorf("got:\n%s\nwant:\n%s", stdout.String(), want)
	}
}

func TestFmtDashArgReadsStdinEvenOnTTY(t *testing.T) {
	var stdout, stderr bytes.Buffer
	in := strings.NewReader("p(1,2).")
	code := execFmt([]string{"-"}, in, &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("exit code %d, stderr: %s", code, stderr.String())
	}
	if stdout.String() != "p(1, 2).\n" {
		t.Errorf("got %q, want %q", stdout.String(), "p(1, 2).\n")
	}
}

func TestFmtInPlaceDefaultAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rules.dl")
	if err := os.WriteFile(path, []byte("a(X):-b(X),c(X).\n"), 0o640); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := execFmt([]string{path}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("first run exit %d, stderr: %s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != path {
		t.Errorf("first run stdout = %q, want %q", stdout.String(), path+"\n")
	}

	gotBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "a(X) :-\n\tb(X),\n\tc(X).\n"
	if string(gotBytes) != want {
		t.Errorf("file content:\n%s\nwant:\n%s", string(gotBytes), want)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Errorf("file mode changed to %o, want 0640", info.Mode().Perm())
	}

	// Second run: already formatted -> prints nothing.
	stdout.Reset()
	stderr.Reset()
	code = execFmt([]string{path}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("second run exit %d, stderr: %s", code, stderr.String())
	}
	if stdout.String() != "" {
		t.Errorf("second run should print nothing, got %q", stdout.String())
	}
}

func TestFmtListDiffCheckAndStdoutFlags(t *testing.T) {
	dir := t.TempDir()
	unfmt := filepath.Join(dir, "dirty.dl")
	clean := filepath.Join(dir, "clean.dl")
	origDirty := "p(X,Y):-q(X,Y).\n"
	if err := os.WriteFile(unfmt, []byte(origDirty), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clean, []byte("p(X, Y) :- q(X, Y).\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// -l lists only dirty.dl without rewriting.
	var stdout, stderr bytes.Buffer
	code := execFmt([]string{"-l", dir}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("-l exit %d, stderr: %s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != unfmt {
		t.Errorf("-l stdout = %q, want %q", stdout.String(), unfmt+"\n")
	}
	if raw, _ := os.ReadFile(unfmt); string(raw) != origDirty {
		t.Errorf("-l unexpectedly modified %s", unfmt)
	}

	// -d prints unified diff without rewriting.
	stdout.Reset()
	stderr.Reset()
	code = execFmt([]string{"-d", unfmt}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("-d exit %d, stderr: %s", code, stderr.String())
	}
	diffOut := stdout.String()
	if !strings.Contains(diffOut, "--- "+unfmt+".orig\n+++ "+unfmt+"\n") ||
		!strings.Contains(diffOut, "-p(X,Y):-q(X,Y).\n+p(X, Y) :- q(X, Y).\n") {
		t.Errorf("unexpected diff output:\n%s", diffOut)
	}
	if raw, _ := os.ReadFile(unfmt); string(raw) != origDirty {
		t.Errorf("-d unexpectedly modified %s", unfmt)
	}

	// -check exits 1 on dirty dir, 0 on clean file.
	stdout.Reset()
	stderr.Reset()
	code = execFmt([]string{"-check", dir}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 1 {
		t.Errorf("-check on dirty dir exited %d, want 1", code)
	}
	if strings.TrimSpace(stdout.String()) != unfmt {
		t.Errorf("-check stdout = %q, want %q", stdout.String(), unfmt+"\n")
	}

	stdout.Reset()
	stderr.Reset()
	code = execFmt([]string{"-check", clean}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Errorf("-check on clean file exited %d, want 0", code)
	}

	// -w=false writes formatted output to stdout without modifying file.
	stdout.Reset()
	stderr.Reset()
	code = execFmt([]string{"-w=false", unfmt}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("-w=false exit %d, stderr: %s", code, stderr.String())
	}
	if stdout.String() != "p(X, Y) :- q(X, Y).\n" {
		t.Errorf("-w=false stdout = %q", stdout.String())
	}
	if raw, _ := os.ReadFile(unfmt); string(raw) != origDirty {
		t.Errorf("-w=false unexpectedly modified %s", unfmt)
	}
}

func TestFmtDirectoryRecursionSkipsHiddenAndNonDL(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	hidden := filepath.Join(dir, ".hidden")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(hidden, 0o755); err != nil {
		t.Fatal(err)
	}

	dlFile := filepath.Join(sub, "a.dl")
	txtFile := filepath.Join(sub, "notes.txt")
	hiddenDL := filepath.Join(hidden, "secret.dl")

	if err := os.WriteFile(dlFile, []byte("a(1,2)."), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(txtFile, []byte("not datalog ((("), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hiddenDL, []byte("b(1,2)."), 0o644); err != nil {
		t.Fatal(err)
	}

	// Test Go-style dir/... suffix.
	var stdout, stderr bytes.Buffer
	code := execFmt([]string{dir + "/..."}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("exit %d, stderr: %s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != dlFile {
		t.Errorf("stdout = %q, want %q", stdout.String(), dlFile)
	}
	if raw, _ := os.ReadFile(dlFile); string(raw) != "a(1, 2).\n" {
		t.Errorf("dlFile = %q", string(raw))
	}
	if raw, _ := os.ReadFile(hiddenDL); string(raw) != "b(1,2)." {
		t.Errorf("hiddenDL should not be touched, got %q", string(raw))
	}
}

func TestFmtSyntaxErrorReportsAndContinues(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.dl")
	good := filepath.Join(dir, "good.dl")
	if err := os.WriteFile(bad, []byte("p(1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(good, []byte("p(1,2)."), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := execFmt([]string{bad, good}, strings.NewReader(""), &stdout, &stderr, true)
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), bad) {
		t.Errorf("stderr should mention %s, got %q", bad, stderr.String())
	}
	if raw, _ := os.ReadFile(good); string(raw) != "p(1, 2).\n" {
		t.Errorf("good.dl should still be formatted, got %q", string(raw))
	}
}

func TestFmtTTYNoArgsDefaultsToCurrentDir(t *testing.T) {
	dir := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(origWD)

	if err := os.WriteFile("test.dl", []byte("x(1,2)."), 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := execFmt(nil, strings.NewReader(""), &stdout, &stderr, true)
	if code != 0 {
		t.Fatalf("exit %d, stderr: %s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "test.dl" {
		t.Errorf("stdout = %q, want %q", stdout.String(), "test.dl")
	}
	if raw, _ := os.ReadFile("test.dl"); string(raw) != "x(1, 2).\n" {
		t.Errorf("test.dl = %q", string(raw))
	}
}
