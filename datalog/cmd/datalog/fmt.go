package main

import (
	"bytes"
	stdflag "flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/term"
	"swdunlop.dev/pkg/datalog/format"
)

// runFmt implements the `datalog fmt` subcommand, modeled after `go fmt`:
// by default it rewrites `.dl` files in place (printing modified paths) and
// walks directories recursively (defaulting to `.` when invoked interactively
// with no arguments). When reading from a pipe (stdin not a TTY) or when `-`
// is given, it formats stdin to stdout.
func runFmt(args []string) {
	isTTY := term.IsTerminal(int(os.Stdin.Fd()))
	if code := execFmt(args, os.Stdin, os.Stdout, os.Stderr, isTTY); code != 0 {
		os.Exit(code)
	}
}

func execFmt(args []string, stdin io.Reader, stdout, stderr io.Writer, stdinIsTTY bool) int {
	flags := stdflag.NewFlagSet("fmt", stdflag.ContinueOnError)
	flags.SetOutput(stderr)
	listOnly := flags.Bool("l", false, "list files whose formatting differs from datalog fmt's")
	showDiff := flags.Bool("d", false, "display diffs instead of rewriting files")
	writeFiles := flags.Bool("w", true, "write result to (source) file instead of stdout")
	checkOnly := flags.Bool("check", false, "exit with non-zero status if any file is not formatted")
	flags.Usage = func() {
		fmt.Fprintf(stderr, "Usage: datalog fmt [flags] [path ...]\n\n")
		fmt.Fprintf(stderr, "Formats Datalog (.dl) source files in canonical style.\n")
		fmt.Fprintf(stderr, "With no paths, formats stdin when piped or recursively formats '.' on a terminal.\n")
		fmt.Fprintf(stderr, "Use '-' to read from standard input.\n\n")
		fmt.Fprintf(stderr, "Flags:\n")
		flags.PrintDefaults()
	}

	if err := flags.Parse(args); err != nil {
		if err == stdflag.ErrHelp {
			return 0
		}
		return 2
	}

	writeExplicit := false
	flags.Visit(func(f *stdflag.Flag) {
		if f.Name == "w" {
			writeExplicit = true
		}
	})

	doWrite := *writeFiles
	if !writeExplicit && (*listOnly || *showDiff || *checkOnly) {
		doWrite = false
	}

	paths := flags.Args()
	if len(paths) == 0 {
		if !stdinIsTTY {
			paths = []string{"-"}
		} else {
			paths = []string{"."}
		}
	}

	var hadError bool
	var anyChanged bool

	processStdin := func() {
		src, err := io.ReadAll(stdin)
		if err != nil {
			fmt.Fprintf(stderr, "datalog fmt: reading stdin: %v\n", err)
			hadError = true
			return
		}
		dst, err := format.Source(src)
		if err != nil {
			fmt.Fprintf(stderr, "<standard input>: %v\n", err)
			hadError = true
			return
		}
		changed := !bytes.Equal(src, dst)
		if changed {
			anyChanged = true
		}
		if *listOnly || (*checkOnly && !*showDiff) {
			if changed {
				fmt.Fprintln(stdout, "<standard input>")
			}
		}
		if *showDiff {
			if changed {
				fmt.Fprint(stdout, unifiedDiff("<standard input>", src, dst))
			}
		}
		if !*listOnly && !*showDiff && !*checkOnly {
			if _, err := stdout.Write(dst); err != nil {
				fmt.Fprintf(stderr, "datalog fmt: writing stdout: %v\n", err)
				hadError = true
			}
		}
	}

	processFile := func(path string) {
		info, err := os.Stat(path)
		if err != nil {
			fmt.Fprintf(stderr, "datalog fmt: %v\n", err)
			hadError = true
			return
		}
		src, err := os.ReadFile(path)
		if err != nil {
			fmt.Fprintf(stderr, "datalog fmt: %v\n", err)
			hadError = true
			return
		}
		dst, err := format.Source(src)
		if err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", path, err)
			hadError = true
			return
		}
		changed := !bytes.Equal(src, dst)
		if changed {
			anyChanged = true
		}
		if *listOnly || (*checkOnly && !*showDiff) {
			if changed {
				fmt.Fprintln(stdout, path)
			}
		}
		if *showDiff {
			if changed {
				fmt.Fprint(stdout, unifiedDiff(path, src, dst))
			}
		}
		if doWrite {
			if changed {
				if err := writeFormattedFileAtomic(path, dst, info.Mode().Perm()); err != nil {
					fmt.Fprintf(stderr, "datalog fmt: %v\n", err)
					hadError = true
					return
				}
				if !*listOnly && !*showDiff && !*checkOnly {
					fmt.Fprintln(stdout, path)
				}
			}
			return
		}
		if !*listOnly && !*showDiff && !*checkOnly {
			if _, err := stdout.Write(dst); err != nil {
				fmt.Fprintf(stderr, "datalog fmt: writing stdout: %v\n", err)
				hadError = true
			}
		}
	}

	for _, arg := range paths {
		if arg == "-" {
			processStdin()
			continue
		}
		// Support Go-style "./..." and "dir/..." patterns.
		target := arg
		if target == "..." {
			target = "."
		} else if strings.HasSuffix(target, "/...") || strings.HasSuffix(target, string(filepath.Separator)+"...") {
			target = target[:len(target)-4]
			if target == "" {
				target = "."
			}
		}

		info, err := os.Stat(target)
		if err != nil {
			fmt.Fprintf(stderr, "datalog fmt: %v\n", err)
			hadError = true
			continue
		}
		if !info.IsDir() {
			processFile(target)
			continue
		}

		err = filepath.WalkDir(target, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				fmt.Fprintf(stderr, "datalog fmt: %v\n", walkErr)
				hadError = true
				return nil
			}
			if d.IsDir() {
				name := d.Name()
				if p != target && strings.HasPrefix(name, ".") && name != "." && name != ".." {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(d.Name(), ".dl") {
				processFile(p)
			}
			return nil
		})
		if err != nil {
			fmt.Fprintf(stderr, "datalog fmt: %v\n", err)
			hadError = true
		}
	}

	if hadError {
		return 1
	}
	if *checkOnly && anyChanged {
		return 1
	}
	return 0
}

// writeFormattedFileAtomic atomically writes data to path while preserving its
// file permissions (and resolving symlinks so symlinked files are updated at
// their target rather than replaced by a regular file).
func writeFormattedFileAtomic(path string, data []byte, perm os.FileMode) error {
	target := path
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		target = resolved
	}
	dir := filepath.Dir(target)
	base := filepath.Base(target)

	f, err := os.CreateTemp(dir, "."+base+".fmt-*")
	if err != nil {
		return fmt.Errorf("creating temp file for %s: %w", path, err)
	}
	tmpName := f.Name()
	succeeded := false
	defer func() {
		if !succeeded {
			os.Remove(tmpName)
		}
	}()

	if err := f.Chmod(perm); err != nil {
		f.Close()
		return fmt.Errorf("setting mode on %s: %w", path, err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("writing %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("syncing %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing %s: %w", path, err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("renaming %s: %w", path, err)
	}
	succeeded = true
	return nil
}

// unifiedDiff produces a standard unified diff with 3 lines of context.
func unifiedDiff(name string, orig, formatted []byte) string {
	a := splitLinesKeepEmpty(string(orig))
	b := splitLinesKeepEmpty(string(formatted))
	edits := myersDiff(a, b)

	type hunkLine struct {
		op   byte // ' ', '-', '+'
		text string
	}
	type hunk struct {
		aStart, aCount int
		bStart, bCount int
		lines          []hunkLine
	}

	const contextLines = 3
	var hunks []hunk

	// Find indices of non-equal edits and group into hunks separated by > 2*contextLines.
	i := 0
	for i < len(edits) {
		if edits[i].op == ' ' {
			i++
			continue
		}
		start := i - contextLines
		if start < 0 {
			start = 0
		}
		end := i
		for end < len(edits) {
			if edits[end].op != ' ' {
				end++
				continue
			}
			// Count run of equal lines.
			eqStart := end
			for end < len(edits) && edits[end].op == ' ' {
				end++
			}
			if end == len(edits) {
				// Trailing equal lines: keep at most contextLines.
				end = eqStart + contextLines
				if end > len(edits) {
					end = len(edits)
				}
				break
			}
			if end-eqStart > 2*contextLines {
				end = eqStart + contextLines
				break
			}
		}

		// Compute 1-based line numbers for start of hunk.
		aLine, bLine := 1, 1
		for k := 0; k < start; k++ {
			switch edits[k].op {
			case ' ':
				aLine++
				bLine++
			case '-':
				aLine++
			case '+':
				bLine++
			}
		}

		h := hunk{aStart: aLine, bStart: bLine}
		for k := start; k < end; k++ {
			h.lines = append(h.lines, hunkLine{op: edits[k].op, text: edits[k].text})
			switch edits[k].op {
			case ' ':
				h.aCount++
				h.bCount++
			case '-':
				h.aCount++
			case '+':
				h.bCount++
			}
		}
		if h.aCount == 0 {
			h.aStart--
		}
		if h.bCount == 0 {
			h.bStart--
		}
		hunks = append(hunks, h)
		i = end
	}

	if len(hunks) == 0 {
		return ""
	}

	var buf strings.Builder
	fmt.Fprintf(&buf, "--- %s.orig\n+++ %s\n", name, name)
	for _, h := range hunks {
		fmt.Fprintf(&buf, "@@ -%d,%d +%d,%d @@\n", h.aStart, h.aCount, h.bStart, h.bCount)
		for _, l := range h.lines {
			buf.WriteByte(l.op)
			buf.WriteString(l.text)
			if !strings.HasSuffix(l.text, "\n") {
				buf.WriteString("\n\\ No newline at end of file\n")
			}
		}
	}
	return buf.String()
}

func splitLinesKeepEmpty(s string) []string {
	if s == "" {
		return nil
	}
	var lines []string
	for len(s) > 0 {
		idx := strings.IndexByte(s, '\n')
		if idx < 0 {
			lines = append(lines, s)
			break
		}
		lines = append(lines, s[:idx+1])
		s = s[idx+1:]
	}
	return lines
}

type diffEdit struct {
	op   byte
	text string
}

// myersDiff computes a shortest edit script between a and b using Myers' O(ND)
// algorithm after trimming any shared prefix and suffix.
func myersDiff(a, b []string) []diffEdit {
	prefix := 0
	for prefix < len(a) && prefix < len(b) && a[prefix] == b[prefix] {
		prefix++
	}
	suffix := 0
	for suffix < len(a)-prefix && suffix < len(b)-prefix &&
		a[len(a)-1-suffix] == b[len(b)-1-suffix] {
		suffix++
	}

	var out []diffEdit
	for i := 0; i < prefix; i++ {
		out = append(out, diffEdit{op: ' ', text: a[i]})
	}

	midA := a[prefix : len(a)-suffix]
	midB := b[prefix : len(b)-suffix]
	out = append(out, myersCore(midA, midB)...)

	for i := len(a) - suffix; i < len(a); i++ {
		out = append(out, diffEdit{op: ' ', text: a[i]})
	}
	return out
}

func myersCore(a, b []string) []diffEdit {
	n, m := len(a), len(b)
	if n == 0 && m == 0 {
		return nil
	}
	if n == 0 {
		res := make([]diffEdit, m)
		for i, line := range b {
			res[i] = diffEdit{op: '+', text: line}
		}
		return res
	}
	if m == 0 {
		res := make([]diffEdit, n)
		for i, line := range a {
			res[i] = diffEdit{op: '-', text: line}
		}
		return res
	}

	maxD := n + m
	offset := maxD
	v := make([]int, 2*maxD+1)
	var trace [][]int

	foundD := -1
	for d := 0; d <= maxD; d++ {
		snap := make([]int, len(v))
		copy(snap, v)
		trace = append(trace, snap)
		for k := -d; k <= d; k += 2 {
			var x int
			if k == -d || (k != d && v[offset+k-1] < v[offset+k+1]) {
				x = v[offset+k+1]
			} else {
				x = v[offset+k-1] + 1
			}
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[offset+k] = x
			if x >= n && y >= m {
				foundD = d
				break
			}
		}
		if foundD >= 0 {
			break
		}
	}

	var rev []diffEdit
	x, y := n, m
	for d := foundD; d > 0; d-- {
		prevV := trace[d]
		k := x - y
		var prevK int
		if k == -d || (k != d && prevV[offset+k-1] < prevV[offset+k+1]) {
			prevK = k + 1
		} else {
			prevK = k - 1
		}
		prevX := prevV[offset+prevK]
		prevY := prevX - prevK

		for x > prevX && y > prevY {
			x--
			y--
			rev = append(rev, diffEdit{op: ' ', text: a[x]})
		}
		if x == prevX {
			y--
			rev = append(rev, diffEdit{op: '+', text: b[y]})
		} else {
			x--
			rev = append(rev, diffEdit{op: '-', text: a[x]})
		}
	}
	for x > 0 && y > 0 {
		x--
		y--
		rev = append(rev, diffEdit{op: ' ', text: a[x]})
	}

	for l, r := 0, len(rev)-1; l < r; l, r = l+1, r-1 {
		rev[l], rev[r] = rev[r], rev[l]
	}
	return rev
}
