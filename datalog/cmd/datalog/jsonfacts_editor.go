package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing/fstest"

	"swdunlop.dev/pkg/datalog/jsonfacts"
)

// extractRecord runs cfg's Sources/Matchers against a single JSONL line as
// if it were the entirety of file, returning one "predicate(args...)" line
// per extracted fact in a stable (sorted) order.
//
// cfg.Sources is filtered down to just the selected file before loading:
// LoadFS opens every configured source and aborts the whole load with
// fs.ErrNotExist the moment one is missing (jsonfacts/loader.go's LoadFS,
// looping cfg.Sources unconditionally) — it does NOT skip sources absent
// from fsys. The synthetic MapFS below only ever contains the selected
// file, so with two or more configured sources every preview used to fail
// with "file does not exist" (BUG #9); a previous version of this comment
// claimed other sources were "naturally inert," which was simply wrong.
// Matchers/Declarations are left on cfg unfiltered — they apply to facts by
// predicate, not by source file, so narrowing them isn't needed (and would
// be wrong: a matcher over the selected source's own extracted facts must
// still run).
func extractRecord(cfg jsonfacts.Config, file, raw string) ([]string, error) {
	var selected *jsonfacts.Source
	for i := range cfg.Sources {
		if cfg.Sources[i].File == file {
			selected = &cfg.Sources[i]
			break
		}
	}
	if selected == nil {
		return nil, fmt.Errorf("selected file %q is no longer in the config's sources", file)
	}
	cfg.Sources = []jsonfacts.Source{*selected}

	synthetic := fstest.MapFS{
		file: &fstest.MapFile{Data: []byte(raw + "\n")},
	}

	db, err := cfg.LoadFS(context.Background(), synthetic)
	if err != nil {
		return nil, err
	}

	var lines []string
	for name, arity := range db.Predicates() {
		for row, err := range db.Facts(context.Background(), name, arity) {
			if err != nil {
				return nil, err
			}
			args := make([]string, len(row))
			for i, c := range row {
				args[i] = c.String()
			}
			lines = append(lines, fmt.Sprintf("%s(%s)", name, joinArgs(args)))
		}
	}
	sort.Strings(lines)
	return lines, nil
}

// joinArgs joins fact arguments with ", " for predicate(args...) rendering.
func joinArgs(args []string) string {
	return strings.Join(args, ", ")
}
