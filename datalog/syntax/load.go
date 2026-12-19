package syntax

import (
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const maxIncludeDepth = 32

// LoadFile reads and parses a Datalog file from the local filesystem,
// recursively resolving any `.include "relative/path.dl".` directives relative
// to the directory of the including file. Diamond includes are deduplicated
// (each canonical symlink-resolved path is loaded once in depth-first order);
// cyclic includes return an error.
//
// LoadFile reads from the host filesystem without directory confinement and is
// intended for trusted local rulesets. To confine `.include` resolution to a
// directory tree, open the directory with [os.OpenRoot] and call [LoadFS] on
// root.FS().
func LoadFile(filePath string) (Ruleset, error) {
	abs, err := filepath.Abs(filePath)
	if err != nil {
		return Ruleset{}, fmt.Errorf("resolve include path %q: %w", filePath, err)
	}
	var merged Ruleset
	visited := make(map[string]bool)
	active := make(map[string]bool)
	var stack []string

	var load func(cur string, depth int) error
	load = func(cur string, depth int) error {
		clean := filepath.Clean(cur)
		canon := clean
		if resolved, rerr := filepath.EvalSymlinks(clean); rerr == nil {
			canon = resolved
		}
		if active[canon] {
			return fmt.Errorf("include cycle detected: %s -> %s", strings.Join(stack, " -> "), clean)
		}
		if visited[canon] {
			return nil
		}
		if depth > maxIncludeDepth {
			return fmt.Errorf("include depth exceeds maximum (%d) at %s", maxIncludeDepth, clean)
		}

		data, err := os.ReadFile(clean)
		if err != nil {
			return fmt.Errorf("reading %s: %w", clean, err)
		}
		rs, err := ParseAll(string(data))
		if err != nil {
			return fmt.Errorf("%s: %w", clean, err)
		}
		tagRulesetSource(&rs, clean)

		active[canon] = true
		stack = append(stack, clean)
		defer func() {
			delete(active, canon)
			stack = stack[:len(stack)-1]
			visited[canon] = true
		}()

		dir := filepath.Dir(clean)
		for _, inc := range rs.Includes {
			target := inc.Path
			if !filepath.IsAbs(target) {
				target = filepath.Join(dir, target)
			}
			targetAbs, err := filepath.Abs(target)
			if err != nil {
				return fmt.Errorf("%s: invalid .include %q: %w", clean, inc.Path, err)
			}
			if err := load(targetAbs, depth+1); err != nil {
				return err
			}
		}

		appendRuleset(&merged, rs)
		return nil
	}

	if err := load(abs, 0); err != nil {
		return Ruleset{}, err
	}
	return merged, nil
}

// LoadFS reads and parses a Datalog file from fsys, recursively resolving
// `.include "path.dl".` directives relative to the including file within fsys.
// Paths escaping fsys root (e.g. via "..") and include cycles return errors.
func LoadFS(fsys fs.FS, name string) (Ruleset, error) {
	var merged Ruleset
	visited := make(map[string]bool)
	active := make(map[string]bool)
	var stack []string

	var load func(cur string, depth int) error
	load = func(cur string, depth int) error {
		clean := path.Clean(cur)
		if !fs.ValidPath(clean) {
			return fmt.Errorf("invalid include path %q", cur)
		}
		if active[clean] {
			return fmt.Errorf("include cycle detected: %s -> %s", strings.Join(stack, " -> "), clean)
		}
		if visited[clean] {
			return nil
		}
		if depth > maxIncludeDepth {
			return fmt.Errorf("include depth exceeds maximum (%d) at %s", maxIncludeDepth, clean)
		}

		data, err := fs.ReadFile(fsys, clean)
		if err != nil {
			return fmt.Errorf("reading %s: %w", clean, err)
		}
		rs, err := ParseAll(string(data))
		if err != nil {
			return fmt.Errorf("%s: %w", clean, err)
		}
		tagRulesetSource(&rs, clean)

		active[clean] = true
		stack = append(stack, clean)
		defer func() {
			delete(active, clean)
			stack = stack[:len(stack)-1]
			visited[clean] = true
		}()

		dir := path.Dir(clean)
		for _, inc := range rs.Includes {
			if strings.HasPrefix(inc.Path, "/") {
				return fmt.Errorf("%s: absolute .include path %q is not allowed in LoadFS", clean, inc.Path)
			}
			var target string
			if dir == "." {
				target = path.Clean(inc.Path)
			} else {
				target = path.Clean(path.Join(dir, inc.Path))
			}
			if !fs.ValidPath(target) {
				return fmt.Errorf("%s: .include %q escapes filesystem root", clean, inc.Path)
			}
			if err := load(target, depth+1); err != nil {
				return err
			}
		}

		appendRuleset(&merged, rs)
		return nil
	}

	if err := load(name, 0); err != nil {
		return Ruleset{}, err
	}
	return merged, nil
}

func tagRulesetSource(rs *Ruleset, source string) {
	for i := range rs.Rules {
		rs.Rules[i].Source = source
	}
	for i := range rs.AggRules {
		rs.AggRules[i].Source = source
	}
	for i := range rs.Lattices {
		rs.Lattices[i].Source = source
	}
	for i, w := range rs.Warnings {
		rs.Warnings[i] = source + ": " + w
	}
}

func appendRuleset(dst *Ruleset, src Ruleset) {
	dst.Rules = append(dst.Rules, src.Rules...)
	dst.AggRules = append(dst.AggRules, src.AggRules...)
	dst.Lattices = append(dst.Lattices, src.Lattices...)
	dst.Queries = append(dst.Queries, src.Queries...)
	dst.Warnings = append(dst.Warnings, src.Warnings...)
}
