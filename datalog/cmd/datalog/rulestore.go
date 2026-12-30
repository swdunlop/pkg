package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"swdunlop.dev/pkg/datalog/format"
	"swdunlop.dev/pkg/datalog/syntax"
)

// groupKey identifies one rule group: all rules and aggregate rules sharing
// a head predicate name and arity (doc/features/workbench-v2.md design
// decision 4, "The monolithic ruleset file is retired" — the canonical
// store is one `.dl` file per (predicate, arity) pair).
type groupKey struct {
	Head  string
	Arity int
}

// filename returns k's canonical group-file name, "<head>_<arity>.dl".
//
// The scheme is injective — no two distinct groupKeys ever produce the same
// filename — because Head is always a datalog identifier ([A-Za-z0-9_]+,
// syntax/parse.go's isIdentChar) and Arity is always rendered as a decimal
// integer with no leading zeros, so the LAST underscore-delimited segment
// of the stem is always all-digits and always exactly Arity: an identifier
// byte is never confused with the delimiter we chose to split on, since we
// always split from the right at the LAST underscore. Concretely:
// k={"foo_2", 1} yields "foo_2_1.dl" (stem "foo_2_1"; splitting at the
// final "_" leaves head "foo_2", arity "1"), while k={"foo", 21} yields
// "foo_21.dl" (stem "foo_21"; splitting at the final "_" leaves head "foo",
// arity "21") — these are different filenames, and parseGroupFilename
// recovers the exact original key from either, because it also always
// splits at the LAST underscore: whichever underscore filename() inserted
// to join head and arity is necessarily the last one in the stem (Head
// itself may contain underscores, as in "foo_2", but never introduces a
// TRAILING all-digit run, since Head is validated to be a legal predicate
// identifier and Arity's decimal rendering has no leading zero, so the two
// halves can't be confused).
func (k groupKey) filename() string {
	return fmt.Sprintf("%s_%d.dl", k.Head, k.Arity)
}

// parseGroupFilename is filename's inverse: given a base name (with or
// without the ".dl" suffix), it strips ".dl", then splits the stem at its
// LAST underscore, requiring everything after that underscore to be a
// non-empty run of ASCII digits (the arity) and everything before it to be
// a non-empty, legal predicate identifier (the head). See filename's doc
// comment for why splitting at the last underscore is always correct.
func parseGroupFilename(name string) (groupKey, error) {
	stem := strings.TrimSuffix(name, ".dl")
	if stem == name {
		return groupKey{}, fmt.Errorf("%s: rule group filenames must end in .dl", name)
	}
	i := strings.LastIndexByte(stem, '_')
	if i < 0 {
		return groupKey{}, fmt.Errorf("%s: expected <head>_<arity>.dl", name)
	}
	head, arityStr := stem[:i], stem[i+1:]
	if head == "" {
		return groupKey{}, fmt.Errorf("%s: empty predicate name before the arity suffix", name)
	}
	if arityStr == "" {
		return groupKey{}, fmt.Errorf("%s: empty arity suffix", name)
	}
	for j := 0; j < len(arityStr); j++ {
		if arityStr[j] < '0' || arityStr[j] > '9' {
			return groupKey{}, fmt.Errorf("%s: expected <head>_<arity>.dl, %q is not a decimal arity", name, arityStr)
		}
	}
	arity, err := strconv.Atoi(arityStr)
	if err != nil {
		return groupKey{}, fmt.Errorf("%s: %w", name, err)
	}
	for j := 0; j < len(head); j++ {
		b := head[j]
		ok := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
		if !ok {
			return groupKey{}, fmt.Errorf("%s: %q is not a valid predicate name", name, head)
		}
	}
	return groupKey{Head: head, Arity: arity}, nil
}

// statement is the ordering-preserving union splitRuleset walks: each
// element is either a rule or an aggregate rule from the parsed Ruleset,
// kept in original parse order so a group's Text preserves relative
// statement order exactly, per design decision 4 ("Preserve relative order
// within a group").
type statement interface {
	headKey() groupKey
	String() string
}

type ruleStmt struct{ syntax.Rule }

func (s ruleStmt) headKey() groupKey {
	return groupKey{Head: s.Head.Pred, Arity: len(s.Head.Terms)}
}

type aggStmt struct{ syntax.AggregateRule }

func (s aggStmt) headKey() groupKey {
	return groupKey{Head: s.Head.Pred, Arity: len(s.Head.Terms)}
}

type latticeStmt struct{ syntax.LatticeDecl }

func (s latticeStmt) headKey() groupKey {
	return groupKey{Head: s.Pred, Arity: s.Arity()}
}

// ruleGroup is one group file's parsed content: every Rule/AggregateRule/
// LatticeDecl statement whose head is (Head, Arity), in original source order.
type ruleGroup struct {
	Key      groupKey
	Stmts    []statement
	Rules    []syntax.Rule
	AggRules []syntax.AggregateRule
	Lattices []syntax.LatticeDecl
	Text     string
}

// splitRuleset partitions rs into per-group ruleGroups, keyed by each
// statement's head (predicate, arity), preserving relative order within a
// group. It rejects (all-or-nothing, per design decision 4's "Rejections"):
//
//   - embedded '?' queries: a group file has no place for them (Import is
//     an explicit human action, so this is an error, not a warning);
//   - detached '%%' doc blocks (rs.Warnings): the store forbids free-floating
//     file-level comments, so a detached block — one the parser could not
//     attach to a following statement — must be fixed by the author
//     (attach it, or downgrade to a plain '%' comment) before Import;
//   - case-insensitive filename collisions between two DISTINCT group keys
//     (macOS/Windows case-insensitive filesystems would silently merge
//     them) — rejected rather than guessed at, per the spec's Risks
//     section on group-file naming collisions.
func splitRuleset(rs syntax.Ruleset) (map[groupKey]*ruleGroup, []groupKey, error) {
	if len(rs.Queries) > 0 {
		return nil, nil, fmt.Errorf("rules store: %d embedded query statement(s) ('?') cannot be imported into "+
			"a rule group file; remove them (use the REPL or the query tool to run queries) and re-import", len(rs.Queries))
	}
	if len(rs.Includes) > 0 {
		return nil, nil, fmt.Errorf("rules store: .include directive %q is not allowed inside a managed rule group file", rs.Includes[0].Path)
	}
	if len(rs.Warnings) > 0 {
		return nil, nil, fmt.Errorf("rules store: %d detached '%%%%' doc comment block(s) found; the rule store "+
			"forbids free-floating file-level comments -- attach each block to the statement immediately "+
			"following it, or change it to a plain '%%' comment, then re-import: %s",
			len(rs.Warnings), strings.Join(rs.Warnings, "; "))
	}

	var stmts []statement
	for _, l := range rs.Lattices {
		stmts = append(stmts, latticeStmt{l})
	}
	for _, r := range rs.Rules {
		stmts = append(stmts, ruleStmt{r})
	}
	for _, ar := range rs.AggRules {
		stmts = append(stmts, aggStmt{ar})
	}

	groups := map[groupKey]*ruleGroup{}
	var order []groupKey
	for _, s := range stmts {
		k := s.headKey()
		g, ok := groups[k]
		if !ok {
			g = &ruleGroup{Key: k}
			groups[k] = g
			order = append(order, k)
		}
		g.Stmts = append(g.Stmts, s)
		switch v := s.(type) {
		case latticeStmt:
			g.Lattices = append(g.Lattices, v.LatticeDecl)
		case ruleStmt:
			g.Rules = append(g.Rules, v.Rule)
		case aggStmt:
			g.AggRules = append(g.AggRules, v.AggregateRule)
		}
	}

	if err := checkFilenameCollisions(order); err != nil {
		return nil, nil, err
	}

	for _, k := range order {
		groups[k].Text = renderGroupText(groups[k])
	}
	return groups, order, nil
}

// checkFilenameCollisions rejects the split/load if two distinct keys in
// keys would produce the same on-disk filename under strings.EqualFold
// (case-insensitive filesystems, macOS/Windows safety). Two EQUAL keys
// naturally share one filename by construction and are not a collision;
// this only fires when two keys differ but fold to the same name.
func checkFilenameCollisions(keys []groupKey) error {
	folded := map[string]groupKey{}
	for _, k := range keys {
		name := k.filename()
		fk := strings.ToLower(name)
		if prior, ok := folded[fk]; ok && prior != k {
			return fmt.Errorf("rules store: rule groups %s/%d (%s) and %s/%d (%s) collide under "+
				"case-insensitive filenames -- rename one of the predicates before importing",
				prior.Head, prior.Arity, prior.filename(), k.Head, k.Arity, k.filename())
		}
		folded[fk] = k
	}
	return nil
}

// renderGroupText renders g's canonical file content: each statement's
// String() form in g.Stmts order (the original parse order), formatted via
// format.String with no trailing newline (matching loadRuleStore's Text
// convention; importRuleset appends the final '\n' when writing to disk).
func renderGroupText(g *ruleGroup) string {
	var buf strings.Builder
	for i, s := range g.Stmts {
		if i > 0 {
			buf.WriteByte('\n')
		}
		buf.WriteString(s.String())
	}
	raw := buf.String()
	if formatted, err := format.String(raw); err == nil {
		return strings.TrimRight(formatted, "\n")
	}
	return raw
}

// ruleStoreGroup is one loaded group file: the parsed statements (used by
// loadRuleStore's head validation; the session itself is populated by
// re-loading Text through session.loadProgram, the one ingest chokepoint —
// see newMCPHandlers) plus the RAW on-disk Text (verbatim except trailing
// newlines, per loadRuleStore's doc) and the File name it came from (for
// error messages and for a later CRUD layer's per-file revision tracking —
// see the seam noted on ruleStore below).
type ruleStoreGroup struct {
	Key      groupKey
	File     string // base filename, e.g. "at_risk_2.dl"
	Text     string
	Rules    []syntax.Rule
	AggRules []syntax.AggregateRule
	Lattices []syntax.LatticeDecl

	// Revision is this group's in-memory, per-process edit counter (phase 1b,
	// doc/features/workbench-v2.md design decision 4's "per-part revision
	// counters reject stale writes with current content"). It starts at 1
	// when the group is first loaded or created — EVERY group starts at 1
	// independently (loadRuleStore assigns 1 to every group it loads,
	// regardless of how many other groups are in the same directory) — never
	// 0, so 0 is left free as putRuleGroup's "this must be a create"
	// sentinel (see that method) — and is bumped by every successful
	// put/delete that touches this key. Deliberately NOT persisted: a
	// process restart reloads the store fresh (loadRuleStore) and every
	// group's Revision resets to 1, which is fine because staleness is a
	// same-process, same-session concept — the fsnotify reload path (phase
	// 1d) that would otherwise let a vim save silently outrun an agent's
	// stale in-memory revision is exactly the mechanism this counter exists
	// to protect against, and a restart is a stronger reset than any vim
	// save could cause anyway.
	Revision int
}

// ruleStoreExtra is a read-only .dl file inside a rules/ directory whose
// filename does not match <head>_<arity>.dl (for example, a technique-named
// multi-head file such as active_setup.dl). It is loaded into the session
// alongside managed group files and participates in evaluation, provenance,
// and live watcher reloads, but is not exposed to put_rule_group or
// delete_rule_group.
type ruleStoreExtra struct {
	File     string // base filename, e.g. "active_setup.dl"
	Path     string // full path on disk
	Text     string
	Rules    []syntax.Rule
	AggRules []syntax.AggregateRule
	Lattices []syntax.LatticeDecl
}

// ruleStore is a loaded rules/ directory: every managed group file
// (<head>_<arity>.dl), parsed and validated, keyed by groupKey and also
// available in filename order, plus any read-only non-group .dl files
// (Extras) present in the same directory.
type ruleStore struct {
	Dir    string
	Order  []groupKey // filename order, matching directory listing order
	Groups map[groupKey]*ruleStoreGroup
	Extras []ruleStoreExtra // sorted by filename; read-only non-group .dl files

	// deletedHighWater tracks, per groupKey that has ever been DELETED from
	// this store during its process lifetime, the highest Revision that key
	// ever reached before deletion. putRuleGroup consults this when a key is
	// being CREATED (either for the first time, or re-created after a prior
	// delete): a brand-new key starts at 1 (matching loadRuleStore's own
	// per-group start-at-1 — see ruleStoreGroup.Revision's doc comment), but
	// a key that previously existed and was deleted resumes numbering from
	// one past its own highest-ever revision, rather than resetting to 1.
	// This is a deliberate choice beyond the brief's "your choice, document
	// it": resetting a re-created key's Revision to 1 could collide, within
	// one long-running process, with a revision number a caller already saw
	// and discarded for that SAME key before the delete (e.g. a stale-write
	// rejection that handed back "current_revision: 1" for the
	// now-deleted group, followed by a re-create that also starts at 1,
	// would make an old cached "1" look valid again for a completely
	// different generation of the group). Per-key monotonic-across-the-
	// key's-own-history costs nothing extra (one small map) and removes that
	// ambiguity entirely; it is NOT store-wide monotonic (two DIFFERENT keys
	// may both be at revision 1 simultaneously, exactly as loadRuleStore
	// already produces for a fresh directory).
	deletedHighWater map[groupKey]int
}

// export concatenates every file's Text in filename order (both managed
// group files and read-only extra .dl files) — the store's own Export
// operation, and also how a loaded rules/ directory's content is rendered
// into session.rulesText for every existing surface that expects one document.
func (rs *ruleStore) export() string {
	type item struct {
		file string
		text string
	}
	items := make([]item, 0, len(rs.Order)+len(rs.Extras))
	for _, k := range rs.Order {
		g := rs.Groups[k]
		items = append(items, item{file: g.File, text: g.Text})
	}
	for _, ex := range rs.Extras {
		items = append(items, item{file: ex.File, text: ex.Text})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].file < items[j].file
	})
	var buf strings.Builder
	for i, it := range items {
		if i > 0 {
			buf.WriteString("\n\n")
		}
		buf.WriteString(it.text)
	}
	return buf.String()
}

// loadRuleStore reads every "*.dl" file directly inside dir (non-recursive),
// sorted by filename, parses each, and validates it into a ruleStore.
// All-or-nothing: any single file's failure aborts the whole load with an
// error naming that file, so a later fsnotify-triggered reload (a follow-up
// task) can rely on "validate everything, then swap" to keep the last-good
// store in place when an in-progress edit is only half-written.
//
// loadRuleStore reads every "*.dl" file directly inside dir (non-recursive),
// sorted by filename, parses each, and validates it into a ruleStore.
// All-or-nothing: any single file's failure aborts the whole load with an
// error naming that file, so fsnotify-triggered reloads can keep the last-good
// store in place when an in-progress edit is only half-written.
//
// Files whose name matches <head>_<arity>.dl are managed rule groups (editable
// via get/put/delete_rule_group): they must use their canonical filename, have
// no embedded queries/includes/detached doc comments, and contain only
// statements for that exact (head, arity).
//
// Any other *.dl file in dir (for example a technique-named multi-head file
// like active_setup.dl) is loaded as a read-only extra file (Extras), confined
// to dir via os.OpenRoot + syntax.LoadFS so any .include stays inside dir.
func loadRuleStore(dir string) (*ruleStore, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("rules store: reading %s: %w", dir, err)
	}

	var names []string
	topLevel := make(map[string]bool)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if filepath.Ext(e.Name()) != ".dl" {
			continue
		}
		names = append(names, e.Name())
		topLevel[e.Name()] = true
	}
	sort.Strings(names)

	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("rules store: opening %s: %w", dir, err)
	}
	defer root.Close()
	dirFS := root.FS()

	rs := &ruleStore{Dir: dir, Groups: map[groupKey]*ruleStoreGroup{}}
	for _, name := range names {
		full := filepath.Join(dir, name)
		key, err := parseGroupFilename(name)
		if err != nil {
			// Non-<head>_<arity>.dl file (e.g. a technique-named file like
			// active_setup.dl that may contain multiple heads): load it as a
			// read-only extra file confined to dir via os.Root + syntax.LoadFS.
			data, rerr := root.ReadFile(name)
			if rerr != nil {
				return nil, fmt.Errorf("rules store: reading %s: %w", name, rerr)
			}
			ruleset, perr := syntax.LoadFS(dirFS, name)
			if perr != nil {
				return nil, fmt.Errorf("rules store: %s: %w", name, perr)
			}
			if rerr := validateNoReservedPred(ruleset); rerr != nil {
				return nil, fmt.Errorf("rules store: %s: %w", name, rerr)
			}
			// Reject .include targeting another top-level .dl file in the same
			// store directory (which is already loaded directly by this loop)
			// to prevent silent duplicate rules or duplicate .lattice errors.
			checkSiblings := func(src string) error {
				if src != "" && src != name && topLevel[src] {
					return fmt.Errorf("rules store: %s: .include %q duplicates a top-level file already loaded from %s", name, src, dir)
				}
				return nil
			}
			for i := range ruleset.Rules {
				if err := checkSiblings(ruleset.Rules[i].Source); err != nil {
					return nil, err
				}
				ruleset.Rules[i].Source = filepath.Join(dir, ruleset.Rules[i].Source)
			}
			for i := range ruleset.AggRules {
				if err := checkSiblings(ruleset.AggRules[i].Source); err != nil {
					return nil, err
				}
				ruleset.AggRules[i].Source = filepath.Join(dir, ruleset.AggRules[i].Source)
			}
			for i := range ruleset.Lattices {
				if err := checkSiblings(ruleset.Lattices[i].Source); err != nil {
					return nil, err
				}
				ruleset.Lattices[i].Source = filepath.Join(dir, ruleset.Lattices[i].Source)
			}
			rs.Extras = append(rs.Extras, ruleStoreExtra{
				File:     name,
				Path:     full,
				Text:     strings.TrimRight(string(data), "\n"),
				Rules:    ruleset.Rules,
				AggRules: ruleset.AggRules,
				Lattices: ruleset.Lattices,
			})
			continue
		}
		// filename() is injective over groupKeys, but parseGroupFilename is
		// deliberately lenient about spellings it would never emit (a
		// leading-zero arity like "foo_01.dl" parses to foo/1). Two spellings
		// of one key in the same directory would silently collapse into one
		// map entry — one file's statements duplicated, the other's dropped,
		// the worst class of defect here — so the load chokepoint requires
		// every file to carry its key's canonical name, which restores
		// filesystem-name→key injectivity for everything that loads.
		if canonical := key.filename(); canonical != name { // pinned by TestLoadRuleStoreRejectsNonCanonicalFilename
			return nil, fmt.Errorf("rules store: %s: not the canonical name for rule group %s/%d; rename it to %s",
				name, key.Head, key.Arity, canonical)
		}

		data, err := os.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("rules store: reading %s: %w", name, err)
		}

		ruleset, err := parseUserProgram(string(data))
		if err != nil {
			return nil, fmt.Errorf("rules store: %s: %w", name, err)
		}
		groups, order, err := splitRuleset(ruleset)
		if err != nil {
			return nil, fmt.Errorf("rules store: %s: %w", name, err)
		}
		if len(order) == 0 {
			return nil, fmt.Errorf("rules store: %s: file has no rules or facts", name)
		}
		if len(order) > 1 || order[0] != key {
			return nil, fmt.Errorf("rules store: %s: every statement in a group file must have head "+
				"%s/%d (the file's own name); found %v", name, key.Head, key.Arity, headsOf(order))
		}

		g := groups[key]
		for i := range g.Rules {
			g.Rules[i].Source = full
		}
		for i := range g.AggRules {
			g.AggRules[i].Source = full
		}
		for i := range g.Lattices {
			g.Lattices[i].Source = full
		}
		rs.Groups[key] = &ruleStoreGroup{
			Key:      key,
			File:     name,
			Revision: 1, // every group starts at 1 independently; see ruleStoreGroup.Revision's doc comment
			// Text is the RAW on-disk content, not renderGroupText's
			// re-rendered canonical form: "within a group's file the
			// agent's text lands verbatim" (doc/features/workbench-v2.md
			// design decision 4), and the same verbatim posture applies to
			// a vim-authored file — an operator's plain '%' comments,
			// interior blank lines, and formatting must survive into
			// rulesText/export, and a later get_rule_group must return
			// what's actually on disk. Only trailing newlines are trimmed,
			// so export()'s "\n\n" joining stays clean; renderGroupText is
			// Import/split-only, where the source is a parsed monolith and
			// no original per-group file exists to preserve.
			Text:     strings.TrimRight(string(data), "\n"),
			Rules:    g.Rules,
			AggRules: g.AggRules,
			Lattices: g.Lattices,
		}
		rs.Order = append(rs.Order, key)
	}
	if err := checkFilenameCollisions(rs.Order); err != nil {
		return nil, err
	}
	return rs, nil
}

// headsOf renders keys as "pred/arity" pairs for loadRuleStore's
// head-mismatch error.
func headsOf(keys []groupKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = fmt.Sprintf("%s/%d", k.Head, k.Arity)
	}
	return out
}

// importRuleset splits a parsed monolithic ruleset into group files and
// writes them under dir, one file per group, per design decision 4's
// Import ("split into group files, with confirm"). Callers (the `datalog
// rules import` CLI) are responsible for the "refuse if dir exists and is
// non-empty" and confirmation-prompt policy; importRuleset itself always
// writes (MkdirAll's usual create-or-reuse semantics) and returns the list
// of files written, in filename order, for the caller to print.
func importRuleset(rs syntax.Ruleset, dir string) ([]string, error) {
	groups, order, err := splitRuleset(rs)
	if err != nil {
		return nil, err
	}
	sort.Slice(order, func(i, j int) bool {
		return order[i].filename() < order[j].filename()
	})

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("rules store: creating %s: %w", dir, err)
	}

	var written []string
	for _, k := range order {
		g := groups[k]
		full := filepath.Join(dir, k.filename())
		// Text has no trailing newline (renderGroupText's doc comment); every
		// other .dl file in this repo (see examples/*.dl) ends in one, so a
		// file this store writes matches that convention rather than lacking
		// a final newline.
		if err := os.WriteFile(full, []byte(g.Text+"\n"), 0o644); err != nil {
			return nil, fmt.Errorf("rules store: writing %s: %w", full, err)
		}
		written = append(written, k.filename())
	}
	return written, nil
}

// dirIsEmpty reports whether dir does not exist or exists but contains no
// entries — importRuleset's caller (runRulesImport) refuses a non-empty
// target outright rather than overwriting existing group files; -y only
// skips the confirmation prompt, it never overrides this check.
func dirIsEmpty(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}
