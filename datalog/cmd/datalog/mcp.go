package main

import (
	"bufio"
	"context"
	"errors"
	stdflag "flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/jsonfacts"
	"swdunlop.dev/pkg/datalog/memory"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/seminaive"
	"swdunlop.dev/pkg/datalog/syntax"
)

// runMCP implements the `datalog mcp` subcommand: an MCP server on stdio
// exposing the session as a set of structured-JSON tools (registerToolsForMode
// lists them by name). args excludes the "mcp" argument itself (main.go
// strips it before dispatching here).
//
// runMCP uses its own flag.FlagSet rather than the package-level pflag
// flags main.go's bare mode registers on flag.CommandLine — registering
// mcp's flags globally would make bare-mode's `-c`/`-d` parsing see mcp's
// flags (or vice versa) depending on dispatch order, so the two arms of
// main's subcommand switch must never share flag state.
func runMCP(args []string) {
	flags := stdflag.NewFlagSet("mcp", stdflag.ExitOnError)
	var dataSources dataSourceList
	flags.Var(&dataSources, "d", "data directory or .zip file (required unless --proxy is given; repeat as -d name=path for multiple named hosts)")
	configPath := flags.String("c", "", "path to a JSON or YAML jsonfacts or parquetedb config file to preload")
	rulesDir := flags.String("rules", "", "path to an editable rules/ directory store (one <head>_<arity>.dl file per rule group); positional rule files layer beneath it as read-only base rules")
	timeout := flags.Duration("timeout", 60*time.Second, "per-query evaluation timeout; 0 disables the deadline")
	maxFacts := flags.Int("max-facts", defaultMaxFacts, "cap on total facts (base + derived) per evaluation; 0 disables the cap")
	provenance := flags.Bool("provenance", true, "record derivation provenance for explain (disable for lower memory use on large datasets)")
	proxy := flags.String("proxy", "", "bridge stdio to a remote streamable-HTTP MCP endpoint (e.g. a running datalog serve's /mcp) instead of serving a local session; the bearer token comes from DATALOG_MCP_TOKEN, never a flag — argv is visible to every process listing")
	if err := flags.Parse(args); err != nil {
		// flag.ExitOnError already printed usage and exited on real errors;
		// this only returns for -h/-help.
		os.Exit(0)
	}

	if *proxy != "" {
		// The stdio<->HTTP bridge (doc/features/acp-integration.md work item
		// 7): -d/-c/rule-file args describe a LOCAL session and have no
		// meaning when proxying a REMOTE one, so runMCPProxy takes over
		// entirely rather than sharing any of the setup below.
		runMCPProxy(*proxy, os.Getenv("DATALOG_MCP_TOKEN"), os.Stdin, os.Stdout)
		return
	}

	if err := dataSources.validate(); err != nil {
		fmt.Fprintf(os.Stderr, "datalog mcp: %v\n", err)
		os.Exit(1)
	}

	h, closeFn, err := newMultiHostMCPHandlers(dataSources, *configPath, flags.Args(), *rulesDir, *timeout, *maxFacts, false, *provenance)
	if err != nil {
		fmt.Fprintf(os.Stderr, "datalog mcp: %v\n", err)
		os.Exit(1)
	}
	defer closeFn()

	srv := server.NewMCPServer("datalog", appVersion(),
		server.WithInstructions(mcpServerInstructions),
		// WithRecovery: a panic in any tool handler (network hiccup in an
		// external predicate, a nil-pointer bug, ...) must not take down the
		// stdio server mid-conversation — the process serves this one
		// long-lived session for the whole agent conversation, so a crash
		// here is unrecoverable for every OTHER tool call too, not just the
		// one that panicked. This option is the query path's ONLY panic
		// guard — h.query runs Transform inline with no runRecovered of its
		// own, unlike the web handlers.
		server.WithRecovery(),
	)
	h.registerTools(srv)

	if err := server.ServeStdio(srv); err != nil {
		fmt.Fprintf(os.Stderr, "datalog mcp: %v\n", err)
		os.Exit(1)
	}
}

// mcpHandlers holds the session, confinement, and mutex backing the MCP
// tool surface. Methods are plain Go (typed input struct + session in,
// typed output struct + error out) so they can be tested directly without
// the SDK. mcp.go's registerTools is the only place that knows about
// mcp-go's types; everything else here is ordinary Go.
type mcpHandlers struct {
	mu      sync.Mutex
	sess    *session
	fsys    fs.FS      // confined data filesystem: dataRoot.FS() or a *zip.Reader
	confine confineRef // validates a ref against the data root; nil-safe (treated as "no restriction") only in tests
	timeout time.Duration

	// maxFacts is the resolved --max-facts budget (datalog serve) / -max-facts
	// budget (datalog mcp), doc/features/workbench-scale.md work items 1-2: the
	// SAME number backs two distinct mechanisms — it is passed to
	// seminaive.WithFactLimit in session.engineOpts below (the mid-Transform
	// derived-fact halt) and read by checkFactCap (sandbox.go, the
	// cache-admission total-size check) — so an operator's one flag tunes both
	// without either mechanism drifting out of sync. <= 0 means "no cap, rely
	// on Stop + OOM": WithFactLimit is omitted from engineOpts entirely (never
	// passed a non-positive limit) and checkFactCap always passes.
	maxFacts int

	// onChange, if set, is invoked after a SUCCESSFUL setSchema or setRules
	// call, while h.mu is STILL HELD (matching publishSessionChanged's
	// documented contract in fact_browser.go: rendering the patch-back
	// fragment reads session state, so the caller must hold h.mu across the
	// read). runServe sets this to wb.publishSessionChanged so an agent
	// mutating over /mcp repaints the human's browser (doc/features/web-ui.md
	// deployment section, design constraint 3's "updated by agent" flow).
	// runMCP (stdio `datalog mcp`) leaves this nil, so stdio behavior is
	// byte-identical to before this field existed.
	onChange func()

	// rules is the loaded rules/ directory store (rulestore.go), set when
	// newMCPHandlers was given --rules (with or without read-only positional
	// base rule files layered beneath it). nil means no editable store was
	// configured — only positional rule files (or no rules at all).
	rules *ruleStore

	// configPath is the -c flag's value (schema_crud.go's write path's ONE
	// disk target): empty means this session was started with no schema
	// file at all, in which case every schema CRUD write tool refuses with
	// errSchemaPathRequired, the same way h.rules == nil refuses every
	// rule-group CRUD call. Unlike rules (a directory of many files), the
	// schema is always ONE file — every put_source/put_matcher/
	// put_declaration write rewrites this same path in full, per design
	// decision 4's "deterministic serialization... rewrites the whole
	// file."
	configPath string
	dataDir    string

	// Multi-host state (populated when -d name=path is used). In multi-host
	// mode, sess/fsys/confine/dataDir alias the first host in hostOrder while
	// hosts + hostOrder track all configured hosts sharing configPath & rules.
	hosts     map[string]*hostEntry
	hostOrder []string

	// schemaRev is the in-memory, per-process revision bookkeeping for every
	// keyed schema item (schema_crud.go's schemaRevisions) — the schema
	// CRUD surface's counterpart to h.rules' per-group Revision field.
	// Populated at construction from whatever h.sess.authoringCfg loaded with
	// (newSchemaRevisions), and replaced wholesale after every successful
	// write (schema_crud.go's commitSchemaWrite). nil-safe is NOT relied
	// upon: newMCPHandlers always sets this to a non-nil value (even for a
	// configPath == "" session, since get_config's read path — and a
	// caller checking h.configPath first — never needs to consult it, but
	// leaving it nil would panic the moment anything did).
	schemaRev *schemaRevisions
}

// lockedSnapshot is the one sanctioned way to read session state for a
// query: it holds h.mu only long enough to capture a querySnapshot, so the
// caller can run the snapshot's Compile+Transform (up to the query timeout)
// lock-free without blocking every other tool call and workbench pane. The
// query sees the session as of this call; a set_rules/set_schema landing
// mid-evaluation applies to the next query. New query surfaces must go
// through this helper rather than touching h.mu/h.sess directly.
func (h *mcpHandlers) lockedSnapshot() (querySnapshot, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sess.snapshotForQuery()
}

func (h *mcpHandlers) lockedSnapshotFor(he *hostEntry) (querySnapshot, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return he.sess.snapshotForQuery()
}

// cacheDerivedQuery writes a freshly computed base fixpoint (the query
// handler's cold-path Transform — see querySnapshot.runQuery's doc comment,
// and lockedSnapshot's caller in query()) back into session.derivedDB, so a
// later query against the same generation can reuse it instead of
// recomputing the whole base ruleset from scratch. This is query's half of
// the write-back rules_editor.go's Run path already performs after its own
// evaluateSnapshot call: same gen guard, same cap policy.
//
// base is never the synthetic _q_ stage's output — runQuery's cold path
// populates querySnapshot.derived with the base ruleset's fixpoint BEFORE
// running the _q_ stage, so what lands here has no _q_ facts in it by
// construction. prov is querySnapshot.derivedProv, the recorder for that
// SAME base-stage Transform (nil when provenance is disabled) — cached
// beside base in the same critical section as base itself, so an explain
// after this write-back resolves against the recorder that actually
// produced the cached database (doc/features/provenance.md "Session cache
// interaction"), never a later or unrelated run's recorder. snapGen is the
// gen captured when the snapshot was taken (querySnapshot.gen, itself
// session.gen as of lockedSnapshot); if the session's current gen no longer
// matches, a set_rules/set_schema/loadData landed while this query's
// Transform ran lock-free, and base (and prov) reflect a ruleset/schema/data
// that no longer exists, so the write-back is silently dropped — mirroring
// runApplyRulesDocument's `wb.h.sess.gen == snapGen` guard (rules_editor.go).
// A base fixpoint that fails checkFactCap (sandbox.go) is refused rather
// than cached, exactly as the Run/startup paths already refuse to cache one:
// a query must not be able to cache what Run would refuse — and refusing the
// database means refusing its recorder too, so a cache-admission refusal
// drops both together, never one without the other.
func (h *mcpHandlers) cacheDerivedQuery(base datalog.Database, prov *seminaive.Provenance, snapGen uint64) {
	h.cacheDerivedQueryFor(h.sess, base, prov, snapGen)
}

func (h *mcpHandlers) cacheDerivedQueryFor(sess *session, base datalog.Database, prov *seminaive.Provenance, snapGen uint64) {
	if base == nil {
		return
	}
	if err := h.checkFactCap(base); err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if sess.gen == snapGen {
		sess.derivedDB = base
		sess.derivedProv = prov
		if h.onChange != nil && sess == h.sess {
			h.onChange()
		}
	}
}

// newMCPHandlers opens the data source named by dataDir and constructs the
// handlers. dataDir is either a directory (confined via dataRoot/os.Root)
// or a .zip file (confined via fs.ValidPath, since zip.Reader already
// implements fs.FS and rejects escaping names on its own — no os.Root
// wrapper is needed or possible for an in-memory zip index). Both cases
// produce one fs.FS plus one confineRef, threaded uniformly through
// set_schema's data loading and sample_input's file listing/reading, so
// the two data-source kinds behave identically to callers.
//
// ruleFiles and rulesDir may be used independently or together: positional
// ruleFiles load as read-only rules (frozen as an immutable base layer when
// rulesDir is also set), and rulesDir is the editable rules/ directory store
// (rulestore.go's loadRuleStore), supporting both managed <head>_<arity>.dl
// group files and read-only technique-named extra .dl files.
//
// maxFacts is the resolved --max-facts / -max-facts budget (see
// mcpHandlers.maxFacts's doc comment): <= 0 means no cap, in which case
// seminaive.WithFactLimit is omitted from session.engineOpts entirely rather
// than being called with a non-positive limit.
//
// deferConfigLoad, when true, skips the configPath data load below (the
// setSchema call that reads and parses every jsonfacts source — the
// multi-minute, multi-GB part of startup on a real dataset) and leaves it to
// the caller. This is `datalog serve`'s background-startup-load seam
// (doc/features/workbench-scale.md design decision 3): runMCP (stdio
// `datalog mcp`) always passes false, so its behavior is byte-for-byte
// unchanged — the stdio path stays synchronous by design. newWorkbench
// passes true and completes the load itself via loadDeferredSchema, in a
// background job, so the ONE setSchema call site here is shared by both the
// synchronous and deferred paths rather than duplicated — a second copy of
// this loading logic is exactly the kind of call-site patch this repo's
// review doctrine rejects (see the mechanism note on loadDeferredSchema).
// Rules always load synchronously regardless of deferConfigLoad: a rules/
// directory or monolithic rule file is small (parse-bound, not I/O-bound
// like the base data corpus) and newWorkbench's callers (put_rule_group,
// the Rules pane) assume h.sess.rules/aggRules are populated the moment the
// handlers exist.
func newMCPHandlers(dataDir, configPath string, ruleFiles []string, rulesDir string, timeout time.Duration, maxFacts int, deferConfigLoad, provenance bool) (*mcpHandlers, func() error, error) {
	return newMultiHostMCPHandlers(dataSourceList{{Path: dataDir}}, configPath, ruleFiles, rulesDir, timeout, maxFacts, deferConfigLoad, provenance)
}

func newMultiHostMCPHandlers(sources dataSourceList, configPath string, ruleFiles []string, rulesDir string, timeout time.Duration, maxFacts int, deferConfigLoad, provenance bool) (*mcpHandlers, func() error, error) {
	if err := sources.validate(); err != nil {
		return nil, nil, err
	}

	var engineOpts []seminaive.Option
	if maxFacts > 0 {
		engineOpts = []seminaive.Option{seminaive.WithFactLimit(maxFacts)}
	}

	entries := make([]*hostEntry, 0, len(sources))
	cleanupEntries := func() error {
		var errs []error
		for _, he := range entries {
			if he.sess != nil {
				if err := he.sess.close(); err != nil {
					errs = append(errs, err)
				}
			}
			if he.closeFn != nil {
				if err := he.closeFn(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		return errors.Join(errs...)
	}

	for _, spec := range sources {
		fsys, confine, baseClose, err := openDataSource(spec.Path)
		if err != nil {
			_ = cleanupEntries()
			return nil, nil, err
		}
		sess := &session{
			engineOpts:        engineOpts,
			provenanceEnabled: provenance,
		}
		he := &hostEntry{
			name:    spec.Name,
			dataDir: spec.Path,
			sess:    sess,
			fsys:    fsys,
			confine: confine,
			closeFn: baseClose,
		}
		entries = append(entries, he)
	}

	if configPath != "" && !deferConfigLoad {
		for _, he := range entries {
			if err := loadConfigSchema(he.sess, configPath, he.dataDir, he.fsys, he.confine); err != nil {
				_ = cleanupEntries()
				if he.name != "" {
					return nil, nil, fmt.Errorf("host %s: %w", he.name, err)
				}
				return nil, nil, err
			}
		}
	}

	if len(ruleFiles) > 0 {
		for hi, he := range entries {
			var rulesText strings.Builder
			for i, rf := range ruleFiles {
				data, err := os.ReadFile(rf)
				if err != nil {
					_ = cleanupEntries()
					return nil, nil, fmt.Errorf("reading rules %s: %w", rf, err)
				}
				queries, warnings, err := he.sess.loadFile(rf)
				if err != nil {
					_ = cleanupEntries()
					return nil, nil, fmt.Errorf("loading rules %s: %w", rf, err)
				}
				// Emit startup warnings once (for the primary host) rather than repeating per host.
				if hi == 0 {
					for _, w := range warnings {
						fmt.Fprintf(os.Stderr, "datalog: %s: warning: %s\n", rf, w)
					}
					if len(queries) > 0 {
						fmt.Fprintf(os.Stderr, "datalog: %s: %d embedded query statement(s) ignored "+
							"(startup rule files load rules only; use the query tool to run queries)\n", rf, len(queries))
					}
				}
				if i > 0 {
					rulesText.WriteString("\n\n")
				}
				rulesText.WriteString(strings.TrimRight(string(data), "\n"))
			}
			he.sess.rulesText = rulesText.String()
			if rulesDir != "" {
				he.sess.freezeBaseRules(he.sess.rulesText)
			}
		}
	}

	var store *ruleStore
	if rulesDir != "" {
		s, err := loadRuleStore(rulesDir)
		if err != nil {
			_ = cleanupEntries()
			return nil, nil, fmt.Errorf("loading rules directory %s: %w", rulesDir, err)
		}
		store = s
		for _, he := range entries {
			if err := he.sess.loadRuleStore(s); err != nil {
				_ = cleanupEntries()
				return nil, nil, fmt.Errorf("loading rules directory %s: %w", rulesDir, err)
			}
		}
	}

	primary := entries[0]
	if (len(primary.sess.rules) > 0 || len(primary.sess.aggRules) > 0) && !(configPath != "" && deferConfigLoad) {
		if db, err := primary.sess.buildDB(); err == nil {
			rs := syntax.Ruleset{Rules: primary.sess.rules, AggRules: primary.sess.aggRules, Lattices: primary.sess.lattices}
			for _, u := range seminaive.New(defaultEngineOpts(primary.sess.engineOpts...)...).CheckUndefined(rs, db) {
				fmt.Fprintf(os.Stderr, "datalog: warning: %s\n", u.String())
			}
		}
	}

	var hosts map[string]*hostEntry
	var hostOrder []string
	if len(entries) > 1 || primary.name != "" {
		hosts = make(map[string]*hostEntry, len(entries))
		hostOrder = make([]string, len(entries))
		for i, he := range entries {
			hosts[he.name] = he
			hostOrder[i] = he.name
		}
	}

	h := &mcpHandlers{
		sess:       primary.sess,
		fsys:       primary.fsys,
		confine:    primary.confine,
		timeout:    timeout,
		maxFacts:   maxFacts,
		rules:      store,
		configPath: configPath,
		dataDir:    primary.dataDir,
		hosts:      hosts,
		hostOrder:  hostOrder,
		schemaRev:  newSchemaRevisions(primary.sess.authoringCfg),
	}
	lockedClose := func() error {
		h.mu.Lock()
		var errs []error
		for _, he := range entries {
			if err := he.sess.close(); err != nil {
				errs = append(errs, err)
			}
		}
		h.mu.Unlock()
		for _, he := range entries {
			if he.closeFn != nil {
				if err := he.closeFn(); err != nil {
					errs = append(errs, err)
				}
			}
		}
		return errors.Join(errs...)
	}
	return h, lockedClose, nil
}

// loadConfigSchema reads configPath and applies it to sess via setSchema —
// the ONE code path both the synchronous newMCPHandlers construction (runMCP,
// and newWorkbench when it is not deferring) and the deferred background-load
// job (newWorkbench's loadDeferredSchema, doc/features/workbench-scale.md
// design decision 3) use to load the base dataset. A second, parallel
// implementation of "read configPath, sniff format from its extension, call
// setSchema" is exactly the kind of call-site duplication this repo's review
// doctrine rejects (CLAUDE.md "fix at the mechanism, not the call site") —
// any future change to how a config file is loaded (a new format, a
// different sniffing rule) only has to land here.
func loadConfigSchema(sess *session, configPath, dataDir string, fsys fs.FS, confine confineRef) error {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("reading config %s: %w", configPath, err)
	}
	if isParquetConfig(data, configPath) {
		pdb, pcfg, err := loadParquetData(context.Background(), data, configPath, dataDir)
		if err != nil {
			return fmt.Errorf("loading parquet config %s: %w", configPath, err)
		}
		sess.setParquetData(string(data), pcfg, pdb)
		return nil
	}
	format := "yaml"
	if ext := filepath.Ext(configPath); ext == ".json" {
		format = "json"
	}
	if err := sess.setSchema(string(data), format, fsys, confine); err != nil {
		return fmt.Errorf("loading config %s: %w", configPath, err)
	}
	return nil
}

// loadDeferredSchema performs the configPath load newMCPHandlers skipped
// when constructed with deferConfigLoad (h.configPath is set either way, so
// this reads the exact same file). The expensive part — prepareSchema's
// full data-corpus load, potentially minutes on a real dataset — runs
// WITHOUT h.mu, exactly like reloadSchema (watch.go) and the schema editor's
// Apply path: the whole point of deferring the load (workbench-scale.md
// design decision 3) is that panes and tool calls stay responsive while it
// runs, and every render path takes h.mu, so holding the lock across the
// load would leave the listener accepting connections that never get a
// response — indistinguishable from a hung server. Only the field swap
// happens under the lock, so a racing reader sees either the pre-load empty
// session or the fully loaded one, never a partial swap.
//
// The lock-free window admits one race: the listener is up, so an agent's
// schema CRUD write (or the schema editor's Apply) can land while this load
// runs. That write went through the same prepareSchema pipeline against the
// CURRENT disk state, so if schemaText is no longer empty at commit time
// this load's older snapshot is simply discarded rather than clobbering it
// — the same stale-swap posture reloadSchema takes.
//
// On commit it rebuilds h.schemaRev from the freshly loaded authoring config
// (the construction-time value was necessarily built from an empty config)
// and fires h.onChange under the same lock, exactly like applySchemaLocked
// does for every other schema write. Callers must NOT hold h.mu.
func (h *mcpHandlers) loadDeferredSchema() error {
	return h.loadDeferredSchemaContext(context.Background())
}

func (h *mcpHandlers) loadDeferredSchemaContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := os.ReadFile(h.configPath)
	if err != nil {
		return fmt.Errorf("reading config %s: %w", h.configPath, err)
	}
	text := string(data)
	entries := h.hostEntries()
	if isParquetConfig(data, h.configPath) {
		type loadedParquet struct {
			he   *hostEntry
			pdb  *parquetedb.Database
			pcfg parquetedb.Config
		}
		loaded := make([]loadedParquet, 0, len(entries))
		closeLoaded := func() {
			for _, l := range loaded {
				_ = l.pdb.Close()
			}
		}
		for _, he := range entries {
			pdb, pcfg, err := loadParquetData(ctx, data, h.configPath, he.dataDir)
			if err != nil {
				closeLoaded()
				if he.name != "" {
					return fmt.Errorf("loading parquet config %s (host %s): %w", h.configPath, he.name, err)
				}
				return fmt.Errorf("loading parquet config %s: %w", h.configPath, err)
			}
			loaded = append(loaded, loadedParquet{he: he, pdb: pdb, pcfg: pcfg})
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.sess.schemaText != "" {
			closeLoaded()
			return nil
		}
		for _, l := range loaded {
			l.he.sess.setParquetData(text, l.pcfg, l.pdb)
		}
		h.schemaRev = newSchemaRevisions(h.sess.authoringCfg)
		if h.onChange != nil {
			h.onChange()
		}
		return nil
	}
	format := "yaml"
	if filepath.Ext(h.configPath) == ".json" {
		format = "json"
	}
	type loadedJSON struct {
		he        *hostEntry
		authoring jsonfacts.Config
		runtime   jsonfacts.Config
		db        *memory.Database
	}
	loaded := make([]loadedJSON, 0, len(entries))
	for _, he := range entries {
		authoring, runtime, db, err := prepareSchemaContext(ctx, text, format, he.fsys, he.confine)
		if err != nil {
			if he.name != "" {
				return fmt.Errorf("loading config %s (host %s): %w", h.configPath, he.name, err)
			}
			return fmt.Errorf("loading config %s: %w", h.configPath, err)
		}
		loaded = append(loaded, loadedJSON{he: he, authoring: authoring, runtime: runtime, db: db})
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.sess.schemaText != "" {
		return nil
	}
	for _, l := range loaded {
		commitSessionSchemaLocked(l.he.sess, text, l.authoring, l.runtime, l.db)
	}
	h.schemaRev = newSchemaRevisions(h.sess.authoringCfg)
	if h.onChange != nil {
		h.onChange()
	}
	return nil
}

// toolMode scopes which tools registerToolsForMode wires into a server
// (doc/features/workbench-v2.md design decision 5: "Three conversation
// modes, chosen at start... the agent's tool surface is scoped server-side,
// not by instruction"). Phase 2 (conversation.go) makes the three modes
// user-visible at conversation-creation time; registerToolsForMode's switch
// below is the enforcement point every conversation's MCP registration goes
// through, so a tool can never leak into the wrong mode by a call site
// forgetting to gate it.
type toolMode string

const (
	// toolModeQuery is the read-only investigation surface (design decision
	// 5's "Query Mode" bullet): query, list_predicates, sample_facts,
	// explain, explain_fact, describe, predicate_deps, sample_input,
	// get_config, list_rule_groups, get_rule_group. No write tools at all.
	toolModeQuery toolMode = "query"

	// toolModeRules is Query Mode's surface plus rule-group CRUD
	// (put_rule_group, delete_rule_group) — design decision 5's "Rules
	// Mode" bullet. It does NOT get schema CRUD (that is Facts Mode's).
	toolModeRules toolMode = "rules"

	// toolModeFacts is oriented entirely around producing facts from JSONL
	// extraction mappings (design decision 5's "Facts Mode" bullet):
	// sample_input, schema CRUD (put/delete source/matcher/declaration),
	// get_config, list_predicates, sample_facts. No query/explain/
	// explain_fact/predicate_deps/rule tools — Facts Mode verifies
	// extraction output without touching datalog semantics.
	toolModeFacts toolMode = "facts"
)

// registerTools wires this handler's full tool surface — every tool this
// package exposes, spanning all three modes — into srv. This backs the two
// pre-conversation-manager call sites that predate per-conversation mode
// choice (mcp.go's runMCP stdio server and serve.go's newWorkbench, both of
// which serve a single implicit session with no mode picker): they get
// everything, matching their pre-phase-2 behavior byte for byte. The
// conversation manager (conversation.go) calls registerToolsForMode
// directly with the conversation's own mode instead of going through this
// alias.
func (h *mcpHandlers) registerTools(srv *server.MCPServer) {
	h.registerFactsReadSet(srv)
	h.registerQueryOnlySet(srv)
	// nil consent: these surfaces predate per-conversation consent (stdio's
	// caller IS the operator's tool; /mcp holds the operator-issued bearer
	// token) — the diff-card gate is the KIT conversation's (design decision
	// 5; consent.go's header).
	h.registerRulesWriteSet(srv, nil)
	h.registerSchemaWriteSet(srv, nil)
}

// registerToolsForMode wires the mode-appropriate subset of typed handler
// methods into srv using mcp-go's generic structured-tool-handler helper:
// mcp.WithInputSchema[T] derives the JSON input schema from each input
// struct's fields and "jsonschema" tags, and mcp.NewStructuredToolHandler
// binds incoming arguments to that struct and serializes the returned
// struct as the tool's structured result.
//
// The registration methods below are named and cut exactly to the task
// brief's per-mode golden lists (doc/features/workbench-v2.md design
// decision 5), so a future tool lands in exactly one mode's method body —
// there is no shared "everything" closure left to silently carry a new tool
// into a mode it does not belong in.
// consent, when non-nil, gates edits/deletes of existing items behind a
// transcript diff card (consent.go) — the write sets thread it into their
// handlers, so no mode or tool can register a gated write without deciding
// its consent story at this one seam.
func (h *mcpHandlers) registerToolsForMode(srv *server.MCPServer, mode toolMode, consent *consentGate) {
	switch mode {
	case toolModeQuery:
		h.registerFactsReadSet(srv)
		h.registerQueryOnlySet(srv)
	case toolModeRules:
		h.registerFactsReadSet(srv)
		h.registerQueryOnlySet(srv)
		h.registerRulesWriteSet(srv, consent)
	case toolModeFacts:
		h.registerFactsReadSet(srv)
		h.registerSchemaWriteSet(srv, consent)
	default:
		// An unknown mode value is a programming error in this package, not
		// a runtime condition a caller can trigger, so it registers nothing
		// rather than guessing at a fallback surface.
	}
}

// registerFactsReadSet wires the reads every mode gets, including Facts
// Mode (design decision 5's "Facts Mode" bullet: "list_predicates and
// sample_facts to verify what its mappings produced"): sample_input,
// list_predicates, sample_facts, get_config. Query and Rules Mode layer
// registerQueryOnlySet on top; Facts Mode does not.
func (h *mcpHandlers) registerFactsReadSet(srv *server.MCPServer) {
	srv.AddTool(
		mcp.NewTool("sample_input",
			mcp.WithDescription(mcpSampleInputDescription),
			mcp.WithInputSchema[sampleInputInput](),
		),
		// No h.mu here: sample_input only ever reads h.fsys/h.confine, both
		// immutable after construction (never reassigned), and touches no
		// session state at all — see sampleInput's doc comment.
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in sampleInputInput) (sampleInputOutput, error) {
			return h.sampleInput(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("list_predicates",
			mcp.WithDescription(mcpListPredicatesDescription),
			mcp.WithInputSchema[listPredicatesInput](),
		),
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in listPredicatesInput) (listPredicatesOutput, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.listPredicates(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("sample_facts",
			mcp.WithDescription(mcpSampleFactsDescription),
			mcp.WithInputSchema[sampleFactsInput](),
		),
		// sampleFactsContext locks h.mu only to snapshot db + dataCloser, then
		// scans lock-free under ctx so slow Parquet/S3 scans do not stall the server.
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in sampleFactsInput) (sampleFactsOutput, error) {
			return h.sampleFactsContext(ctx, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("get_config",
			mcp.WithDescription(mcpGetConfigDescription),
			mcp.WithInputSchema[getConfigInput](),
		),
		// h.getConfig takes h.mu itself (read-only, cheap — no Transform).
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in getConfigInput) (getConfigOutput, error) {
			return h.getConfig(in)
		}),
	)
}

// registerQueryOnlySet wires the rest of Query Mode's surface — the tools
// Facts Mode deliberately does NOT get (design decision 5: "No
// query/explain — it verifies extraction output without touching datalog
// semantics"): query, explain, describe, predicate_deps, explain_fact,
// list_rule_groups, get_rule_group. Query and Rules Mode both register this
// alongside registerFactsReadSet.
func (h *mcpHandlers) registerQueryOnlySet(srv *server.MCPServer) {
	srv.AddTool(
		mcp.NewTool("query",
			mcp.WithDescription(mcpQueryDescription(h.timeout)),
			mcp.WithInputSchema[queryInput](),
		),
		// No h.mu here: query manages the lock itself, holding it only for
		// the state snapshot so a long-running Transform does not freeze
		// the other tools or the workbench panes that share this mutex.
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in queryInput) (queryOutput, error) {
			return h.query(ctx, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("explain",
			mcp.WithDescription(mcpExplainDescription),
			mcp.WithInputSchema[explainInput](),
		),
		// No h.mu here: explain manages its own locking via
		// lockedSnapshot-style capture inside h.explain, for the same reason
		// query does — resolving/computing a fixpoint can take a while and
		// must not freeze every other tool call or workbench pane.
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in explainInput) (explainOutput, error) {
			return h.explain(ctx, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("describe",
			mcp.WithDescription(mcpDescribeDescription),
			mcp.WithInputSchema[describeInput](),
		),
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in describeInput) (describeOutput, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.describe(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("list_rule_groups",
			mcp.WithDescription(mcpListRuleGroupsDescription),
			mcp.WithInputSchema[listRuleGroupsInput](),
		),
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in listRuleGroupsInput) (listRuleGroupsOutput, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.listRuleGroups(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("get_rule_group",
			mcp.WithDescription(mcpGetRuleGroupDescription),
			mcp.WithInputSchema[getRuleGroupInput](),
		),
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in getRuleGroupInput) (getRuleGroupOutput, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.getRuleGroup(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("predicate_deps",
			mcp.WithDescription(mcpPredicateDepsDescription),
			mcp.WithInputSchema[predicateDepsInput](),
		),
		mcp.NewStructuredToolHandler(func(_ context.Context, _ mcp.CallToolRequest, in predicateDepsInput) (predicateDepsOutput, error) {
			return h.predicateDeps(in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("explain_fact",
			mcp.WithDescription(mcpExplainFactDescription),
			mcp.WithInputSchema[explainFactInput](),
		),
		// No h.mu here: explainFact manages its own locking, mirroring
		// explain's lock-free-Transform-then-writeback split.
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in explainFactInput) (explainFactOutput, error) {
			return h.explainFact(ctx, in)
		}),
	)
}

// registerRulesWriteSet is the rule-group CRUD surface (put_rule_group,
// delete_rule_group) that only Rules Mode gets (design decision 5).
// consent, when non-nil, gates edits/deletes of EXISTING groups behind a
// transcript diff card (consent.go's consented* methods, where the gating
// logic and its tests live); creating a new group applies immediately.
func (h *mcpHandlers) registerRulesWriteSet(srv *server.MCPServer, consent *consentGate) {
	srv.AddTool(
		mcp.NewTool("put_rule_group",
			mcp.WithDescription(mcpPutRuleGroupDescription),
			mcp.WithInputSchema[putRuleGroupInput](),
		),
		// h.mu held for the whole write (design decision 4: "Writes happen
		// under h.mu like the old set_rules did — rule compiles are fast");
		// the consent gate runs before, outside the lock (consent.go's
		// consentedPutRuleGroup).
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in putRuleGroupInput) (putRuleGroupOutput, error) {
			return h.consentedPutRuleGroup(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("delete_rule_group",
			mcp.WithDescription(mcpDeleteRuleGroupDescription),
			mcp.WithInputSchema[deleteRuleGroupInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in deleteRuleGroupInput) (deleteRuleGroupOutput, error) {
			return h.consentedDeleteRuleGroup(ctx, consent, in)
		}),
	)
}

// registerSchemaWriteSet is the schema CRUD surface (design decision 4's
// schema half; schema_crud.go): put_source/delete_source,
// put_matcher/delete_matcher, put_declaration/delete_declaration. This is
// Facts Mode's surface (design decision 5's "Facts Mode" bullet) — Query
// and Rules Mode never register it. consent, when non-nil, gates
// edits/deletes of EXISTING items behind a transcript diff card
// (consent.go's consented* methods); adds apply immediately.
func (h *mcpHandlers) registerSchemaWriteSet(srv *server.MCPServer, consent *consentGate) {
	srv.AddTool(
		mcp.NewTool("put_source",
			mcp.WithDescription(mcpPutSourceDescription),
			mcp.WithInputSchema[putSourceInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in putSourceInput) (putSourceOutput, error) {
			return h.consentedPutSource(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("delete_source",
			mcp.WithDescription(mcpDeleteSourceDescription),
			mcp.WithInputSchema[deleteSourceInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in deleteSourceInput) (deleteSourceOutput, error) {
			return h.consentedDeleteSource(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("put_matcher",
			mcp.WithDescription(mcpPutMatcherDescription),
			mcp.WithInputSchema[putMatcherInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in putMatcherInput) (putMatcherOutput, error) {
			return h.consentedPutMatcher(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("delete_matcher",
			mcp.WithDescription(mcpDeleteMatcherDescription),
			mcp.WithInputSchema[deleteMatcherInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in deleteMatcherInput) (deleteMatcherOutput, error) {
			return h.consentedDeleteMatcher(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("put_declaration",
			mcp.WithDescription(mcpPutDeclarationDescription),
			mcp.WithInputSchema[putDeclarationInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in putDeclarationInput) (putDeclarationOutput, error) {
			return h.consentedPutDeclaration(ctx, consent, in)
		}),
	)
	srv.AddTool(
		mcp.NewTool("delete_declaration",
			mcp.WithDescription(mcpDeleteDeclarationDescription),
			mcp.WithInputSchema[deleteDeclarationInput](),
		),
		mcp.NewStructuredToolHandler(func(ctx context.Context, _ mcp.CallToolRequest, in deleteDeclarationInput) (deleteDeclarationOutput, error) {
			return h.consentedDeleteDeclaration(ctx, consent, in)
		}),
	)
}

// -- schema output shapes -------------------------------------------------
//
// setSchemaOutput's name predates phase 1c (it originally backed the
// whole-document set_schema MCP tool, removed in favor of the schema CRUD
// tools in schema_crud.go — design decision 4). It survives, unrenamed, as
// applySchemaLocked's return shape: every schema CRUD write still ends by
// swapping into the session through applySchemaLocked and wants the exact
// same per-predicate fact-count feedback, so this type (and
// predicateCount/countPredicates below) are shared, not duplicated, by
// schema_crud.go's commitSchemaWrite.

type predicateCount struct {
	Name  string `json:"name"`
	Arity int    `json:"arity"`
	Facts int    `json:"facts"`
}

type setSchemaOutput struct {
	Predicates []predicateCount `json:"predicates"`
	Warnings   []string         `json:"warnings,omitempty"`
}

// commitSchemaLocked is the one field-level swap every mcpHandlers-side
// schema replacement goes through (applySchemaLocked for CRUD/editor/watch
// writes, loadDeferredSchema for the startup load) — the session-level twin
// of session.setSchema's commit, kept as a single method so a new schema
// path can never forget a field or the derivedDB/derivedProv invalidation
// pairing (session.derivedProv's doc comment). Callers must hold h.mu, and
// authoring/runtime/db must come from the SAME prepareSchema call.
func commitSessionSchemaLocked(sess *session, schemaText string, authoring, runtime jsonfacts.Config, db *memory.Database) {
	if sess.dataCloser != nil {
		_ = sess.dataCloser.Close()
		sess.dataCloser = nil
	}
	sess.cfg = runtime
	sess.authoringCfg = authoring
	sess.parquetCfg = nil
	sess.schemaText = schemaText
	sess.dataDB = db
	sess.derivedDB = nil
	sess.derivedProv = nil
	sess.gen++
}

func (h *mcpHandlers) commitSchemaLocked(schemaText string, authoring, runtime jsonfacts.Config, db *memory.Database) {
	commitSessionSchemaLocked(h.sess, schemaText, authoring, runtime, db)
}

// applySchemaLocked swaps a prepareSchema result into the session and fires
// onChange. Callers must hold h.mu; the schema editor's Apply path takes the
// lock itself so it can check its context for a Stop between acquiring the
// lock and committing the swap. authoring and runtime are prepareSchema's
// two config forms (see session.authoringCfg's doc comment) and must come
// from the SAME prepareSchema call as db, so the session's schema-derived
// fields never mix generations.
func (h *mcpHandlers) applySchemaLocked(schemaText string, authoring, runtime jsonfacts.Config, db *memory.Database) (setSchemaOutput, error) {
	h.commitSchemaLocked(schemaText, authoring, runtime, db)
	full, err := h.sess.buildDB()
	if err != nil {
		return setSchemaOutput{}, err
	}
	if h.onChange != nil {
		h.onChange()
	}
	return setSchemaOutput{Predicates: countPredicates(full)}, nil
}

// countPredicates enumerates every predicate/arity pair in db and counts
// its facts, using CountedDatabase in O(1) when available so Parquet-backed
// sessions do not trigger full table scans under h.mu.Lock().
func countPredicates(db datalog.Database) []predicateCount {
	type key struct {
		name  string
		arity int
	}
	counts := map[key]int{}
	if cdb, ok := db.(datalog.CountedDatabase); ok {
		for pa, n := range cdb.PredicateCounts() {
			counts[key{pa.Name, pa.Arity}] = int(n)
		}
	} else {
		for name, arity := range db.Predicates() {
			k := key{name, arity}
			for _, err := range db.Facts(context.Background(), name, arity) {
				if err != nil {
					break
				}
				counts[k]++
			}
		}
	}
	out := make([]predicateCount, 0, len(counts))
	for k, n := range counts {
		out = append(out, predicateCount{Name: k.name, Arity: k.arity, Facts: n})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Arity < out[j].Arity
	})
	return out
}

// -- query ------------------------------------------------------------

const (
	defaultQueryLimit = 100
	maxQueryLimit     = 1000
)

type queryInput struct {
	Query string `json:"query" jsonschema:"a single Datalog query statement, e.g. suspicious(Host, Pid, Cmd)?"`
	Limit int    `json:"limit,omitempty" jsonschema:"max rows to serialize (default 100, hard cap 1000); evaluation always runs to completion regardless"`
	Host  string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session; omit to run across all hosts (prepending a 'host' column and reporting per-host totals in by_host)"`
}

type statOutput struct {
	Predicates []string `json:"predicates"`
	RuleCount  int      `json:"rule_count"`
	AggCount   int      `json:"agg_count"`
	FactCount  int      `json:"fact_count"`
	Iterations int      `json:"iterations"`
	DurationMS int64    `json:"duration_ms"`
}

type queryOutput struct {
	Vars      []string       `json:"vars"`
	Rows      [][]any        `json:"rows"`
	Total     int            `json:"total"`
	ByHost    map[string]int `json:"by_host,omitempty"`
	Truncated bool           `json:"truncated"`
	Stats     []statOutput   `json:"stats"`
	Warnings  []string       `json:"warnings,omitempty"`
}

func (h *mcpHandlers) query(ctx context.Context, in queryInput) (queryOutput, error) {
	parsed, err := syntax.ParseStatement(in.Query)
	if err != nil {
		return queryOutput{}, err
	}
	if err := validateStatementNoReservedPred(parsed); err != nil {
		return queryOutput{}, err
	}
	q, ok := parsed.(*syntax.Query)
	if !ok {
		return queryOutput{}, fmt.Errorf("query: expected a query statement ending in '?', got %T", parsed)
	}
	if err := rejectAnonQueryVars(q); err != nil {
		return queryOutput{}, err
	}

	limit := in.Limit
	if limit <= 0 {
		limit = defaultQueryLimit
	}
	if limit > maxQueryLimit {
		limit = maxQueryLimit
	}

	targets, err := h.resolveTargetHosts(in.Host)
	if err != nil {
		return queryOutput{}, err
	}

	ctx, cancel := h.evalContext(ctx)
	defer cancel()

	// Single-host path (either unnamed single-host session, or multi-host
	// session narrowed to one explicit host via in.Host).
	if !h.isMultiHost() || in.Host != "" {
		he := targets[0]
		snap, err := h.lockedSnapshotFor(he)
		if err != nil {
			return queryOutput{}, err
		}
		defer snap.close()
		cold := snap.derived == nil

		rows, vars, stats, err := snap.runQuery(ctx, q)
		if err != nil {
			return queryOutput{}, err
		}
		if cold {
			h.cacheDerivedQueryFor(he.sess, snap.derived, snap.derivedProv, snap.gen)
		}

		n := len(rows)
		serialize := min(n, limit)
		outRows := make([][]any, serialize)
		for i := range serialize {
			row := make([]any, len(rows[i]))
			for j, c := range rows[i] {
				row[j] = constantToJSON(c)
			}
			outRows[i] = row
		}

		outStats := make([]statOutput, len(stats))
		for i, s := range stats {
			outStats[i] = statOutput{
				Predicates: s.Predicates,
				RuleCount:  s.RuleCount,
				AggCount:   s.AggCount,
				FactCount:  s.FactCount,
				Iterations: s.Iterations,
				DurationMS: s.Duration.Milliseconds(),
			}
		}

		var warnings []string
		fullRS := syntax.Ruleset{Rules: snap.rules, AggRules: snap.aggRules, Lattices: snap.lattices}
		for _, u := range seminaive.New(defaultEngineOpts(snap.engineOpts...)...).CheckUndefinedFor(syntax.Ruleset{Queries: []syntax.Query{*q}}, fullRS, snap.db) {
			warnings = append(warnings, u.String())
		}

		var byHost map[string]int
		if h.isMultiHost() {
			byHost = map[string]int{he.name: n}
		}

		return queryOutput{
			Vars:      vars,
			Rows:      outRows,
			Total:     n,
			ByHost:    byHost,
			Truncated: n > serialize,
			Stats:     outStats,
			Warnings:  warnings,
		}, nil
	}

	// Multi-host path (in.Host == ""): run against every host in hostOrder,
	// prepend a "host" column to Vars and each serialized row, and report
	// exact per-host totals in ByHost (including 0-row hosts).
	type hostResult struct {
		name  string
		rows  [][]datalog.Constant
		vars  []string
		stats []seminaive.StratumStats
	}
	results := make([]hostResult, len(targets))
	counts := make([]int, len(targets))
	byHost := make(map[string]int, len(targets))
	total := 0
	var warnings []string
	var baseVars []string

	for i, he := range targets {
		snap, err := h.lockedSnapshotFor(he)
		if err != nil {
			return queryOutput{}, fmt.Errorf("host %s: %w", he.name, err)
		}
		cold := snap.derived == nil
		rows, vars, stats, qerr := snap.runQuery(ctx, q)
		if qerr != nil {
			snap.close()
			return queryOutput{}, fmt.Errorf("host %s: %w", he.name, qerr)
		}
		if cold {
			h.cacheDerivedQueryFor(he.sess, snap.derived, snap.derivedProv, snap.gen)
		}
		if i == 0 {
			baseVars = vars
			fullRS := syntax.Ruleset{Rules: snap.rules, AggRules: snap.aggRules, Lattices: snap.lattices}
			for _, u := range seminaive.New(defaultEngineOpts(snap.engineOpts...)...).CheckUndefinedFor(syntax.Ruleset{Queries: []syntax.Query{*q}}, fullRS, snap.db) {
				warnings = append(warnings, u.String())
			}
		}
		snap.close()
		results[i] = hostResult{name: he.name, rows: rows, vars: vars, stats: stats}
		counts[i] = len(rows)
		byHost[he.name] = len(rows)
		total += len(rows)
	}

	quotas := allocateHostQuotas(counts, limit)
	outVars := make([]string, 0, len(baseVars)+1)
	outVars = append(outVars, "host")
	outVars = append(outVars, baseVars...)

	var outRows [][]any
	var outStats []statOutput
	for i, hr := range results {
		take := quotas[i]
		for r := range take {
			row := make([]any, len(hr.rows[r])+1)
			row[0] = hr.name
			for j, c := range hr.rows[r] {
				row[j+1] = constantToJSON(c)
			}
			outRows = append(outRows, row)
		}
		for _, s := range hr.stats {
			outStats = append(outStats, statOutput{
				Predicates: s.Predicates,
				RuleCount:  s.RuleCount,
				AggCount:   s.AggCount,
				FactCount:  s.FactCount,
				Iterations: s.Iterations,
				DurationMS: s.Duration.Milliseconds(),
			})
		}
	}
	if outRows == nil {
		outRows = [][]any{}
	}

	return queryOutput{
		Vars:      outVars,
		Rows:      outRows,
		Total:     total,
		ByHost:    byHost,
		Truncated: total > len(outRows),
		Stats:     outStats,
		Warnings:  warnings,
	}, nil
}

// rejectAnonQueryVars refuses anonymous variables ('?' or a bare '_') in a
// query tool call's POSITIVE body atoms. Both are legal in the language,
// but in a positive query atom a weak model that writes pred(?, ?)? is
// usually pattern-matching SQL, not choosing anonymity — the error text
// teaches the two forms it should have used, since tool errors are the
// model's only corrective feedback (doc/features/mcp-server.md's
// atomic-feedback posture). Negated atoms are exempt: there, anonymity is
// the REQUIRED don't-care form — the engine's safety check skips anonymous
// variables in negated atoms but rejects unbound named ones, so
// `not remote_logon(H, ?, ?, ?)` is the only way to write not-exists. The
// parser renames both literals to ?N before we see them, so detection
// matches the generated prefix.
func walkExprVars(expr syntax.Expr, fn func(string)) {
	switch e := expr.(type) {
	case syntax.BinExpr:
		walkExprVars(e.Left, fn)
		walkExprVars(e.Right, fn)
	case syntax.TermExpr:
		if v, ok := e.Term.(datalog.Variable); ok {
			fn(string(v))
		}
	}
}

func countQueryAnonVars(q *syntax.Query) map[string]int {
	counts := make(map[string]int)
	bump := func(name string) {
		if strings.HasPrefix(name, "?") {
			counts[name]++
		}
	}
	for _, atom := range q.Body {
		for _, term := range atom.Terms {
			if v, ok := term.(datalog.Variable); ok {
				bump(string(v))
			}
		}
		for _, na := range atom.NamedArgs {
			if v, ok := na.Term.(datalog.Variable); ok {
				bump(string(v))
			}
		}
		if atom.Expr != nil {
			walkExprVars(atom.Expr, bump)
		}
	}
	return counts
}

func rejectAnonQueryVars(q *syntax.Query) error {
	// Count occurrences across the entire query: destructuring patterns
	// ({field: V}, [elem]) desugar to multi-occurrence ?N intermediates
	// (e.g. event(?0), @json_get(?0, "field", V)), which are legitimate join
	// intermediates rather than bare user wildcards. Only reject single-
	// occurrence ?N wildcards inside positive atoms.
	anonCounts := countQueryAnonVars(q)
	for _, atom := range q.Body {
		if atom.Negated {
			continue
		}
		for _, term := range atom.Terms {
			v, ok := term.(datalog.Variable)
			if !ok || !strings.HasPrefix(string(v), "?") || anonCounts[string(v)] > 1 {
				continue
			}
			return fmt.Errorf("query: anonymous variables ('?' or bare '_') are not allowed outside negated atoms: "+
				"name every column you want returned (e.g. %s), or use an underscore-prefixed "+
				"variable (e.g. _Ignored) for positions you don't care about", exampleNamedQuery(q))
		}
		for _, na := range atom.NamedArgs {
			v, ok := na.Term.(datalog.Variable)
			if !ok || !strings.HasPrefix(string(v), "?") || anonCounts[string(v)] > 1 {
				continue
			}
			return fmt.Errorf("query: anonymous variables ('?' or bare '_') are not allowed outside negated atoms: "+
				"name every column you want returned (e.g. %s), or use an underscore-prefixed "+
				"variable (e.g. _Ignored) for positions you don't care about", exampleNamedQuery(q))
		}
	}
	return nil
}

// exampleNamedQuery rewrites the offending query with fresh variable names
// (A..Z, then V1, V2, ...) in place of anonymous variables in positive atoms,
// skipping any variable names already present in q (including arithmetic Exprs),
// leaving negated atoms' anonymous wildcards intact (so negated safety is not
// broken), and preserving consistent naming for repeated ?N intermediates.
func exampleNamedQuery(q *syntax.Query) string {
	used := make(map[string]bool)
	recordUsed := func(name string) {
		if !strings.HasPrefix(name, "?") {
			used[name] = true
		}
	}
	for _, atom := range q.Body {
		for _, term := range atom.Terms {
			if v, ok := term.(datalog.Variable); ok {
				recordUsed(string(v))
			}
		}
		for _, na := range atom.NamedArgs {
			if v, ok := na.Term.(datalog.Variable); ok {
				recordUsed(string(v))
			}
		}
		if atom.Expr != nil {
			walkExprVars(atom.Expr, recordUsed)
		}
	}

	letterIdx := 0
	numIdx := 1
	nextName := func() datalog.Variable {
		for letterIdx < 26 {
			cand := string(rune('A' + letterIdx))
			letterIdx++
			if !used[cand] {
				used[cand] = true
				return datalog.Variable(cand)
			}
		}
		for {
			cand := fmt.Sprintf("V%d", numIdx)
			numIdx++
			if !used[cand] {
				used[cand] = true
				return datalog.Variable(cand)
			}
		}
	}

	anonMap := make(map[string]datalog.Variable)
	mapAnon := func(name string) datalog.Variable {
		if mapped, ok := anonMap[name]; ok {
			return mapped
		}
		v := nextName()
		anonMap[name] = v
		return v
	}

	fixed := syntax.Query{Body: make([]syntax.Atom, len(q.Body))}
	for i, atom := range q.Body {
		var terms []datalog.Term
		if len(atom.Terms) > 0 {
			terms = make([]datalog.Term, len(atom.Terms))
			for j, term := range atom.Terms {
				if v, ok := term.(datalog.Variable); ok && strings.HasPrefix(string(v), "?") {
					if atom.Negated {
						terms[j] = datalog.Variable("?")
					} else {
						terms[j] = mapAnon(string(v))
					}
					continue
				}
				terms[j] = term
			}
		}
		var named []syntax.NamedArg
		if len(atom.NamedArgs) > 0 {
			named = make([]syntax.NamedArg, len(atom.NamedArgs))
			for j, na := range atom.NamedArgs {
				if v, ok := na.Term.(datalog.Variable); ok && strings.HasPrefix(string(v), "?") {
					if atom.Negated {
						named[j] = syntax.NamedArg{Name: na.Name, Term: datalog.Variable("?")}
					} else {
						named[j] = syntax.NamedArg{Name: na.Name, Term: mapAnon(string(v))}
					}
					continue
				}
				named[j] = na
			}
		}
		fixed.Body[i] = syntax.Atom{Pred: atom.Pred, Terms: terms, NamedArgs: named, Negated: atom.Negated, Expr: atom.Expr}
	}
	return strings.TrimSpace(fixed.String())
}

// constantToJSON converts a datalog.Constant to a value that serializes as
// natural JSON in query/sample_facts rows: strings as JSON strings,
// integers/floats as JSON numbers, composites as their decoded JSON value
// (map/array — the same representation the composite was built from), IDs
// as their "#<n>" display string (they are synthetic join keys, not
// meaningful to a model as a bare number, so the same string form the REPL
// prints is used here rather than round-tripping the raw index), booleans
// as JSON booleans, and null as JSON null.
func constantToJSON(c datalog.Constant) any {
	switch v := c.(type) {
	case datalog.String:
		return string(v)
	case datalog.Integer:
		return int64(v)
	case datalog.Uint:
		return uint64(v)
	case datalog.Float:
		return float64(v)
	case datalog.Bool:
		return bool(v)
	case datalog.ID:
		return v.String() // "#<n>"
	case datalog.Null:
		return nil
	case *datalog.Composite:
		return v.Value()
	default:
		return c.String()
	}
}

// -- explain ------------------------------------------------------------

type explainInput struct {
	Fact      string `json:"fact,omitempty" jsonschema:"one ground fact to explain, e.g. concern(\"ws01\", 87) — the exact predicate and constant terms of a fact the current evaluation produced"`
	FactKey   string `json:"fact_key,omitempty" jsonschema:"optional opaque hex fact key (from explain_fact premises) for addressing facts that contain non-literal terms such as datalog.ID or composite JSON values"`
	Depth     int    `json:"depth,omitempty" jsonschema:"max derivation-tree depth to render (default 8); does not affect correctness, only how much of a deep tree prints"`
	Narrative bool   `json:"narrative,omitempty" jsonschema:"when true, render a compact narrative tree showing %% doc comments and ground evidence while omitting mechanical rule syntax for documented rules"`
	Host      string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session; omit to search hosts in order"`
}

type explainOutput struct {
	Tree string `json:"tree"`
	Host string `json:"host,omitempty"`
}

func (h *mcpHandlers) explain(ctx context.Context, in explainInput) (explainOutput, error) {
	d, hostName, err := h.explainDerivationWithHost(ctx, in)
	if err != nil {
		return explainOutput{}, err
	}
	if in.Narrative {
		return explainOutput{Tree: d.Narrative(), Host: hostName}, nil
	}
	return explainOutput{Tree: d.String(), Host: hostName}, nil
}

func (h *mcpHandlers) explainDerivation(ctx context.Context, in explainInput) (seminaive.Derivation, error) {
	d, _, err := h.explainDerivationWithHost(ctx, in)
	return d, err
}

func (h *mcpHandlers) explainDerivationWithHost(ctx context.Context, in explainInput) (seminaive.Derivation, string, error) {
	var (
		fact   datalog.Fact
		key    uint64
		useKey bool
		err    error
	)
	if in.FactKey != "" {
		key, err = strconv.ParseUint(in.FactKey, 16, 64)
		if err != nil {
			return seminaive.Derivation{}, "", fmt.Errorf("explain: invalid fact_key %q: %w", in.FactKey, err)
		}
		useKey = true
	} else {
		fact, err = parseFactStatement(in.Fact)
		if err != nil {
			return seminaive.Derivation{}, "", err
		}
	}

	targets, err := h.resolveTargetHosts(in.Host)
	if err != nil {
		return seminaive.Derivation{}, "", err
	}

	ctx, cancel := h.evalContext(ctx)
	defer cancel()

	var opts []seminaive.TreeOption
	if in.Depth > 0 {
		opts = append(opts, seminaive.WithMaxDepth(in.Depth))
	}

	for _, he := range targets {
		h.mu.Lock()
		provEnabled := he.sess.provenanceEnabled
		snap, buildErr := he.sess.snapshotForEvaluate()
		cachedProv := he.sess.derivedProv
		cachedDB := he.sess.derivedDB
		h.mu.Unlock()
		if !provEnabled {
			snap.close()
			return seminaive.Derivation{}, "", fmt.Errorf("explain: this session was not started with provenance enabled")
		}
		if buildErr != nil {
			snap.close()
			return seminaive.Derivation{}, "", buildErr
		}

		prov := cachedProv
		if cachedDB == nil || cachedProv == nil {
			out, fresh, evalErr := evaluateSnapshot(ctx, snap.ruleset, snap.engineOpts, snap.db, true)
			if evalErr != nil {
				snap.close()
				return seminaive.Derivation{}, "", evalErr
			}
			prov = fresh
			if capErr := h.checkFactCapContext(ctx, out); capErr == nil {
				h.mu.Lock()
				if he.sess.gen == snap.gen {
					he.sess.derivedDB = out
					he.sess.derivedProv = fresh
				}
				h.mu.Unlock()
			}
		}

		var (
			d     seminaive.Derivation
			found bool
		)
		if useKey {
			d, found = prov.ExplainTreeByKey(key, opts...)
		} else {
			var expErr error
			d, found, expErr = prov.ExplainTreeContext(ctx, fact, opts...)
			if expErr != nil {
				snap.close()
				return seminaive.Derivation{}, "", fmt.Errorf("explain: %w", expErr)
			}
		}
		snap.close()
		if found {
			return d, he.name, nil
		}
	}

	label := in.Fact
	if label == "" {
		label = "fact_key=" + in.FactKey
	}
	return seminaive.Derivation{}, "", fmt.Errorf("explain: %s: no such derived fact in the current evaluation "+
		"(check the predicate name/arity and constant terms with list_predicates/sample_facts, or "+
		"re-run query — an explain must name a fact the current ruleset actually produced)", label)
}

// -- list_predicates ------------------------------------------------------

type listPredicatesInput struct {
	Host string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session; omit to list across all hosts"`
}

type predicateInfo struct {
	Name   string         `json:"name"`
	Arity  int            `json:"arity"`
	Facts  int            `json:"facts" jsonschema:"number of currently known facts, or -1 for a lazy source (such as a Parquet unnest/omit_null column) whose exact count is unknown until evaluated"`
	ByHost map[string]int `json:"by_host,omitempty"`
	Use    string         `json:"use,omitempty"`
}

type listPredicatesOutput struct {
	Hosts      []string        `json:"hosts,omitempty"`
	Predicates []predicateInfo `json:"predicates"`
}

func (h *mcpHandlers) listPredicates(in listPredicatesInput) (listPredicatesOutput, error) {
	targets, err := h.resolveTargetHosts(in.Host)
	if err != nil {
		return listPredicatesOutput{}, err
	}

	type key struct {
		name  string
		arity int
	}

	// Single host (single-host session or explicit in.Host).
	if !h.isMultiHost() || in.Host != "" {
		he := targets[0]
		db, err := he.sess.evaluatedDB()
		if err != nil {
			return listPredicatesOutput{}, err
		}
		cdb, ok := db.(datalog.CountedDatabase)
		if !ok {
			return listPredicatesOutput{}, fmt.Errorf("list_predicates: internal error: unexpected database type %T", db)
		}

		counts := map[key]int{}
		for pa, n := range cdb.PredicateCounts() {
			counts[key{pa.Name, pa.Arity}] = int(n)
		}
		for _, r := range he.sess.rules {
			k := key{r.Head.Pred, len(r.Head.Terms)}
			if _, ok := counts[k]; !ok {
				counts[k] = 0
			}
		}
		for _, ar := range he.sess.aggRules {
			k := key{ar.Head.Pred, len(ar.Head.Terms)}
			if _, ok := counts[k]; !ok {
				counts[k] = 0
			}
		}

		uses := map[key]string{}
		fallbackUses := map[string]string{}
		for _, d := range he.sess.cfg.Declarations {
			if d.Use != "" {
				uses[key{d.Name, len(d.Terms)}] = d.Use
				if fallbackUses[d.Name] == "" {
					fallbackUses[d.Name] = d.Use
				}
			}
		}
		for d := range db.Declarations() {
			if d.Use != "" {
				k := key{d.Name, len(d.Terms)}
				if uses[k] == "" {
					uses[k] = d.Use
				}
				if fallbackUses[d.Name] == "" {
					fallbackUses[d.Name] = d.Use
				}
			}
		}

		out := make([]predicateInfo, 0, len(counts))
		for k, n := range counts {
			u := uses[k]
			if u == "" {
				u = fallbackUses[k.name]
			}
			out = append(out, predicateInfo{Name: k.name, Arity: k.arity, Facts: n, Use: u})
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].Name != out[j].Name {
				return out[i].Name < out[j].Name
			}
			return out[i].Arity < out[j].Arity
		})
		return listPredicatesOutput{Hosts: h.hostOrder, Predicates: out}, nil
	}

	// Multi-host aggregation across all hosts.
	perHost := make(map[key]map[string]int)
	uses := map[key]string{}
	fallbackUses := map[string]string{}

	for _, he := range targets {
		db, err := he.sess.evaluatedDB()
		if err != nil {
			return listPredicatesOutput{}, fmt.Errorf("host %s: %w", he.name, err)
		}
		cdb, ok := db.(datalog.CountedDatabase)
		if !ok {
			return listPredicatesOutput{}, fmt.Errorf("list_predicates: internal error: unexpected database type %T", db)
		}
		hostCounts := map[key]int{}
		for pa, n := range cdb.PredicateCounts() {
			hostCounts[key{pa.Name, pa.Arity}] = int(n)
		}
		for _, r := range he.sess.rules {
			k := key{r.Head.Pred, len(r.Head.Terms)}
			if _, ok := hostCounts[k]; !ok {
				hostCounts[k] = 0
			}
		}
		for _, ar := range he.sess.aggRules {
			k := key{ar.Head.Pred, len(ar.Head.Terms)}
			if _, ok := hostCounts[k]; !ok {
				hostCounts[k] = 0
			}
		}
		for k, n := range hostCounts {
			if perHost[k] == nil {
				perHost[k] = make(map[string]int, len(targets))
			}
			perHost[k][he.name] = n
		}
		for _, d := range he.sess.cfg.Declarations {
			if d.Use != "" {
				k := key{d.Name, len(d.Terms)}
				if uses[k] == "" {
					uses[k] = d.Use
				}
				if fallbackUses[d.Name] == "" {
					fallbackUses[d.Name] = d.Use
				}
			}
		}
		for d := range db.Declarations() {
			if d.Use != "" {
				k := key{d.Name, len(d.Terms)}
				if uses[k] == "" {
					uses[k] = d.Use
				}
				if fallbackUses[d.Name] == "" {
					fallbackUses[d.Name] = d.Use
				}
			}
		}
	}

	out := make([]predicateInfo, 0, len(perHost))
	for k, byHost := range perHost {
		total := 0
		unknown := false
		for _, he := range targets {
			n, ok := byHost[he.name]
			if !ok {
				byHost[he.name] = 0
				n = 0
			}
			if n < 0 {
				unknown = true
			} else {
				total += n
			}
		}
		if unknown {
			total = -1
		}
		u := uses[k]
		if u == "" {
			u = fallbackUses[k.name]
		}
		out = append(out, predicateInfo{Name: k.name, Arity: k.arity, Facts: total, ByHost: byHost, Use: u})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Arity < out[j].Arity
	})
	return listPredicatesOutput{Hosts: h.hostOrder, Predicates: out}, nil
}

// -- describe ------------------------------------------------------------

type describeInput struct {
	Predicate string `json:"predicate" jsonschema:"predicate name to describe"`
	Host      string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session (defaults to the first host)"`
}

type describeOutput struct {
	Name    string          `json:"name"`
	Arities []describeArity `json:"arities"`
}

func (h *mcpHandlers) describe(in describeInput) (describeOutput, error) {
	he, err := h.resolveHost(in.Host)
	if err != nil {
		return describeOutput{}, err
	}
	result, err := he.sess.describe(in.Predicate)
	if err != nil {
		return describeOutput{}, err
	}
	return describeOutput{Name: result.Name, Arities: result.Arities}, nil
}

// -- sample_facts ------------------------------------------------------

const defaultSampleFactsLimit = 20

type sampleFactsInput struct {
	Predicate string `json:"predicate" jsonschema:"predicate name to sample"`
	Arity     int    `json:"arity" jsonschema:"arity of the predicate (predicates may be overloaded by arity)"`
	Limit     int    `json:"limit,omitempty" jsonschema:"max facts to return (default 20)"`
	Host      string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session; omit to sample across all hosts (prepending host name to each fact row and reporting per-host totals in by_host)"`
}

type sampleFactsOutput struct {
	Facts      [][]any        `json:"facts"`
	Total      int            `json:"total"`
	ByHost     map[string]int `json:"by_host,omitempty"`
	HostColumn bool           `json:"host_column,omitempty"`
	Truncated  bool           `json:"truncated"`
}

func (h *mcpHandlers) sampleFacts(in sampleFactsInput) (sampleFactsOutput, error) {
	return h.sampleFactsContext(context.Background(), in)
}

func (h *mcpHandlers) sampleFactsContext(ctx context.Context, in sampleFactsInput) (sampleFactsOutput, error) {
	limit := in.Limit
	if limit <= 0 {
		limit = defaultSampleFactsLimit
	}

	targets, err := h.resolveTargetHosts(in.Host)
	if err != nil {
		return sampleFactsOutput{}, err
	}

	ctx, cancel := h.evalContext(ctx)
	defer cancel()

	// Single-host path (single-host session or explicit in.Host).
	if !h.isMultiHost() || in.Host != "" {
		he := targets[0]
		h.mu.Lock()
		db, err := he.sess.evaluatedDB()
		release := he.sess.dataCloser.acquire()
		h.mu.Unlock()
		if release != nil {
			defer release()
		}
		if err != nil {
			return sampleFactsOutput{}, err
		}
		cdb, ok := db.(datalog.CountedDatabase)
		if !ok {
			return sampleFactsOutput{}, fmt.Errorf("sample_facts: internal error: unexpected database type %T", db)
		}
		total := int(cdb.FactCount(in.Predicate, in.Arity))

		var out [][]any
		truncated := false
		for row, err := range db.Facts(ctx, in.Predicate, in.Arity) {
			if err != nil {
				return sampleFactsOutput{}, err
			}
			if len(out) >= limit {
				truncated = true
				break
			}
			jsonRow := make([]any, len(row))
			for i, c := range row {
				jsonRow[i] = constantToJSON(c)
			}
			out = append(out, jsonRow)
		}
		if total >= 0 {
			truncated = total > len(out)
		}
		var byHost map[string]int
		if h.isMultiHost() {
			byHost = map[string]int{he.name: total}
		}
		return sampleFactsOutput{Facts: out, Total: total, ByHost: byHost, Truncated: truncated}, nil
	}

	// Multi-host path (in.Host == ""): sample fairly across all hosts, tagging
	// each row as [hostName, term0, ...], with per-host totals in ByHost.
	byHost := make(map[string]int, len(targets))
	hostRows := make([][][]any, len(targets))
	hostTrunc := make([]bool, len(targets))
	total := 0
	unknownTotal := false

	for i, he := range targets {
		h.mu.Lock()
		db, err := he.sess.evaluatedDB()
		release := he.sess.dataCloser.acquire()
		h.mu.Unlock()
		if err != nil {
			if release != nil {
				release()
			}
			return sampleFactsOutput{}, fmt.Errorf("host %s: %w", he.name, err)
		}
		cdb, ok := db.(datalog.CountedDatabase)
		if !ok {
			if release != nil {
				release()
			}
			return sampleFactsOutput{}, fmt.Errorf("sample_facts: internal error: unexpected database type %T", db)
		}
		htotal := int(cdb.FactCount(in.Predicate, in.Arity))
		byHost[he.name] = htotal
		if htotal < 0 {
			unknownTotal = true
		} else {
			total += htotal
		}

		// Read up to limit rows from this host so proportional allocation can
		// fill unused quota from hosts with 0 rows.
		var rows [][]any
		for row, rerr := range db.Facts(ctx, in.Predicate, in.Arity) {
			if rerr != nil {
				if release != nil {
					release()
				}
				return sampleFactsOutput{}, fmt.Errorf("host %s: %w", he.name, rerr)
			}
			if len(rows) >= limit {
				hostTrunc[i] = true
				break
			}
			jsonRow := make([]any, len(row)+1)
			jsonRow[0] = he.name
			for j, c := range row {
				jsonRow[j+1] = constantToJSON(c)
			}
			rows = append(rows, jsonRow)
		}
		if release != nil {
			release()
		}
		hostRows[i] = rows
	}

	availCounts := make([]int, len(targets))
	for i, rows := range hostRows {
		availCounts[i] = len(rows)
	}
	quotas := allocateHostQuotas(availCounts, limit)

	var out [][]any
	truncated := false
	for i, rows := range hostRows {
		take := quotas[i]
		out = append(out, rows[:take]...)
		if take < len(rows) || hostTrunc[i] {
			truncated = true
		}
	}
	if unknownTotal {
		total = -1
	} else if total > len(out) {
		truncated = true
	}
	return sampleFactsOutput{
		Facts:      out,
		Total:      total,
		ByHost:     byHost,
		HostColumn: true,
		Truncated:  truncated,
	}, nil
}

// -- sample_input ------------------------------------------------------

const (
	defaultSampleInputLimit  = 10
	sampleInputLineTruncated = 4096 // bytes; individual lines beyond this are truncated with a marker
)

type sampleInputInput struct {
	File   string `json:"file,omitempty" jsonschema:"file to read, relative to the data directory; omit to list available files"`
	Limit  int    `json:"limit,omitempty" jsonschema:"max lines to return when file is set (default 10)"`
	Offset int    `json:"offset,omitempty" jsonschema:"0-based line offset to start reading from, when file is set"`
	Host   string `json:"host,omitempty" jsonschema:"optional host name in a multi-host session (defaults to the first host)"`
}

// sampleInputOutput covers both call shapes: when Files is non-nil (no
// "file" argument given), it lists available files and Lines is omitted;
// when Lines is non-nil, it holds the requested slice of (possibly
// truncated) lines from File and TotalLines is the file's true line count.
type sampleInputOutput struct {
	Files      []string `json:"files,omitempty"`
	Lines      []string `json:"lines,omitempty"`
	TotalLines int      `json:"total_lines,omitempty"`
	Truncated  bool     `json:"truncated,omitempty"`
}

// sampleInput reads h.fsys and h.confine only — both are immutable after
// newMCPHandlers/newWorkbench construction (never reassigned, per
// mcpHandlers' field docs) and it touches no session state, so unlike the
// other tool handlers it needs no h.mu at all (see registerTools). File
// contents are streamed with a bufio.Reader rather than slurped whole via
// io.ReadAll: a data file can be arbitrarily large, and the old
// implementation held the entire file in memory (while ALSO holding h.mu,
// blocking every other tool call) just to return a handful of lines.
// Streaming still reads to EOF to report the file's true TotalLines (see
// TestSampleInput_OffsetAndLimit), but only ever keeps "limit" lines'
// worth of bytes in memory at once, not the whole file.
func (h *mcpHandlers) sampleInput(in sampleInputInput) (sampleInputOutput, error) {
	he, err := h.resolveHost(in.Host)
	if err != nil {
		return sampleInputOutput{}, err
	}
	if in.File == "" {
		var files []string
		err := fs.WalkDir(he.fsys, ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				files = append(files, p)
			}
			return nil
		})
		if err != nil {
			return sampleInputOutput{}, err
		}
		sort.Strings(files)
		return sampleInputOutput{Files: files}, nil
	}

	if in.Offset < 0 {
		return sampleInputOutput{}, fmt.Errorf("sample_input: offset must be >= 0, got %d", in.Offset)
	}

	ref, err := he.confine(in.File)
	if err != nil {
		return sampleInputOutput{}, err
	}

	// jsonfacts.OpenSource, not fsys.Open: an agent sampling a .gz source
	// must see record text, not compressed bytes (same chokepoint the
	// loader and the Data Browser read through).
	f, err := jsonfacts.OpenSource(he.fsys, path.Clean(ref))
	if err != nil {
		return sampleInputOutput{}, err
	}
	defer f.Close()

	limit := in.Limit
	if limit <= 0 {
		limit = defaultSampleInputLimit
	}

	var lines []string
	lineNum := 0
	r := bufio.NewReader(f)
	for {
		chunk, rerr := r.ReadString('\n')
		// ReadString only ever returns an empty chunk together with a
		// non-nil error (there is nothing left to count); any non-empty
		// chunk — including a final newline-less partial line at EOF — is
		// one more line, counted and (if in [offset, offset+limit)) kept.
		if chunk != "" {
			line := strings.TrimSuffix(strings.TrimSuffix(chunk, "\n"), "\r")
			if lineNum >= in.Offset && len(lines) < limit {
				lines = append(lines, truncateLine(line))
			}
			lineNum++
		}
		if rerr != nil {
			if rerr != io.EOF {
				return sampleInputOutput{}, fmt.Errorf("reading %s: %w", in.File, rerr)
			}
			break
		}
	}

	return sampleInputOutput{
		Lines:      lines,
		TotalLines: lineNum,
		Truncated:  lineNum > in.Offset+len(lines),
	}, nil
}

// truncateLine truncates a line beyond sampleInputLineTruncated bytes,
// appending a marker noting the original length so the model knows data
// was cut rather than mistaking the cut point for the real line ending.
func truncateLine(line string) string {
	if len(line) <= sampleInputLineTruncated {
		return line
	}
	return fmt.Sprintf("%s...[truncated, %d bytes total]", line[:sampleInputLineTruncated], len(line))
}
