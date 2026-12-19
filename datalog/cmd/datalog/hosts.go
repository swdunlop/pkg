package main

import (
	"archive/zip"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// dataSourceSpec describes one -d argument: either an unnamed single dataset
// (Name == "", `-d /path`) or a named host dataset (`-d planted=/path`).
type dataSourceSpec struct {
	Name string
	Path string
}

// dataSourceList implements flag.Value for repeatable -d flags on `datalog mcp`
// and `datalog serve`.
//
// Single unnamed `-d /path` keeps legacy single-host mode. Passing `-d name=dir`
// (once or multiple times) enables named multi-host mode where all hosts share
// one config (-c) and one rule store (--rules) while maintaining separate fact
// databases.
type dataSourceList []dataSourceSpec

func (l *dataSourceList) String() string {
	if l == nil {
		return ""
	}
	parts := make([]string, len(*l))
	for i, s := range *l {
		if s.Name != "" {
			parts[i] = s.Name + "=" + s.Path
		} else {
			parts[i] = s.Path
		}
	}
	return strings.Join(parts, ",")
}

func (l *dataSourceList) Set(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fmt.Errorf("empty -d value")
	}
	spec := dataSourceSpec{Path: raw}
	if idx := strings.IndexByte(raw, '='); idx >= 0 {
		// Treat name=path as a named host unless the raw string itself is an
		// existing file or directory path on disk.
		if _, err := os.Stat(raw); err != nil {
			name := strings.TrimSpace(raw[:idx])
			path := strings.TrimSpace(raw[idx+1:])
			if name == "" || path == "" {
				return fmt.Errorf("invalid -d %q: expected path or name=path", raw)
			}
			spec = dataSourceSpec{Name: name, Path: path}
		}
	}
	*l = append(*l, spec)
	return nil
}

// validate checks consistency across all -d values (no duplicate host names,
// and multiple -d values must all be named).
func (l dataSourceList) validate() error {
	if len(l) == 0 {
		return fmt.Errorf("-d <data directory or .zip> is required")
	}
	if len(l) == 1 {
		return nil
	}
	seen := make(map[string]bool, len(l))
	for _, s := range l {
		if s.Name == "" {
			return fmt.Errorf("multiple -d flags require named hosts (-d name=path), got unnamed %q", s.Path)
		}
		if seen[s.Name] {
			return fmt.Errorf("duplicate host name %q in -d flags", s.Name)
		}
		seen[s.Name] = true
	}
	return nil
}

// hostEntry holds one host's isolated dataset and evaluation session within a
// multi-host mcpHandlers instance. All hosts share the parent mcpHandlers'
// mutex, configPath, and ruleStore.
type hostEntry struct {
	name    string
	dataDir string
	sess    *session
	fsys    fs.FS
	confine confineRef
	closeFn func() error
}

// openDataSource opens dataDir as either a confined zip reader or an os.Root
// directory, returning its fs.FS, confineRef, and cleanup function.
func openDataSource(dataDir string) (fs.FS, confineRef, func() error, error) {
	if strings.HasSuffix(strings.ToLower(dataDir), ".zip") {
		r, err := zip.OpenReader(dataDir)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("opening data zip %s: %w", dataDir, err)
		}
		confine := func(ref string) (string, error) {
			if ref == "" {
				return "", fmt.Errorf("empty file reference")
			}
			if !fs.ValidPath(ref) {
				return "", fmt.Errorf("%s: escapes data zip", ref)
			}
			return ref, nil
		}
		return &r.Reader, confine, r.Close, nil
	}
	root, err := openDataRoot(dataDir)
	if err != nil {
		return nil, nil, nil, err
	}
	return root.FS(), root.Confine, root.Close, nil
}

func (h *mcpHandlers) isMultiHost() bool {
	return len(h.hostOrder) > 0
}

// hostEntries returns the ordered list of host entries in multi-host mode, or
// a single synthetic entry wrapping h.sess in single-host mode.
func (h *mcpHandlers) hostEntries() []*hostEntry {
	if h.isMultiHost() {
		out := make([]*hostEntry, len(h.hostOrder))
		for i, name := range h.hostOrder {
			out[i] = h.hosts[name]
		}
		return out
	}
	return []*hostEntry{{
		name:    "",
		dataDir: h.dataDir,
		sess:    h.sess,
		fsys:    h.fsys,
		confine: h.confine,
	}}
}

// resolveHost selects a single hostEntry for tools that operate on one host.
// In single-host mode, passing a non-empty host name returns an error.
// In multi-host mode, an empty host name selects the first configured host.
func (h *mcpHandlers) resolveHost(name string) (*hostEntry, error) {
	if !h.isMultiHost() {
		if name != "" {
			return nil, fmt.Errorf("unknown host %q: this session has a single unnamed dataset (omit host)", name)
		}
		return &hostEntry{
			name:    "",
			dataDir: h.dataDir,
			sess:    h.sess,
			fsys:    h.fsys,
			confine: h.confine,
		}, nil
	}
	if name == "" {
		return h.hosts[h.hostOrder[0]], nil
	}
	he, ok := h.hosts[name]
	if !ok {
		return nil, fmt.Errorf("unknown host %q (available hosts: %s)", name, strings.Join(h.hostOrder, ", "))
	}
	return he, nil
}

// resolveTargetHosts selects either the one named host (when name != "") or
// all configured hosts (when name == "") for tools like query and sample_facts.
func (h *mcpHandlers) resolveTargetHosts(name string) ([]*hostEntry, error) {
	if name != "" {
		he, err := h.resolveHost(name)
		if err != nil {
			return nil, err
		}
		return []*hostEntry{he}, nil
	}
	return h.hostEntries(), nil
}

// reloadRuleStoreAllLocked applies store to every host's session. Callers must
// hold h.mu.
func (h *mcpHandlers) reloadRuleStoreAllLocked(store *ruleStore) error {
	var errs []error
	for _, he := range h.hostEntries() {
		if err := he.sess.loadRuleStore(store); err != nil {
			if he.name != "" {
				errs = append(errs, fmt.Errorf("host %s: %w", he.name, err))
			} else {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// allocateHostQuotas distributes a serialization budget (limit) fairly across
// per-host row counts so no single noisy host crowds out rows from other hosts.
func allocateHostQuotas(counts []int, limit int) []int {
	quotas := make([]int, len(counts))
	if limit <= 0 || len(counts) == 0 {
		return quotas
	}
	remaining := limit
	for remaining > 0 {
		progressed := false
		// Count hosts that still have unsent rows.
		needMore := 0
		for i, c := range counts {
			if quotas[i] < c {
				needMore++
			}
		}
		if needMore == 0 {
			break
		}
		share := max(1, remaining/needMore)
		for i, c := range counts {
			if remaining == 0 {
				break
			}
			avail := c - quotas[i]
			if avail <= 0 {
				continue
			}
			take := min(avail, min(share, remaining))
			quotas[i] += take
			remaining -= take
			progressed = true
		}
		if !progressed {
			break
		}
	}
	return quotas
}
