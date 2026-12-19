package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// isParquetConfig reports whether raw YAML or JSON config bytes define a
// parquetedb config (top-level "tables" key) rather than a jsonfacts config.
func isParquetConfig(data []byte, path string) bool {
	ext := filepath.Ext(path)
	var m map[string]any
	if ext == ".yaml" || ext == ".yml" {
		if err := yaml.Unmarshal(data, &m); err != nil {
			return false
		}
	} else {
		if err := json.Unmarshal(data, &m); err != nil {
			return false
		}
	}
	_, hasTables := m["tables"]
	return hasTables
}

func parseParquetConfig(data []byte, path string) (parquetedb.Config, error) {
	ext := filepath.Ext(path)
	if ext == ".yaml" || ext == ".yml" {
		var raw any
		if err := yaml.Unmarshal(data, &raw); err != nil {
			return parquetedb.Config{}, fmt.Errorf("parsing YAML: %w", err)
		}
		var err error
		data, err = json.Marshal(raw)
		if err != nil {
			return parquetedb.Config{}, fmt.Errorf("converting YAML to JSON: %w", err)
		}
	}
	var cfg parquetedb.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return parquetedb.Config{}, fmt.Errorf("parsing parquet config: %w", err)
	}
	return cfg, nil
}

// validateConfinedParquetPath rejects absolute paths, parent traversals, and
// backslash escapes before resolving against dataDir's os.Root.
func validateConfinedParquetPath(p string) (string, error) {
	if p == "" {
		return "", fmt.Errorf("empty parquet path")
	}
	slash := filepath.ToSlash(p)
	if strings.HasPrefix(slash, "/") || filepath.IsAbs(p) {
		return "", fmt.Errorf("path %q must be relative to the data directory", p)
	}
	clean := path.Clean(slash)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || !filepath.IsLocal(filepath.FromSlash(clean)) {
		return "", fmt.Errorf("path %q escapes the data directory", p)
	}
	return clean, nil
}

// resolveConfinedParquetGlobs validates all paths in cfg and expands any
// PartitionGlob strictly inside root.FS() (which enforces OS-level symlink and
// traversal confinement under dataDir).
func resolveConfinedParquetGlobs(cfg parquetedb.Config, root *os.Root) (parquetedb.Config, error) {
	fsys := root.FS()
	out := parquetedb.Config{Tables: make([]parquetedb.TableSpec, len(cfg.Tables))}
	for i, tbl := range cfg.Tables {
		out.Tables[i] = tbl
		if tbl.File != "" {
			clean, err := validateConfinedParquetPath(tbl.File)
			if err != nil {
				return parquetedb.Config{}, fmt.Errorf("table %d: %w", i, err)
			}
			out.Tables[i].File = clean
		}
		if len(tbl.Partitions) > 0 {
			parts := make([]parquetedb.PartitionEntry, len(tbl.Partitions))
			for j, p := range tbl.Partitions {
				clean, err := validateConfinedParquetPath(p.File)
				if err != nil {
					return parquetedb.Config{}, fmt.Errorf("table %d partition %d: %w", i, j, err)
				}
				parts[j] = parquetedb.PartitionEntry{Key: p.Key, File: clean}
			}
			out.Tables[i].Partitions = parts
		}
		if tbl.PartitionGlob != "" {
			placeholder := "{" + tbl.PartitionColumn + "}"
			idx := strings.Index(tbl.PartitionGlob, placeholder)
			if idx < 0 {
				return parquetedb.Config{}, fmt.Errorf("table %d partition_glob %q does not contain %q", i, tbl.PartitionGlob, placeholder)
			}
			rawGlob := tbl.PartitionGlob[:idx] + "*" + tbl.PartitionGlob[idx+len(placeholder):]
			cleanGlob, err := validateConfinedParquetPath(rawGlob)
			if err != nil {
				return parquetedb.Config{}, fmt.Errorf("table %d partition_glob: %w", i, err)
			}
			matches, err := fs.Glob(fsys, cleanGlob)
			if err != nil {
				return parquetedb.Config{}, fmt.Errorf("table %d partition_glob %q: %w", i, tbl.PartitionGlob, err)
			}
			sort.Strings(matches)
			prefix := filepath.ToSlash(tbl.PartitionGlob[:idx])
			suffix := filepath.ToSlash(tbl.PartitionGlob[idx+len(placeholder):])
			var parts []parquetedb.PartitionEntry
			for _, m := range matches {
				clean := path.Clean(m)
				if len(clean) < len(prefix)+len(suffix) || !strings.HasPrefix(clean, prefix) || !strings.HasSuffix(clean, suffix) {
					continue
				}
				key := strings.TrimSuffix(strings.TrimPrefix(clean, prefix), suffix)
				parts = append(parts, parquetedb.PartitionEntry{Key: key, File: clean})
			}
			sort.Slice(parts, func(a, b int) bool {
				if parts[a].Key != parts[b].Key {
					return parts[a].Key < parts[b].Key
				}
				return parts[a].File < parts[b].File
			})
			out.Tables[i].Partitions = append(out.Tables[i].Partitions, parts...)
			out.Tables[i].PartitionGlob = ""
		}
	}
	return out, nil
}

type rootFileSource struct {
	*os.File
	size int64
}

func (s *rootFileSource) Size() int64 { return s.size }

func loadParquetData(ctx context.Context, data []byte, configPath, dataDir string) (*parquetedb.Database, parquetedb.Config, error) {
	cfg, err := parseParquetConfig(data, configPath)
	if err != nil {
		return nil, parquetedb.Config{}, err
	}
	opts := parquetedb.Options{}
	if strings.HasSuffix(strings.ToLower(dataDir), ".zip") {
		db, err := parquetedb.OpenZip(ctx, cfg, dataDir, opts)
		if err != nil {
			return nil, parquetedb.Config{}, err
		}
		return db, cfg, nil
	}
	// Confine local Parquet access to dataDir via os.OpenRoot so absolute
	// paths, .. traversals, and escaping symlinks cannot read outside -d.
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, parquetedb.Config{}, fmt.Errorf("opening data root %s: %w", dataDir, err)
	}
	resolved, err := resolveConfinedParquetGlobs(cfg, root)
	_ = root.Close()
	if err != nil {
		return nil, parquetedb.Config{}, err
	}
	opener := func(ctx context.Context, relPath string) (rangereader.Source, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		clean, err := validateConfinedParquetPath(relPath)
		if err != nil {
			return nil, err
		}
		r, err := os.OpenRoot(dataDir)
		if err != nil {
			return nil, err
		}
		defer r.Close()
		f, err := r.Open(filepath.FromSlash(clean))
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		return &rootFileSource{File: f, size: info.Size()}, nil
	}
	db, err := parquetedb.OpenSources(ctx, resolved, opener, opts)
	if err != nil {
		return nil, parquetedb.Config{}, err
	}
	return db, cfg, nil
}
