package parquetedb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"swdunlop.dev/pkg/datalog"
)

// ManifestVersion is the current JSON schema version written by [Manifest.Write].
const ManifestVersion = 1

// Manifest stores pre-computed per-file row counts and column min/max bounds
// across a multi-file fleet so queries can prune non-matching partition files
// without issuing cold footer GETs for every file in the fleet.
type Manifest struct {
	Version int                     `json:"version,omitempty"`
	Files   map[string]FileManifest `json:"files"`
}

// FileManifest summarizes one Parquet file's footer metadata.
type FileManifest struct {
	NumRows int64                     `json:"num_rows"`
	Columns map[string]ColumnManifest `json:"columns,omitempty"`
}

// ColumnManifest stores file-wide non-null min/max bounds for one column
// (encoded using raw Parquet Statistics bytes, base64-encoded in JSON).
type ColumnManifest struct {
	MinBytes []byte `json:"min_bytes,omitempty"`
	MaxBytes []byte `json:"max_bytes,omitempty"`
	HasNulls bool   `json:"has_nulls,omitempty"`
	AllNull  bool   `json:"all_null,omitempty"`
}

// ReadManifest decodes a JSON Manifest from r.
func ReadManifest(r io.Reader) (*Manifest, error) {
	var m Manifest
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return nil, fmt.Errorf("parquetedb: decode manifest: %w", err)
	}
	if m.Version != 0 && m.Version != ManifestVersion {
		return nil, fmt.Errorf("parquetedb: unsupported manifest version %d (expected %d)", m.Version, ManifestVersion)
	}
	return &m, nil
}

// Write encodes m as JSON to w.
func (m *Manifest) Write(w io.Writer) error {
	out := *m
	if out.Version == 0 {
		out.Version = ManifestVersion
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(&out)
}

// ExportManifest opens all files in db (concurrently) and builds a Manifest
// capturing each file's row count and file-wide column min/max bounds.
func (db *Database) ExportManifest(ctx context.Context) (*Manifest, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	defer db.mu.RUnlock()

	if err := db.openFilesConcurrently(ctx, db.files); err != nil {
		return nil, err
	}
	m := &Manifest{
		Version: ManifestVersion,
		Files:   make(map[string]FileManifest, len(db.files)),
	}

	// Map file path -> columns referenced by any predicate on that file.
	fileCols := make(map[string]map[string]columnInfo)
	for _, pb := range db.preds {
		for _, fh := range pb.files {
			if fileCols[fh.path] == nil {
				fileCols[fh.path] = make(map[string]columnInfo)
			}
			for _, ci := range pb.cols {
				fileCols[fh.path][ci.name] = ci
			}
		}
	}

	for _, fh := range db.files {
		pf, _, err := fh.ensureOpen(ctx, db.opener, db.cacheOpts)
		if err != nil {
			return nil, err
		}
		meta := pf.Metadata()
		root := pf.Root()
		fm := FileManifest{
			NumRows: pf.NumRows(),
			Columns: make(map[string]ColumnManifest),
		}
		for colName := range fileCols[fh.path] {
			ci, err := resolveColumn(root, colName)
			if err != nil {
				// Missing optional column in this drifted file: treated as all-null.
				if pf.NumRows() > 0 {
					fm.Columns[colName] = ColumnManifest{AllNull: true, HasNulls: true}
				}
				continue
			}
			var (
				haveMinMax bool
				minC, maxC datalog.Constant
				minB, maxB []byte
				hasNulls   = ci.optional
				allNull    = true
			)
			for rgIdx := range meta.RowGroups {
				rg := &meta.RowGroups[rgIdx]
				if rg.NumRows == 0 {
					continue
				}
				if ci.leafIndex >= len(rg.Columns) {
					continue
				}
				cm := &rg.Columns[ci.leafIndex].MetaData
				stats := &cm.Statistics
				if stats.NullCount > 0 {
					hasNulls = true
				}
				if cm.NumValues > 0 && stats.NullCount == cm.NumValues {
					continue
				}
				allNull = false
				rgMin, rgMax, ok := ci.statsMinMax(meta, stats)
				if !ok {
					haveMinMax = false
					break
				}
				rawMin := stats.MinValue
				rawMax := stats.MaxValue
				if rawMin == nil {
					rawMin, rawMax = stats.Min, stats.Max
				}
				if !haveMinMax {
					minC, maxC = rgMin, rgMax
					minB = append([]byte(nil), rawMin...)
					maxB = append([]byte(nil), rawMax...)
					haveMinMax = true
				} else {
					cMin, ok1 := compareConstants(rgMin, minC)
					cMax, ok2 := compareConstants(rgMax, maxC)
					if !ok1 || !ok2 {
						haveMinMax = false
						break
					}
					if cMin < 0 {
						minC = rgMin
						minB = append([]byte(nil), rawMin...)
					}
					if cMax > 0 {
						maxC = rgMax
						maxB = append([]byte(nil), rawMax...)
					}
				}
			}
			if allNull && pf.NumRows() > 0 {
				fm.Columns[colName] = ColumnManifest{AllNull: true, HasNulls: true}
			} else if haveMinMax {
				fm.Columns[colName] = ColumnManifest{
					MinBytes: minB,
					MaxBytes: maxB,
					HasNulls: hasNulls,
				}
			}
		}
		m.Files[fh.path] = fm
	}
	return m, nil
}

// manifestAllowsFile returns false when the optional Manifest proves that no
// row in fh can satisfy filters, letting multi-file queries skip opening that
// file's footer completely!
func (m *Manifest) allowsFile(path string, filters []colFilter) bool {
	if m == nil {
		return true
	}
	fm, ok := m.Files[path]
	if !ok {
		return true
	}
	if fm.NumRows == 0 {
		return false
	}
	for i := range filters {
		f := &filters[i]
		cm, ok := fm.Columns[f.col.name]
		if !ok {
			continue
		}
		if cm.AllNull {
			if len(f.ranges) > 0 {
				return false
			}
			if f.hasBound && !f.hasNull {
				return false
			}
			continue
		}
		if len(cm.MinBytes) == 0 && len(cm.MaxBytes) == 0 {
			continue
		}
		minC, ok1 := f.col.decodeStatBytes(cm.MinBytes)
		maxC, ok2 := f.col.decodeStatBytes(cm.MaxBytes)
		if !ok1 || !ok2 {
			continue
		}
		if !f.overlapsMinMax(minC, maxC, cm.HasNulls) {
			return false
		}
	}
	return true
}
