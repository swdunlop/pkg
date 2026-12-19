package parquetedb

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"sort"
	"strings"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// OpenZip opens a Parquet EDB whose files reside inside a .zip archive.
// Uncompressed (Store) entries are read lazily via io.SectionReader over the
// underlying *os.File without decompressing the archive; compressed entries
// are inflated on first access (bounded by Options.MaxZipEntryBytes) into an
// in-memory source without double-caching.
func OpenZip(ctx context.Context, cfg Config, zipPath string, opts Options) (*Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	opts = opts.withDefaults()
	rawFile, err := os.Open(zipPath)
	if err != nil {
		return nil, fmt.Errorf("parquetedb: open zip %s: %w", zipPath, err)
	}
	info, err := rawFile.Stat()
	if err != nil {
		_ = rawFile.Close()
		return nil, fmt.Errorf("parquetedb: stat zip %s: %w", zipPath, err)
	}
	zr, err := zip.NewReader(rawFile, info.Size())
	if err != nil {
		_ = rawFile.Close()
		return nil, fmt.Errorf("parquetedb: open zip %s: %w", zipPath, err)
	}

	byName := make(map[string]*zip.File, len(zr.File))
	for _, zf := range zr.File {
		byName[path.Clean(zf.Name)] = zf
	}

	resolved, err := resolveZipGlobs(cfg, zr.File)
	if err != nil {
		_ = rawFile.Close()
		return nil, err
	}

	maxEntryBytes := opts.MaxZipEntryBytes
	opener := func(ctx context.Context, relPath string) (rangereader.Source, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		zf, ok := byName[path.Clean(relPath)]
		if !ok {
			return nil, fmt.Errorf("parquetedb: %q not found in zip %s", relPath, zipPath)
		}
		if zf.UncompressedSize64 > math.MaxInt64 {
			return nil, fmt.Errorf("parquetedb: zip entry %q uncompressed size %d exceeds max int64", relPath, zf.UncompressedSize64)
		}
		if zf.Method == zip.Store {
			off, err := zf.DataOffset()
			if err != nil {
				return nil, err
			}
			sz := int64(zf.UncompressedSize64)
			sr := io.NewSectionReader(rawFile, off, sz)
			return &sectionRangeSource{SectionReader: sr, size: sz}, nil
		}
		if int64(zf.UncompressedSize64) > maxEntryBytes {
			return nil, fmt.Errorf("parquetedb: deflated zip entry %q (%d bytes) exceeds MaxZipEntryBytes (%d)", relPath, zf.UncompressedSize64, maxEntryBytes)
		}
		rc, err := zf.Open()
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(io.LimitReader(rc, maxEntryBytes+1))
		_ = rc.Close()
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > maxEntryBytes {
			return nil, fmt.Errorf("parquetedb: deflated zip entry %q exceeded MaxZipEntryBytes (%d)", relPath, maxEntryBytes)
		}
		return &bytesRangeSource{Reader: bytes.NewReader(data), size: int64(len(data))}, nil
	}

	db, err := OpenSources(ctx, resolved, opener, opts)
	if err != nil {
		_ = rawFile.Close()
		return nil, err
	}
	db.extraClosers = append(db.extraClosers, rawFile)
	return db, nil
}

type sectionRangeSource struct {
	*io.SectionReader
	size int64
}

func (s *sectionRangeSource) Size() int64 { return s.size }

type bytesRangeSource struct {
	*bytes.Reader
	size int64
}

func (b *bytesRangeSource) Size() int64 { return b.size }

// inMemory marks bytesRangeSource so fileHandle skips wrapping an already
// RAM-resident byte slice inside a duplicate rangereader.Cache.
func (b *bytesRangeSource) inMemory() {}

func resolveZipGlobs(cfg Config, files []*zip.File) (Config, error) {
	out := Config{Tables: make([]TableSpec, len(cfg.Tables))}
	for i, tbl := range cfg.Tables {
		out.Tables[i] = tbl
		if tbl.PartitionGlob == "" {
			continue
		}
		placeholder := "{" + tbl.PartitionColumn + "}"
		idx := strings.Index(tbl.PartitionGlob, placeholder)
		if idx < 0 {
			return Config{}, fmt.Errorf("parquetedb: table %d partition_glob %q does not contain %q", i, tbl.PartitionGlob, placeholder)
		}
		prefix := tbl.PartitionGlob[:idx]
		suffix := tbl.PartitionGlob[idx+len(placeholder):]
		var parts []PartitionEntry
		for _, zf := range files {
			name := path.Clean(zf.Name)
			if len(name) >= len(prefix)+len(suffix) && strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix) {
				key := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
				if key != "" && !strings.Contains(key, "/") {
					parts = append(parts, PartitionEntry{
						Key:  key,
						File: name,
					})
				}
			}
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
	return out, nil
}
