package parquetedb

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// OpenZip opens a Parquet EDB whose files reside inside a .zip archive.
// Uncompressed (Store) entries are read lazily via io.SectionReader over the
// underlying *os.File without decompressing the archive; compressed entries
// are inflated on first access into an in-memory RangeSource.
func OpenZip(ctx context.Context, cfg Config, zipPath string, opts Options) (*Database, error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("parquetedb: open zip %s: %w", zipPath, err)
	}
	rawFile, err := os.Open(zipPath)
	if err != nil {
		_ = zr.Close()
		return nil, fmt.Errorf("parquetedb: open zip backing file %s: %w", zipPath, err)
	}

	byName := make(map[string]*zip.File, len(zr.File))
	for _, zf := range zr.File {
		byName[path.Clean(zf.Name)] = zf
	}

	resolved, err := resolveZipGlobs(cfg, zr.File)
	if err != nil {
		_ = rawFile.Close()
		_ = zr.Close()
		return nil, err
	}

	opener := func(ctx context.Context, relPath string) (rangereader.RangeSource, io.Closer, error) {
		zf, ok := byName[path.Clean(relPath)]
		if !ok {
			return nil, nil, fmt.Errorf("parquetedb: %q not found in zip %s", relPath, zipPath)
		}
		if zf.Method == zip.Store {
			off, err := zf.DataOffset()
			if err != nil {
				return nil, nil, err
			}
			sr := io.NewSectionReader(rawFile, off, int64(zf.UncompressedSize64))
			return &sectionRangeSource{SectionReader: sr, size: int64(zf.UncompressedSize64)}, nil, nil
		}
		rc, err := zf.Open()
		if err != nil {
			return nil, nil, err
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return nil, nil, err
		}
		return &bytesRangeSource{Reader: bytes.NewReader(data), size: int64(len(data))}, nil, nil
	}

	db, err := OpenSources(ctx, resolved, opener, opts)
	if err != nil {
		_ = rawFile.Close()
		_ = zr.Close()
		return nil, err
	}
	db.extraClosers = append(db.extraClosers, rawFile, zr)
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
		for _, zf := range files {
			name := path.Clean(zf.Name)
			if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, suffix) {
				key := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
				if key != "" && !strings.Contains(key, "/") {
					out.Tables[i].Partitions = append(out.Tables[i].Partitions, PartitionEntry{
						Key:  key,
						File: name,
					})
				}
			}
		}
		out.Tables[i].PartitionGlob = ""
	}
	return out, nil
}
