package parquetedb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// ErrClosed is returned by queries or operations invoked on a [Database] after
// [Database.Close] has been called.
var ErrClosed = errors.New("parquetedb: database closed")

const (
	// decodeBatchRows bounds how many rows are materialized in RAM per decode
	// batch inside scanFile so wide scans stay bounded and check ctx regularly.
	decodeBatchRows = 4096
	// maxLocalOpenFDs caps simultaneously open *os.File handles in OpenLocal.
	maxLocalOpenFDs = 128
)

type inMemoryMarker interface {
	inMemory()
}

// SourceOpener opens a [rangereader.Source] for a logical file path/key from
// Config. Callers supply this to plug in *os.File, zip archives, or an AWS
// S3 GetObject range client.
//
// Lifecycle: [OpenSources] may invoke a SourceOpener concurrently across tables
// and partitions (bounded by [Options.MaxFileConcurrency]), so openers must be
// safe for concurrent use. [OpenSources] retains every returned Source for the
// lifetime of the [*Database] and invokes ReadAt / [rangereader.BatchReader.ReadRanges]
// concurrently across queries. [Database.Close] closes each returned Source
// that implements [io.Closer]. Note that if the opener pre-wraps an underlying
// io.Closer inside a [*rangereader.Cache], Cache.Close releases cached extents
// only and does not close the inner source; the caller remains responsible for
// closing that inner source.
type SourceOpener func(ctx context.Context, path string) (rangereader.Source, error)

type fileHandle struct {
	key  string // partition key ("" for single-file table)
	path string

	mu           sync.Mutex
	opened       bool
	closer       io.Closer
	cache        *rangereader.Cache // nil for in-memory sources (avoid double-caching)
	rawSrc       rangereader.Source // non-nil when cache == nil
	pf           *parquet.File
	resolvedCols map[*predBinding][]columnInfo
}

func (fh *fileHandle) ensureOpen(ctx context.Context, opener SourceOpener, cacheOpts rangereader.Options) (*parquet.File, *rangereader.Cache, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.opened {
		return fh.pf, fh.cache, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	src, err := opener(ctx, fh.path)
	if err != nil {
		return nil, nil, err
	}
	var closer io.Closer
	if c, ok := src.(io.Closer); ok {
		closer = c
	}

	var (
		cache   *rangereader.Cache
		openSrc io.ReaderAt
		size    int64
	)
	if _, isMem := src.(inMemoryMarker); isMem {
		openSrc = src
		size = src.Size()
	} else {
		var ok bool
		cache, ok = src.(*rangereader.Cache)
		if !ok {
			cache = rangereader.NewCache(src, cacheOpts)
		}
		size = cache.Size()
		if err := cache.PrefetchTail(ctx); err != nil {
			if closer != nil {
				_ = closer.Close()
			}
			return nil, nil, fmt.Errorf("prefetch tail %s: %w", fh.path, err)
		}
		// If the Parquet footer exceeds TailBytes (128 KiB), inspect the
		// 8-byte trailer and prefetch the exact footer range with ctx before
		// parquet.OpenFile parses it from RAM.
		if size >= 8 {
			var trailer [8]byte
			n, rerr := cache.ReadAtContext(ctx, trailer[:], size-8)
			if rerr != nil {
				if closer != nil {
					_ = closer.Close()
				}
				return nil, nil, fmt.Errorf("read trailer %s: %w", fh.path, rerr)
			}
			if n == 8 && string(trailer[4:8]) == "PAR1" {
				footerLen := int64(binary.LittleEndian.Uint32(trailer[0:4]))
				if footerLen > 0 && footerLen+8 <= size {
					footerStart := size - 8 - footerLen
					if err := cache.Prefetch(ctx, []rangereader.ByteRange{{Offset: footerStart, Length: footerLen + 8}}); err != nil {
						if closer != nil {
							_ = closer.Close()
						}
						return nil, nil, fmt.Errorf("prefetch footer %s: %w", fh.path, err)
					}
				}
			}
		}
		if err := ctx.Err(); err != nil {
			if closer != nil {
				_ = closer.Close()
			}
			return nil, nil, err
		}
		openSrc = cache
	}

	pf, err := parquet.OpenFile(
		openSrc,
		size,
		parquet.SkipMagicBytes(true),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
		parquet.OptimisticRead(false),
		parquet.ReadBufferSize(readBufSize),
	)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, fmt.Errorf("open parquet %s: %w", fh.path, err)
	}

	fh.closer = closer
	fh.cache = cache
	if cache == nil {
		fh.rawSrc = src
	}
	fh.pf = pf
	fh.opened = true
	return fh.pf, fh.cache, nil
}

// resolveCols resolves pb's columns by name against this file's own Parquet
// schema (handling column reordering, extra columns, and missing optional
// columns across partitioned files while rejecting incompatible type drift).
func (fh *fileHandle) resolveCols(pb *predBinding) ([]columnInfo, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if cols, ok := fh.resolvedCols[pb]; ok {
		return cols, nil
	}
	if fh.pf == nil {
		return nil, fmt.Errorf("parquetedb: file %s is not open", fh.path)
	}
	root := fh.pf.Root()
	baseCols, err := pb.ensureBaseCols(root)
	if err != nil {
		return nil, fmt.Errorf("parquetedb: file %s: %w", fh.path, err)
	}
	cols := make([]columnInfo, len(baseCols))
	for i, exp := range baseCols {
		ci, err := resolveColumn(root, exp.name)
		if err != nil {
			// Check whether the column is simply absent in this drifted partition file.
			found := false
			for _, ch := range root.Columns() {
				if ch.Name() == exp.name {
					found = true
					break
				}
			}
			if found {
				return nil, fmt.Errorf("parquetedb: file %s: %w", fh.path, err)
			}
			// Missing column synthesizes NULL (or empty list for unnest).
			ci = exp
			ci.missing = true
			ci.leafIndex = -1
			cols[i] = ci
			continue
		}
		if ci.termType != exp.termType || ci.repeated != exp.repeated || (ci.kind == kindJSON) != (exp.kind == kindJSON) {
			return nil, fmt.Errorf("parquetedb: schema drift in %s: column %q has incompatible type (got %v/repeated=%v, expected %v/repeated=%v)",
				fh.path, exp.name, ci.termType, ci.repeated, exp.termType, exp.repeated)
		}
		cols[i] = ci
	}
	if fh.resolvedCols == nil {
		fh.resolvedCols = make(map[*predBinding][]columnInfo)
	}
	fh.resolvedCols[pb] = cols
	return cols, nil
}

func (fh *fileHandle) close() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	var errs []error
	if fh.cache != nil {
		if err := fh.cache.Close(); err != nil {
			errs = append(errs, err)
		}
		fh.cache = nil
	}
	if fh.closer != nil {
		if err := fh.closer.Close(); err != nil {
			errs = append(errs, err)
		}
		fh.closer = nil
	}
	fh.pf = nil
	fh.rawSrc = nil
	fh.resolvedCols = nil
	fh.opened = false
	return errors.Join(errs...)
}

type predBinding struct {
	name            string
	use             string
	arity           int
	partitionColumn string // non-empty => term 0 is virtual partition key (TermString)
	cols            []columnInfo
	omitNull        bool
	unnestCol       string
	unnestIdx       int // index into cols (-1 if none)
	files           []*fileHandle
	decl            datalog.Declaration

	// baseCols holds the resolved Parquet column metadata for schema-drift
	// validation across partitions. For eager tables it is populated in
	// OpenSources (schemaReady == true); for Options.LazyTables it is resolved
	// lazily on the first file open under schemaMu.
	schemaReady atomic.Bool
	schemaMu    sync.Mutex
	baseCols    []columnInfo
}

func (pb *predBinding) ensureBaseCols(root *parquet.Column) ([]columnInfo, error) {
	if pb.schemaReady.Load() {
		return pb.baseCols, nil
	}
	pb.schemaMu.Lock()
	defer pb.schemaMu.Unlock()
	if pb.schemaReady.Load() {
		return pb.baseCols, nil
	}
	cols := make([]columnInfo, len(pb.cols))
	for i, c := range pb.cols {
		ci, err := resolveColumn(root, c.name)
		if err != nil {
			return nil, fmt.Errorf("predicate %s: %w", pb.name, err)
		}
		if pb.unnestCol != "" && c.name == pb.unnestCol {
			if !ci.repeated {
				return nil, fmt.Errorf("predicate %s: unnest column %q is not a repeated/LIST column", pb.name, c.name)
			}
		} else if ci.repeated {
			return nil, fmt.Errorf("predicate %s: column %q is a repeated/LIST column; specify unnest: %q or omit it from columns", pb.name, c.name, c.name)
		}
		cols[i] = ci
	}
	pb.baseCols = cols
	pb.schemaReady.Store(true)
	return pb.baseCols, nil
}

// Database is a lazy, S3-friendly Parquet extensional database implementing
// datalog.Database, datalog.PushdownDatabase, datalog.CountedDatabase, and
// datalog.RowEstimator.
type Database struct {
	mu           sync.RWMutex
	closed       bool
	opener       SourceOpener
	opts         Options
	cacheOpts    rangereader.Options
	preds        map[datalog.PredArity]*predBinding
	predOrder    []datalog.PredArity
	files        []*fileHandle
	extraClosers []io.Closer
}

var (
	_ datalog.Database         = (*Database)(nil)
	_ datalog.PushdownDatabase = (*Database)(nil)
	_ datalog.CountedDatabase  = (*Database)(nil)
	_ datalog.RowEstimator     = (*Database)(nil)
)

// localFDPool bounds simultaneously open *os.File descriptors across large
// partitioned local Parquet tables so opening thousands of partitions cannot
// hit EMFILE. Evicted files transparently reopen on the next ReadAt.
type localFDPool struct {
	mu     sync.Mutex
	maxFDs int
	closed bool
	clock  uint64
	open   map[string]*fdEntry
}

type fdEntry struct {
	path    string
	f       *os.File
	refs    int
	lastUse uint64
}

func newLocalFDPool(maxFDs int) *localFDPool {
	if maxFDs <= 0 {
		maxFDs = maxLocalOpenFDs
	}
	return &localFDPool{
		maxFDs: maxFDs,
		open:   make(map[string]*fdEntry),
	}
}

func (p *localFDPool) acquire(path string) (*fdEntry, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClosed
	}
	if e, ok := p.open[path]; ok {
		p.clock++
		e.lastUse = p.clock
		e.refs++
		p.mu.Unlock()
		return e, nil
	}
	p.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = f.Close()
		return nil, ErrClosed
	}
	if e, ok := p.open[path]; ok {
		p.clock++
		e.lastUse = p.clock
		e.refs++
		p.mu.Unlock()
		_ = f.Close()
		return e, nil
	}
	// Evict idle LRU entries until below capacity (draining any prior burst).
	var toClose []*os.File
	for len(p.open) >= p.maxFDs {
		var victim *fdEntry
		for _, cand := range p.open {
			if cand.refs > 0 {
				continue
			}
			if victim == nil || cand.lastUse < victim.lastUse {
				victim = cand
			}
		}
		if victim == nil {
			break
		}
		delete(p.open, victim.path)
		toClose = append(toClose, victim.f)
	}
	p.clock++
	e := &fdEntry{path: path, f: f, refs: 1, lastUse: p.clock}
	p.open[path] = e
	p.mu.Unlock()
	for _, cf := range toClose {
		_ = cf.Close()
	}
	return e, nil
}

func (p *localFDPool) release(e *fdEntry) {
	p.mu.Lock()
	e.refs--
	shouldClose := p.closed && e.refs == 0
	p.mu.Unlock()
	if shouldClose {
		_ = e.f.Close()
	}
}

func (p *localFDPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var toClose []*os.File
	for k, e := range p.open {
		if e.refs == 0 {
			toClose = append(toClose, e.f)
		}
		delete(p.open, k)
	}
	p.mu.Unlock()
	var errs []error
	for _, f := range toClose {
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type pooledFileSource struct {
	pool *localFDPool
	path string
	size int64
}

func (s *pooledFileSource) Size() int64 { return s.size }

func (s *pooledFileSource) ReadAt(p []byte, off int64) (int, error) {
	e, err := s.pool.acquire(s.path)
	if err != nil {
		return 0, err
	}
	defer s.pool.release(e)
	return e.f.ReadAt(p, off)
}

// OpenLocal opens a Parquet EDB backed by local files under baseDir.
// If any TableSpec uses PartitionGlob (e.g. "hosts/{host}/files.parquet"),
// matching files under baseDir are automatically discovered and sorted by key.
func OpenLocal(ctx context.Context, cfg Config, baseDir string, opts Options) (*Database, error) {
	resolved, err := resolveLocalGlobs(cfg, baseDir)
	if err != nil {
		return nil, err
	}
	pool := newLocalFDPool(maxLocalOpenFDs)
	opener := func(ctx context.Context, relPath string) (rangereader.Source, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		full := relPath
		if !filepath.IsAbs(full) && baseDir != "" {
			full = filepath.Join(baseDir, relPath)
		}
		info, err := os.Stat(full)
		if err != nil {
			return nil, err
		}
		return &pooledFileSource{pool: pool, path: full, size: info.Size()}, nil
	}
	db, err := OpenSources(ctx, resolved, opener, opts)
	if err != nil {
		_ = pool.Close()
		return nil, err
	}
	db.extraClosers = append(db.extraClosers, pool)
	return db, nil
}

// OpenSources opens a Parquet EDB using a custom SourceOpener (such as s3sim,
// an S3 GetObject range adapter, or a zip archive reader).
//
// Lifecycle: Database retains opener and every Source returned by opener until
// [Database.Close] is called. Sources must be safe for concurrent reads.
func OpenSources(ctx context.Context, cfg Config, opener SourceOpener, opts Options) (*Database, error) {
	if opener == nil {
		return nil, fmt.Errorf("parquetedb: nil SourceOpener")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("parquetedb: invalid config: %w", err)
	}
	opts = opts.withDefaults()
	cacheOpts := opts.Cache
	if cacheOpts.Budget == nil {
		cacheOpts.Budget = rangereader.NewBudget(cacheOpts.MaxCacheBytes)
	}

	db := &Database{
		opener:    opener,
		opts:      opts,
		cacheOpts: cacheOpts,
		preds:     make(map[datalog.PredArity]*predBinding),
	}

	cleanupOnErr := func() { _ = db.Close() }

	// Pass 1: register all file handles and identify which tables need eager
	// footer opens vs. which can stay lazy (Options.LazyTables when every
	// predicate on the table declares explicit Columns).
	tableHandles := make([][]*fileHandle, len(cfg.Tables))
	tableLazy := make([]bool, len(cfg.Tables))
	var eagerHandles []*fileHandle

	for ti, tbl := range cfg.Tables {
		var handles []*fileHandle
		if tbl.File != "" {
			fh := &fileHandle{path: tbl.File}
			handles = append(handles, fh)
			db.files = append(db.files, fh)
		} else {
			if len(tbl.Partitions) == 0 {
				cleanupOnErr()
				if tbl.PartitionGlob != "" {
					return nil, fmt.Errorf("parquetedb: table %d uses partition_glob %q, which requires OpenLocal or OpenZip (OpenSources requires explicit partitions)", ti, tbl.PartitionGlob)
				}
				return nil, fmt.Errorf("parquetedb: table %d has no partitions", ti)
			}
			for _, p := range tbl.Partitions {
				fh := &fileHandle{key: p.Key, path: p.File}
				handles = append(handles, fh)
				db.files = append(db.files, fh)
			}
		}
		tableHandles[ti] = handles

		canBeLazy := opts.LazyTables && !opts.EagerFooters
		if canBeLazy {
			for _, pspec := range tbl.Predicates {
				if len(pspec.Columns) == 0 {
					canBeLazy = false
					break
				}
			}
		}
		tableLazy[ti] = canBeLazy
		if !canBeLazy {
			eagerHandles = append(eagerHandles, handles[0])
			if opts.EagerFooters && len(handles) > 1 {
				eagerHandles = append(eagerHandles, handles[1:]...)
			}
		}
	}

	// Open all eager footers concurrently (bounded by MaxFileConcurrency) so
	// multi-table configs complete in parallel rather than N sequential RTTs.
	if len(eagerHandles) > 0 {
		if err := db.openFilesConcurrently(ctx, eagerHandles); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("parquetedb: open tables: %w", err)
		}
	}

	// Pass 2: build predicate bindings from either opened Parquet schemas or
	// explicit config column lists (for lazy tables).
	for ti, tbl := range cfg.Tables {
		handles := tableHandles[ti]
		if tableLazy[ti] {
			for _, pspec := range tbl.Predicates {
				colNames := pspec.Columns
				arity := len(colNames)
				if tbl.PartitionColumn != "" {
					arity++
				}
				if arity > maxArity {
					cleanupOnErr()
					return nil, fmt.Errorf("parquetedb: predicate %s has arity %d, exceeds maximum %d (define explicit narrow columns)", pspec.Name, arity, maxArity)
				}
				pa := datalog.PredArity{Name: pspec.Name, Arity: arity}
				if _, dup := db.preds[pa]; dup {
					cleanupOnErr()
					return nil, fmt.Errorf("parquetedb: duplicate predicate %s/%d", pa.Name, pa.Arity)
				}

				cols := make([]columnInfo, len(colNames))
				unnestIdx := -1
				for i, name := range colNames {
					cols[i] = columnInfo{name: name, leafIndex: -1, termType: datalog.TermAny}
					if pspec.Unnest != "" && name == pspec.Unnest {
						unnestIdx = i
					}
				}
				if pspec.Unnest != "" && unnestIdx < 0 {
					cleanupOnErr()
					return nil, fmt.Errorf("parquetedb: predicate %s: unnest column %q not found in columns", pspec.Name, pspec.Unnest)
				}

				termDecls := make([]datalog.TermDeclaration, 0, arity)
				if tbl.PartitionColumn != "" {
					termDecls = append(termDecls, datalog.TermDeclaration{
						Name: tbl.PartitionColumn,
						Type: datalog.TermString,
					})
				}
				for _, ci := range cols {
					termDecls = append(termDecls, datalog.TermDeclaration{
						Name: ci.name,
						Type: datalog.TermAny,
					})
				}

				pb := &predBinding{
					name:            pspec.Name,
					use:             pspec.Use,
					arity:           arity,
					partitionColumn: tbl.PartitionColumn,
					cols:            cols,
					omitNull:        pspec.OmitNull,
					unnestCol:       pspec.Unnest,
					unnestIdx:       unnestIdx,
					files:           handles,
					decl: datalog.Declaration{
						Name:  pspec.Name,
						Use:   pspec.Use,
						Terms: termDecls,
					},
				}
				db.preds[pa] = pb
				db.predOrder = append(db.predOrder, pa)
			}
			continue
		}

		firstPF, _, err := handles[0].ensureOpen(ctx, opener, db.cacheOpts)
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("parquetedb: table %d: %w", ti, err)
		}
		root := firstPF.Root()
		for _, pspec := range tbl.Predicates {
			colNames := pspec.Columns
			if len(colNames) == 0 {
				for _, ch := range root.Columns() {
					colNames = append(colNames, ch.Name())
				}
			}

			arity := len(colNames)
			if tbl.PartitionColumn != "" {
				arity++
			}
			if arity > maxArity {
				cleanupOnErr()
				return nil, fmt.Errorf("parquetedb: predicate %s has arity %d, exceeds maximum %d (define explicit narrow columns)", pspec.Name, arity, maxArity)
			}

			pa := datalog.PredArity{Name: pspec.Name, Arity: arity}
			if _, dup := db.preds[pa]; dup {
				cleanupOnErr()
				return nil, fmt.Errorf("parquetedb: duplicate predicate %s/%d", pa.Name, pa.Arity)
			}

			cols := make([]columnInfo, len(colNames))
			unnestIdx := -1
			for i, name := range colNames {
				ci, err := resolveColumn(root, name)
				if err != nil {
					cleanupOnErr()
					return nil, fmt.Errorf("parquetedb: predicate %s: %w", pspec.Name, err)
				}
				if pspec.Unnest != "" && name == pspec.Unnest {
					if !ci.repeated {
						cleanupOnErr()
						return nil, fmt.Errorf("parquetedb: predicate %s: unnest column %q is not a repeated/LIST column", pspec.Name, name)
					}
					unnestIdx = i
				} else if ci.repeated {
					cleanupOnErr()
					return nil, fmt.Errorf("parquetedb: predicate %s: column %q is a repeated/LIST column; specify unnest: %q or omit it from columns", pspec.Name, name, name)
				}
				cols[i] = ci
			}
			if pspec.Unnest != "" && unnestIdx < 0 {
				cleanupOnErr()
				return nil, fmt.Errorf("parquetedb: predicate %s: unnest column %q not found in schema", pspec.Name, pspec.Unnest)
			}

			// Build typed datalog.Declaration automatically from Parquet schema.
			termDecls := make([]datalog.TermDeclaration, 0, arity)
			if tbl.PartitionColumn != "" {
				termDecls = append(termDecls, datalog.TermDeclaration{
					Name: tbl.PartitionColumn,
					Type: datalog.TermString,
				})
			}
			for _, ci := range cols {
				termDecls = append(termDecls, datalog.TermDeclaration{
					Name: ci.name,
					Type: ci.termType,
				})
			}

			pb := &predBinding{
				name:            pspec.Name,
				use:             pspec.Use,
				arity:           arity,
				partitionColumn: tbl.PartitionColumn,
				cols:            cols,
				baseCols:        cols,
				omitNull:        pspec.OmitNull,
				unnestCol:       pspec.Unnest,
				unnestIdx:       unnestIdx,
				files:           handles,
				decl: datalog.Declaration{
					Name:  pspec.Name,
					Use:   pspec.Use,
					Terms: termDecls,
				},
			}
			pb.schemaReady.Store(true)
			db.preds[pa] = pb
			db.predOrder = append(db.predOrder, pa)
		}
	}

	sort.Slice(db.predOrder, func(i, j int) bool {
		if db.predOrder[i].Name != db.predOrder[j].Name {
			return db.predOrder[i].Name < db.predOrder[j].Name
		}
		return db.predOrder[i].Arity < db.predOrder[j].Arity
	})
	return db, nil
}

// Close closes all opened backing file handles and releases cached extents
// (including unregistering from any shared [rangereader.Budget]). Close is
// idempotent and waits for any in-flight queries on db to complete before
// releasing file handles.
//
// Callers must NOT call Close from inside an active [Database.Facts],
// [Database.Query], or [Database.QueryPushdown] iteration loop (or before
// calling stop on an [iter.Pull2] iterator), as active iterations hold a read
// lock on db and calling Close would deadlock.
func (db *Database) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var errs []error
	for _, fh := range db.files {
		if err := fh.close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, c := range db.extraClosers {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	db.extraClosers = nil
	return errors.Join(errs...)
}

// Predicates implements datalog.Database.
func (db *Database) Predicates() iter.Seq2[string, int] {
	return func(yield func(string, int) bool) {
		for _, pa := range db.predOrder {
			if !yield(pa.Name, pa.Arity) {
				return
			}
		}
	}
}

// Declarations implements datalog.Database.
func (db *Database) Declarations() iter.Seq[datalog.Declaration] {
	return func(yield func(datalog.Declaration) bool) {
		for _, pa := range db.predOrder {
			if !yield(db.preds[pa].decl) {
				return
			}
		}
	}
}

// Facts implements datalog.Database by executing an unconstrained pushdown scan.
func (db *Database) Facts(ctx context.Context, pred string, arity int) iter.Seq2[[]datalog.Constant, error] {
	return db.QueryPushdown(ctx, datalog.PushdownQuery{Predicate: pred, Arity: arity})
}

// Query implements datalog.Database, translating constant terms into pushdown
// bounds. Variables act as independent wildcards.
func (db *Database) Query(ctx context.Context, pred string, terms ...datalog.Term) iter.Seq2[[]datalog.Constant, error] {
	q := datalog.PushdownQuery{
		Predicate: pred,
		Arity:     len(terms),
	}
	for i, t := range terms {
		if c, ok := t.(datalog.Constant); ok {
			q.Bound = append(q.Bound, datalog.BoundTerm{
				Position: i,
				Values:   []datalog.Constant{c},
			})
		}
	}
	return db.QueryPushdown(ctx, q)
}

// FactCount implements datalog.CountedDatabase in O(1) from Parquet footers
// (and optional Manifest row counts) without reading data pages. Returns -1
// when exact count cannot be determined without scanning (e.g. non-empty
// omit_null or unnest predicates, or unopened lazy partitions without Manifest).
func (db *Database) FactCount(pred string, arity int) int64 {
	pb, ok := db.preds[datalog.PredArity{Name: pred, Arity: arity}]
	if !ok {
		return 0
	}
	var total int64
	allKnown := true
	for _, fh := range pb.files {
		fh.mu.Lock()
		pf := fh.pf
		opened := fh.opened
		fh.mu.Unlock()
		if opened && pf != nil {
			total += pf.NumRows()
		} else if db.opts.Manifest != nil {
			if fm, ok := db.opts.Manifest.Files[fh.path]; ok {
				total += fm.NumRows
				continue
			}
			allKnown = false
		} else {
			allKnown = false
		}
	}
	if allKnown && total == 0 {
		// Zero underlying Parquet rows guarantees zero facts even with omit_null or unnest.
		return 0
	}
	if pb.omitNull || pb.unnestIdx >= 0 || !allKnown {
		return -1
	}
	return total
}

// PredicateCounts implements datalog.CountedDatabase.
func (db *Database) PredicateCounts() iter.Seq2[datalog.PredArity, int64] {
	return func(yield func(datalog.PredArity, int64) bool) {
		for _, pa := range db.predOrder {
			if !yield(pa, db.FactCount(pa.Name, pa.Arity)) {
				return
			}
		}
	}
}

// EstimateRows implements datalog.RowEstimator using O(1) Parquet footer
// metadata and optional Manifest row counts (extrapolating across any remaining
// unopened lazy partitions from known files).
func (db *Database) EstimateRows(pred string, arity int) (int64, bool) {
	pb, ok := db.preds[datalog.PredArity{Name: pred, Arity: arity}]
	if !ok {
		return 0, false
	}
	var knownRows int64
	var knownFiles int64
	for _, fh := range pb.files {
		fh.mu.Lock()
		pf := fh.pf
		fh.mu.Unlock()
		if pf != nil {
			knownRows += pf.NumRows()
			knownFiles++
		} else if db.opts.Manifest != nil {
			if fm, ok := db.opts.Manifest.Files[fh.path]; ok {
				knownRows += fm.NumRows
				knownFiles++
			}
		}
	}
	if knownFiles == 0 {
		return 0, false
	}
	if knownFiles == int64(len(pb.files)) {
		return knownRows, true
	}
	// Extrapolate average rows per file across unopened partitions.
	avg := max(knownRows/knownFiles, int64(1))
	return knownRows + avg*(int64(len(pb.files))-knownFiles), true
}

// QueryPushdown implements datalog.PushdownDatabase with 4-tier pruning:
//  1. Partition pruning (before touching any non-matching file footer)
//  2. Row-group min/max & null-only pruning (from cached footers)
//  3. Parallel Wave-2 prefetch + Bloom / Dictionary / Page-Index pruning
//  4. Parallel Wave-3 coalesced column-page fetch (projected/filtered cols only)
func (db *Database) QueryPushdown(ctx context.Context, q datalog.PushdownQuery) iter.Seq2[[]datalog.Constant, error] {
	pb, ok := db.preds[datalog.PredArity{Name: q.Predicate, Arity: q.Arity}]
	if !ok {
		return func(yield func([]datalog.Constant, error) bool) {}
	}

	return func(yield func([]datalog.Constant, error) bool) {
		db.mu.RLock()
		if db.closed {
			db.mu.RUnlock()
			yield(nil, ErrClosed)
			return
		}
		defer db.mu.RUnlock()

		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}

		// Determine column offset (1 if virtual partition column is at position 0).
		colOffset := 0
		var partFilter *colFilter
		if pb.partitionColumn != "" {
			colOffset = 1
		}

		// Split Bound and Ranges into partition filter (pos 0) and Parquet column filters.
		filterByCol := make(map[int]*colFilter)
		ensureFilter := func(termPos int) *colFilter {
			if pb.partitionColumn != "" && termPos == 0 {
				if partFilter == nil {
					partFilter = &colFilter{termPos: 0}
				}
				return partFilter
			}
			ciIdx := termPos - colOffset
			if ciIdx < 0 || ciIdx >= len(pb.cols) {
				return nil
			}
			f, ok := filterByCol[ciIdx]
			if !ok {
				f = &colFilter{termPos: termPos, col: pb.cols[ciIdx]}
				filterByCol[ciIdx] = f
			}
			return f
		}

		for _, bt := range q.Bound {
			f := ensureFilter(bt.Position)
			if f == nil {
				continue
			}
			if !f.hasBound {
				f.hasBound = true
				f.boundVals = append(f.boundVals, bt.Values...)
			} else {
				// Intersect multiple BoundTerms on the same position.
				f.boundVals = intersectBoundConstants(f.boundVals, bt.Values)
			}
		}
		for _, rt := range q.Ranges {
			f := ensureFilter(rt.Position)
			if f == nil {
				continue
			}
			f.ranges = append(f.ranges, rt)
		}

		// Fast unsatisfiability check: any BoundTerm with 0 values yields 0 rows.
		if partFilter != nil {
			if partFilter.hasBound && len(partFilter.boundVals) == 0 {
				return
			}
			partFilter.prepare()
		}
		filters := make([]colFilter, 0, len(filterByCol))
		for ciIdx, f := range filterByCol {
			_ = ciIdx
			if f.hasBound {
				if len(f.boundVals) == 0 {
					return
				}
				for _, bv := range f.boundVals {
					if _, isNull := bv.(datalog.Null); isNull {
						f.hasNull = true
						break
					}
				}
			}
			f.prepare()
			filters = append(filters, *f)
		}
		sort.Slice(filters, func(i, j int) bool { return filters[i].termPos < filters[j].termPos })

		// Tier 1a: Partition & optional Manifest pruning BEFORE touching footers!
		var matchingFiles []*fileHandle
		for _, fh := range pb.files {
			if partFilter != nil {
				if !partFilter.matchValue(datalog.String(fh.key)) {
					continue
				}
			}
			if !db.opts.Manifest.allowsFile(fh.path, filters) {
				continue
			}
			matchingFiles = append(matchingFiles, fh)
		}
		if len(matchingFiles) == 0 {
			return
		}

		// Open matching file footers concurrently (bounded by MaxFileConcurrency).
		if err := db.openFilesConcurrently(ctx, matchingFiles); err != nil {
			yield(nil, err)
			return
		}

		// Determine which Parquet columns must be read (projected OR filtered OR
		// needed for omitNull / unnest).
		projMask := make([]bool, len(pb.cols))
		if len(q.Projected) == q.Arity {
			for i := range pb.cols {
				if q.Projected[i+colOffset] {
					projMask[i] = true
				}
			}
		} else {
			for i := range projMask {
				projMask[i] = true
			}
		}
		// Any filtered column must be decoded to evaluate the predicate.
		readMask := make([]bool, len(pb.cols))
		copy(readMask, projMask)
		for ciIdx := range filterByCol {
			readMask[ciIdx] = true
		}
		// omitNull checks all predicate columns for NULL; unnest determines row multiplicity.
		if pb.omitNull {
			for i := range readMask {
				readMask[i] = true
			}
		}
		if pb.unnestIdx >= 0 {
			readMask[pb.unnestIdx] = true
		}

		neededIdx := make([]int, 0, len(pb.cols))
		for i, need := range readMask {
			if need {
				neededIdx = append(neededIdx, i)
			}
		}

		// Scan each matching file through Tiers 1b, 2, 3, and row decoding.
		for _, fh := range matchingFiles {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			stop, err := db.scanFile(ctx, fh, pb, filters, neededIdx, projMask, colOffset, yield)
			if err != nil {
				yield(nil, err)
				return
			}
			if stop {
				return
			}
		}
	}
}

func intersectBoundConstants(a, b []datalog.Constant) []datalog.Constant {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	if len(a) <= 8 || len(b) <= 8 {
		var inter []datalog.Constant
		for _, existing := range a {
			for _, cand := range b {
				if constantsEqual(existing, cand) {
					inter = append(inter, existing)
					break
				}
			}
		}
		return inter
	}
	// Hash-set intersection for large bound lists.
	cf := colFilter{hasBound: true, boundVals: b}
	cf.prepare()
	var inter []datalog.Constant
	for _, existing := range a {
		if cf.matchValue(existing) {
			inter = append(inter, existing)
		}
	}
	return inter
}

func (db *Database) openFilesConcurrently(ctx context.Context, files []*fileHandle) error {
	// Fast path: 1 file or all already opened.
	var toOpen []*fileHandle
	for _, fh := range files {
		fh.mu.Lock()
		opened := fh.opened
		fh.mu.Unlock()
		if !opened {
			toOpen = append(toOpen, fh)
		}
	}
	if len(toOpen) == 0 {
		return nil
	}
	if len(toOpen) == 1 {
		_, _, err := toOpen[0].ensureOpen(ctx, db.opener, db.cacheOpts)
		return err
	}

	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, db.opts.MaxFileConcurrency)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	for _, fh := range toOpen {
		select {
		case sem <- struct{}{}:
		case <-openCtx.Done():
			recordErr(openCtx.Err())
			goto wait
		}
		wg.Add(1)
		go func(h *fileHandle) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := openCtx.Err(); err != nil {
				recordErr(err)
				return
			}
			if _, _, err := h.ensureOpen(openCtx, db.opener, db.cacheOpts); err != nil {
				recordErr(err)
			}
		}(fh)
	}
wait:
	wg.Wait()
	return firstErr
}

func (db *Database) scanFile(
	ctx context.Context,
	fh *fileHandle,
	pb *predBinding,
	baseFilters []colFilter,
	neededIdx []int,
	projMask []bool,
	colOffset int,
	yield func([]datalog.Constant, error) bool,
) (stop bool, err error) {
	pf, cache, err := fh.ensureOpen(ctx, db.opener, db.cacheOpts)
	if err != nil {
		return false, err
	}
	fileCols, err := fh.resolveCols(pb)
	if err != nil {
		return false, err
	}
	meta := pf.Metadata()
	if len(meta.RowGroups) == 0 {
		return false, nil
	}

	// Adapt filters and neededCols to this file's resolved column metadata.
	filters := make([]colFilter, len(baseFilters))
	for i := range baseFilters {
		filters[i] = baseFilters[i]
		ciIdx := filters[i].termPos - colOffset
		filters[i].col = fileCols[ciIdx]
	}
	neededCols := make([]columnInfo, len(neededIdx))
	for i, ciIdx := range neededIdx {
		neededCols[i] = fileCols[ciIdx]
	}

	var ctxReader io.ReaderAt
	if cache != nil {
		ctxReader = cache.ContextReader(ctx)
	}

	// Tier 1b (Wave 1): Row-group min/max & null-only pruning using footer only.
	var survivingRGs []int
	for rgIdx := range meta.RowGroups {
		if rowGroupStatsMatch(meta, rgIdx, filters, pb.omitNull, neededCols) {
			survivingRGs = append(survivingRGs, rgIdx)
		}
	}
	if len(survivingRGs) == 0 {
		return false, nil
	}

	// Tier 2 (Wave 2): Parallel prefetch of Page Indexes, Bloom filters, and
	// Dictionary pages for surviving row groups, then fine-grained pruning.
	if cache != nil && len(filters) > 0 {
		wave2 := collectWave2Ranges(meta, cache.Size(), survivingRGs, filters, neededCols)
		if len(wave2) > 0 {
			if err := cache.Prefetch(ctx, wave2); err != nil {
				return false, fmt.Errorf("prefetch wave2 %s: %w", fh.path, err)
			}
		}
	}

	survivingIntervals := make(map[int][]rowInterval, len(survivingRGs))
	rgDictPages := make(map[int]map[int]*parquet.FilePages)
	defer func() {
		for _, m := range rgDictPages {
			for _, fp := range m {
				_ = fp.Close()
			}
		}
	}()

	// Long-lived io.ReaderAt for FileColumnChunk metadata calls (BloomFilterFrom,
	// ColumnIndexFrom, OffsetIndexFrom) whose results or reader references may be
	// cached on *parquet.File beyond this query's context.
	var cachedReader io.ReaderAt
	if cache != nil {
		cachedReader = cache
	} else {
		cachedReader = fh.rawSrc
	}

	var finalRGs []int
	for _, rgIdx := range survivingRGs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var ivs []rowInterval
		if len(filters) > 0 {
			var opened map[int]*parquet.FilePages
			ivs, opened, err = pruneRowGroupTier2(ctx, pf, ctxReader, cachedReader, rgIdx, filters)
			if err != nil {
				return false, err
			}
			if len(opened) > 0 {
				rgDictPages[rgIdx] = opened
			}
		} else {
			ivs = []rowInterval{{start: 0, end: meta.RowGroups[rgIdx].NumRows}}
		}
		if len(ivs) > 0 {
			survivingIntervals[rgIdx] = ivs
			finalRGs = append(finalRGs, rgIdx)
		}
	}
	if len(finalRGs) == 0 {
		return false, nil
	}

	// Build fast lookup from col index -> colFilter.
	filterByColIdx := make(map[int]*colFilter, len(filters))
	for i := range filters {
		filterByColIdx[filters[i].termPos-colOffset] = &filters[i]
	}

	// Tier 3 (Wave 3) + Decode, batched by cache byte budget so prefetched pages
	// are NEVER evicted by rangereader.Cache's LRU before being decoded.
	var batchBudget int64 = 64 << 20
	if cache != nil {
		maxBytes := cache.MaxCacheBytes()
		batchBudget = min(max(maxBytes/2, 4<<20), maxBytes)
	}
	rowGroups := pf.RowGroups()

	for bStart := 0; bStart < len(finalRGs); {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var batchRGs []int
		var batchRanges []rangereader.ByteRange
		var batchBytes int64

		for bStart < len(finalRGs) {
			rgIdx := finalRGs[bStart]
			if cache != nil {
				rgRanges, err := collectWave3Ranges(ctx, pf, cachedReader, survivingIntervals, []int{rgIdx}, neededCols)
				if err != nil {
					return false, err
				}
				var rgBytes int64
				for _, r := range rgRanges {
					rgBytes += r.Length
				}
				if len(batchRGs) > 0 && batchBytes+rgBytes > batchBudget {
					break
				}
				batchRanges = append(batchRanges, rgRanges...)
				batchBytes += rgBytes
			}
			batchRGs = append(batchRGs, rgIdx)
			bStart++
		}

		if cache != nil && len(batchRanges) > 0 {
			if err := cache.Prefetch(ctx, batchRanges); err != nil {
				return false, fmt.Errorf("prefetch wave3 %s: %w", fh.path, err)
			}
		}

		// Decode surviving intervals for this batch (all bytes in RAM, zero eviction).
		for _, rgIdx := range batchRGs {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			// Decode one row group inside a scoped func so defer closeAll()
			// always closes openPages/reused even if yield panics.
			stopped, rgErr := func() (bool, error) {
				chunks := rowGroups[rgIdx].ColumnChunks()
				ivs := survivingIntervals[rgIdx]

				// Open one parquet.Pages per needed column for the entire RG, reusing
				// any FilePages whose dictionary was already decoded in Tier 2.
				reused := rgDictPages[rgIdx]
				delete(rgDictPages, rgIdx)
				openPages := make(map[int]parquet.Pages, len(neededIdx))
				closeAll := func() {
					for _, p := range openPages {
						_ = p.Close()
					}
					for _, p := range reused {
						_ = p.Close()
					}
				}
				defer closeAll()
				for _, ciIdx := range neededIdx {
					ci := fileCols[ciIdx]
					if ci.missing || ci.leafIndex >= len(chunks) {
						continue
					}
					if fp, ok := reused[ci.leafIndex]; ok {
						openPages[ciIdx] = fp
						delete(reused, ci.leafIndex)
					} else if fcc, ok := chunks[ci.leafIndex].(*parquet.FileColumnChunk); ok && ctxReader != nil {
						openPages[ciIdx] = fcc.PagesFrom(ctxReader)
					} else {
						openPages[ciIdx] = chunks[ci.leafIndex].Pages()
					}
				}

				for _, iv := range ivs {
					for batchStart := iv.start; batchStart < iv.end; batchStart += decodeBatchRows {
						if err := ctx.Err(); err != nil {
							return false, err
						}
						count := min(int64(decodeBatchRows), iv.end-batchStart)

						// Read each needed column over [batchStart, batchStart+count).
						scalarVals := make(map[int][]datalog.Constant, len(neededIdx))
						var unnestVals [][]datalog.Constant

						for _, ciIdx := range neededIdx {
							ci := fileCols[ciIdx]
							if ci.missing || ci.leafIndex >= len(chunks) {
								if ciIdx == pb.unnestIdx {
									unnestVals = make([][]datalog.Constant, count)
								} else {
									nulls := make([]datalog.Constant, count)
									for k := range nulls {
										nulls[k] = datalog.Null{}
									}
									scalarVals[ciIdx] = nulls
								}
								continue
							}
							pages := openPages[ciIdx]
							if ciIdx == pb.unnestIdx {
								lists, err := readRepeatedFromPages(pages, ci, batchStart, count)
								if err != nil {
									return false, fmt.Errorf("decode repeated column %s in %s: %w", ci.name, fh.path, err)
								}
								unnestVals = lists
							} else {
								vals, err := readScalarFromPages(pages, ci, batchStart, count)
								if err != nil {
									return false, fmt.Errorf("decode column %s in %s: %w", ci.name, fh.path, err)
								}
								scalarVals[ciIdx] = vals
							}
						}

						// Emit matching rows.
						for r := range int(count) {
							skip := false
							for _, ciIdx := range neededIdx {
								if ciIdx == pb.unnestIdx {
									continue
								}
								val := scalarVals[ciIdx][r]
								if pb.omitNull {
									if _, isNull := val.(datalog.Null); isNull {
										skip = true
										break
									}
								}
								if f := filterByColIdx[ciIdx]; f != nil && !f.matchValue(val) {
									skip = true
									break
								}
							}
							if skip {
								continue
							}

							if pb.unnestIdx >= 0 {
								elems := unnestVals[r]
								uf := filterByColIdx[pb.unnestIdx]
								for _, elem := range elems {
									if pb.omitNull {
										if _, isNull := elem.(datalog.Null); isNull {
											continue
										}
									}
									if uf != nil && !uf.matchValue(elem) {
										continue
									}
									row := make([]datalog.Constant, pb.arity)
									if pb.partitionColumn != "" {
										row[0] = datalog.String(fh.key)
									}
									for ciIdx := range pb.cols {
										if ciIdx == pb.unnestIdx {
											if projMask[ciIdx] {
												row[ciIdx+colOffset] = elem
											} else {
												row[ciIdx+colOffset] = datalog.Null{}
											}
										} else if projMask[ciIdx] {
											row[ciIdx+colOffset] = scalarVals[ciIdx][r]
										} else {
											row[ciIdx+colOffset] = datalog.Null{}
										}
									}
									if !yield(row, nil) {
										return true, nil
									}
								}
							} else {
								row := make([]datalog.Constant, pb.arity)
								if pb.partitionColumn != "" {
									row[0] = datalog.String(fh.key)
								}
								for ciIdx := range pb.cols {
									if projMask[ciIdx] {
										row[ciIdx+colOffset] = scalarVals[ciIdx][r]
									} else {
										row[ciIdx+colOffset] = datalog.Null{}
									}
								}
								if !yield(row, nil) {
									return true, nil
								}
							}
						}
					}
				}
				return false, nil
			}()
			if rgErr != nil {
				return false, rgErr
			}
			if stopped {
				return true, nil
			}
		}
	}
	return false, nil
}

func readScalarFromPages(pages parquet.Pages, ci columnInfo, startRow, count int64) ([]datalog.Constant, error) {
	if err := pages.SeekToRow(startRow); err != nil {
		return nil, err
	}

	out := make([]datalog.Constant, 0, count)
	var vbuf [256]parquet.Value
	for int64(len(out)) < count {
		page, err := pages.ReadPage()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		vr := page.Values()
		for int64(len(out)) < count {
			need := int(min(int64(len(vbuf)), count-int64(len(out))))
			n, rerr := vr.ReadValues(vbuf[:need])
			for i := range n {
				out = append(out, ci.valueToConstant(vbuf[i]))
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				parquet.Release(page)
				return nil, rerr
			}
		}
		parquet.Release(page)
	}
	if int64(len(out)) < count {
		return nil, fmt.Errorf("column %s truncated at row %d: read %d of %d rows: %w", ci.name, startRow, len(out), count, io.ErrUnexpectedEOF)
	}
	return out, nil
}

func readRepeatedFromPages(pages parquet.Pages, ci columnInfo, startRow, count int64) ([][]datalog.Constant, error) {
	if err := pages.SeekToRow(startRow); err != nil {
		return nil, err
	}

	out := make([][]datalog.Constant, count)
	rowIdx := int64(-1)
	var vbuf [256]parquet.Value
	done := false

	for !done {
		page, err := pages.ReadPage()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		vr := page.Values()
		for !done {
			n, rerr := vr.ReadValues(vbuf[:])
			for i := range n {
				v := vbuf[i]
				if v.RepetitionLevel() == 0 {
					rowIdx++
					if rowIdx >= count {
						done = true
						break
					}
				}
				if rowIdx >= 0 && rowIdx < count {
					if !v.IsNull() {
						out[rowIdx] = append(out[rowIdx], ci.valueToConstant(v))
					} else if ci.elemNullDefLevel >= 0 && v.DefinitionLevel() == ci.elemNullDefLevel {
						// Null element inside a non-null list (distinct from null/empty list).
						out[rowIdx] = append(out[rowIdx], datalog.Null{})
					}
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				parquet.Release(page)
				return nil, rerr
			}
		}
		parquet.Release(page)
	}
	return out, nil
}

// resolveLocalGlobs expands any TableSpec.PartitionGlob against baseDir into
// sorted PartitionEntry values. Pattern syntax: "hosts/{host}/files.parquet".
func resolveLocalGlobs(cfg Config, baseDir string) (Config, error) {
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
		globPattern := prefix + "*" + suffix
		if !filepath.IsAbs(globPattern) && baseDir != "" {
			globPattern = filepath.Join(baseDir, globPattern)
		}
		matches, err := filepath.Glob(globPattern)
		if err != nil {
			return Config{}, fmt.Errorf("parquetedb: table %d partition_glob %q: %w", i, tbl.PartitionGlob, err)
		}
		sort.Strings(matches)
		slashPrefix := filepath.ToSlash(prefix)
		slashSuffix := filepath.ToSlash(suffix)
		var parts []PartitionEntry
		for _, m := range matches {
			rel := m
			if !filepath.IsAbs(tbl.PartitionGlob) && baseDir != "" {
				if r, rerr := filepath.Rel(baseDir, m); rerr == nil {
					rel = r
				}
			}
			slashRel := filepath.ToSlash(rel)
			if len(slashRel) < len(slashPrefix)+len(slashSuffix) || !strings.HasPrefix(slashRel, slashPrefix) || !strings.HasSuffix(slashRel, slashSuffix) {
				continue
			}
			key := strings.TrimPrefix(slashRel, slashPrefix)
			key = strings.TrimSuffix(key, slashSuffix)
			parts = append(parts, PartitionEntry{Key: key, File: rel})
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
