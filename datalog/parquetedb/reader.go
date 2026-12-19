package parquetedb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/parquet-go/parquet-go"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// SourceOpener opens a [rangereader.Source] for a logical file path/key from
// Config. If the returned source also implements [io.Closer], [Database.Close]
// closes it. Callers supply this to plug in *os.File, zip archives, or an AWS
// S3 GetObject range client.
type SourceOpener func(ctx context.Context, path string) (rangereader.Source, error)

type fileHandle struct {
	key  string // partition key ("" for single-file table)
	path string

	mu     sync.Mutex
	opened bool
	closer io.Closer
	cache  *rangereader.Cache
	pf     *parquet.File
	err    error
}

func (fh *fileHandle) ensureOpen(ctx context.Context, opener SourceOpener, cacheOpts rangereader.Options) (*parquet.File, *rangereader.Cache, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.opened {
		return fh.pf, fh.cache, fh.err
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

	cache, ok := src.(*rangereader.Cache)
	if !ok {
		cache = rangereader.NewCache(src, cacheOpts)
	}
	if err := cache.PrefetchTail(ctx); err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, fmt.Errorf("prefetch tail %s: %w", fh.path, err)
	}

	pf, err := parquet.OpenFile(
		cache,
		cache.Size(),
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
	fh.pf = pf
	fh.opened = true
	return fh.pf, fh.cache, nil
}

func (fh *fileHandle) close() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.closer != nil {
		err := fh.closer.Close()
		fh.closer = nil
		return err
	}
	return nil
}

type predBinding struct {
	name            string
	use             string
	arity           int
	partitionColumn string // non-empty => term 0 is virtual partition key (TermString)
	cols            []columnInfo
	omitNull        bool
	unnestIdx       int // index into cols (-1 if none)
	files           []*fileHandle
	decl            datalog.Declaration
}

// Database is a lazy, S3-friendly Parquet extensional database implementing
// datalog.Database, datalog.PushdownDatabase, datalog.CountedDatabase, and
// datalog.RowEstimator.
type Database struct {
	opener       SourceOpener
	opts         Options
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

// OpenLocal opens a Parquet EDB backed by local files under baseDir.
// If any TableSpec uses PartitionGlob (e.g. "hosts/{host}/files.parquet"),
// matching files under baseDir are automatically discovered and sorted by key.
func OpenLocal(ctx context.Context, cfg Config, baseDir string, opts Options) (*Database, error) {
	resolved, err := resolveLocalGlobs(cfg, baseDir)
	if err != nil {
		return nil, err
	}
	opener := func(ctx context.Context, relPath string) (rangereader.Source, error) {
		full := relPath
		if !filepath.IsAbs(full) && baseDir != "" {
			full = filepath.Join(baseDir, relPath)
		}
		f, err := os.Open(full)
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		return &fileRangeSource{File: f, size: info.Size()}, nil
	}
	return OpenSources(ctx, resolved, opener, opts)
}

type fileRangeSource struct {
	*os.File
	size int64
}

func (f *fileRangeSource) Size() int64 { return f.size }

// OpenSources opens a Parquet EDB using a custom SourceOpener (such as s3sim,
// an S3 GetObject range adapter, or a zip archive reader).
func OpenSources(ctx context.Context, cfg Config, opener SourceOpener, opts Options) (*Database, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("parquetedb: invalid config: %w", err)
	}
	opts = opts.withDefaults()

	db := &Database{
		opener: opener,
		opts:   opts,
		preds:  make(map[datalog.PredArity]*predBinding),
	}

	cleanupOnErr := func() { _ = db.Close() }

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

		// Open the first file's footer to inspect the Parquet schema and build
		// typed datalog.Declaration entries. For partitioned tables, remaining
		// partitions stay lazy until matched by a query unless EagerFooters is set.
		firstPF, _, err := handles[0].ensureOpen(ctx, opener, opts.Cache)
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("parquetedb: table %d: %w", ti, err)
		}
		if opts.EagerFooters && len(handles) > 1 {
			if err := db.openFilesConcurrently(ctx, handles[1:]); err != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("parquetedb: table %d eager open: %w", ti, err)
			}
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
				}
				cols[i] = ci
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
				omitNull:        pspec.OmitNull,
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
	}

	sort.Slice(db.predOrder, func(i, j int) bool {
		if db.predOrder[i].Name != db.predOrder[j].Name {
			return db.predOrder[i].Name < db.predOrder[j].Name
		}
		return db.predOrder[i].Arity < db.predOrder[j].Arity
	})
	return db, nil
}

// Close closes all opened backing file handles.
func (db *Database) Close() error {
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
// without reading data pages. Returns -1 when exact count cannot be determined
// without scanning (e.g. omit_null, unnest, or unopened lazy partitions).
func (db *Database) FactCount(pred string, arity int) int64 {
	pb, ok := db.preds[datalog.PredArity{Name: pred, Arity: arity}]
	if !ok {
		return 0
	}
	if pb.omitNull || pb.unnestIdx >= 0 {
		return -1
	}
	var total int64
	for _, fh := range pb.files {
		fh.mu.Lock()
		pf := fh.pf
		opened := fh.opened
		fh.mu.Unlock()
		if !opened || pf == nil {
			return -1
		}
		total += pf.NumRows()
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
// metadata (extrapolating across unopened lazy partitions from the first file).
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
				var inter []datalog.Constant
				for _, existing := range f.boundVals {
					for _, cand := range bt.Values {
						if constantsEqual(existing, cand) {
							inter = append(inter, existing)
							break
						}
					}
				}
				f.boundVals = inter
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

		var neededCols []columnInfo
		neededIdx := make([]int, 0, len(pb.cols))
		for i, need := range readMask {
			if need {
				neededCols = append(neededCols, pb.cols[i])
				neededIdx = append(neededIdx, i)
			}
		}

		// Scan each matching file through Tiers 1b, 2, 3, and row decoding.
		for _, fh := range matchingFiles {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			stop, err := db.scanFile(ctx, fh, pb, filters, neededCols, neededIdx, projMask, colOffset, yield)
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

func (db *Database) openFilesConcurrently(ctx context.Context, files []*fileHandle) error {
	// Fast path: 1 file or all already opened.
	var toOpen []*fileHandle
	for _, fh := range files {
		fh.mu.Lock()
		opened := fh.opened
		err := fh.err
		fh.mu.Unlock()
		if !opened {
			toOpen = append(toOpen, fh)
		} else if err != nil {
			return err
		}
	}
	if len(toOpen) == 0 {
		return nil
	}
	if len(toOpen) == 1 {
		_, _, err := toOpen[0].ensureOpen(ctx, db.opener, db.opts.Cache)
		return err
	}

	sem := make(chan struct{}, db.opts.MaxFileConcurrency)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for _, fh := range toOpen {
		if err := ctx.Err(); err != nil {
			return err
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(h *fileHandle) {
			defer wg.Done()
			defer func() { <-sem }()
			if _, _, err := h.ensureOpen(ctx, db.opener, db.opts.Cache); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(fh)
	}
	wg.Wait()
	return firstErr
}

func (db *Database) scanFile(
	ctx context.Context,
	fh *fileHandle,
	pb *predBinding,
	filters []colFilter,
	neededCols []columnInfo,
	neededIdx []int,
	projMask []bool,
	colOffset int,
	yield func([]datalog.Constant, error) bool,
) (stop bool, err error) {
	pf, cache, err := fh.ensureOpen(ctx, db.opener, db.opts.Cache)
	if err != nil {
		return false, err
	}
	meta := pf.Metadata()
	if len(meta.RowGroups) == 0 {
		return false, nil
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
	if len(filters) > 0 {
		wave2 := collectWave2Ranges(meta, cache.Size(), survivingRGs, filters, neededCols)
		if len(wave2) > 0 {
			if err := cache.Prefetch(ctx, wave2); err != nil {
				return false, fmt.Errorf("prefetch wave2 %s: %w", fh.path, err)
			}
		}
	}

	survivingIntervals := make(map[int][]rowInterval, len(survivingRGs))
	var finalRGs []int
	for _, rgIdx := range survivingRGs {
		var ivs []rowInterval
		if len(filters) > 0 {
			ivs, err = pruneRowGroupTier2(pf, rgIdx, filters)
			if err != nil {
				return false, err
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
	batchBudget := max(cache.MaxCacheBytes()/2, 4<<20)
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
			rgRanges, err := collectWave3Ranges(pf, survivingIntervals, []int{rgIdx}, neededCols)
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
			batchRGs = append(batchRGs, rgIdx)
			batchRanges = append(batchRanges, rgRanges...)
			batchBytes += rgBytes
			bStart++
		}

		if len(batchRanges) > 0 {
			if err := cache.Prefetch(ctx, batchRanges); err != nil {
				return false, fmt.Errorf("prefetch wave3 %s: %w", fh.path, err)
			}
		}

		// Decode surviving intervals for this batch (all bytes in RAM, zero eviction).
		for _, rgIdx := range batchRGs {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			chunks := rowGroups[rgIdx].ColumnChunks()
			ivs := survivingIntervals[rgIdx]

			// Open one parquet.Pages per needed column for the entire RG so
			// dictionary pages and last-page buffers are reused across sorted seeks!
			openPages := make(map[int]parquet.Pages, len(neededIdx))
			closeAll := func() {
				for _, p := range openPages {
					_ = p.Close()
				}
			}
			for _, ciIdx := range neededIdx {
				openPages[ciIdx] = chunks[pb.cols[ciIdx].leafIndex].Pages()
			}

			for _, iv := range ivs {
				count := iv.end - iv.start
				if count <= 0 {
					continue
				}

				// Read each needed column over [iv.start, iv.end).
				scalarVals := make(map[int][]datalog.Constant, len(neededIdx))
				var unnestVals [][]datalog.Constant

				for _, ciIdx := range neededIdx {
					ci := pb.cols[ciIdx]
					pages := openPages[ciIdx]
					if ciIdx == pb.unnestIdx {
						lists, err := readRepeatedFromPages(pages, ci, iv.start, count)
						if err != nil {
							closeAll()
							return false, fmt.Errorf("decode repeated column %s in %s: %w", ci.name, fh.path, err)
						}
						unnestVals = lists
					} else {
						vals, err := readScalarFromPages(pages, ci, iv.start, count)
						if err != nil {
							closeAll()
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
								closeAll()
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
							closeAll()
							return true, nil
						}
					}
				}
			}
			closeAll()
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
	for int64(len(out)) < count {
		out = append(out, datalog.Null{})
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
				if rowIdx >= 0 && rowIdx < count && !v.IsNull() {
					out[rowIdx] = append(out[rowIdx], ci.valueToConstant(v))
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
		fullPrefix := prefix
		if !filepath.IsAbs(fullPrefix) && baseDir != "" {
			fullPrefix = filepath.Join(baseDir, prefix)
			if strings.HasSuffix(prefix, "/") && !strings.HasSuffix(fullPrefix, "/") {
				fullPrefix += string(filepath.Separator)
			}
		}
		var parts []PartitionEntry
		for _, m := range matches {
			key := strings.TrimPrefix(m, fullPrefix)
			key = strings.TrimSuffix(key, suffix)
			rel := m
			if baseDir != "" {
				if r, rerr := filepath.Rel(baseDir, m); rerr == nil {
					rel = r
				}
			}
			parts = append(parts, PartitionEntry{Key: key, File: rel})
		}
		out.Tables[i].Partitions = append(out.Tables[i].Partitions, parts...)
		out.Tables[i].PartitionGlob = ""
	}
	return out, nil
}
