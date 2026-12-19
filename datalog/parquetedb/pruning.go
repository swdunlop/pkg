package parquetedb

import (
	"context"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// maxBloomProbes caps how many bound values we probe against a row-group Bloom
// filter before falling back to page/row scanning (avoids O(N) xxHash probes on
// huge semi-join sets where a false positive is almost certain anyway).
const maxBloomProbes = 1024

// readBufSize matches the parquet.ReadBufferSize option passed to OpenFile so
// prefetched dictionary/page ranges cover bufio.Reader's initial fill without
// spilling into unprefetched adjacent bytes.
const readBufSize = 4096

// rowInterval represents a half-open row index interval [start, end) within one
// Parquet row group.
type rowInterval struct {
	start int64
	end   int64
}

// colFilter holds all pushdown constraints targeting a single predicate term
// position (mapped to one Parquet column).
type colFilter struct {
	termPos   int
	col       columnInfo
	hasBound  bool
	boundVals []datalog.Constant // empty when hasBound==true means unsatisfiable
	hasNull   bool               // true if datalog.Null{} is in boundVals
	ranges    []datalog.RangeTerm

	// Prepared fast-lookup structures (populated by prepare() for large bound sets).
	prepared       bool
	boundStrSet    map[string]struct{}
	boundIntSet    map[int64]struct{}
	boundUintSet   map[uint64]struct{}
	hasOtherBound  bool               // true if boundVals contains float/bool/composite/etc.
	sortedNonNull  []datalog.Constant // sorted orderable non-null boundVals for O(log K) range overlap
	canBinaryCheck bool
}

// prepare builds O(1) hash lookup tables and a sorted slice for O(log K)
// min/max interval overlap checks when boundVals is non-trivial.
func (f *colFilter) prepare() {
	if f.prepared || !f.hasBound || len(f.boundVals) == 0 {
		f.prepared = true
		return
	}
	f.prepared = true
	if len(f.boundVals) <= 8 {
		return
	}
	allOrderable := true
	nonNull := make([]datalog.Constant, 0, len(f.boundVals))
	for _, bv := range f.boundVals {
		switch v := bv.(type) {
		case datalog.Null:
			f.hasNull = true
		case datalog.String:
			if f.boundStrSet == nil {
				f.boundStrSet = make(map[string]struct{}, len(f.boundVals))
			}
			f.boundStrSet[string(v)] = struct{}{}
			nonNull = append(nonNull, v)
		case datalog.Integer:
			if f.boundIntSet == nil {
				f.boundIntSet = make(map[int64]struct{}, len(f.boundVals))
			}
			f.boundIntSet[int64(v)] = struct{}{}
			nonNull = append(nonNull, v)
		case datalog.Uint:
			if f.boundUintSet == nil {
				f.boundUintSet = make(map[uint64]struct{}, len(f.boundVals))
			}
			f.boundUintSet[uint64(v)] = struct{}{}
			if uint64(v) <= 1<<63-1 {
				if f.boundIntSet == nil {
					f.boundIntSet = make(map[int64]struct{}, len(f.boundVals))
				}
				f.boundIntSet[int64(v)] = struct{}{}
			}
			nonNull = append(nonNull, v)
		default:
			f.hasOtherBound = true
			allOrderable = false
		}
	}
	// Only use binary search when all non-null bound values are mutually comparable.
	if allOrderable && len(nonNull) > 1 {
		for i := 1; i < len(nonNull); i++ {
			if _, ok := compareConstants(nonNull[0], nonNull[i]); !ok {
				allOrderable = false
				break
			}
		}
	}
	if allOrderable && len(nonNull) > 0 {
		sort.Slice(nonNull, func(i, j int) bool {
			c, _ := compareConstants(nonNull[i], nonNull[j])
			return c < 0
		})
		f.sortedNonNull = nonNull
		f.canBinaryCheck = true
	}
}

func (f *colFilter) matchValue(c datalog.Constant) bool {
	if f.hasBound {
		if len(f.boundVals) == 0 {
			return false
		}
		matched := false
		if len(f.boundVals) > 8 && f.prepared && !f.hasOtherBound {
			switch v := c.(type) {
			case datalog.Null:
				matched = f.hasNull
			case datalog.String:
				_, matched = f.boundStrSet[string(v)]
			case datalog.Integer:
				_, matched = f.boundIntSet[int64(v)]
				if !matched && v >= 0 && f.boundUintSet != nil {
					_, matched = f.boundUintSet[uint64(v)]
				}
			case datalog.Uint:
				_, matched = f.boundUintSet[uint64(v)]
				if !matched && uint64(v) <= 1<<63-1 && f.boundIntSet != nil {
					_, matched = f.boundIntSet[int64(v)]
				}
			default:
				for _, bv := range f.boundVals {
					if constantsEqual(c, bv) {
						matched = true
						break
					}
				}
			}
		} else {
			for _, bv := range f.boundVals {
				if constantsEqual(c, bv) {
					matched = true
					break
				}
			}
		}
		if !matched {
			return false
		}
	}
	for _, r := range f.ranges {
		if !matchRange(c, r) {
			return false
		}
	}
	return true
}

func matchRange(c datalog.Constant, r datalog.RangeTerm) bool {
	if _, isNull := c.(datalog.Null); isNull {
		return false
	}
	if r.Min != nil {
		cmpVal, ok := compareConstants(c, r.Min)
		if !ok {
			return false
		}
		if cmpVal < 0 || (cmpVal == 0 && !r.MinInclusive) {
			return false
		}
	}
	if r.Max != nil {
		cmpVal, ok := compareConstants(c, r.Max)
		if !ok {
			return false
		}
		if cmpVal > 0 || (cmpVal == 0 && !r.MaxInclusive) {
			return false
		}
	}
	if r.Prefix != "" {
		s, ok := c.(datalog.String)
		if !ok || !strings.HasPrefix(string(s), r.Prefix) {
			return false
		}
	}
	return true
}

// rangeOverlapsMinMax reports whether a closed interval [minC, maxC] of non-null
// column values can contain any value satisfying f.
func (f *colFilter) overlapsMinMax(minC, maxC datalog.Constant, hasNulls bool) bool {
	if isNaNConstant(minC) || isNaNConstant(maxC) {
		return true
	}
	if f.hasBound {
		if len(f.boundVals) == 0 {
			return false
		}
		anyCouldMatch := false
		if f.hasNull && hasNulls {
			anyCouldMatch = true
		} else if f.canBinaryCheck && len(f.sortedNonNull) > 0 {
			if _, ok := compareConstants(f.sortedNonNull[0], minC); ok {
				// Find first sortedNonNull[idx] >= minC; check if it is <= maxC.
				idx := sort.Search(len(f.sortedNonNull), func(i int) bool {
					c, _ := compareConstants(f.sortedNonNull[i], minC)
					return c >= 0
				})
				if idx < len(f.sortedNonNull) {
					cMax, okMax := compareConstants(f.sortedNonNull[idx], maxC)
					if !okMax || cMax <= 0 {
						anyCouldMatch = true
					}
				}
			} else {
				anyCouldMatch = true
			}
		} else {
			for _, bv := range f.boundVals {
				if _, isNull := bv.(datalog.Null); isNull {
					if hasNulls {
						anyCouldMatch = true
						break
					}
					continue
				}
				cMin, ok1 := compareConstants(bv, minC)
				cMax, ok2 := compareConstants(bv, maxC)
				if !ok1 || !ok2 {
					anyCouldMatch = true
					break
				}
				if cMin >= 0 && cMax <= 0 {
					anyCouldMatch = true
					break
				}
			}
		}
		if !anyCouldMatch {
			return false
		}
	}

	for _, r := range f.ranges {
		if !rangeTermOverlapsMinMax(r, minC, maxC) {
			return false
		}
	}
	return true
}

func rangeTermOverlapsMinMax(r datalog.RangeTerm, minC, maxC datalog.Constant) bool {
	if r.Min != nil {
		// If maxC < r.Min (or maxC == r.Min and !MinInclusive), disjoint!
		c, ok := compareConstants(maxC, r.Min)
		if ok {
			if c < 0 || (c == 0 && !r.MinInclusive) {
				return false
			}
		}
	}
	if r.Max != nil {
		// If minC > r.Max (or minC == r.Max and !MaxInclusive), disjoint!
		c, ok := compareConstants(minC, r.Max)
		if ok {
			if c > 0 || (c == 0 && !r.MaxInclusive) {
				return false
			}
		}
	}
	if r.Prefix != "" {
		// Prefix p means [p, upper(p)).
		pMin := datalog.String(r.Prefix)
		if c, ok := compareConstants(maxC, pMin); ok && c < 0 {
			return false
		}
		if upper, hasUpper := prefixUpperBound(r.Prefix); hasUpper {
			pMax := datalog.String(upper)
			if c, ok := compareConstants(minC, pMax); ok && c >= 0 {
				return false
			}
		}
	}
	return true
}

// canPruneWithDictionary reports whether every data page in the column chunk
// uses dictionary encoding (no PLAIN fallback), making a dictionary miss proof
// that the value does not exist anywhere in the row group.
func canPruneWithDictionary(cm *format.ColumnMetaData) bool {
	if cm.DictionaryPageOffset <= 0 {
		return false
	}
	// Prefer EncodingStats (explicit per-page counts).
	if len(cm.EncodingStats) > 0 {
		hasDictData := false
		for _, es := range cm.EncodingStats {
			if es.PageType == format.DataPage || es.PageType == format.DataPageV2 {
				switch es.Encoding {
				case format.RLEDictionary, format.PlainDictionary:
					if es.Count > 0 {
						hasDictData = true
					}
				default:
					if es.Count > 0 {
						// At least one data page fell back to PLAIN/DELTA/etc.
						return false
					}
				}
			}
		}
		return hasDictData
	}
	// Fallback when EncodingStats is absent: require no PLAIN data encoding
	// alongside dictionary encoding (note: dictionary page itself uses Plain in
	// V2, so without EncodingStats we cannot distinguish a Plain dictionary
	// page from a Plain data-page fallback — conservatively return false).
	return false
}

// rowGroupStatsMatch performs Tier-1 (Wave 1) row-group min/max and null-only
// pruning using footer metadata alone (zero extra GETs).
func rowGroupStatsMatch(meta *format.FileMetaData, rgIdx int, filters []colFilter, omitNull bool, neededCols []columnInfo) bool {
	rg := &meta.RowGroups[rgIdx]
	if rg.NumRows == 0 {
		return false
	}

	// If omitNull is set and any projected column is 100% null in this RG, skip!
	if omitNull {
		for _, ci := range neededCols {
			if ci.missing {
				return false
			}
			if ci.leafIndex >= len(rg.Columns) {
				continue
			}
			cm := &rg.Columns[ci.leafIndex].MetaData
			if !ci.repeated && cm.NumValues > 0 && cm.Statistics.NullCount == cm.NumValues {
				return false
			}
		}
	}

	for i := range filters {
		f := &filters[i]
		if f.hasBound && len(f.boundVals) == 0 {
			return false
		}
		if f.col.missing {
			// Missing column synthesizes NULL for every row.
			if len(f.ranges) > 0 {
				return false
			}
			if f.hasBound && !f.hasNull {
				return false
			}
			continue
		}
		if f.col.leafIndex >= len(rg.Columns) {
			continue
		}
		cm := &rg.Columns[f.col.leafIndex].MetaData
		stats := &cm.Statistics
		allNull := cm.NumValues > 0 && stats.NullCount == cm.NumValues
		if allNull {
			// If column is all null, only matches if bound includes Null and no range filter exists.
			if len(f.ranges) > 0 {
				return false
			}
			if f.hasBound && !f.hasNull {
				return false
			}
			continue
		}

		minC, maxC, ok := f.col.statsMinMax(meta, stats)
		if !ok {
			continue
		}
		// parquet-go decodes an omitted optional null_count as 0; for optional
		// columns we must conservatively assume nulls may be present.
		hasNulls := f.col.optional || stats.NullCount > 0 || cm.NumValues == 0
		if !f.overlapsMinMax(minC, maxC, hasNulls) {
			return false
		}
	}
	return true
}

// collectWave2Ranges gathers byte ranges for Page Indexes (ColumnIndex +
// OffsetIndex), Bloom filters, and dictionary pages needed for Tier-2 pruning
// of surviving row groups.
func collectWave2Ranges(
	meta *format.FileMetaData,
	fileSize int64,
	survivingRGs []int,
	filters []colFilter,
	neededCols []columnInfo,
) []rangereader.ByteRange {
	var ranges []rangereader.ByteRange
	hasFilters := len(filters) > 0

	for _, rgIdx := range survivingRGs {
		rg := &meta.RowGroups[rgIdx]
		needOffsetForAll := false

		for i := range filters {
			f := &filters[i]
			if f.col.leafIndex >= len(rg.Columns) {
				continue
			}
			cc := &rg.Columns[f.col.leafIndex]
			cm := &cc.MetaData

			// Page Index (ColumnIndex + OffsetIndex) for filtered column.
			if !f.col.missing && f.col.kind != kindBytes && f.col.kind != kindJSON && cc.ColumnIndexOffset > 0 && cc.ColumnIndexLength > 0 {
				ranges = append(ranges, rangereader.ByteRange{
					Offset: cc.ColumnIndexOffset,
					Length: int64(cc.ColumnIndexLength),
				})
				if cc.OffsetIndexOffset > 0 && cc.OffsetIndexLength > 0 {
					ranges = append(ranges, rangereader.ByteRange{
						Offset: cc.OffsetIndexOffset,
						Length: int64(cc.OffsetIndexLength),
					})
					needOffsetForAll = true
				}
			}

			// Bloom filter (for equality bound filters when BloomFilterLength is present).
			if !f.col.missing && f.col.kind != kindBytes && f.col.kind != kindJSON && f.hasBound && len(f.boundVals) > 0 && len(f.boundVals) <= maxBloomProbes && !f.hasNull && cm.BloomFilterOffset > 0 {
				bfLen := int64(cm.BloomFilterLength)
				if bfLen <= 0 {
					// Unknown length (older writer): skip blind over-read.
				} else {
					padded := max(bfLen, int64(1024))
					if cm.BloomFilterOffset+padded > fileSize {
						padded = fileSize - cm.BloomFilterOffset
					}
					ranges = append(ranges, rangereader.ByteRange{
						Offset: cm.BloomFilterOffset,
						Length: padded,
					})
				}
			}

			// Dictionary page (for equality bound filters when all data pages are dict-encoded).
			if !f.col.missing && f.hasBound && len(f.boundVals) > 0 && !f.hasNull && canPruneWithDictionary(cm) {
				dictStart := cm.DictionaryPageOffset
				dictEnd := cm.DataPageOffset
				if dictEnd > dictStart {
					chunkEnd := dictStart + cm.TotalCompressedSize
					paddedEnd := max(dictEnd, min(chunkEnd, dictStart+readBufSize))
					ranges = append(ranges, rangereader.ByteRange{
						Offset: dictStart,
						Length: paddedEnd - dictStart,
					})
				}
			}
		}

		// If any filtered column has a ColumnIndex, also prefetch OffsetIndex for
		// all projected columns in this RG so Wave 3 can fetch only surviving pages!
		if hasFilters && needOffsetForAll {
			for _, ci := range neededCols {
				if ci.leafIndex >= len(rg.Columns) {
					continue
				}
				cc := &rg.Columns[ci.leafIndex]
				if cc.OffsetIndexOffset > 0 && cc.OffsetIndexLength > 0 {
					ranges = append(ranges, rangereader.ByteRange{
						Offset: cc.OffsetIndexOffset,
						Length: int64(cc.OffsetIndexLength),
					})
				}
			}
		}
	}
	return ranges
}

// pruneRowGroupTier2 evaluates Bloom filters, dictionary pages, and Page Indexes
// (all already in RAM from Wave 2) for one row group. Returns the surviving row
// intervals within the row group (empty slice means the row group is pruned)
// plus any opened FilePages (keyed by leafIndex) whose dictionary was already
// decoded so scanFile can reuse them without re-decoding.
func pruneRowGroupTier2(
	ctx context.Context,
	pf *parquet.File,
	reader io.ReaderAt,
	cachedReader io.ReaderAt,
	rgIdx int,
	filters []colFilter,
) ([]rowInterval, map[int]*parquet.FilePages, error) {
	meta := pf.Metadata()
	rgMeta := &meta.RowGroups[rgIdx]
	numRows := rgMeta.NumRows
	if numRows == 0 {
		return nil, nil, nil
	}
	rg := pf.RowGroups()[rgIdx]
	chunks := rg.ColumnChunks()

	intervals := []rowInterval{{start: 0, end: numRows}}
	var openedPages map[int]*parquet.FilePages
	closeOpened := func() {
		for _, fp := range openedPages {
			_ = fp.Close()
		}
		openedPages = nil
	}

	for i := range filters {
		f := &filters[i]
		if f.col.missing {
			if len(f.ranges) > 0 || (f.hasBound && !f.hasNull) {
				closeOpened()
				return nil, nil, nil
			}
			continue
		}
		if f.col.leafIndex >= len(chunks) {
			continue
		}
		cc := chunks[f.col.leafIndex]
		fcc, isFileChunk := cc.(*parquet.FileColumnChunk)
		ccMeta := &rgMeta.Columns[f.col.leafIndex]
		cm := &ccMeta.MetaData

		// 1. Bloom filter check (for bound values when BloomFilterLength > 0).
		// Skip kindBytes (non-UTF8 bytes hex-encode to strings in Datalog, so
		// raw Bloom checks would false-prune), kindJSON (raw JSON byte formatting
		// differs from parsed values), and high-cardinality sets.
		//
		// IMPORTANT: parquet-go's FileColumnChunk.BloomFilterFrom caches the
		// returned *FileBloomFilter (including the io.ReaderAt passed to it)
		// inside the FileColumnChunk for the lifetime of *parquet.File. Passing
		// a per-query ctxReaderAt would permanently poison the cached filter
		// once the first query's context is canceled! Use the long-lived
		// cachedReader (fh.cache / fh.rawSrc, already prefetched under ctx in
		// Wave 2) and check ctx.Err() explicitly before probing.
		if f.col.kind != kindBytes && f.col.kind != kindJSON && f.hasBound && len(f.boundVals) > 0 && len(f.boundVals) <= maxBloomProbes && !f.hasNull && cm.BloomFilterOffset > 0 && cm.BloomFilterLength > 0 {
			if err := ctx.Err(); err != nil {
				closeOpened()
				return nil, nil, err
			}
			var bf parquet.BloomFilter
			if isFileChunk && cachedReader != nil {
				fbf, err := fcc.BloomFilterFrom(cachedReader)
				if err != nil {
					closeOpened()
					return nil, nil, fmt.Errorf("read bloom filter on %s: %w", f.col.name, err)
				}
				if fbf != nil {
					bf = fbf
				}
			} else {
				bf = cc.BloomFilter()
			}
			if bf != nil {
				anyHit := false
				for _, bv := range f.boundVals {
					if err := ctx.Err(); err != nil {
						closeOpened()
						return nil, nil, err
					}
					if isNaNConstant(bv) {
						anyHit = true
						break
					}
					pv, ok := f.col.constantToParquetValue(bv)
					if !ok {
						continue
					}
					hit, err := bf.Check(pv)
					if err != nil {
						closeOpened()
						return nil, nil, fmt.Errorf("bloom filter check on %s: %w", f.col.name, err)
					}
					if hit {
						anyHit = true
						break
					}
					// IEEE 754 +0.0 == -0.0, but their raw bits hash differently
					// in Parquet xxHash64 Bloom filters; probe both signs of zero.
					if f.col.kind == kindFloat32 && pv.Float() == 0 {
						negZero := parquet.FloatValue(float32(math.Copysign(0, -1)))
						hit, err := bf.Check(negZero)
						if err != nil {
							closeOpened()
							return nil, nil, fmt.Errorf("bloom filter check on %s: %w", f.col.name, err)
						}
						if hit {
							anyHit = true
							break
						}
					} else if f.col.kind == kindFloat64 && pv.Double() == 0 {
						negZero := parquet.DoubleValue(math.Copysign(0, -1))
						hit, err := bf.Check(negZero)
						if err != nil {
							closeOpened()
							return nil, nil, fmt.Errorf("bloom filter check on %s: %w", f.col.name, err)
						}
						if hit {
							anyHit = true
							break
						}
					}
				}
				if !anyHit {
					closeOpened()
					return nil, nil, nil
				}
			}
		}

		// 2. Dictionary page short-circuit (only when all data pages use dictionary).
		if f.hasBound && len(f.boundVals) > 0 && !f.hasNull && canPruneWithDictionary(cm) {
			var fp *parquet.FilePages
			if isFileChunk && reader != nil {
				fp = fcc.PagesFrom(reader)
			} else if p, ok := cc.Pages().(*parquet.FilePages); ok {
				fp = p
			}
			if fp != nil {
				dict, err := fp.ReadDictionary()
				if err != nil {
					_ = fp.Close()
					closeOpened()
					return nil, nil, fmt.Errorf("read dictionary for %s: %w", f.col.name, err)
				}
				if dict != nil {
					anyHit := false
					dictLen := dict.Len()
					for di := range dictLen {
						dv := f.col.valueToConstant(dict.Index(int32(di)))
						if f.matchValue(dv) {
							anyHit = true
							break
						}
					}
					if !anyHit {
						_ = fp.Close()
						closeOpened()
						return nil, nil, nil
					}
				}
				// Retain fp so scanFile reuses the already-decoded dictionary.
				if openedPages == nil {
					openedPages = make(map[int]*parquet.FilePages)
				}
				if prev, dup := openedPages[f.col.leafIndex]; dup {
					_ = prev.Close()
				}
				openedPages[f.col.leafIndex] = fp
			}
		}

		// 3. Page Index (ColumnIndex + OffsetIndex) pruning.
		// Disabled for kindBytes (hex-encoded non-UTF8 bytes do not follow raw
		// byte order), kindJSON (raw JSON text order does not match parsed values),
		// and unsupported ColumnOrders.
		// Pass the long-lived cachedReader (not per-query ctxReaderAt) so no
		// FileColumnChunk metadata method can ever retain a short-lived context.
		if f.col.kind != kindBytes && f.col.kind != kindJSON && columnOrderUsable(meta, f.col.leafIndex) && ccMeta.ColumnIndexOffset > 0 && ccMeta.OffsetIndexOffset > 0 {
			if err := ctx.Err(); err != nil {
				closeOpened()
				return nil, nil, err
			}
			var (
				colIdx parquet.ColumnIndex
				offIdx parquet.OffsetIndex
				err    error
			)
			if isFileChunk && cachedReader != nil {
				colIdx, err = fcc.ColumnIndexFrom(cachedReader)
				if err != nil {
					closeOpened()
					return nil, nil, fmt.Errorf("read column index for %s: %w", f.col.name, err)
				}
				offIdx, err = fcc.OffsetIndexFrom(cachedReader)
				if err != nil {
					closeOpened()
					return nil, nil, fmt.Errorf("read offset index for %s: %w", f.col.name, err)
				}
			} else {
				colIdx, err = cc.ColumnIndex()
				if err != nil {
					closeOpened()
					return nil, nil, fmt.Errorf("read column index for %s: %w", f.col.name, err)
				}
				offIdx, err = cc.OffsetIndex()
				if err != nil {
					closeOpened()
					return nil, nil, fmt.Errorf("read offset index for %s: %w", f.col.name, err)
				}
			}
			nPages := min(colIdx.NumPages(), offIdx.NumPages())
			var colIntervals []rowInterval
			for p := range nPages {
				pageStart := offIdx.FirstRowIndex(p)
				pageEnd := numRows
				if p+1 < nPages {
					pageEnd = offIdx.FirstRowIndex(p + 1)
				}
				// DataPage V1 multi-page repeated row: next page starts at the
				// same row index, so this page contributes to [pageStart, pageStart+1).
				if pageEnd == pageStart {
					pageEnd = min(pageStart+1, numRows)
				}
				if pageEnd <= pageStart {
					continue
				}
				if colIdx.NullPage(p) {
					if len(f.ranges) == 0 && (!f.hasBound || f.hasNull) {
						colIntervals = append(colIntervals, rowInterval{start: pageStart, end: pageEnd})
					}
					continue
				}
				minC := f.col.valueToConstant(colIdx.MinValue(p))
				maxC := f.col.valueToConstant(colIdx.MaxValue(p))
				// Conservatively assume nulls may exist on optional columns because
				// ColumnIndex.null_counts is optional in Parquet.
				hasNulls := f.col.optional || colIdx.NullCount(p) > 0
				if f.overlapsMinMax(minC, maxC, hasNulls) {
					colIntervals = append(colIntervals, rowInterval{start: pageStart, end: pageEnd})
				}
			}
			intervals = intersectIntervals(intervals, mergeIntervals(colIntervals))
			if len(intervals) == 0 {
				closeOpened()
				return nil, nil, nil
			}
		}
	}

	return intervals, openedPages, nil
}

func columnOrderUsable(meta *format.FileMetaData, leafIndex int) bool {
	if meta != nil && leafIndex < len(meta.ColumnOrders) && meta.ColumnOrders[leafIndex].Value != nil {
		switch meta.ColumnOrders[leafIndex].Value.(type) {
		case *format.TypeDefinedOrder, *format.IEEE754TotalOrder:
			return true
		default:
			return false
		}
	}
	return true
}

// collectWave3Ranges gathers the exact byte ranges of surviving data pages (and
// dictionary pages) for all needed columns across surviving row groups.
func collectWave3Ranges(
	ctx context.Context,
	pf *parquet.File,
	cachedReader io.ReaderAt,
	surviving map[int][]rowInterval,
	rgOrder []int,
	neededCols []columnInfo,
) ([]rangereader.ByteRange, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta := pf.Metadata()
	var ranges []rangereader.ByteRange

	for _, rgIdx := range rgOrder {
		intervals := surviving[rgIdx]
		if len(intervals) == 0 {
			continue
		}
		rgMeta := &meta.RowGroups[rgIdx]
		numRows := rgMeta.NumRows
		rg := pf.RowGroups()[rgIdx]
		chunks := rg.ColumnChunks()

		for _, ci := range neededCols {
			if ci.missing || ci.leafIndex >= len(chunks) {
				continue
			}
			ccMeta := &rgMeta.Columns[ci.leafIndex]
			cm := &ccMeta.MetaData
			baseOff := cm.DataPageOffset
			if cm.DictionaryPageOffset > 0 {
				baseOff = cm.DictionaryPageOffset
			}
			chunkEnd := baseOff + cm.TotalCompressedSize

			// Check if we can fetch only the surviving pages via OffsetIndex.
			fullRG := len(intervals) == 1 && intervals[0].start == 0 && intervals[0].end == numRows
			if !fullRG && ccMeta.OffsetIndexOffset > 0 {
				var (
					offIdx parquet.OffsetIndex
					err    error
				)
				if fcc, ok := chunks[ci.leafIndex].(*parquet.FileColumnChunk); ok && cachedReader != nil {
					offIdx, err = fcc.OffsetIndexFrom(cachedReader)
				} else {
					offIdx, err = chunks[ci.leafIndex].OffsetIndex()
				}
				if err == nil && offIdx.NumPages() > 0 {
					// Include dictionary page if the chunk has one.
					if cm.DictionaryPageOffset > 0 && cm.DataPageOffset > cm.DictionaryPageOffset {
						dictEnd := max(cm.DataPageOffset, min(chunkEnd, cm.DictionaryPageOffset+readBufSize))
						ranges = append(ranges, rangereader.ByteRange{
							Offset: cm.DictionaryPageOffset,
							Length: dictEnd - cm.DictionaryPageOffset,
						})
					}
					nPages := offIdx.NumPages()
					for p := range nPages {
						pStart := offIdx.FirstRowIndex(p)
						pEnd := numRows
						if p+1 < nPages {
							pEnd = offIdx.FirstRowIndex(p + 1)
						}
						if pEnd == pStart {
							pEnd = min(pStart+1, numRows)
						}
						if pEnd > pStart && intervalsOverlap(intervals, rowInterval{start: pStart, end: pEnd}) {
							off := offIdx.Offset(p)
							sz := offIdx.CompressedPageSize(p)
							paddedEnd := max(off+sz, min(chunkEnd, off+readBufSize))
							ranges = append(ranges, rangereader.ByteRange{
								Offset: off,
								Length: paddedEnd - off,
							})
						}
					}
					continue
				}
			}

			// Fallback: prefetch the whole column chunk for this needed column.
			if cm.TotalCompressedSize > 0 {
				ranges = append(ranges, rangereader.ByteRange{
					Offset: baseOff,
					Length: cm.TotalCompressedSize,
				})
			}
		}
	}
	return ranges, nil
}

func mergeIntervals(in []rowInterval) []rowInterval {
	if len(in) <= 1 {
		return in
	}
	sort.Slice(in, func(i, j int) bool { return in[i].start < in[j].start })
	out := in[:0]
	cur := in[0]
	for _, iv := range in[1:] {
		if iv.start <= cur.end {
			if iv.end > cur.end {
				cur.end = iv.end
			}
		} else {
			out = append(out, cur)
			cur = iv
		}
	}
	return append(out, cur)
}

func intersectIntervals(a, b []rowInterval) []rowInterval {
	var out []rowInterval
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		start := max(a[i].start, b[j].start)
		end := min(a[i].end, b[j].end)
		if start < end {
			out = append(out, rowInterval{start: start, end: end})
		}
		if a[i].end < b[j].end {
			i++
		} else {
			j++
		}
	}
	return out
}

func intervalsOverlap(sorted []rowInterval, target rowInterval) bool {
	for _, iv := range sorted {
		if iv.end <= target.start {
			continue
		}
		if iv.start >= target.end {
			return false
		}
		return true
	}
	return false
}
