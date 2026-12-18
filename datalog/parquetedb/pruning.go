package parquetedb

import (
	"fmt"
	"sort"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"swdunlop.dev/pkg/datalog"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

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
					if cMax, ok := compareConstants(f.sortedNonNull[idx], maxC); ok && cMax <= 0 {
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
					if _, isBool := minC.(datalog.Bool); isBool {
						if bv == minC || bv == maxC {
							anyCouldMatch = true
							break
						}
						continue
					}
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
		hasNulls := stats.NullCount > 0 || cm.NumValues == 0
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
			if cc.ColumnIndexOffset > 0 && cc.ColumnIndexLength > 0 {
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

			// Bloom filter (for equality bound filters when BloomFilterOffset is present).
			if f.hasBound && len(f.boundVals) > 0 && cm.BloomFilterOffset > 0 {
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
			if f.hasBound && len(f.boundVals) > 0 && canPruneWithDictionary(cm) {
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
// intervals within the row group (empty slice means the row group is pruned).
func pruneRowGroupTier2(
	pf *parquet.File,
	rgIdx int,
	filters []colFilter,
) ([]rowInterval, error) {
	meta := pf.Metadata()
	rgMeta := &meta.RowGroups[rgIdx]
	numRows := rgMeta.NumRows
	if numRows == 0 {
		return nil, nil
	}
	rg := pf.RowGroups()[rgIdx]
	chunks := rg.ColumnChunks()

	intervals := []rowInterval{{start: 0, end: numRows}}

	for i := range filters {
		f := &filters[i]
		if f.col.leafIndex >= len(chunks) {
			continue
		}
		cc := chunks[f.col.leafIndex]
		ccMeta := &rgMeta.Columns[f.col.leafIndex]
		cm := &ccMeta.MetaData

		// 1. Bloom filter check (for bound values when BloomFilterLength > 0).
		if f.hasBound && len(f.boundVals) > 0 && !f.hasNull && cm.BloomFilterOffset > 0 && cm.BloomFilterLength > 0 {
			if bf := cc.BloomFilter(); bf != nil {
				anyHit := false
				for _, bv := range f.boundVals {
					pv, ok := f.col.constantToParquetValue(bv)
					if !ok {
						continue
					}
					hit, err := bf.Check(pv)
					if err != nil {
						return nil, fmt.Errorf("bloom filter check on %s: %w", f.col.name, err)
					}
					if hit {
						anyHit = true
						break
					}
				}
				if !anyHit {
					return nil, nil
				}
			}
		}

		// 2. Dictionary page short-circuit (only when all data pages use dictionary).
		if f.hasBound && len(f.boundVals) > 0 && !f.hasNull && canPruneWithDictionary(cm) {
			pages := cc.Pages()
			if fp, ok := pages.(*parquet.FilePages); ok {
				dict, err := fp.ReadDictionary()
				_ = pages.Close()
				if err != nil {
					return nil, fmt.Errorf("read dictionary for %s: %w", f.col.name, err)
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
						return nil, nil
					}
				}
			} else {
				_ = pages.Close()
			}
		}

		// 3. Page Index (ColumnIndex + OffsetIndex) pruning.
		if ccMeta.ColumnIndexOffset > 0 && ccMeta.OffsetIndexOffset > 0 {
			colIdx, err := cc.ColumnIndex()
			if err != nil {
				return nil, fmt.Errorf("read column index for %s: %w", f.col.name, err)
			}
			offIdx, err := cc.OffsetIndex()
			if err != nil {
				return nil, fmt.Errorf("read offset index for %s: %w", f.col.name, err)
			}
			nPages := min(colIdx.NumPages(), offIdx.NumPages())
			var colIntervals []rowInterval
			for p := range nPages {
				pageStart := offIdx.FirstRowIndex(p)
				pageEnd := numRows
				if p+1 < nPages {
					pageEnd = offIdx.FirstRowIndex(p + 1)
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
				hasNulls := colIdx.NullCount(p) > 0
				if f.overlapsMinMax(minC, maxC, hasNulls) {
					colIntervals = append(colIntervals, rowInterval{start: pageStart, end: pageEnd})
				}
			}
			intervals = intersectIntervals(intervals, mergeIntervals(colIntervals))
			if len(intervals) == 0 {
				return nil, nil
			}
		}
	}

	return intervals, nil
}

// collectWave3Ranges gathers the exact byte ranges of surviving data pages (and
// dictionary pages) for all needed columns across surviving row groups.
func collectWave3Ranges(
	pf *parquet.File,
	surviving map[int][]rowInterval,
	rgOrder []int,
	neededCols []columnInfo,
) ([]rangereader.ByteRange, error) {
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
			if ci.leafIndex >= len(chunks) {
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
				offIdx, err := chunks[ci.leafIndex].OffsetIndex()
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
						if intervalsOverlap(intervals, rowInterval{start: pStart, end: pEnd}) {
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
