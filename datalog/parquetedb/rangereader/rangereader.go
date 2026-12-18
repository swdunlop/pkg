// Package rangereader provides S3-friendly byte-range coalescing, parallel wave
// prefetching, and extent caching over an io.ReaderAt source.
package rangereader

import (
	"context"
	"fmt"
	"io"
	"sort"
	"sync"
)

// ByteRange identifies a half-open byte interval [Offset, Offset+Length).
type ByteRange struct {
	Offset int64
	Length int64
}

// End returns Offset + Length.
func (r ByteRange) End() int64 { return r.Offset + r.Length }

// RangeSource is implemented by S3/HTTP range clients, local files, and s3sim.
type RangeSource interface {
	io.ReaderAt
	Size() int64
}

// RangePrefetcher fetches multiple byte ranges concurrently (after subtracting
// already-cached bytes and coalescing nearby ranges) into an in-memory cache so
// subsequent io.ReaderAt calls hit RAM with zero extra GETs.
type RangePrefetcher interface {
	Prefetch(ctx context.Context, ranges []ByteRange) error
}

// BatchReader is an optional interface implemented by RangeSource backends
// (such as s3sim or an S3 client) that execute a batch of disjoint byte ranges
// in parallel as a single wave.
type BatchReader interface {
	ReadRanges(ctx context.Context, ranges []ByteRange) ([][]byte, error)
}

// Options configures a Cache. Zero values select sensible S3 defaults.
type Options struct {
	// TailBytes is the number of trailing bytes fetched by PrefetchTail when
	// the file exceeds SmallFileThreshold. Default: 64 KiB.
	TailBytes int64
	// SmallFileThreshold causes PrefetchTail to fetch the entire file in 1 GET
	// when Size() <= SmallFileThreshold. Default: 256 KiB.
	SmallFileThreshold int64
	// MaxGap merges adjacent uncached ranges whose separating gap is <= MaxGap.
	// Default: 64 KiB.
	MaxGap int64
	// MaxChunk caps the byte size of any single coalesced GET. Default: 4 MiB.
	MaxChunk int64
	// MaxCacheBytes bounds the total cached bytes retained in RAM (LRU evicted
	// when exceeded). <= 0 defaults to 64 MiB.
	MaxCacheBytes int64
	// MaxConcurrency caps concurrent ReadAt calls when the underlying source
	// does not implement BatchReader. Default: 16.
	MaxConcurrency int
}

func (o Options) withDefaults() Options {
	if o.TailBytes <= 0 {
		o.TailBytes = 128 << 10
	}
	if o.SmallFileThreshold <= 0 {
		o.SmallFileThreshold = 256 << 10
	}
	if o.MaxGap < 0 {
		o.MaxGap = 0
	} else if o.MaxGap == 0 {
		o.MaxGap = 128 << 10
	}
	if o.MaxChunk <= 0 {
		o.MaxChunk = 4 << 20
	}
	if o.MaxCacheBytes <= 0 {
		o.MaxCacheBytes = 64 << 20
	}
	if o.MaxConcurrency <= 0 {
		o.MaxConcurrency = 16
	}
	return o
}

type cachedExtent struct {
	offset  int64
	data    []byte
	lastUse uint64
}

func (e cachedExtent) end() int64 { return e.offset + int64(len(e.data)) }

// Cache wraps a RangeSource with extent caching, interval subtraction (so no
// byte range is fetched twice while cached), range coalescing, and parallel
// wave prefetching.
type Cache struct {
	src  RangeSource
	size int64
	opts Options

	mu          sync.Mutex
	extents     []cachedExtent // sorted by offset, strictly disjoint
	cachedBytes int64
	clock       uint64
}

var (
	_ RangeSource     = (*Cache)(nil)
	_ RangePrefetcher = (*Cache)(nil)
)

// NewCache creates a Cache over src.
func NewCache(src RangeSource, opts Options) *Cache {
	return &Cache{
		src:  src,
		size: src.Size(),
		opts: opts.withDefaults(),
	}
}

// Size implements RangeSource.
func (c *Cache) Size() int64 { return c.size }

// MaxCacheBytes returns the configured LRU byte budget of this cache.
func (c *Cache) MaxCacheBytes() int64 { return c.opts.MaxCacheBytes }

// PrefetchTail fetches either the entire file (when Size() <= SmallFileThreshold)
// or the final TailBytes in a single GET, caching it so footer/metadata reads
// and small Parquet tables require only 1 S3 round trip.
func (c *Cache) PrefetchTail(ctx context.Context) error {
	if c.size <= 0 {
		return nil
	}
	if c.size <= c.opts.SmallFileThreshold {
		return c.Prefetch(ctx, []ByteRange{{Offset: 0, Length: c.size}})
	}
	n := min(c.opts.TailBytes, c.size)
	return c.Prefetch(ctx, []ByteRange{{Offset: c.size - n, Length: n}})
}

// Prefetch fetches all requested byte ranges not yet cached, coalescing nearby
// uncached gaps and issuing them in one parallel wave.
func (c *Cache) Prefetch(ctx context.Context, ranges []ByteRange) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ranges) == 0 || c.size <= 0 {
		return nil
	}

	normalized := normalizeRanges(ranges, c.size)
	if len(normalized) == 0 {
		return nil
	}

	c.mu.Lock()
	missing := c.subtractCachedLocked(normalized)
	c.mu.Unlock()
	if len(missing) == 0 {
		return nil
	}

	// Coalesce missing intervals while avoiding merging across already-cached
	// intervals that would cause overlapping re-fetches!
	c.mu.Lock()
	coalesced := c.coalesceWithoutOverlapLocked(missing)
	c.mu.Unlock()
	if len(coalesced) == 0 {
		return nil
	}

	chunks, err := c.fetchBatch(ctx, coalesced)
	if err != nil {
		return err
	}

	c.mu.Lock()
	for i, r := range coalesced {
		c.insertExtentLocked(r.Offset, chunks[i])
	}
	c.evictLocked()
	c.mu.Unlock()
	return nil
}

// ReadAt implements io.ReaderAt, serving cached bytes from RAM and fetching
// only uncached sub-ranges from the backing source.
func (c *Cache) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("rangereader: negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= c.size {
		return 0, io.EOF
	}

	want := int64(len(p))
	var eof bool
	if off+want > c.size {
		want = c.size - off
		eof = true
	}

	req := ByteRange{Offset: off, Length: want}

	c.mu.Lock()
	missing := c.subtractCachedLocked([]ByteRange{req})
	c.mu.Unlock()

	if len(missing) > 0 {
		c.mu.Lock()
		coalesced := c.coalesceWithoutOverlapLocked(missing)
		c.mu.Unlock()
		chunks, err := c.fetchBatch(context.Background(), coalesced)
		if err != nil {
			return 0, err
		}
		c.mu.Lock()
		for i, r := range coalesced {
			c.insertExtentLocked(r.Offset, chunks[i])
		}
		c.evictLocked()
		c.mu.Unlock()
	}

	c.mu.Lock()
	copied := c.copyFromCacheLocked(p[:want], off)
	c.mu.Unlock()

	if int64(copied) < want {
		// Rare case: an extent was evicted immediately because MaxCacheBytes < want.
		n, err := c.src.ReadAt(p[:want], off)
		if err != nil && err != io.EOF {
			return n, err
		}
		if eof {
			return n, io.EOF
		}
		return n, nil
	}

	if eof {
		return copied, io.EOF
	}
	return copied, nil
}

func (c *Cache) fetchBatch(ctx context.Context, ranges []ByteRange) ([][]byte, error) {
	if br, ok := c.src.(BatchReader); ok {
		return br.ReadRanges(ctx, ranges)
	}
	out := make([][]byte, len(ranges))
	if len(ranges) == 1 {
		buf := make([]byte, ranges[0].Length)
		n, err := c.src.ReadAt(buf, ranges[0].Offset)
		if err != nil && err != io.EOF {
			return nil, err
		}
		out[0] = buf[:n]
		return out, nil
	}

	sem := make(chan struct{}, c.opts.MaxConcurrency)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error

	for i, r := range ranges {
		if err := ctx.Err(); err != nil {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(idx int, br ByteRange) {
			defer wg.Done()
			defer func() { <-sem }()
			buf := make([]byte, br.Length)
			n, err := c.src.ReadAt(buf, br.Offset)
			if err != nil && err != io.EOF {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			out[idx] = buf[:n]
		}(i, r)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// normalizeRanges clamps ranges to [0, size), drops empty ones, sorts by offset,
// and merges overlapping or directly adjacent intervals.
func normalizeRanges(ranges []ByteRange, size int64) []ByteRange {
	clamped := make([]ByteRange, 0, len(ranges))
	for _, r := range ranges {
		if r.Length <= 0 {
			continue
		}
		start := max(r.Offset, int64(0))
		end := min(r.End(), size)
		if end <= start {
			continue
		}
		clamped = append(clamped, ByteRange{Offset: start, Length: end - start})
	}
	if len(clamped) == 0 {
		return nil
	}
	sort.Slice(clamped, func(i, j int) bool {
		if clamped[i].Offset != clamped[j].Offset {
			return clamped[i].Offset < clamped[j].Offset
		}
		return clamped[i].Length < clamped[j].Length
	})
	merged := clamped[:0]
	cur := clamped[0]
	for _, r := range clamped[1:] {
		if r.Offset <= cur.End() {
			if r.End() > cur.End() {
				cur.Length = r.End() - cur.Offset
			}
		} else {
			merged = append(merged, cur)
			cur = r
		}
	}
	merged = append(merged, cur)
	return merged
}

// subtractCachedLocked returns the sorted, disjoint sub-ranges of reqs that are
// not covered by c.extents.
func (c *Cache) subtractCachedLocked(reqs []ByteRange) []ByteRange {
	if len(c.extents) == 0 {
		return reqs
	}
	var missing []ByteRange
	ei := 0
	for _, r := range reqs {
		cur := r.Offset
		end := r.End()
		// Advance extents that end at or before cur.
		for ei < len(c.extents) && c.extents[ei].end() <= cur {
			ei++
		}
		j := ei
		for j < len(c.extents) && cur < end {
			ext := c.extents[j]
			if ext.offset >= end {
				break
			}
			if ext.offset > cur {
				missing = append(missing, ByteRange{Offset: cur, Length: ext.offset - cur})
			}
			if ext.end() > cur {
				cur = ext.end()
			}
			j++
		}
		if cur < end {
			missing = append(missing, ByteRange{Offset: cur, Length: end - cur})
		}
	}
	return missing
}

// coalesceWithoutOverlapLocked merges nearby missing ranges whose gap is
// <= MaxGap and whose combined length is <= MaxChunk, EXCEPT when a cached
// extent lies inside the gap (which would otherwise re-fetch cached bytes and
// violate OverlapBytes == 0). Ranges larger than MaxChunk are split into
// MaxChunk-sized pieces.
func (c *Cache) coalesceWithoutOverlapLocked(missing []ByteRange) []ByteRange {
	if len(missing) == 0 {
		return nil
	}
	var out []ByteRange
	cur := missing[0]
	flush := func(r ByteRange) {
		for r.Length > c.opts.MaxChunk {
			out = append(out, ByteRange{Offset: r.Offset, Length: c.opts.MaxChunk})
			r.Offset += c.opts.MaxChunk
			r.Length -= c.opts.MaxChunk
		}
		if r.Length > 0 {
			out = append(out, r)
		}
	}

	for _, next := range missing[1:] {
		gap := next.Offset - cur.End()
		combinedLen := next.End() - cur.Offset
		if gap <= c.opts.MaxGap && combinedLen <= c.opts.MaxChunk && !c.hasCachedInGapLocked(cur.End(), next.Offset) {
			cur.Length = combinedLen
		} else {
			flush(cur)
			cur = next
		}
	}
	flush(cur)
	return out
}

func (c *Cache) hasCachedInGapLocked(start, end int64) bool {
	if start >= end || len(c.extents) == 0 {
		return false
	}
	idx := sort.Search(len(c.extents), func(i int) bool {
		return c.extents[i].end() > start
	})
	return idx < len(c.extents) && c.extents[idx].offset < end
}

// insertExtentLocked inserts [offset, offset+len(data)) into c.extents,
// preserving sortedness and disjointness.
func (c *Cache) insertExtentLocked(offset int64, data []byte) {
	if len(data) == 0 {
		return
	}
	c.clock++
	// Trim any overlap against existing extents (defensive against concurrent
	// Prefetch/ReadAt races).
	segs := c.subtractCachedLocked([]ByteRange{{Offset: offset, Length: int64(len(data))}})
	for _, seg := range segs {
		sliceStart := seg.Offset - offset
		segBytes := make([]byte, seg.Length)
		copy(segBytes, data[sliceStart:sliceStart+seg.Length])
		ext := cachedExtent{offset: seg.Offset, data: segBytes, lastUse: c.clock}
		idx := sort.Search(len(c.extents), func(i int) bool {
			return c.extents[i].offset >= ext.offset
		})
		c.extents = append(c.extents, cachedExtent{})
		copy(c.extents[idx+1:], c.extents[idx:])
		c.extents[idx] = ext
		c.cachedBytes += int64(len(segBytes))
	}
}

func (c *Cache) evictLocked() {
	for c.cachedBytes > c.opts.MaxCacheBytes && len(c.extents) > 1 {
		victim := 0
		for i := 1; i < len(c.extents); i++ {
			if c.extents[i].lastUse < c.extents[victim].lastUse {
				victim = i
			}
		}
		c.cachedBytes -= int64(len(c.extents[victim].data))
		c.extents = append(c.extents[:victim], c.extents[victim+1:]...)
	}
}

func (c *Cache) copyFromCacheLocked(dst []byte, off int64) int {
	c.clock++
	wantEnd := off + int64(len(dst))
	idx := sort.Search(len(c.extents), func(i int) bool {
		return c.extents[i].end() > off
	})
	cur := off
	copied := 0
	for i := idx; i < len(c.extents) && cur < wantEnd; i++ {
		ext := &c.extents[i]
		if ext.offset > cur {
			break // gap: incomplete cache coverage
		}
		ext.lastUse = c.clock
		srcStart := cur - ext.offset
		take := min(wantEnd, ext.end()) - cur
		copy(dst[copied:copied+int(take)], ext.data[srcStart:srcStart+take])
		copied += int(take)
		cur += take
	}
	return copied
}
