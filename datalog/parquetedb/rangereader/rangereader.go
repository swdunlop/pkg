// Package rangereader provides S3-friendly byte-range coalescing, parallel wave
// prefetching, and extent caching over an io.ReaderAt source.
package rangereader

import (
	"context"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
)

// ByteRange identifies a half-open byte interval [Offset, Offset+Length).
type ByteRange struct {
	Offset int64
	Length int64
}

// End returns Offset + Length.
func (r ByteRange) End() int64 { return r.Offset + r.Length }

// Source is implemented by S3/HTTP range clients, local files, and zip readers.
type Source interface {
	io.ReaderAt
	Size() int64
}

// BatchReader is an optional interface implemented by Source backends
// (such as an S3 client) that execute a batch of disjoint byte ranges
// in parallel as a single wave.
type BatchReader interface {
	ReadRanges(ctx context.Context, ranges []ByteRange) ([][]byte, error)
}

// Options configures a Cache. Zero values select sensible S3 defaults; negative
// values disable optional behaviors where noted.
type Options struct {
	// TailBytes is the number of trailing bytes fetched by PrefetchTail when
	// the file exceeds SmallFileThreshold. Default: 128 KiB.
	TailBytes int64
	// SmallFileThreshold causes PrefetchTail to fetch the entire file in 1 GET
	// when Size() <= SmallFileThreshold. Default: 256 KiB; < 0 disables.
	SmallFileThreshold int64
	// MaxGap merges adjacent uncached ranges whose separating gap is <= MaxGap.
	// Default: 128 KiB; < 0 disables coalescing.
	MaxGap int64
	// MaxChunk caps the byte size of any single coalesced GET. Default: 4 MiB.
	MaxChunk int64
	// MaxCacheBytes bounds the total cached bytes retained in RAM (LRU evicted
	// when exceeded). <= 0 defaults to 64 MiB. Ignored when Budget is set.
	MaxCacheBytes int64
	// Budget optionally shares a single LRU byte limit across multiple Caches
	// (for example, all partition files in one parquetedb.Database).
	Budget *Budget
	// MaxConcurrency caps concurrent ReadAt calls when the underlying source
	// does not implement BatchReader. Default: 16.
	MaxConcurrency int
}

func (o Options) withDefaults() Options {
	if o.TailBytes <= 0 {
		o.TailBytes = 128 << 10
	}
	if o.SmallFileThreshold < 0 {
		o.SmallFileThreshold = 0
	} else if o.SmallFileThreshold == 0 {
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

// Budget enforces a shared LRU byte limit across multiple [Cache] instances.
// Lock order is strictly Budget.mu -> Cache.mu so eviction cannot deadlock.
type Budget struct {
	mu     sync.Mutex
	limit  int64
	total  int64
	caches map[*Cache]struct{}
	clock  atomic.Uint64
}

// NewBudget creates a shared byte budget. Values <= 0 default to 64 MiB.
func NewBudget(limit int64) *Budget {
	if limit <= 0 {
		limit = 64 << 20
	}
	return &Budget{
		limit:  limit,
		caches: make(map[*Cache]struct{}),
	}
}

// Limit returns the maximum cached bytes permitted across all participating caches.
func (b *Budget) Limit() int64 { return b.limit }

// Bytes returns the current total bytes cached across all participating caches.
func (b *Budget) Bytes() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.total
}

// Remove detaches c from b and subtracts any bytes c was contributing to b.
// Called by [Cache.Close] so closed caches do not remain pinned in b.
func (b *Budget) Remove(c *Cache) {
	if b == nil || c == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.caches[c]; !ok {
		return
	}
	freed := c.clearAll()
	delete(b.caches, c)
	b.total -= freed
	if b.total < 0 {
		b.total = 0
	}
}

func (b *Budget) account(caller *Cache, added int64) {
	if added == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.caches[caller] = struct{}{}
	b.total += added
	for b.total > b.limit {
		var victim *Cache
		var oldestUse uint64
		for cand := range b.caches {
			// Protect the caller's own last remaining extent (the range it
			// just inserted), while allowing idle sibling caches to be evicted
			// down to zero extents so N-file fleets cannot bypass b.limit.
			minKeep := 0
			if cand == caller {
				minKeep = 1
			}
			use, ok := cand.peekOldest(minKeep)
			if !ok {
				continue
			}
			if victim == nil || use < oldestUse {
				victim = cand
				oldestUse = use
			}
		}
		if victim == nil {
			break
		}
		minKeep := 0
		if victim == caller {
			minKeep = 1
		}
		freed := victim.evictOldest(minKeep)
		if freed == 0 {
			break
		}
		b.total -= freed
	}
}

// Cache wraps a Source with extent caching, interval subtraction (so no
// byte range is fetched twice while cached), range coalescing, and parallel
// wave prefetching.
type Cache struct {
	src  Source
	size int64
	opts Options

	mu          sync.Mutex
	extents     []cachedExtent // sorted by offset, strictly disjoint
	cachedBytes int64
	clock       uint64
}

var _ Source = (*Cache)(nil)

// NewCache creates a Cache over src.
//
// Lifecycle: Cache retains src for its lifetime, invokes src.ReadAt (and
// [BatchReader.ReadRanges] when implemented) concurrently, and NEVER closes
// src. The caller retains closing ownership of src and should call [Cache.Close]
// when discarding a Cache participating in a shared [Budget] so its cached
// extents and budget registration are released.
func NewCache(src Source, opts Options) *Cache {
	return &Cache{
		src:  src,
		size: src.Size(),
		opts: opts.withDefaults(),
	}
}

// Close releases all cached extents held by c and unregisters c from any
// shared [Budget]. Close does not close the underlying [Source]; the caller
// owns closing src.
func (c *Cache) Close() error {
	if c == nil {
		return nil
	}
	if c.opts.Budget != nil {
		c.opts.Budget.Remove(c)
		return nil
	}
	c.clearAll()
	return nil
}

func (c *Cache) clearAll() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	freed := c.cachedBytes
	c.extents = nil
	c.cachedBytes = 0
	return freed
}

func (c *Cache) nextClockLocked() uint64 {
	if c.opts.Budget != nil {
		return c.opts.Budget.clock.Add(1)
	}
	c.clock++
	return c.clock
}

// Size implements Source.
func (c *Cache) Size() int64 { return c.size }

// MaxCacheBytes returns the configured LRU byte budget of this cache (or its
// shared Budget limit when configured).
func (c *Cache) MaxCacheBytes() int64 {
	if c.opts.Budget != nil {
		return c.opts.Budget.Limit()
	}
	return c.opts.MaxCacheBytes
}

// ContextReader returns an [io.ReaderAt] bound to ctx so scan-scoped readers
// expecting io.ReaderAt (such as parquet-go's FileColumnChunk.PagesFrom)
// propagate cancellation into cache misses.
//
// LIFETIME WARNING: Never pass a ContextReader to any API that caches or
// retains the io.ReaderAt beyond ctx's lifetime (for example parquet.OpenFile,
// FileColumnChunk.BloomFilterFrom, or any long-lived handle): once ctx is
// canceled, the retained reader permanently fails with ctx.Err() for every
// subsequent caller. Instead, prefetch the needed byte ranges under ctx with
// [Cache.Prefetch] and pass the long-lived *Cache directly.
func (c *Cache) ContextReader(ctx context.Context) io.ReaderAt {
	return ctxReaderAt{cache: c, ctx: ctx}
}

type ctxReaderAt struct {
	cache *Cache
	ctx   context.Context
}

func (r ctxReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return r.cache.ReadAtContext(r.ctx, p, off)
}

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

	// Subtract already-cached ranges and coalesce missing gaps under one lock
	// so concurrent Prefetch/ReadAt callers cannot observe a TOCTOU mismatch.
	c.mu.Lock()
	missing := c.subtractCachedLocked(normalized)
	var coalesced []ByteRange
	if len(missing) > 0 {
		coalesced = c.coalesceWithoutOverlapLocked(missing)
	}
	c.mu.Unlock()
	if len(coalesced) == 0 {
		return nil
	}

	chunks, err := c.fetchBatch(ctx, coalesced)
	if err != nil {
		return err
	}

	c.mu.Lock()
	var added int64
	for i, r := range coalesced {
		added += c.insertExtentLocked(r.Offset, chunks[i])
	}
	if c.opts.Budget == nil {
		c.evictLocked()
	}
	c.mu.Unlock()
	if c.opts.Budget != nil {
		c.opts.Budget.account(c, added)
	}
	return nil
}

// ReadAt implements io.ReaderAt, serving cached bytes from RAM and fetching
// only uncached sub-ranges from the backing source.
func (c *Cache) ReadAt(p []byte, off int64) (int, error) {
	return c.ReadAtContext(context.Background(), p, off)
}

// ReadAtContext is like [Cache.ReadAt] but honors ctx cancellation when a cache
// miss must fetch from the backing source.
func (c *Cache) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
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
	var coalesced []ByteRange
	if len(missing) > 0 {
		coalesced = c.coalesceWithoutOverlapLocked(missing)
	}
	c.mu.Unlock()

	var copied int
	if len(coalesced) > 0 {
		chunks, err := c.fetchBatch(ctx, coalesced)
		if err != nil {
			return 0, err
		}
		c.mu.Lock()
		var added int64
		for i, r := range coalesced {
			added += c.insertExtentLocked(r.Offset, chunks[i])
		}
		// Copy into caller's buffer BEFORE eviction/Budget.account can evict
		// the freshly inserted extents under a tight cache budget.
		copied = c.copyFromCacheLocked(p[:want], off)
		if c.opts.Budget == nil {
			c.evictLocked()
		}
		c.mu.Unlock()
		if c.opts.Budget != nil {
			c.opts.Budget.account(c, added)
		}
	} else {
		c.mu.Lock()
		copied = c.copyFromCacheLocked(p[:want], off)
		c.mu.Unlock()
	}

	if int64(copied) < want {
		// Rare case: an extent was evicted concurrently before copyFromCacheLocked.
		// Route through fetchBatch(ctx, ...) so ctx cancellation and BatchReader
		// semantics are preserved (unlike raw c.src.ReadAt).
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		chunks, err := c.fetchBatch(ctx, []ByteRange{{Offset: off, Length: want}})
		if err != nil {
			return 0, err
		}
		n := copy(p[:want], chunks[0])
		if int64(n) < want {
			return n, io.ErrUnexpectedEOF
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
		chunks, err := br.ReadRanges(ctx, ranges)
		if err != nil {
			return nil, err
		}
		if len(chunks) != len(ranges) {
			return nil, fmt.Errorf("rangereader: batch reader returned %d chunks, want %d: %w", len(chunks), len(ranges), io.ErrUnexpectedEOF)
		}
		for i, r := range ranges {
			if int64(len(chunks[i])) != r.Length {
				return nil, fmt.Errorf("rangereader: range %d (offset %d) returned %d bytes, want %d: %w", i, r.Offset, len(chunks[i]), r.Length, io.ErrUnexpectedEOF)
			}
		}
		return chunks, nil
	}
	out := make([][]byte, len(ranges))
	if len(ranges) == 1 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		buf := make([]byte, ranges[0].Length)
		n, err := c.src.ReadAt(buf, ranges[0].Offset)
		if err != nil && err != io.EOF {
			return nil, err
		}
		if int64(n) != ranges[0].Length {
			return nil, fmt.Errorf("rangereader: short read at offset %d: got %d bytes, want %d: %w", ranges[0].Offset, n, ranges[0].Length, io.ErrUnexpectedEOF)
		}
		out[0] = buf
		return out, nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, c.opts.MaxConcurrency)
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

	for i, r := range ranges {
		select {
		case sem <- struct{}{}:
		case <-fetchCtx.Done():
			recordErr(fetchCtx.Err())
			goto wait
		}
		wg.Add(1)
		go func(idx int, br ByteRange) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fetchCtx.Err(); err != nil {
				recordErr(err)
				return
			}
			buf := make([]byte, br.Length)
			n, err := c.src.ReadAt(buf, br.Offset)
			if err != nil && err != io.EOF {
				recordErr(err)
				return
			}
			if int64(n) != br.Length {
				recordErr(fmt.Errorf("rangereader: short read at offset %d: got %d bytes, want %d: %w", br.Offset, n, br.Length, io.ErrUnexpectedEOF))
				return
			}
			out[idx] = buf
		}(i, r)
	}
wait:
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
// preserving sortedness and disjointness. Returns the net bytes added.
func (c *Cache) insertExtentLocked(offset int64, data []byte) int64 {
	if len(data) == 0 {
		return 0
	}
	tick := c.nextClockLocked()
	// Trim any overlap against existing extents (defensive against concurrent
	// Prefetch/ReadAt races).
	segs := c.subtractCachedLocked([]ByteRange{{Offset: offset, Length: int64(len(data))}})
	var added int64
	for _, seg := range segs {
		var segBytes []byte
		if len(segs) == 1 && seg.Offset == offset && seg.Length == int64(len(data)) {
			// Zero overlap: take ownership of freshly-fetched slice without extra copy.
			segBytes = data
		} else {
			sliceStart := seg.Offset - offset
			segBytes = make([]byte, seg.Length)
			copy(segBytes, data[sliceStart:sliceStart+seg.Length])
		}
		ext := cachedExtent{offset: seg.Offset, data: segBytes, lastUse: tick}
		idx := sort.Search(len(c.extents), func(i int) bool {
			return c.extents[i].offset >= ext.offset
		})
		c.extents = append(c.extents, cachedExtent{})
		copy(c.extents[idx+1:], c.extents[idx:])
		c.extents[idx] = ext
		c.cachedBytes += int64(len(segBytes))
		added += int64(len(segBytes))
	}
	return added
}

func (c *Cache) peekOldest(minKeep int) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.extents) <= minKeep {
		return 0, false
	}
	oldest := c.extents[0].lastUse
	for i := 1; i < len(c.extents); i++ {
		if c.extents[i].lastUse < oldest {
			oldest = c.extents[i].lastUse
		}
	}
	return oldest, true
}

func (c *Cache) evictOldest(minKeep int) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.extents) <= minKeep {
		return 0
	}
	victim := 0
	for i := 1; i < len(c.extents); i++ {
		if c.extents[i].lastUse < c.extents[victim].lastUse {
			victim = i
		}
	}
	freed := int64(len(c.extents[victim].data))
	c.cachedBytes -= freed
	c.extents = append(c.extents[:victim], c.extents[victim+1:]...)
	return freed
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
	tick := c.nextClockLocked()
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
		ext.lastUse = tick
		srcStart := cur - ext.offset
		take := min(wantEnd, ext.end()) - cur
		copy(dst[copied:copied+int(take)], ext.data[srcStart:srcStart+take])
		copied += int(take)
		cur += take
	}
	return copied
}
