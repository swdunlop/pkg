// Package s3sim wraps a local *os.File (or any [io.ReaderAt]) to model Amazon S3
// byte-range GET physics in deterministic unit tests, benchmarks, and demos.
package s3sim

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

const tinyReadThreshold = 16 << 10 // 16 KiB

// Config controls S3 latency and throughput modeling.
type Config struct {
	// TTFB is the modeled per-wave round-trip time-to-first-byte. Default: 25ms.
	TTFB time.Duration
	// BytesPerSecond is the modeled per-GET transfer throughput. Default: 80 MB/s.
	BytesPerSecond int64
	// SimulateSleep sleeps for the modeled duration when true. Keep false in
	// fast unit tests; set true for wall-clock latency demos/benchmarks.
	SimulateSleep bool
	// MaxConcurrency caps parallel GETs executed within one wave. Default: 16.
	MaxConcurrency int
}

func (c Config) withDefaults() Config {
	if c.TTFB <= 0 {
		c.TTFB = 25 * time.Millisecond
	}
	if c.BytesPerSecond <= 0 {
		c.BytesPerSecond = 80 * 1024 * 1024
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = 16
	}
	return c
}

// Stats captures exact S3-relevant I/O metrics recorded by ReaderAt.
type Stats struct {
	Gets              int64         // total range GET calls
	Waves             int64         // sequential RTT waves (parallel batch counts as 1 wave per concurrency batch)
	BytesRead         int64         // raw bytes fetched from backing source
	OverlapBytes      int64         // bytes fetched more than once (target: 0)
	TinyReads         int64         // GETs smaller than 16 KiB (excluding full-file reads of tiny files)
	SimulatedDuration time.Duration // sum over waves of TTFB + max-chunk transfer time
}

// ReaderAt wraps a backing [io.ReaderAt] (typically *os.File) and implements
// [rangereader.Source] and [rangereader.BatchReader] while tracking S3 metrics.
//
// Lifecycle: ReaderAt retains src for its lifetime, invokes src.ReadAt
// concurrently from [ReaderAt.ReadRanges], and takes closing ownership of src
// when [ReaderAt.Close] is called (if src implements [io.Closer]).
type ReaderAt struct {
	src  io.ReaderAt
	size int64
	cfg  Config

	mu      sync.Mutex
	stats   Stats
	fetched []rangereader.ByteRange // sorted disjoint union of all fetched intervals
}

var (
	_ rangereader.Source      = (*ReaderAt)(nil)
	_ rangereader.BatchReader = (*ReaderAt)(nil)
)

// NewFile wraps an *os.File with S3 physics accounting. The returned ReaderAt
// retains f and closes it when [ReaderAt.Close] is called.
func NewFile(f *os.File, cfg Config) (*ReaderAt, error) {
	if f == nil {
		return nil, fmt.Errorf("s3sim: nil file")
	}
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("s3sim: stat file: %w", err)
	}
	return New(f, info.Size(), cfg), nil
}

// New wraps any [io.ReaderAt] with known byte size. ReaderAt retains src,
// invokes src.ReadAt concurrently from [ReaderAt.ReadRanges], and closes src
// on [ReaderAt.Close] if src implements [io.Closer].
func New(src io.ReaderAt, size int64, cfg Config) *ReaderAt {
	if size < 0 {
		size = 0
	}
	return &ReaderAt{
		src:  src,
		size: size,
		cfg:  cfg.withDefaults(),
	}
}

// Size implements rangereader.Source.
func (r *ReaderAt) Size() int64 { return r.size }

// Close closes the underlying source if it implements io.Closer.
func (r *ReaderAt) Close() error {
	if c, ok := r.src.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// Stats returns a snapshot of the recorded S3 metrics.
func (r *ReaderAt) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// ResetStats clears all recorded metrics and interval history.
func (r *ReaderAt) ResetStats() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats = Stats{}
	r.fetched = nil
}

// ReadAt implements io.ReaderAt as a single 1-GET, 1-wave S3 request.
func (r *ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.src == nil {
		return 0, fmt.Errorf("s3sim: nil underlying ReaderAt")
	}
	if off < 0 {
		return 0, fmt.Errorf("s3sim: negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := r.src.ReadAt(p, off)
	if n > 0 {
		dur := r.recordWave([]rangereader.ByteRange{{Offset: off, Length: int64(n)}})
		if r.cfg.SimulateSleep && dur > 0 {
			time.Sleep(dur)
		}
	}
	return n, err
}

// ReadRanges implements rangereader.BatchReader, executing all ranges in
// parallel waves capped by Config.MaxConcurrency.
func (r *ReaderAt) ReadRanges(ctx context.Context, ranges []rangereader.ByteRange) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(ranges) == 0 {
		return nil, nil
	}
	if r.src == nil {
		return nil, fmt.Errorf("s3sim: nil underlying ReaderAt")
	}
	for i, br := range ranges {
		if br.Offset < 0 || br.Length < 0 {
			return nil, fmt.Errorf("s3sim: invalid byte range [%d, +%d) at index %d", br.Offset, br.Length, i)
		}
	}

	out := make([][]byte, len(ranges))
	var actuals []rangereader.ByteRange

	for start := 0; start < len(ranges); start += r.cfg.MaxConcurrency {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+r.cfg.MaxConcurrency, len(ranges))
		batch := ranges[start:end]

		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		batchActuals := make([]rangereader.ByteRange, len(batch))

		for i, br := range batch {
			if br.Length == 0 {
				continue
			}
			wg.Add(1)
			go func(bi, gi int, rng rangereader.ByteRange) {
				defer wg.Done()
				buf := make([]byte, rng.Length)
				n, err := r.src.ReadAt(buf, rng.Offset)
				if err != nil && err != io.EOF {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				out[gi] = buf[:n]
				batchActuals[bi] = rangereader.ByteRange{Offset: rng.Offset, Length: int64(n)}
			}(i, start+i, br)
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
		actuals = actuals[:0]
		for _, a := range batchActuals {
			if a.Length > 0 {
				actuals = append(actuals, a)
			}
		}
		if len(actuals) > 0 {
			dur := r.recordWave(actuals)
			if r.cfg.SimulateSleep && dur > 0 {
				timer := time.NewTimer(dur)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
			}
		}
	}

	return out, nil
}

func (r *ReaderAt) recordWave(ranges []rangereader.ByteRange) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()

	var maxLen int64
	for _, br := range ranges {
		if br.Length <= 0 {
			continue
		}
		r.stats.Gets++
		r.stats.BytesRead += br.Length
		if br.Length > maxLen {
			maxLen = br.Length
		}
		if br.Length < tinyReadThreshold && !(br.Offset == 0 && br.Length == r.size) {
			r.stats.TinyReads++
		}
		r.stats.OverlapBytes += r.overlapAndRecordLocked(br)
	}

	r.stats.Waves++
	bps := r.cfg.BytesPerSecond
	transferNs := (maxLen/bps)*int64(time.Second) + ((maxLen%bps)*int64(time.Second))/bps
	waveDur := r.cfg.TTFB + time.Duration(transferNs)
	r.stats.SimulatedDuration += waveDur
	return waveDur
}

// overlapAndRecordLocked computes how many bytes of br overlap previously
// fetched intervals and merges br into r.fetched.
func (r *ReaderAt) overlapAndRecordLocked(br rangereader.ByteRange) int64 {
	var overlap int64
	start, end := br.Offset, br.End()
	for _, f := range r.fetched {
		if f.End() <= start {
			continue
		}
		if f.Offset >= end {
			break
		}
		ovStart := max(start, f.Offset)
		ovEnd := min(end, f.End())
		if ovEnd > ovStart {
			overlap += ovEnd - ovStart
		}
	}

	// Merge br into sorted disjoint r.fetched.
	r.fetched = append(r.fetched, br)
	sort.Slice(r.fetched, func(i, j int) bool {
		return r.fetched[i].Offset < r.fetched[j].Offset
	})
	merged := r.fetched[:0]
	cur := r.fetched[0]
	for _, f := range r.fetched[1:] {
		if f.Offset <= cur.End() {
			if f.End() > cur.End() {
				cur.Length = f.End() - cur.Offset
			}
		} else {
			merged = append(merged, cur)
			cur = f
		}
	}
	r.fetched = append(merged, cur)
	return overlap
}
