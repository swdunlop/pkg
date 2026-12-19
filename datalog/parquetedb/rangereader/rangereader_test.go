package rangereader_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
	"swdunlop.dev/pkg/datalog/parquetedb/internal/s3sim"
)

func writeTempPatternFile(t *testing.T, size int) (*os.File, []byte) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*31 + 7) & 0xff)
	}
	p := filepath.Join(t.TempDir(), "data.bin")
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f, data
}

// plainRangeSource implements RangeSource WITHOUT BatchReader to exercise
// Cache.fetchBatch's goroutine fan-out fallback path.
type plainRangeSource struct {
	data    []byte
	failErr error
}

func (p *plainRangeSource) Size() int64 { return int64(len(p.data)) }
func (p *plainRangeSource) ReadAt(dst []byte, off int64) (int, error) {
	if p.failErr != nil {
		return 0, p.failErr
	}
	if off >= int64(len(p.data)) {
		return 0, io.EOF
	}
	n := copy(dst, p.data[off:])
	if n < len(dst) {
		return n, io.EOF
	}
	return n, nil
}

func TestSmallFileSingleGetTailPrefetch(t *testing.T) {
	f, data := writeTempPatternFile(t, 32<<10) // 32 KiB <= 256 KiB threshold
	sim, err := s3sim.NewFile(f, s3sim.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cache := rangereader.NewCache(sim, rangereader.Options{})

	if err := cache.PrefetchTail(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Reading anywhere in the file must hit RAM with 0 additional GETs.
	buf := make([]byte, len(data))
	n, err := cache.ReadAt(buf, 0)
	if err != nil || n != len(data) || !bytes.Equal(buf, data) {
		t.Fatalf("ReadAt mismatch: n=%d err=%v", n, err)
	}

	st := sim.Stats()
	if st.Gets != 1 || st.Waves != 1 || st.OverlapBytes != 0 {
		t.Fatalf("unexpected stats for small file: %+v", st)
	}
}

func TestCoalescingParallelWaveAndZeroOverlap(t *testing.T) {
	const fileSize = 2 << 20 // 2 MiB
	f, data := writeTempPatternFile(t, fileSize)
	sim, err := s3sim.NewFile(f, s3sim.Config{
		TTFB:           25 * time.Millisecond,
		BytesPerSecond: 100 * 1024 * 1024,
		MaxConcurrency: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	cache := rangereader.NewCache(sim, rangereader.Options{
		TailBytes: 64 << 10,
		MaxGap:    64 << 10,
		MaxChunk:  1 << 20,
	})

	// Wave 1: tail prefetch (last 64 KiB).
	if err := cache.PrefetchTail(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Wave 2: 3 nearby ranges near offset 100 KiB (should coalesce to 1 GET),
	// 1 far range near offset 1 MiB (2nd GET), and 1 range overlapping the
	// already-cached tail (should trim to only uncached prefix, 0 overlap!).
	ranges := []rangereader.ByteRange{
		{Offset: 100 << 10, Length: 8 << 10},
		{Offset: 120 << 10, Length: 8 << 10},              // gap 12 KiB <= 64 KiB -> coalesces
		{Offset: 150 << 10, Length: 8 << 10},              // gap 22 KiB <= 64 KiB -> coalesces
		{Offset: 1 << 20, Length: 32 << 10},               // far -> separate GET in same wave
		{Offset: fileSize - (80 << 10), Length: 32 << 10}, // overlaps 16 KiB of cached tail!
	}
	if err := cache.Prefetch(context.Background(), ranges); err != nil {
		t.Fatal(err)
	}

	// Verify every requested range reads back exact bytes with zero extra GETs.
	before := sim.Stats()
	for _, r := range ranges {
		buf := make([]byte, r.Length)
		n, err := cache.ReadAt(buf, r.Offset)
		if err != nil || int64(n) != r.Length {
			t.Fatalf("ReadAt(%d, %d): n=%d err=%v", r.Offset, r.Length, n, err)
		}
		if !bytes.Equal(buf, data[r.Offset:r.End()]) {
			t.Fatalf("data mismatch at offset %d", r.Offset)
		}
	}
	after := sim.Stats()
	if after.Gets != before.Gets {
		t.Fatalf("expected RAM hits after Prefetch: gets before=%d after=%d", before.Gets, after.Gets)
	}

	// 1 GET in Wave 1 + 3 coalesced GETs in Wave 2 = 4 GETs, 2 Waves, 0 OverlapBytes!
	if after.Gets != 4 {
		t.Fatalf("Gets = %d, want 4", after.Gets)
	}
	if after.Waves != 2 {
		t.Fatalf("Waves = %d, want 2", after.Waves)
	}
	if after.OverlapBytes != 0 {
		t.Fatalf("OverlapBytes = %d, want 0", after.OverlapBytes)
	}
	if after.SimulatedDuration < 50*time.Millisecond || after.SimulatedDuration >= 70*time.Millisecond {
		t.Fatalf("SimulatedDuration = %v, expected ~50ms", after.SimulatedDuration)
	}
}

func TestCoalescingDoesNotBridgeAcrossCachedExtent(t *testing.T) {
	const fileSize = 512 << 10
	f, data := writeTempPatternFile(t, fileSize)
	sim, err := s3sim.NewFile(f, s3sim.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cache := rangereader.NewCache(sim, rangereader.Options{
		MaxGap: 64 << 10,
	})

	// Cache a middle block [100KiB, 110KiB).
	if err := cache.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 100 << 10, Length: 10 << 10}}); err != nil {
		t.Fatal(err)
	}

	// Now request [90KiB, 120KiB) which spans the cached middle block.
	if err := cache.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 90 << 10, Length: 30 << 10}}); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 30<<10)
	if _, err := cache.ReadAt(buf, 90<<10); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, data[90<<10:120<<10]) {
		t.Fatal("data mismatch across bridged extents")
	}

	st := sim.Stats()
	if st.OverlapBytes != 0 {
		t.Fatalf("OverlapBytes = %d, want 0", st.OverlapBytes)
	}
	if st.Gets != 3 || st.Waves != 2 {
		t.Fatalf("stats = %+v, want Gets=3 Waves=2", st)
	}
}

func TestNonBatchSourceFanOutChunkSplitLRUEvictionAndReadAtEdges(t *testing.T) {
	raw := make([]byte, 128<<10)
	for i := range raw {
		raw[i] = byte((i*17 + 3) & 0xff)
	}
	src := &plainRangeSource{data: raw}
	cache := rangereader.NewCache(src, rangereader.Options{
		MaxGap:         1024,
		MaxChunk:       16 << 10, // force splitting large ranges into 16 KiB chunks
		MaxCacheBytes:  32 << 10, // small cache to trigger LRU eviction
		MaxConcurrency: 4,
	})

	if cache.Size() != int64(len(raw)) || cache.MaxCacheBytes() != 32<<10 {
		t.Fatalf("Size=%d MaxCacheBytes=%d", cache.Size(), cache.MaxCacheBytes())
	}

	// Prefetch 3 disjoint ranges (one larger than MaxChunk to test splitting)
	// through non-BatchReader parallel goroutine fan-out.
	if err := cache.Prefetch(context.Background(), []rangereader.ByteRange{
		{Offset: 0, Length: 24 << 10},        // splits into 16K + 8K
		{Offset: 40 << 10, Length: 12 << 10}, // triggers LRU eviction (> 32K)
		{Offset: 80 << 10, Length: 12 << 10},
	}); err != nil {
		t.Fatal(err)
	}

	// ReadAt on unprefetched/evicted ranges + spanning EOF + negative offset + empty buf.
	buf := make([]byte, 20<<10)
	n, err := cache.ReadAt(buf, 0)
	if err != nil || n != len(buf) || !bytes.Equal(buf, raw[:len(buf)]) {
		t.Fatalf("ReadAt(0): n=%d err=%v", n, err)
	}
	// Partial read past EOF.
	tailBuf := make([]byte, 1024)
	n, err = cache.ReadAt(tailBuf, int64(len(raw))-256)
	if err != io.EOF || n != 256 || !bytes.Equal(tailBuf[:n], raw[len(raw)-256:]) {
		t.Fatalf("ReadAt(tail EOF): n=%d err=%v", n, err)
	}
	// At EOF.
	if n, err := cache.ReadAt(tailBuf, int64(len(raw))); err != io.EOF || n != 0 {
		t.Fatalf("ReadAt(EOF): n=%d err=%v", n, err)
	}
	// Negative offset.
	if _, err := cache.ReadAt(tailBuf, -1); err == nil {
		t.Fatal("expected error for negative offset")
	}
	// Empty buffer.
	if n, err := cache.ReadAt(nil, 0); err != nil || n != 0 {
		t.Fatalf("ReadAt(empty): n=%d err=%v", n, err)
	}

	// Cancelled context on Prefetch.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cache.Prefetch(ctx, []rangereader.ByteRange{{Offset: 60 << 10, Length: 4096}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Underlying ReadAt error propagates through non-BatchReader Prefetch.
	wantErr := errors.New("disk read failed")
	failSrc := &plainRangeSource{data: raw, failErr: wantErr}
	failCache := rangereader.NewCache(failSrc, rangereader.Options{MaxGap: 1024})
	if err := failCache.Prefetch(context.Background(), []rangereader.ByteRange{
		{Offset: 0, Length: 1024},
		{Offset: 8192, Length: 1024},
	}); !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
}

type shortBatchSource struct {
	size   int64
	chunks [][]byte
}

func (s *shortBatchSource) Size() int64 { return s.size }
func (s *shortBatchSource) ReadAt(p []byte, off int64) (int, error) {
	// Always returns fewer bytes than requested (simulates truncated backing source).
	if len(p) > 2 {
		return 2, io.EOF
	}
	return len(p), nil
}
func (s *shortBatchSource) ReadRanges(ctx context.Context, ranges []rangereader.ByteRange) ([][]byte, error) {
	return s.chunks, nil
}

func TestShortReadValidationContextReaderAndSharedBudget(t *testing.T) {
	// BatchReader returning wrong chunk count or wrong length must fail with io.ErrUnexpectedEOF.
	badCount := &shortBatchSource{size: 1024, chunks: nil}
	c1 := rangereader.NewCache(badCount, rangereader.Options{})
	if err := c1.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 16}}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("bad chunk count: got %v, want io.ErrUnexpectedEOF", err)
	}

	badLen := &shortBatchSource{size: 1024, chunks: [][]byte{make([]byte, 8)}}
	c2 := rangereader.NewCache(badLen, rangereader.Options{})
	if err := c2.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 16}}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("bad chunk length: got %v, want io.ErrUnexpectedEOF", err)
	}

	// Non-batch short read must fail with io.ErrUnexpectedEOF.
	shortPlain := &plainRangeSource{data: make([]byte, 10)}
	// Pretend Size is 100 by wrapping in a short-read source.
	shortReader := struct {
		rangereader.Source
	}{Source: &shortReadOnlySource{size: 100, data: shortPlain.data}}
	c3 := rangereader.NewCache(shortReader, rangereader.Options{})
	if err := c3.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 32}}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short plain read: got %v, want io.ErrUnexpectedEOF", err)
	}

	// ContextReader honors context cancellation on cache miss.
	raw := make([]byte, 4096)
	c4 := rangereader.NewCache(&plainRangeSource{data: raw}, rangereader.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c4.ContextReader(ctx).ReadAt(make([]byte, 16), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("ContextReader cancelled: got %v, want context.Canceled", err)
	}

	// Shared Budget caps total cached bytes across multiple Cache instances.
	budget := rangereader.NewBudget(16 << 10)
	ca := rangereader.NewCache(&plainRangeSource{data: make([]byte, 64<<10)}, rangereader.Options{Budget: budget, MaxGap: -1})
	cb := rangereader.NewCache(&plainRangeSource{data: make([]byte, 64<<10)}, rangereader.Options{Budget: budget, MaxGap: -1})
	_ = ca.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 8 << 10}, {Offset: 16 << 10, Length: 8 << 10}})
	_ = cb.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 8 << 10}, {Offset: 16 << 10, Length: 8 << 10}})
	if got := budget.Bytes(); got > budget.Limit() {
		t.Fatalf("shared budget exceeded: bytes=%d limit=%d", got, budget.Limit())
	}
}

type shortReadOnlySource struct {
	size int64
	data []byte
}

func (s *shortReadOnlySource) Size() int64 { return s.size }
func (s *shortReadOnlySource) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(s.data)) {
		return 0, io.EOF
	}
	n := copy(p, s.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
