package rangereader_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
	"swdunlop.dev/pkg/datalog/parquetedb/s3sim"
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
		{Offset: 120 << 10, Length: 8 << 10}, // gap 12 KiB <= 64 KiB -> coalesces
		{Offset: 150 << 10, Length: 8 << 10}, // gap 22 KiB <= 64 KiB -> coalesces
		{Offset: 1 << 20, Length: 32 << 10},  // far -> separate GET in same wave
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
	// Subtracting cached bytes yields [90,100) and [110,120). Even though the
	// gap is 10 KiB <= MaxGap, coalescing MUST NOT bridge across [100,110)!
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
