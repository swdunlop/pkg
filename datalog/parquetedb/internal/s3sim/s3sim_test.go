package s3sim

import (
	"bytes"
	"context"
	"testing"
	"time"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

func TestReaderAtStatsAndConcurrencyWaves(t *testing.T) {
	raw := make([]byte, 256<<10)
	for i := range raw {
		raw[i] = byte(i)
	}
	sim := New(bytes.NewReader(raw), int64(len(raw)), Config{
		TTFB:           20 * time.Millisecond,
		BytesPerSecond: 100 * 1024 * 1024,
		MaxConcurrency: 2,
	})

	// 5 ranges with MaxConcurrency=2 => 3 waves (2 + 2 + 1), 5 GETs.
	ranges := []rangereader.ByteRange{
		{Offset: 0, Length: 20 << 10},
		{Offset: 40 << 10, Length: 20 << 10},
		{Offset: 80 << 10, Length: 4 << 10}, // tiny (< 16 KiB)
		{Offset: 120 << 10, Length: 20 << 10},
		{Offset: 160 << 10, Length: 20 << 10},
	}
	chunks, err := sim.ReadRanges(context.Background(), ranges)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range ranges {
		if !bytes.Equal(chunks[i], raw[r.Offset:r.End()]) {
			t.Fatalf("chunk %d mismatch", i)
		}
	}

	st := sim.Stats()
	if st.Gets != 5 || st.Waves != 3 || st.TinyReads != 1 || st.OverlapBytes != 0 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	if st.SimulatedDuration < 60*time.Millisecond {
		t.Fatalf("SimulatedDuration = %v, want >= 60ms", st.SimulatedDuration)
	}

	// Intentional overlapping ReadAt should record exact OverlapBytes.
	buf := make([]byte, 10<<10)
	if _, err := sim.ReadAt(buf, 10<<10); err != nil {
		t.Fatal(err)
	}
	st = sim.Stats()
	if st.OverlapBytes != 10<<10 {
		t.Fatalf("OverlapBytes = %d, want %d", st.OverlapBytes, 10<<10)
	}

	sim.ResetStats()
	if got := sim.Stats(); got != (Stats{}) {
		t.Fatalf("ResetStats did not clear stats: %+v", got)
	}
}
