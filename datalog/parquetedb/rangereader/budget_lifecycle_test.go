package rangereader_test

import (
	"bytes"
	"context"
	"testing"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

type bytesSource struct {
	*bytes.Reader
	size int64
}

func (b *bytesSource) Size() int64 { return b.size }

func TestBudgetEnforcesFleetLimitAndCacheClose(t *testing.T) {
	const chunkSize = 4096
	const limit = chunkSize * 2 // room for at most 2 single-extent caches
	budget := rangereader.NewBudget(limit)

	data := bytes.Repeat([]byte("A"), chunkSize)
	var caches []*rangereader.Cache
	for range 5 {
		c := rangereader.NewCache(&bytesSource{Reader: bytes.NewReader(data), size: int64(len(data))}, rangereader.Options{
			Budget:        budget,
			MaxCacheBytes: limit,
		})
		if err := c.Prefetch(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: chunkSize}}); err != nil {
			t.Fatalf("Prefetch: %v", err)
		}
		caches = append(caches, c)
	}

	if got := budget.Bytes(); got > limit {
		t.Fatalf("Budget.Bytes() = %d, exceeds limit %d across 5 single-extent caches", got, limit)
	}

	// Closing every cache must unregister it and reclaim all bytes from Budget.
	for _, c := range caches {
		if err := c.Close(); err != nil {
			t.Fatalf("Cache.Close: %v", err)
		}
	}
	if got := budget.Bytes(); got != 0 {
		t.Fatalf("Budget.Bytes() after closing all caches = %d, want 0", got)
	}
}
