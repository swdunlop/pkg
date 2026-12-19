package s3sim_test

import (
	"bytes"
	"context"
	"testing"

	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
	"swdunlop.dev/pkg/datalog/parquetedb/s3sim"
)

func TestReadRangesValidationAndNoPanic(t *testing.T) {
	data := []byte("hello world")
	r := s3sim.New(bytes.NewReader(data), int64(len(data)), s3sim.Config{})

	if _, err := r.ReadRanges(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: -1}}); err == nil {
		t.Fatal("expected error for negative Length")
	}
	if _, err := r.ReadRanges(context.Background(), []rangereader.ByteRange{{Offset: -5, Length: 2}}); err == nil {
		t.Fatal("expected error for negative Offset")
	}
	got, err := r.ReadRanges(context.Background(), []rangereader.ByteRange{
		{Offset: 0, Length: 0},
		{Offset: 0, Length: 5},
	})
	if err != nil {
		t.Fatalf("ReadRanges valid: %v", err)
	}
	if len(got) != 2 || len(got[0]) != 0 || string(got[1]) != "hello" {
		t.Fatalf("unexpected ReadRanges result: %q", got)
	}

	// Nil underlying ReaderAt returns an error instead of panicking.
	nilSim := s3sim.New(nil, 10, s3sim.Config{})
	if _, err := nilSim.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("expected error on nil ReaderAt ReadAt")
	}
	if _, err := nilSim.ReadRanges(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 4}}); err == nil {
		t.Fatal("expected error on nil ReaderAt ReadRanges")
	}
}
