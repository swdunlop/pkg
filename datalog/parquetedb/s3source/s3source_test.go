package s3source

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

type fakeS3 struct {
	data []byte
	etag string
}

func (f *fakeS3) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(int64(len(f.data))),
		ETag:          aws.String(f.etag),
	}, nil
}

func (f *fakeS3) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	var start, end int64
	if _, err := fmt.Sscanf(aws.ToString(params.Range), "bytes=%d-%d", &start, &end); err != nil {
		return nil, err
	}
	if end >= int64(len(f.data)) {
		end = int64(len(f.data)) - 1
	}
	return &s3.GetObjectOutput{
		Body: io.NopCloser(bytes.NewReader(f.data[start : end+1])),
	}, nil
}

func TestS3SourceReadRanges(t *testing.T) {
	payload := make([]byte, 128<<10)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	obj, err := Open(context.Background(), &fakeS3{data: payload, etag: `"abc"`}, "my-bucket", "data/files.parquet", Options{MaxConcurrency: 4})
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size() != int64(len(payload)) {
		t.Fatalf("Size = %d, want %d", obj.Size(), len(payload))
	}

	ranges := []rangereader.ByteRange{
		{Offset: 0, Length: 4096},
		{Offset: 32 << 10, Length: 8192},
		{Offset: 100 << 10, Length: 4096},
	}
	chunks, err := obj.ReadRanges(context.Background(), ranges)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range ranges {
		if !bytes.Equal(chunks[i], payload[r.Offset:r.End()]) {
			t.Fatalf("range %d mismatch", i)
		}
	}
	st := obj.Stats()
	if st.Gets != 3 || st.Waves != 1 || st.BytesRead != 16384 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}
