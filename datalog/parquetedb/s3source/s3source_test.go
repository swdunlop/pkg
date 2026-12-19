package s3source

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

type fakeS3 struct {
	mu       sync.Mutex
	data     []byte
	etag     string
	headErr  error
	getErr   error
	lastKey  string
	lastETag string
}

func (f *fakeS3) HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	if f.headErr != nil {
		return nil, f.headErr
	}
	f.mu.Lock()
	f.lastKey = aws.ToString(params.Key)
	f.mu.Unlock()
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(int64(len(f.data))),
		ETag:          aws.String(f.etag),
	}, nil
}

func (f *fakeS3) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	f.mu.Lock()
	f.lastKey = aws.ToString(params.Key)
	f.lastETag = aws.ToString(params.IfMatch)
	f.mu.Unlock()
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

func TestS3SourceReadRangesReadAtOpenerAndErrors(t *testing.T) {
	payload := make([]byte, 128<<10)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	fake := &fakeS3{data: payload, etag: `"abc"`}

	// Open + multi-wave ReadRanges (5 ranges with MaxConcurrency=2 -> 3 waves).
	obj, err := Open(context.Background(), fake, "my-bucket", "data/files.parquet", Options{MaxConcurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size() != int64(len(payload)) {
		t.Fatalf("Size = %d, want %d", obj.Size(), len(payload))
	}

	ranges := []rangereader.ByteRange{
		{Offset: 0, Length: 4096},
		{Offset: 16 << 10, Length: 4096},
		{Offset: 32 << 10, Length: 8192},
		{Offset: 64 << 10, Length: 4096},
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
	if fake.lastETag != `"abc"` {
		t.Fatalf("IfMatch = %q, want %q", fake.lastETag, `"abc"`)
	}
	st := obj.Stats()
	if st.Gets != 5 || st.Waves != 1 || st.BytesRead != 24576 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// ReadAt: normal, empty, negative, at EOF, partial EOF.
	buf := make([]byte, 1024)
	n, err := obj.ReadAt(buf, 512)
	if err != nil || n != 1024 || !bytes.Equal(buf, payload[512:1536]) {
		t.Fatalf("ReadAt normal: n=%d err=%v", n, err)
	}
	if n, err := obj.ReadAt(nil, 0); err != nil || n != 0 {
		t.Fatalf("ReadAt empty: n=%d err=%v", n, err)
	}
	if _, err := obj.ReadAt(buf, -1); err == nil {
		t.Fatal("expected error for negative offset")
	}
	if n, err := obj.ReadAt(buf, int64(len(payload))); err != io.EOF || n != 0 {
		t.Fatalf("ReadAt at EOF: n=%d err=%v", n, err)
	}
	n, err = obj.ReadAt(buf, int64(len(payload))-128)
	if err != io.EOF || n != 128 || !bytes.Equal(buf[:n], payload[len(payload)-128:]) {
		t.Fatalf("ReadAt partial EOF: n=%d err=%v", n, err)
	}

	// Opener with Prefix, aggregate Stats, and pre-known Meta.
	opener := NewOpener(fake, "my-bucket", Options{Prefix: "fleet/2026/"})
	src, err := opener.Open(context.Background(), "/hosts/ws01/files.parquet")
	if err != nil || src.Size() != int64(len(payload)) {
		t.Fatalf("Opener: src=%v err=%v", src, err)
	}
	if fake.lastKey != "fleet/2026/hosts/ws01/files.parquet" {
		t.Fatalf("Opener key = %q", fake.lastKey)
	}
	if _, err := src.ReadAt(buf[:64], 0); err != nil {
		t.Fatalf("Opener ReadAt: %v", err)
	}
	if opStats := opener.Stats(); opStats.Gets != 1 || opStats.BytesRead != 64 {
		t.Fatalf("Opener.Stats() = %+v, want Gets=1 BytesRead=64", opStats)
	}
	opener.ResetStats()
	if opStats := opener.Stats(); opStats.Gets != 0 || opStats.BytesRead != 0 {
		t.Fatalf("Opener.Stats() after reset = %+v", opStats)
	}

	// Opener with pre-known Meta skips HeadObject even when HeadObject fails.
	noHeadFake := &fakeS3{data: payload, etag: `"meta-etag"`, headErr: errors.New("head forbidden")}
	metaOpener := NewOpener(noHeadFake, "my-bucket", Options{
		Prefix: "region=/",
		Meta: map[string]ObjectMeta{
			"part-0.parquet": {Size: int64(len(payload)), ETag: `"meta-etag"`},
		},
	})
	metaSrc, err := metaOpener.Open(context.Background(), "part-0.parquet")
	if err != nil || metaSrc.Size() != int64(len(payload)) {
		t.Fatalf("metaOpener.Open: src=%v err=%v", metaSrc, err)
	}
	if _, err := metaSrc.ReadAt(buf[:32], 0); err != nil {
		t.Fatalf("metaSrc.ReadAt: %v", err)
	}
	// Verify joinS3Key preserves empty Hive partition segment "region=//part-0.parquet" / "region=/part-0.parquet".
	if noHeadFake.lastKey != "region=/part-0.parquet" {
		t.Fatalf("metaOpener key = %q, want %q", noHeadFake.lastKey, "region=/part-0.parquet")
	}

	// Error paths: HeadObject error, GetObject error, cancelled context.
	wantHeadErr := errors.New("403 forbidden")
	if _, err := Open(context.Background(), &fakeS3{headErr: wantHeadErr}, "b", "k", Options{}); !errors.Is(err, wantHeadErr) {
		t.Fatalf("expected HeadObject error, got %v", err)
	}
	wantGetErr := errors.New("503 slow down")
	errObj := NewWithSize(&fakeS3{data: payload, getErr: wantGetErr}, "b", "k", int64(len(payload)), "", Options{})
	if _, err := errObj.ReadAt(buf, 0); !errors.Is(err, wantGetErr) {
		t.Fatalf("expected GetObject ReadAt error, got %v", err)
	}
	if _, err := errObj.ReadRanges(context.Background(), []rangereader.ByteRange{{Offset: 0, Length: 128}}); !errors.Is(err, wantGetErr) {
		t.Fatalf("expected GetObject ReadRanges error, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := obj.ReadRanges(ctx, ranges); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

type httpStatusErr int

func (e httpStatusErr) Error() string       { return fmt.Sprintf("HTTP %d", int(e)) }
func (e httpStatusErr) HTTPStatusCode() int { return int(e) }

type apiCodeErr string

func (e apiCodeErr) Error() string     { return string(e) }
func (e apiCodeErr) ErrorCode() string { return string(e) }

type cancelCheckingS3 struct {
	fakeS3
	failFirst     error
	sawCancel     chan struct{}
	secondStarted chan struct{}
}

func (c *cancelCheckingS3) GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if aws.ToString(params.Range) == "bytes=0-15" {
		<-c.secondStarted
		return nil, c.failFirst
	}
	close(c.secondStarted)
	<-ctx.Done()
	select {
	case c.sawCancel <- struct{}{}:
	default:
	}
	return nil, ctx.Err()
}

func TestS3SourcePreconditionFailedAndSiblingCancel(t *testing.T) {
	// HTTP 412 wraps ErrObjectModified.
	o412 := NewWithSize(&fakeS3{data: make([]byte, 64), getErr: httpStatusErr(412)}, "b", "k", 64, `"e1"`, Options{})
	if _, err := o412.ReadAt(make([]byte, 16), 0); !errors.Is(err, ErrObjectModified) {
		t.Fatalf("HTTP 412: got %v, want ErrObjectModified", err)
	}

	// API code PreconditionFailed wraps ErrObjectModified.
	oAPI := NewWithSize(&fakeS3{data: make([]byte, 64), getErr: apiCodeErr("PreconditionFailed")}, "b", "k", 64, `"e1"`, Options{})
	if _, err := oAPI.ReadAt(make([]byte, 16), 0); !errors.Is(err, ErrObjectModified) {
		t.Fatalf("PreconditionFailed: got %v, want ErrObjectModified", err)
	}

	// Sibling cancellation on first error in ReadRanges.
	wantErr := errors.New("boom")
	cs3 := &cancelCheckingS3{
		failFirst:     wantErr,
		sawCancel:     make(chan struct{}, 1),
		secondStarted: make(chan struct{}),
	}
	oCancel := NewWithSize(cs3, "b", "k", 1024, "", Options{MaxConcurrency: 2})
	_, err := oCancel.ReadRanges(context.Background(), []rangereader.ByteRange{
		{Offset: 0, Length: 16},
		{Offset: 64, Length: 16},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("ReadRanges err = %v, want %v", err, wantErr)
	}
	select {
	case <-cs3.sawCancel:
	default:
		t.Fatal("expected sibling GetObject context to be cancelled on first error")
	}
}
