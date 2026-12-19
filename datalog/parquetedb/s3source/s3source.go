// Package s3source provides a thin AWS SDK v2 GetObject byte-range adapter
// implementing rangereader.Source and rangereader.BatchReader for
// swdunlop.dev/pkg/datalog/parquetedb.
package s3source

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"swdunlop.dev/pkg/datalog/parquetedb"
	"swdunlop.dev/pkg/datalog/parquetedb/rangereader"
)

// ErrObjectModified is wrapped into errors returned by [Object] when S3 rejects
// a conditional If-Match byte-range read with HTTP 412 Precondition Failed
// because the object changed on S3 since it was opened.
var ErrObjectModified = errors.New("s3source: object modified (ETag mismatch)")

// Client is the minimal subset of *s3.Client used by s3source.
type Client interface {
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// Stats records live S3 range GET metrics for observability alongside
// seminaive.WithProfile stratum stats.
type Stats struct {
	Gets      int64
	Waves     int64
	BytesRead int64
}

// ObjectMeta supplies pre-known S3 object metadata (e.g., from ListObjectsV2
// or a Manifest) so [Opener] can construct an [Object] without an extra
// HeadObject round trip.
type ObjectMeta struct {
	Size int64
	ETag string
}

// Options configures an Object or Opener.
type Options struct {
	// MaxConcurrency bounds concurrent GetObject calls within a single wave.
	// Default: 16.
	MaxConcurrency int
	// Prefix is optionally prepended to object keys opened via [Opener].
	Prefix string
	// Meta optionally supplies pre-known Size/ETag metadata keyed by relative
	// path (as passed to Opener.Open) or full S3 key to skip HeadObject.
	Meta map[string]ObjectMeta
}

func (o Options) withDefaults() Options {
	if o.MaxConcurrency <= 0 {
		o.MaxConcurrency = 16
	}
	return o
}

// Object implements rangereader.Source and rangereader.BatchReader over a
// single S3 object using HTTP byte-range GetObject requests.
type Object struct {
	client Client
	bucket string
	key    string
	size   int64
	etag   string
	opts   Options

	gets      atomic.Int64
	waves     atomic.Int64
	bytesRead atomic.Int64
	parent    *Opener
}

var (
	_ rangereader.Source      = (*Object)(nil)
	_ rangereader.BatchReader = (*Object)(nil)
)

// Open heads bucket/key to learn its size (and optional ETag for consistent
// reads) and returns an Object ready for rangereader.Cache / parquetedb.
//
// Lifecycle: the returned Object retains client and invokes client.GetObject
// concurrently across range reads. client must remain valid for the lifetime
// of the Object (and any parquetedb.Database that opened it).
func Open(ctx context.Context, client Client, bucket, key string, opts Options) (*Object, error) {
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("s3source: head s3://%s/%s: %w", bucket, key, err)
	}
	var size int64
	if head.ContentLength != nil {
		size = *head.ContentLength
	}
	var etag string
	if head.ETag != nil {
		etag = *head.ETag
	}
	return NewWithSize(client, bucket, key, size, etag, opts), nil
}

// NewWithSize constructs an Object when the size (and optional ETag) are
// already known (for example, from ListObjectsV2 or a Manifest), avoiding an
// extra HeadObject round trip. The returned Object retains client and calls
// client.GetObject concurrently.
func NewWithSize(client Client, bucket, key string, size int64, etag string, opts Options) *Object {
	return &Object{
		client: client,
		bucket: bucket,
		key:    key,
		size:   size,
		etag:   etag,
		opts:   opts.withDefaults(),
	}
}

// Opener opens S3 [Object] sources rooted at a bucket/prefix and aggregates
// request [Stats] across all opened objects. Pass opener.Open as a
// [parquetedb.SourceOpener].
type Opener struct {
	client Client
	bucket string
	opts   Options

	gets      atomic.Int64
	waves     atomic.Int64
	bytesRead atomic.Int64
}

// NewOpener creates a reusable S3 Opener for bucket with opts.
// Opener retains client and invokes it concurrently across Open and GetObject
// calls; opts.Meta is cloned so caller mutations after NewOpener are safe.
func NewOpener(client Client, bucket string, opts Options) *Opener {
	opts = opts.withDefaults()
	opts.Meta = maps.Clone(opts.Meta)
	return &Opener{
		client: client,
		bucket: bucket,
		opts:   opts,
	}
}

// Open implements [parquetedb.SourceOpener].
func (op *Opener) Open(ctx context.Context, relKey string) (rangereader.Source, error) {
	key := joinS3Key(op.opts.Prefix, relKey)
	var obj *Object
	if meta, ok := op.opts.Meta[relKey]; ok && meta.Size >= 0 {
		obj = NewWithSize(op.client, op.bucket, key, meta.Size, meta.ETag, op.opts)
	} else if meta, ok := op.opts.Meta[key]; ok && meta.Size >= 0 {
		obj = NewWithSize(op.client, op.bucket, key, meta.Size, meta.ETag, op.opts)
	} else {
		var err error
		obj, err = Open(ctx, op.client, op.bucket, key, op.opts)
		if err != nil {
			return nil, err
		}
	}
	obj.parent = op
	return obj, nil
}

// SourceOpener returns op.Open typed as a [parquetedb.SourceOpener].
func (op *Opener) SourceOpener() parquetedb.SourceOpener {
	return op.Open
}

// Stats returns aggregate S3 request metrics across every Object opened by op.
func (op *Opener) Stats() Stats {
	return Stats{
		Gets:      op.gets.Load(),
		Waves:     op.waves.Load(),
		BytesRead: op.bytesRead.Load(),
	}
}

// ResetStats zeroes the aggregate counters on op.
func (op *Opener) ResetStats() {
	op.gets.Store(0)
	op.waves.Store(0)
	op.bytesRead.Store(0)
}

func joinS3Key(prefix, relKey string) string {
	if prefix == "" {
		return relKey
	}
	return strings.TrimSuffix(prefix, "/") + "/" + strings.TrimPrefix(relKey, "/")
}

// Size implements rangereader.Source.
func (o *Object) Size() int64 { return o.size }

// Stats returns a snapshot of the S3 requests executed on this object.
func (o *Object) Stats() Stats {
	return Stats{
		Gets:      o.gets.Load(),
		Waves:     o.waves.Load(),
		BytesRead: o.bytesRead.Load(),
	}
}

// ReadAt implements io.ReaderAt via a single byte-range GetObject call using
// context.Background(). Because io.ReaderAt carries no context, ReadAt cannot
// be canceled; prefer [Object.ReadRanges] or [rangereader.Cache.ReadAtContext]
// for cancellable reads.
func (o *Object) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("s3source: negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= o.size {
		return 0, io.EOF
	}
	end := min(off+int64(len(p)), o.size)
	data, err := o.getRange(context.Background(), rangereader.ByteRange{Offset: off, Length: end - off})
	if err != nil {
		return 0, err
	}
	o.waves.Add(1)
	if o.parent != nil {
		o.parent.waves.Add(1)
	}
	n := copy(p, data)
	if off+int64(len(p)) > o.size {
		return n, io.EOF
	}
	return n, nil
}

// ReadRanges implements rangereader.BatchReader by dispatching ranges through
// a semaphore-bounded worker pool (Options.MaxConcurrency), cancelling sibling
// requests immediately on the first error.
func (o *Object) ReadRanges(ctx context.Context, ranges []rangereader.ByteRange) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(ranges) == 0 {
		return nil, nil
	}

	waveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := make([][]byte, len(ranges))
	for i, br := range ranges {
		if br.Offset < 0 || br.Length < 0 {
			return nil, fmt.Errorf("s3source: invalid byte range [%d, +%d) at index %d", br.Offset, br.Length, i)
		}
	}
	sem := make(chan struct{}, o.opts.MaxConcurrency)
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

	for i, br := range ranges {
		select {
		case sem <- struct{}{}:
		case <-waveCtx.Done():
			recordErr(waveCtx.Err())
			goto wait
		}
		wg.Add(1)
		go func(idx int, r rangereader.ByteRange) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := waveCtx.Err(); err != nil {
				recordErr(err)
				return
			}
			data, err := o.getRange(waveCtx, r)
			if err != nil {
				recordErr(err)
				return
			}
			out[idx] = data
		}(i, br)
	}
wait:
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	o.waves.Add(1)
	if o.parent != nil {
		o.parent.waves.Add(1)
	}
	return out, nil
}

func isPreconditionFailed(err error) bool {
	var httpErr interface{ HTTPStatusCode() int }
	if errors.As(err, &httpErr) && httpErr.HTTPStatusCode() == 412 {
		return true
	}
	var apiErr interface{ ErrorCode() string }
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed" {
		return true
	}
	return false
}

func (o *Object) getRange(ctx context.Context, r rangereader.ByteRange) ([]byte, error) {
	if r.Offset < 0 || r.Length < 0 {
		return nil, fmt.Errorf("s3source: invalid byte range [%d, +%d)", r.Offset, r.Length)
	}
	if r.Length == 0 {
		return nil, nil
	}
	rangeHdr := fmt.Sprintf("bytes=%d-%d", r.Offset, r.Offset+r.Length-1)
	in := &s3.GetObjectInput{
		Bucket: aws.String(o.bucket),
		Key:    aws.String(o.key),
		Range:  aws.String(rangeHdr),
	}
	if o.etag != "" {
		in.IfMatch = aws.String(o.etag)
	}
	resp, err := o.client.GetObject(ctx, in)
	if err != nil {
		if isPreconditionFailed(err) {
			return nil, fmt.Errorf("s3source: get s3://%s/%s (%s): %w: %w", o.bucket, o.key, rangeHdr, ErrObjectModified, err)
		}
		return nil, fmt.Errorf("s3source: get s3://%s/%s (%s): %w", o.bucket, o.key, rangeHdr, err)
	}
	defer resp.Body.Close()
	data := make([]byte, r.Length)
	if _, err := io.ReadFull(resp.Body, data); err != nil {
		return nil, fmt.Errorf("s3source: read s3://%s/%s (%s): %w", o.bucket, o.key, rangeHdr, err)
	}
	// Reject oversized responses (e.g. a proxy ignoring Range and returning HTTP 200).
	var extra [1]byte
	if n, _ := resp.Body.Read(extra[:]); n > 0 {
		return nil, fmt.Errorf("s3source: s3://%s/%s (%s): response exceeded requested %d bytes", o.bucket, o.key, rangeHdr, r.Length)
	}
	o.gets.Add(1)
	o.bytesRead.Add(int64(len(data)))
	if o.parent != nil {
		o.parent.gets.Add(1)
		o.parent.bytesRead.Add(int64(len(data)))
	}
	return data, nil
}
