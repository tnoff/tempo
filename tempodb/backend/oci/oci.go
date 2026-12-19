// Package oci is a tempodb backend for OCI Object Storage. It uses the OCI Go SDK directly and signs requests with
// the pod's resource principal, so no S3 gateway or long-lived credential is needed.
package oci

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/common/auth"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/grafana/tempo/tempodb/backend"
	"github.com/grafana/tempo/tempodb/backend/instrumentation"
)

const (
	// dir is the separator of the virtual directory structure of a bucket.
	dir = "/"
	// abortTimeout bounds the cleanup of a failed multipart upload, which must not depend on a cancelled context.
	abortTimeout = 30 * time.Second
)

var tracer = otel.Tracer("tempodb/backend/oci")

// OCI reads and writes blocks in an OCI Object Storage bucket.
type OCI struct {
	cfg             *Config
	client          objectstorage.ObjectStorageClient
	namespace       string
	partSize        int
	requestMetadata common.RequestMetadata
}

var (
	_ backend.RawReader = (*OCI)(nil)
	_ backend.RawWriter = (*OCI)(nil)
	_ backend.Compactor = (*OCI)(nil)
)

// appendTracker carries an in-progress multipart upload between calls to Append.
type appendTracker struct {
	objectName string
	uploadID   string
	parts      []objectstorage.CommitMultipartUploadPartDetails
	// buffer holds data that has not reached the part size yet.
	buffer []byte
	// failed is set once the upload was aborted, so CloseAppend does not commit a partial object.
	failed bool
}

// NewNoConfirm creates the backend without checking that the bucket can be listed.
func NewNoConfirm(cfg *Config) (backend.RawReader, backend.RawWriter, backend.Compactor, error) {
	rw, err := internalNew(cfg, false)
	return rw, rw, rw, err
}

// New creates the backend and checks that the bucket can be listed.
func New(cfg *Config) (backend.RawReader, backend.RawWriter, backend.Compactor, error) {
	rw, err := internalNew(cfg, true)
	return rw, rw, rw, err
}

func internalNew(cfg *Config, confirm bool) (*OCI, error) {
	if cfg == nil {
		return nil, errors.New("missing OCI backend config")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	provider, err := configurationProvider(cfg)
	if err != nil {
		return nil, err
	}
	client, err := objectstorage.NewObjectStorageClientWithConfigurationProvider(provider)
	if err != nil {
		return nil, fmt.Errorf("creating the OCI Object Storage client: %w", err)
	}
	instrument(&client)

	return newWithClient(cfg, client, confirm)
}

// instrument records every request the client makes in tempodb_backend_request_duration_seconds, labelled by HTTP
// method and status code, the same series the S3, GCS and Azure backends publish. Without it the backend has no
// request metrics at all, so a failing bucket (an expired token is a 401) would be invisible.
func instrument(client *objectstorage.ObjectStorageClient) {
	httpClient, ok := client.HTTPClient.(*http.Client)
	if !ok {
		return
	}
	next := httpClient.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	wrapped := *httpClient
	wrapped.Transport = instrumentation.NewTransport(next)
	client.HTTPClient = &wrapped
}

func newWithClient(cfg *Config, client objectstorage.ObjectStorageClient, confirm bool) (*OCI, error) {
	partSize := cfg.PartSize
	if partSize == 0 {
		partSize = DefaultPartSize
	}

	rw := &OCI{
		cfg:             cfg,
		client:          client,
		namespace:       cfg.Namespace,
		partSize:        int(partSize),
		requestMetadata: common.RequestMetadata{RetryPolicy: retryPolicy()},
	}

	ctx := context.Background()
	if rw.namespace == "" {
		resp, err := client.GetNamespace(ctx, objectstorage.GetNamespaceRequest{RequestMetadata: rw.requestMetadata})
		if err != nil {
			return nil, fmt.Errorf("getting the Object Storage namespace (set `namespace` if the policy does not allow it): %w", err)
		}
		if resp.Value == nil {
			return nil, errors.New("the Object Storage namespace is empty")
		}
		rw.namespace = *resp.Value
	}

	if confirm {
		// A one-object listing needs only the object inspect permission, which a bucket-scoped
		// "manage objects" policy has. HeadBucket would need to inspect the bucket itself.
		limit := 1
		_, err := client.ListObjects(ctx, objectstorage.ListObjectsRequest{
			NamespaceName:   &rw.namespace,
			BucketName:      &cfg.Bucket,
			Limit:           &limit,
			RequestMetadata: rw.requestMetadata,
		})
		if err != nil {
			return nil, fmt.Errorf("listing the OCI bucket %q: %w", cfg.Bucket, err)
		}
	}

	return rw, nil
}

func configurationProvider(cfg *Config) (common.ConfigurationProvider, error) {
	switch strings.ToLower(cfg.Provider) {
	case "", ProviderResourcePrincipal:
		var (
			p   auth.ConfigurationProviderWithClaimAccess
			err error
		)
		if cfg.Region != "" {
			p, err = auth.ResourcePrincipalConfigurationProviderForRegion(common.StringToRegion(cfg.Region))
		} else {
			p, err = auth.ResourcePrincipalConfigurationProvider()
		}
		if err != nil {
			return nil, fmt.Errorf("creating the OCI resource principal provider: %w", err)
		}
		return p, nil
	case ProviderInstancePrincipal:
		p, err := auth.InstancePrincipalConfigurationProvider()
		if err != nil {
			return nil, fmt.Errorf("creating the OCI instance principal provider: %w", err)
		}
		return p, nil
	case ProviderConfigFile:
		return common.DefaultConfigProvider(), nil
	default:
		return nil, fmt.Errorf("unsupported OCI provider %q", cfg.Provider)
	}
}

func retryPolicy() *common.RetryPolicy {
	p := common.DefaultRetryPolicy()
	return &p
}

func isNotFound(err error) bool {
	failure, ok := common.IsServiceError(err)
	return ok && failure.GetHTTPStatusCode() == http.StatusNotFound
}

func readError(err error) error {
	if err == nil {
		return nil
	}
	if isNotFound(err) || errors.Is(err, backend.ErrDoesNotExist) {
		return backend.ErrDoesNotExist
	}
	return fmt.Errorf("reading OCI Object Storage: %w", err)
}

// Write implements backend.RawWriter. The data is sent in one request when it fits in a part and as a multipart
// upload otherwise, so an object of unknown size can be streamed.
func (rw *OCI) Write(ctx context.Context, name string, keypath backend.KeyPath, data io.Reader, size int64, _ *backend.CacheInfo) error {
	ctx, span := tracer.Start(ctx, "oci.Write")
	defer span.End()

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	objectName := backend.ObjectFileName(keypath, name)

	chunkSize := rw.partSize
	if size >= 0 && size < int64(chunkSize) {
		chunkSize = int(size)
	}
	chunk := make([]byte, chunkSize)

	n, err := io.ReadFull(data, chunk)
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return rw.put(ctx, objectName, chunk[:n])
	case err != nil:
		return fmt.Errorf("reading data for %s: %w", objectName, err)
	case size >= 0 && int64(n) == size:
		return rw.put(ctx, objectName, chunk[:n])
	}

	// More than one part: stream it as a multipart upload.
	tracker, err := rw.appendBytes(ctx, objectName, nil, chunk[:n])
	for err == nil {
		n, err = io.ReadFull(data, chunk)
		if n > 0 {
			var appendErr error
			if tracker, appendErr = rw.appendBytes(ctx, objectName, tracker, chunk[:n]); appendErr != nil {
				return appendErr
			}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return rw.CloseAppend(ctx, tracker)
		}
	}

	// Reading the data failed: discard the upload instead of committing a partial object.
	if a, ok := tracker.(appendTracker); ok && !a.failed {
		rw.abort(a)
	}
	return fmt.Errorf("reading data for %s: %w", objectName, err)
}

// Append implements backend.RawWriter. Data is buffered until it fills a part, the parts are uploaded as a
// multipart upload, and CloseAppend commits it, so the object is not visible before CloseAppend.
func (rw *OCI) Append(ctx context.Context, name string, keypath backend.KeyPath, tracker backend.AppendTracker, buffer []byte) (backend.AppendTracker, error) {
	ctx, span := tracer.Start(ctx, "oci.Append", trace.WithAttributes(attribute.Int("len", len(buffer))))
	defer span.End()

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	return rw.appendBytes(ctx, backend.ObjectFileName(keypath, name), tracker, buffer)
}

func (rw *OCI) appendBytes(ctx context.Context, objectName string, tracker backend.AppendTracker, buffer []byte) (backend.AppendTracker, error) {
	var a appendTracker
	if tracker != nil {
		a = tracker.(appendTracker)
		if a.failed {
			return a, errors.New("the OCI multipart upload was aborted")
		}
	} else {
		resp, err := rw.client.CreateMultipartUpload(ctx, objectstorage.CreateMultipartUploadRequest{
			NamespaceName:                &rw.namespace,
			BucketName:                   &rw.cfg.Bucket,
			CreateMultipartUploadDetails: objectstorage.CreateMultipartUploadDetails{Object: &objectName},
			RequestMetadata:              rw.requestMetadata,
		})
		if err != nil {
			return nil, fmt.Errorf("starting the OCI multipart upload of %s: %w", objectName, err)
		}
		if resp.UploadId == nil {
			return nil, fmt.Errorf("the OCI multipart upload of %s has no upload id", objectName)
		}
		a.objectName = objectName
		a.uploadID = *resp.UploadId
	}

	a.buffer = append(a.buffer, buffer...)
	for len(a.buffer) >= rw.partSize {
		if err := rw.uploadPart(ctx, &a, a.buffer[:rw.partSize]); err != nil {
			rw.abort(a)
			a.failed = true
			return a, err
		}
		// Keep only the remainder, so the uploaded part can be freed.
		a.buffer = append([]byte(nil), a.buffer[rw.partSize:]...)
	}
	return a, nil
}

func (rw *OCI) uploadPart(ctx context.Context, a *appendTracker, data []byte) error {
	partNum := len(a.parts) + 1
	size := int64(len(data))
	resp, err := rw.client.UploadPart(ctx, objectstorage.UploadPartRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &a.objectName,
		UploadId:        &a.uploadID,
		UploadPartNum:   &partNum,
		ContentLength:   &size,
		UploadPartBody:  io.NopCloser(bytes.NewReader(data)),
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		return fmt.Errorf("uploading part %d of %s: %w", partNum, a.objectName, err)
	}
	if resp.ETag == nil {
		return fmt.Errorf("part %d of %s has no etag", partNum, a.objectName)
	}
	a.parts = append(a.parts, objectstorage.CommitMultipartUploadPartDetails{PartNum: &partNum, Etag: resp.ETag})
	return nil
}

// CloseAppend implements backend.RawWriter: it uploads what is buffered as the last part and commits the upload.
func (rw *OCI) CloseAppend(ctx context.Context, tracker backend.AppendTracker) error {
	ctx, span := tracer.Start(ctx, "oci.CloseAppend")
	defer span.End()

	if tracker == nil {
		return nil
	}
	a := tracker.(appendTracker)
	if a.failed {
		return nil
	}

	// A multipart upload needs at least one part. With nothing uploaded yet, send the buffer as one object.
	if len(a.parts) == 0 {
		rw.abort(a)
		return rw.put(ctx, a.objectName, a.buffer)
	}

	if len(a.buffer) > 0 {
		if err := rw.uploadPart(ctx, &a, a.buffer); err != nil {
			rw.abort(a)
			return err
		}
	}

	_, err := rw.client.CommitMultipartUpload(ctx, objectstorage.CommitMultipartUploadRequest{
		NamespaceName:                &rw.namespace,
		BucketName:                   &rw.cfg.Bucket,
		ObjectName:                   &a.objectName,
		UploadId:                     &a.uploadID,
		CommitMultipartUploadDetails: objectstorage.CommitMultipartUploadDetails{PartsToCommit: a.parts},
		RequestMetadata:              rw.requestMetadata,
	})
	if err != nil {
		rw.abort(a)
		return fmt.Errorf("committing the OCI multipart upload of %s: %w", a.objectName, err)
	}
	return nil
}

// abort discards an unfinished multipart upload. Failures are ignored: the bucket's lifecycle rule for
// incomplete uploads removes whatever is left.
func (rw *OCI) abort(a appendTracker) {
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	_, _ = rw.client.AbortMultipartUpload(ctx, objectstorage.AbortMultipartUploadRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &a.objectName,
		UploadId:        &a.uploadID,
		RequestMetadata: rw.requestMetadata,
	})
}

// put writes a whole object in one request. The name is used verbatim, so it must already carry the prefix.
func (rw *OCI) put(ctx context.Context, objectName string, data []byte) error {
	size := int64(len(data))
	_, err := rw.client.PutObject(ctx, objectstorage.PutObjectRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &objectName,
		ContentLength:   &size,
		PutObjectBody:   io.NopCloser(bytes.NewReader(data)),
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		return fmt.Errorf("writing OCI object %s: %w", objectName, err)
	}
	return nil
}

// Delete implements backend.RawWriter.
func (rw *OCI) Delete(ctx context.Context, name string, keypath backend.KeyPath, _ *backend.CacheInfo) error {
	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	return rw.deleteRaw(ctx, backend.ObjectFileName(keypath, name))
}

// deleteRaw deletes an object by its full name, which already carries the prefix.
func (rw *OCI) deleteRaw(ctx context.Context, objectName string) error {
	_, err := rw.client.DeleteObject(ctx, objectstorage.DeleteObjectRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &objectName,
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		if isNotFound(err) {
			return backend.ErrDoesNotExist
		}
		return fmt.Errorf("deleting OCI object %s: %w", objectName, err)
	}
	return nil
}

// List implements backend.RawReader: it returns the names one level beneath the keypath.
func (rw *OCI) List(ctx context.Context, keypath backend.KeyPath) ([]string, error) {
	ctx, span := tracer.Start(ctx, "oci.List")
	defer span.End()

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	prefix := path.Join(keypath...)
	if len(prefix) > 0 {
		prefix += dir
	}

	delimiter := dir
	objects := make([]string, 0)
	var start *string
	for {
		resp, err := rw.client.ListObjects(ctx, objectstorage.ListObjectsRequest{
			NamespaceName:   &rw.namespace,
			BucketName:      &rw.cfg.Bucket,
			Prefix:          &prefix,
			Delimiter:       &delimiter,
			Start:           start,
			RequestMetadata: rw.requestMetadata,
		})
		if err != nil {
			return objects, fmt.Errorf("listing OCI objects under %q: %w", prefix, err)
		}
		for _, p := range resp.Prefixes {
			objects = append(objects, strings.TrimPrefix(strings.TrimSuffix(p, dir), prefix))
		}
		if resp.NextStartWith == nil {
			return objects, nil
		}
		start = resp.NextStartWith
	}
}

// ListBlocks implements backend.RawReader.
func (rw *OCI) ListBlocks(ctx context.Context, tenant string) ([]uuid.UUID, []uuid.UUID, error) {
	ctx, span := tracer.Start(ctx, "oci.ListBlocks")
	defer span.End()

	var (
		blockIDs          = make([]uuid.UUID, 0, 1000)
		compactedBlockIDs = make([]uuid.UUID, 0, 1000)
		keypath           = backend.KeyPathWithPrefix(backend.KeyPath{tenant}, rw.cfg.Prefix)
	)

	prefix := path.Join(keypath...)
	if len(prefix) > 0 {
		prefix += dir
	}

	names, err := rw.listNames(ctx, prefix)
	if err != nil {
		return nil, nil, err
	}
	for _, name := range names {
		parts := strings.Split(strings.TrimPrefix(name, prefix), dir)
		// ie: <blockID>/meta.json
		if len(parts) != 2 {
			continue
		}
		if parts[1] != backend.MetaName && parts[1] != backend.CompactedMetaName {
			continue
		}
		id, err := uuid.Parse(parts[0])
		if err != nil {
			return nil, nil, err
		}
		switch parts[1] {
		case backend.MetaName:
			blockIDs = append(blockIDs, id)
		case backend.CompactedMetaName:
			compactedBlockIDs = append(compactedBlockIDs, id)
		}
	}
	return blockIDs, compactedBlockIDs, nil
}

// Find implements backend.RawReader.
func (rw *OCI) Find(ctx context.Context, keypath backend.KeyPath, f backend.FindFunc) error {
	ctx, span := tracer.Start(ctx, "oci.Find")
	defer span.End()

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	prefix := path.Join(keypath...)
	if len(prefix) > 0 {
		prefix += dir
	}

	fields := "name,timeModified"
	var start *string
	for {
		resp, err := rw.client.ListObjects(ctx, objectstorage.ListObjectsRequest{
			NamespaceName:   &rw.namespace,
			BucketName:      &rw.cfg.Bucket,
			Prefix:          &prefix,
			Fields:          &fields,
			Start:           start,
			RequestMetadata: rw.requestMetadata,
		})
		if err != nil {
			return fmt.Errorf("listing OCI objects under %q: %w", prefix, err)
		}
		for _, o := range resp.Objects {
			if o.Name == nil {
				continue
			}
			match := backend.FindMatch{Key: strings.TrimPrefix(strings.TrimSuffix(*o.Name, dir), rw.cfg.Prefix)}
			if o.TimeModified != nil {
				match.Modified = o.TimeModified.Time
			}
			f(match)
		}
		if resp.NextStartWith == nil {
			return nil
		}
		start = resp.NextStartWith
	}
}

// listNames returns the full name of every object under the prefix.
func (rw *OCI) listNames(ctx context.Context, prefix string) ([]string, error) {
	var (
		names []string
		start *string
	)
	for {
		resp, err := rw.client.ListObjects(ctx, objectstorage.ListObjectsRequest{
			NamespaceName:   &rw.namespace,
			BucketName:      &rw.cfg.Bucket,
			Prefix:          &prefix,
			Start:           start,
			RequestMetadata: rw.requestMetadata,
		})
		if err != nil {
			return names, fmt.Errorf("listing OCI objects under %q: %w", prefix, err)
		}
		for _, o := range resp.Objects {
			if o.Name != nil {
				names = append(names, *o.Name)
			}
		}
		if resp.NextStartWith == nil {
			return names, nil
		}
		start = resp.NextStartWith
	}
}

// Read implements backend.RawReader.
func (rw *OCI) Read(ctx context.Context, name string, keypath backend.KeyPath, _ *backend.CacheInfo) (io.ReadCloser, int64, error) {
	ctx, span := tracer.Start(ctx, "oci.Read")
	defer span.End()

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	objectName := backend.ObjectFileName(keypath, name)

	resp, err := rw.client.GetObject(ctx, objectstorage.GetObjectRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &objectName,
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		return nil, 0, readError(err)
	}
	var size int64 = -1
	if resp.ContentLength != nil {
		size = *resp.ContentLength
	}
	return resp.Content, size, nil
}

// ReadRange implements backend.RawReader: it fills the buffer from the offset.
func (rw *OCI) ReadRange(ctx context.Context, name string, keypath backend.KeyPath, offset uint64, buffer []byte, _ *backend.CacheInfo) error {
	ctx, span := tracer.Start(ctx, "oci.ReadRange", trace.WithAttributes(
		attribute.Int("len", len(buffer)),
		attribute.Int64("offset", int64(offset)),
	))
	defer span.End()

	if len(buffer) == 0 {
		return nil
	}

	keypath = backend.KeyPathWithPrefix(keypath, rw.cfg.Prefix)
	objectName := backend.ObjectFileName(keypath, name)

	// The range is inclusive at both ends.
	byteRange := fmt.Sprintf("bytes=%d-%d", offset, offset+uint64(len(buffer))-1)
	resp, err := rw.client.GetObject(ctx, objectstorage.GetObjectRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &objectName,
		Range:           &byteRange,
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		return readError(err)
	}
	defer resp.Content.Close()

	if _, err := io.ReadFull(resp.Content, buffer); err != nil {
		return fmt.Errorf("reading range %s of OCI object %s: %w", byteRange, objectName, err)
	}
	return nil
}

// Shutdown implements backend.RawReader.
func (rw *OCI) Shutdown() {}

// readAll reads a whole object by its full name, which already carries the prefix, and returns when it was last
// modified.
func (rw *OCI) readAll(ctx context.Context, objectName string) ([]byte, time.Time, string, error) {
	resp, err := rw.client.GetObject(ctx, objectstorage.GetObjectRequest{
		NamespaceName:   &rw.namespace,
		BucketName:      &rw.cfg.Bucket,
		ObjectName:      &objectName,
		RequestMetadata: rw.requestMetadata,
	})
	if err != nil {
		return nil, time.Time{}, "", err
	}
	defer resp.Content.Close()

	b, err := io.ReadAll(resp.Content)
	if err != nil {
		return nil, time.Time{}, "", fmt.Errorf("reading OCI object %s: %w", objectName, err)
	}
	var modified time.Time
	if resp.LastModified != nil {
		modified = resp.LastModified.Time
	}
	var etag string
	if resp.ETag != nil {
		etag = *resp.ETag
	}
	return b, modified, etag, nil
}
