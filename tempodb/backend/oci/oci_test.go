package oci

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/grafana/tempo/tempodb/backend"
)

const (
	testNamespace = "testns"
	testBucket    = "testbucket"
	testPartSize  = 1024
)

type fakeObject struct {
	data     []byte
	modified time.Time
}

type fakeUpload struct {
	object string
	parts  map[int][]byte
}

// fakeOCI is the part of the Object Storage API the backend uses, kept in memory.
type fakeOCI struct {
	mu       sync.Mutex
	objects  map[string]fakeObject
	uploads  map[string]*fakeUpload
	aborted  int
	commits  int
	pageSize int
}

func newFakeOCI() *fakeOCI {
	return &fakeOCI{objects: map[string]fakeObject{}, uploads: map[string]*fakeUpload{}, pageSize: 3}
}

func (f *fakeOCI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	// /n/{namespace}/b/{bucket}/{o|u}[/{object}]
	parts := strings.SplitN(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/", 6)
	if len(parts) < 5 || parts[0] != "n" || parts[2] != "b" {
		http.Error(w, `{"code":"NotFound","message":"bad path"}`, http.StatusNotFound)
		return
	}
	if parts[1] != testNamespace || parts[3] != testBucket {
		http.Error(w, `{"code":"NamespaceNotFound","message":"wrong namespace or bucket"}`, http.StatusNotFound)
		return
	}
	kind := parts[4]
	object := ""
	if len(parts) == 6 {
		object, _ = url.PathUnescape(parts[5])
	}
	q := r.URL.Query()

	switch {
	case kind == "o" && object == "" && r.Method == http.MethodGet:
		f.list(w, q)
	case kind == "o" && r.Method == http.MethodPut:
		b, _ := io.ReadAll(r.Body)
		f.objects[object] = fakeObject{data: b, modified: time.Now()}
		w.Header().Set("etag", `"`+strconv.Itoa(len(b))+`"`)
		w.WriteHeader(http.StatusOK)
	case kind == "o" && r.Method == http.MethodGet:
		o, ok := f.objects[object]
		if !ok {
			http.Error(w, `{"code":"ObjectNotFound","message":"not found"}`, http.StatusNotFound)
			return
		}
		data := o.data
		if rng := r.Header.Get("Range"); rng != "" {
			var from, to int
			_, err := fmt.Sscanf(rng, "bytes=%d-%d", &from, &to)
			if err != nil || from >= len(data) {
				http.Error(w, `{"code":"InvalidRange","message":"bad range"}`, http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if to >= len(data) {
				to = len(data) - 1
			}
			data = data[from : to+1]
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Last-Modified", o.modified.UTC().Format(http.TimeFormat))
		w.Header().Set("etag", `"x"`)
		_, _ = w.Write(data)
	case kind == "o" && r.Method == http.MethodDelete:
		if _, ok := f.objects[object]; !ok {
			http.Error(w, `{"code":"ObjectNotFound","message":"not found"}`, http.StatusNotFound)
			return
		}
		delete(f.objects, object)
		w.WriteHeader(http.StatusNoContent)
	case kind == "u" && object == "" && r.Method == http.MethodPost:
		var d struct {
			Object string `json:"object"`
		}
		_ = json.NewDecoder(r.Body).Decode(&d)
		id := uuid.NewString()
		f.uploads[id] = &fakeUpload{object: d.Object, parts: map[int][]byte{}}
		_ = json.NewEncoder(w).Encode(map[string]string{"uploadId": id, "object": d.Object})
	case kind == "u" && r.Method == http.MethodPut:
		u, ok := f.uploads[q.Get("uploadId")]
		if !ok {
			http.Error(w, `{"code":"NoSuchUpload","message":"no upload"}`, http.StatusNotFound)
			return
		}
		n, _ := strconv.Atoi(q.Get("uploadPartNum"))
		b, _ := io.ReadAll(r.Body)
		u.parts[n] = b
		w.Header().Set("etag", fmt.Sprintf(`"part-%d"`, n))
		w.WriteHeader(http.StatusOK)
	case kind == "u" && r.Method == http.MethodPost:
		u, ok := f.uploads[q.Get("uploadId")]
		if !ok {
			http.Error(w, `{"code":"NoSuchUpload","message":"no upload"}`, http.StatusNotFound)
			return
		}
		var d struct {
			PartsToCommit []struct {
				PartNum int    `json:"partNum"`
				Etag    string `json:"etag"`
			} `json:"partsToCommit"`
		}
		_ = json.NewDecoder(r.Body).Decode(&d)
		var data []byte
		for i, p := range d.PartsToCommit {
			if p.PartNum != i+1 || p.Etag != fmt.Sprintf("part-%d", p.PartNum) && p.Etag != fmt.Sprintf(`"part-%d"`, p.PartNum) {
				http.Error(w, `{"code":"InvalidPart","message":"bad part"}`, http.StatusBadRequest)
				return
			}
			data = append(data, u.parts[p.PartNum]...)
		}
		f.objects[u.object] = fakeObject{data: data, modified: time.Now()}
		delete(f.uploads, q.Get("uploadId"))
		f.commits++
		w.Header().Set("etag", `"done"`)
		w.WriteHeader(http.StatusOK)
	case kind == "u" && r.Method == http.MethodDelete:
		delete(f.uploads, q.Get("uploadId"))
		f.aborted++
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, `{"code":"MethodNotAllowed","message":"unsupported"}`, http.StatusMethodNotAllowed)
	}
}

func (f *fakeOCI) list(w http.ResponseWriter, q url.Values) {
	prefix, delimiter, start := q.Get("prefix"), q.Get("delimiter"), q.Get("start")

	var names []string
	prefixes := map[string]struct{}{}
	for name := range f.objects {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		rest := strings.TrimPrefix(name, prefix)
		if delimiter != "" {
			if i := strings.Index(rest, delimiter); i >= 0 {
				prefixes[prefix+rest[:i+1]] = struct{}{}
				continue
			}
		}
		names = append(names, name)
	}
	sort.Strings(names)

	resp := map[string]any{"objects": []map[string]any{}}
	var page []map[string]any
	for i, name := range names {
		if start != "" && name < start {
			continue
		}
		if len(page) == f.pageSize {
			resp["nextStartWith"] = names[i]
			break
		}
		page = append(page, map[string]any{
			"name":         name,
			"size":         len(f.objects[name].data),
			"timeModified": f.objects[name].modified.UTC().Format(time.RFC3339Nano),
		})
	}
	if page != nil {
		resp["objects"] = page
	}
	var ps []string
	for p := range prefixes {
		ps = append(ps, p)
	}
	sort.Strings(ps)
	resp["prefixes"] = ps
	_ = json.NewEncoder(w).Encode(resp)
}

func (f *fakeOCI) object(name string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[name]
	return o.data, ok
}

func newTestBackend(t *testing.T, prefix string) (*OCI, *fakeOCI) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})

	fake := newFakeOCI()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	provider := common.NewRawConfigurationProvider("ocid1.tenancy.oc1..t", "ocid1.user.oc1..u", "us-sanjose-1", "aa:bb", string(pemKey), nil)
	client, err := objectstorage.NewObjectStorageClientWithConfigurationProvider(provider)
	require.NoError(t, err)
	client.Host = srv.URL

	cfg := &Config{Bucket: testBucket, Namespace: testNamespace, Prefix: prefix, PartSize: testPartSize}
	rw, err := newWithClient(cfg, client, true)
	require.NoError(t, err)
	return rw, fake
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

func TestWriteReadDelete(t *testing.T) {
	for _, prefix := range []string{"", "pre/fix"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			rw, fake := newTestBackend(t, prefix)
			ctx := context.Background()
			data := []byte("hello tempo")
			keypath := backend.KeyPath{"tenant", "block"}

			require.NoError(t, rw.Write(ctx, "meta.json", keypath, bytes.NewReader(data), int64(len(data)), nil))

			stored := "tenant/block/meta.json"
			if prefix != "" {
				stored = prefix + "/" + stored
			}
			got, ok := fake.object(stored)
			require.True(t, ok, "object stored at %s", stored)
			require.Equal(t, data, got)

			rc, size, err := rw.Read(ctx, "meta.json", keypath, nil)
			require.NoError(t, err)
			defer rc.Close()
			b, err := io.ReadAll(rc)
			require.NoError(t, err)
			require.Equal(t, data, b)
			require.Equal(t, int64(len(data)), size)

			require.NoError(t, rw.Delete(ctx, "meta.json", keypath, nil))
			_, _, err = rw.Read(ctx, "meta.json", keypath, nil)
			require.ErrorIs(t, err, backend.ErrDoesNotExist)
		})
	}
}

func TestReadMissing(t *testing.T) {
	rw, _ := newTestBackend(t, "")
	_, _, err := rw.Read(context.Background(), "nope", backend.KeyPath{"a"}, nil)
	require.ErrorIs(t, err, backend.ErrDoesNotExist)

	err = rw.ReadRange(context.Background(), "nope", backend.KeyPath{"a"}, 0, make([]byte, 4), nil)
	require.ErrorIs(t, err, backend.ErrDoesNotExist)
}

func TestWriteStreamsLargeObjects(t *testing.T) {
	tests := []struct {
		name string
		size int
		// declared is the size passed to Write; -1 means unknown.
		declared  int64
		multipart bool
	}{
		{"empty unknown size", 0, -1, false},
		{"under a part, unknown size", testPartSize - 1, -1, false},
		{"exactly a part, unknown size", testPartSize, -1, false},
		{"several parts, unknown size", testPartSize*3 + 17, -1, true},
		{"several parts, known size", testPartSize*3 + 17, testPartSize*3 + 17, true},
		{"exact multiple of the part size", testPartSize * 3, -1, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rw, fake := newTestBackend(t, "")
			data := randomBytes(t, tc.size)

			err := rw.Write(context.Background(), "data.parquet", backend.KeyPath{"t", "b"}, io.MultiReader(bytes.NewReader(data)), tc.declared, nil)
			require.NoError(t, err)

			got, ok := fake.object("t/b/data.parquet")
			require.True(t, ok)
			require.True(t, bytes.Equal(data, got), "content differs")
			if tc.multipart {
				require.Equal(t, 1, fake.commits)
			}
			require.Empty(t, fake.uploads, "no upload left open")
		})
	}
}

type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestWriteAbortsWhenTheSourceFails(t *testing.T) {
	rw, fake := newTestBackend(t, "")
	boom := errors.New("boom")

	err := rw.Write(context.Background(), "data", backend.KeyPath{"t"}, &failingReader{data: randomBytes(t, testPartSize*2+5), err: boom}, -1, nil)
	require.ErrorIs(t, err, boom)

	_, ok := fake.object("t/data")
	require.False(t, ok, "a partial object must not be committed")
	require.Equal(t, 1, fake.aborted)
	require.Empty(t, fake.uploads)
}

func TestAppend(t *testing.T) {
	rw, fake := newTestBackend(t, "pre")
	ctx := context.Background()
	keypath := backend.KeyPath{"t", "b"}

	var (
		want    []byte
		tracker backend.AppendTracker
		err     error
	)
	// Small and large buffers, so some calls fill a part and some do not.
	for _, n := range []int{10, testPartSize / 2, testPartSize * 2, 3, testPartSize - 1, 1} {
		buf := randomBytes(t, n)
		want = append(want, buf...)
		tracker, err = rw.Append(ctx, "data", keypath, tracker, buf)
		require.NoError(t, err)
	}

	_, ok := fake.object("pre/t/b/data")
	require.False(t, ok, "the object is not visible before CloseAppend")

	require.NoError(t, rw.CloseAppend(ctx, tracker))

	got, ok := fake.object("pre/t/b/data")
	require.True(t, ok)
	require.True(t, bytes.Equal(want, got), "appended content differs")
	require.Empty(t, fake.uploads)
}

func TestAppendSmallerThanOnePart(t *testing.T) {
	rw, fake := newTestBackend(t, "")
	ctx := context.Background()

	tracker, err := rw.Append(ctx, "data", backend.KeyPath{"t"}, nil, []byte("tiny"))
	require.NoError(t, err)
	require.NoError(t, rw.CloseAppend(ctx, tracker))

	got, ok := fake.object("t/data")
	require.True(t, ok)
	require.Equal(t, []byte("tiny"), got)
	require.Empty(t, fake.uploads)
}

func TestCloseAppendNilTracker(t *testing.T) {
	rw, _ := newTestBackend(t, "")
	require.NoError(t, rw.CloseAppend(context.Background(), nil))
}

func TestReadRange(t *testing.T) {
	rw, _ := newTestBackend(t, "")
	ctx := context.Background()
	data := randomBytes(t, 500)
	require.NoError(t, rw.Write(ctx, "o", backend.KeyPath{"t"}, bytes.NewReader(data), int64(len(data)), nil))

	buf := make([]byte, 100)
	require.NoError(t, rw.ReadRange(ctx, "o", backend.KeyPath{"t"}, 200, buf, nil))
	require.Equal(t, data[200:300], buf)

	// the last bytes
	buf = make([]byte, 10)
	require.NoError(t, rw.ReadRange(ctx, "o", backend.KeyPath{"t"}, 490, buf, nil))
	require.Equal(t, data[490:], buf)

	// asking for more than is there is an error, not silent zeros
	buf = make([]byte, 100)
	require.Error(t, rw.ReadRange(ctx, "o", backend.KeyPath{"t"}, 450, buf, nil))

	require.NoError(t, rw.ReadRange(ctx, "o", backend.KeyPath{"t"}, 0, nil, nil))
}

func putMeta(t *testing.T, rw *OCI, tenant string, id uuid.UUID, name string) {
	t.Helper()
	require.NoError(t, rw.Write(context.Background(), name, backend.KeyPathForBlock(id, tenant), strings.NewReader("{}"), 2, nil))
}

func TestListListBlocksFind(t *testing.T) {
	for _, prefix := range []string{"", "pre"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			rw, _ := newTestBackend(t, prefix)
			ctx := context.Background()

			live := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New()}
			compacted := []uuid.UUID{uuid.New(), uuid.New()}
			for _, id := range live {
				putMeta(t, rw, "tenant-a", id, backend.MetaName)
				// other objects in the block must not be mistaken for blocks
				putMeta(t, rw, "tenant-a", id, "data.parquet")
			}
			for _, id := range compacted {
				putMeta(t, rw, "tenant-a", id, backend.CompactedMetaName)
			}
			putMeta(t, rw, "tenant-b", uuid.New(), backend.MetaName)

			tenants, err := rw.List(ctx, backend.KeyPath{})
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"tenant-a", "tenant-b"}, tenants)

			blocks, err := rw.List(ctx, backend.KeyPath{"tenant-a"})
			require.NoError(t, err)
			require.Len(t, blocks, len(live)+len(compacted))

			gotLive, gotCompacted, err := rw.ListBlocks(ctx, "tenant-a")
			require.NoError(t, err)
			require.ElementsMatch(t, live, gotLive)
			require.ElementsMatch(t, compacted, gotCompacted)

			var keys []string
			require.NoError(t, rw.Find(ctx, backend.KeyPath{"tenant-a"}, func(m backend.FindMatch) {
				require.False(t, m.Modified.IsZero())
				keys = append(keys, m.Key)
			}))
			// more objects than one page of the fake, so paging is exercised
			require.Len(t, keys, len(live)*2+len(compacted))
			for _, k := range keys {
				require.True(t, strings.HasPrefix(k, "/tenant-a/") || strings.HasPrefix(k, "tenant-a/"), "key %q keeps its tenant and drops the configured prefix", k)
			}
		})
	}
}

func TestCompactor(t *testing.T) {
	rw, fake := newTestBackend(t, "pre")
	ctx := context.Background()
	id := uuid.New()

	meta := backend.NewBlockMeta("tenant", id, "vParquet4")
	b, err := json.Marshal(meta)
	require.NoError(t, err)
	require.NoError(t, rw.Write(ctx, backend.MetaName, backend.KeyPathForBlock(id, "tenant"), bytes.NewReader(b), int64(len(b)), nil))
	putMeta(t, rw, "tenant", id, "data.parquet")

	require.NoError(t, rw.MarkBlockCompacted(id, "tenant"))
	_, ok := fake.object(backend.MetaFileName(id, "tenant", "pre"))
	require.False(t, ok, "meta.json is gone")
	_, ok = fake.object(backend.CompactedMetaFileName(id, "tenant", "pre"))
	require.True(t, ok, "meta.compacted.json exists")

	compacted, err := rw.CompactedBlockMeta(id, "tenant")
	require.NoError(t, err)
	require.Equal(t, id.String(), compacted.BlockID.String())
	require.WithinDuration(t, time.Now(), compacted.CompactedTime, time.Minute)

	require.NoError(t, rw.ClearBlock(id, "tenant"))
	live, comp, err := rw.ListBlocks(ctx, "tenant")
	require.NoError(t, err)
	require.Empty(t, live)
	require.Empty(t, comp)
	_, ok = fake.object(backend.RootPath(id, "tenant", "pre") + "/data.parquet")
	require.False(t, ok, "every object of the block is deleted")

	_, err = rw.CompactedBlockMeta(id, "tenant")
	require.ErrorIs(t, err, backend.ErrDoesNotExist)
}

func TestCompactorRejectsEmptyIDs(t *testing.T) {
	rw, _ := newTestBackend(t, "")
	require.ErrorIs(t, rw.MarkBlockCompacted(uuid.New(), ""), backend.ErrEmptyTenantID)
	require.ErrorIs(t, rw.MarkBlockCompacted(uuid.Nil, "t"), backend.ErrEmptyBlockID)
	require.Error(t, rw.ClearBlock(uuid.Nil, "t"))
	_, err := rw.CompactedBlockMeta(uuid.Nil, "t")
	require.ErrorIs(t, err, backend.ErrEmptyBlockID)
}

func TestConfigValidate(t *testing.T) {
	require.Error(t, (&Config{}).Validate(), "bucket is required")
	require.NoError(t, (&Config{Bucket: "b"}).Validate())
	require.NoError(t, (&Config{Bucket: "b", Provider: "Resource-Principal"}).Validate())
	require.Error(t, (&Config{Bucket: "b", Provider: "nope"}).Validate())
	require.Error(t, (&Config{Bucket: "b", PartSize: 1024}).Validate(), "parts below the OCI minimum are refused")
	require.NoError(t, (&Config{Bucket: "b", PartSize: MinPartSize}).Validate())
}

func TestConfigPathMatches(t *testing.T) {
	a := &Config{Bucket: "b", Namespace: "n", Prefix: "p"}
	require.True(t, a.PathMatches(&Config{Bucket: "b", Namespace: "n", Prefix: "p"}))
	require.False(t, a.PathMatches(&Config{Bucket: "b2", Namespace: "n", Prefix: "p"}))
	require.False(t, a.PathMatches(&Config{Bucket: "b", Namespace: "n", Prefix: "q"}))
}

func TestNewRequiresConfig(t *testing.T) {
	_, _, _, err := New(nil)
	require.Error(t, err)
	_, _, _, err = New(&Config{})
	require.Error(t, err)
}

// requestCount reads how many requests the shared backend histogram has recorded with the status code.
func requestCount(t *testing.T, statusCode string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var n uint64
	for _, f := range families {
		if f.GetName() != "tempodb_backend_request_duration_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "status_code" && l.GetValue() == statusCode {
					n += m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return n
}

func TestRequestsAreInstrumented(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})

	srv := httptest.NewServer(newFakeOCI())
	t.Cleanup(srv.Close)

	provider := common.NewRawConfigurationProvider("ocid1.tenancy.oc1..t", "ocid1.user.oc1..u", "us-sanjose-1", "aa:bb", string(pemKey), nil)
	client, err := objectstorage.NewObjectStorageClientWithConfigurationProvider(provider)
	require.NoError(t, err)
	client.Host = srv.URL
	instrument(&client)

	rw, err := newWithClient(&Config{Bucket: testBucket, Namespace: testNamespace, PartSize: testPartSize}, client, true)
	require.NoError(t, err)

	ok, missing := requestCount(t, "200"), requestCount(t, "404")
	require.NoError(t, rw.Write(context.Background(), "o", backend.KeyPath{"t"}, strings.NewReader("x"), 1, nil))
	_, _, err = rw.Read(context.Background(), "gone", backend.KeyPath{"t"}, nil)
	require.ErrorIs(t, err, backend.ErrDoesNotExist)

	require.Greater(t, requestCount(t, "200"), ok, "a successful request is counted with its status code")
	require.Greater(t, requestCount(t, "404"), missing, "a failed request is counted with its status code")
}
