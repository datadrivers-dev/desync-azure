package azure

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/folbricht/desync"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

const testSAS = "sv=2024-11-04&sr=c&si=fleet&sig=secret%2Bsignature"

type blobRequest struct {
	method, path, query, blobType string
}

type fakeBlobs struct {
	mu       sync.Mutex
	objects  map[string][]byte
	requests []blobRequest
	status   int
	code     string
}

func (f *fakeBlobs) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, blobRequest{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("x-ms-blob-type")})
	if f.status != 0 {
		w.Header().Set("x-ms-error-code", f.code)
		w.WriteHeader(f.status)
		_, _ = io.WriteString(w, "response body contains secret+signature")
		return
	}
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.objects[r.URL.Path] = data
		w.WriteHeader(http.StatusCreated)
	case http.MethodHead, http.MethodGet:
		data, ok := f.objects[r.URL.Path]
		if !ok {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func newTestStore(t *testing.T, opt desync.StoreOptions) (Store, *fakeBlobs) {
	t.Helper()
	fake := &fakeBlobs{objects: make(map[string][]byte)}
	return newTestStoreWithHandler(t, fake, opt), fake
}

func newTestStoreWithHandler(t *testing.T, handler http.Handler, opt desync.StoreOptions) Store {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	endpoint.Scheme = "azure+https"
	endpoint.Path = "/updates/prefix"
	opt.TrustInsecure = true
	store, err := NewStore(endpoint, testSAS, opt)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	return store
}

func TestStoreChunkRoundTrip(t *testing.T) {
	for _, tt := range []struct {
		name string
		opt  desync.StoreOptions
	}{
		{"compressed", desync.StoreOptions{}},
		{"uncompressed", desync.StoreOptions{Uncompressed: true}},
		{"encrypted", desync.StoreOptions{Encryption: true, EncryptionKey: strings.Repeat("12", 32)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, fake := newTestStore(t, tt.opt)
			data := []byte("application update chunk data")
			chunk := desync.NewChunk(data)
			id := chunk.ID()
			name := "/updates/prefix/" + id.String()[:4] + "/" + id.String() + store.extension

			present, err := store.HasChunk(id)
			require.NoError(t, err)
			assert.False(t, present)
			_, err = store.GetChunk(id)
			require.ErrorIs(t, err, desync.ChunkMissing{ID: id})

			require.NoError(t, store.StoreChunk(chunk))
			require.NoError(t, store.StoreChunk(chunk))
			present, err = store.HasChunk(id)
			require.NoError(t, err)
			assert.True(t, present)

			fake.mu.Lock()
			before := len(fake.requests)
			fake.mu.Unlock()
			got, err := store.GetChunk(id)
			require.NoError(t, err)
			plain, err := got.Data()
			require.NoError(t, err)
			assert.Equal(t, data, plain)

			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Len(t, fake.requests, before+1)
			assert.Equal(t, http.MethodGet, fake.requests[before].method)
			assert.Equal(t, name, fake.requests[before].path)
			assert.Contains(t, fake.objects, name)
			if tt.opt.Uncompressed {
				assert.Equal(t, data, fake.objects[name])
			} else {
				assert.NotEqual(t, data, fake.objects[name])
			}
			expectedQuery, err := url.ParseQuery(testSAS)
			require.NoError(t, err)
			for _, request := range fake.requests {
				query, err := url.ParseQuery(request.query)
				require.NoError(t, err)
				assert.Equal(t, expectedQuery, query)
				if request.method == http.MethodPut {
					assert.Equal(t, "BlockBlob", request.blobType)
				}
			}
		})
	}
}

func TestStoreChunkPreservesStorageFormat(t *testing.T) {
	store, fake := newTestStore(t, desync.StoreOptions{})
	chunk := desync.NewChunk([]byte("already compressed chunk"))
	id := chunk.ID()
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderCRC(false))
	require.NoError(t, err)
	defer encoder.Close()
	data, err := chunk.Data()
	require.NoError(t, err)
	stored := encoder.EncodeAll(data, nil)
	defaultStored, err := chunk.Storage(store.converters)
	require.NoError(t, err)
	require.NotEqual(t, defaultStored, stored)
	fromStorage, err := desync.NewChunkFromStorage(id, stored, store.converters, false)
	require.NoError(t, err)
	require.NoError(t, store.StoreChunk(fromStorage))
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Equal(t, stored, fake.objects["/updates/"+store.nameFromID(id)])
}

func TestStoreErrors(t *testing.T) {
	store, fake := newTestStore(t, desync.StoreOptions{})
	id := desync.NewChunk([]byte("some data")).ID()
	for _, tt := range []struct {
		name   string
		status int
		code   string
	}{
		{"missing container", http.StatusNotFound, "ContainerNotFound"},
		{"unknown not found", http.StatusNotFound, ""},
		{"unauthorized", http.StatusForbidden, "AuthorizationPermissionMismatch"},
		{"server error", http.StatusInternalServerError, "InternalError"},
		{"untrusted error code", http.StatusForbidden, "secret+signature"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake.mu.Lock()
			fake.status, fake.code = tt.status, tt.code
			fake.mu.Unlock()
			_, getErr := store.GetChunk(id)
			present, hasErr := store.HasChunk(id)
			writeErr := store.StoreChunk(desync.NewChunk([]byte("some data")))
			assert.False(t, present)
			for _, err := range []error{getErr, hasErr, writeErr} {
				require.Error(t, err)
				assert.NotErrorIs(t, err, desync.ChunkMissing{ID: id})
				assert.NotContains(t, err.Error(), "secret")
				var response *azcore.ResponseError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.status, response.StatusCode)
			}
		})
	}
}

func TestStoreTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer server.Close()
	defer close(release)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	endpoint.Scheme = "azure+https"
	endpoint.Path = "/updates"
	store, err := NewStore(endpoint, testSAS, desync.StoreOptions{TrustInsecure: true, Timeout: 100 * time.Millisecond})
	require.NoError(t, err)
	defer store.Close()
	_, err = store.GetChunk(desync.NewChunk([]byte("data")).ID())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotContains(t, err.Error(), "secret")
}

func TestRequestErrorRedactsTransportURL(t *testing.T) {
	err := &url.Error{Op: "Get", URL: "https://example.test/updates?" + testSAS, Err: errors.New("connection failed")}
	safe := requestError("download chunk", err)
	require.Error(t, safe)
	assert.NotContains(t, safe.Error(), "secret")
	assert.Contains(t, safe.Error(), "download chunk")
}

func TestStoreCorruptChunk(t *testing.T) {
	store, fake := newTestStore(t, desync.StoreOptions{Uncompressed: true})
	id := desync.NewChunk([]byte("correct")).ID()
	fake.mu.Lock()
	fake.objects["/updates/"+store.nameFromID(id)] = []byte("corrupt")
	fake.mu.Unlock()
	_, err := store.GetChunk(id)
	var invalid desync.ChunkInvalid
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, id, invalid.ID)

	store.opt.SkipVerify = true
	chunk, err := store.GetChunk(id)
	require.NoError(t, err)
	data, err := chunk.Data()
	require.NoError(t, err)
	assert.Equal(t, []byte("corrupt"), data)
}

func TestStoreConcurrentChunks(t *testing.T) {
	store, _ := newTestStore(t, desync.StoreOptions{})
	var group errgroup.Group
	for i := range 20 {
		group.Go(func() error {
			data := fmt.Appendf(nil, "chunk %d", i)
			chunk := desync.NewChunk(data)
			if err := store.StoreChunk(chunk); err != nil {
				return err
			}
			got, err := store.GetChunk(chunk.ID())
			if err != nil {
				return err
			}
			plain, err := got.Data()
			if err != nil {
				return err
			}
			if string(plain) != string(data) {
				return fmt.Errorf("incorrect data for chunk %d", i)
			}
			return nil
		})
	}
	require.NoError(t, group.Wait())
}
