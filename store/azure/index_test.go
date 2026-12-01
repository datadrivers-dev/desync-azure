package azure

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/folbricht/desync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testIndex(t *testing.T) desync.Index {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "..", "testdata", "blob1.caibx"))
	require.NoError(t, err)
	defer file.Close()
	idx, err := desync.IndexFromReader(file)
	require.NoError(t, err)
	return idx
}

func newTestIndexStore(t *testing.T, handler http.Handler, opt desync.StoreOptions) IndexStore {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	location, err := url.Parse("azure+" + server.URL + "/updates/release%20v1")
	require.NoError(t, err)
	opt.TrustInsecure = true
	store, err := NewIndexStore(location, testSAS, opt)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	return store
}

func TestIndexRoundTripAndReplacement(t *testing.T) {
	fake := &fakeBlobs{objects: make(map[string][]byte)}
	store := newTestIndexStore(t, fake, desync.StoreOptions{})
	idx := testIndex(t)

	_, err := store.GetIndex("missing.caibx")
	require.ErrorIs(t, err, fs.ErrNotExist)
	var missing desync.NoSuchObject
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, "missing.caibx", missing.Location)

	name := "nested/index v1.caibx"
	require.NoError(t, store.StoreIndex(name, idx))
	got, err := store.GetIndex(name)
	require.NoError(t, err)
	assert.Equal(t, idx, got)
	assert.NotContains(t, store.String(), "secret")

	idx.Chunks = idx.Chunks[:1]
	require.NoError(t, store.StoreIndex(name, idx))
	got, err = store.GetIndex(name)
	require.NoError(t, err)
	assert.Equal(t, idx, got)
	location, err := url.Parse(store.String() + "/")
	require.NoError(t, err)
	trailing, err := NewIndexStore(location, testSAS, desync.StoreOptions{TrustInsecure: true})
	require.NoError(t, err)
	defer trailing.Close()
	got, err = trailing.GetIndex(name)
	require.NoError(t, err)
	assert.Equal(t, idx, got)
	fake.mu.Lock()
	assert.Contains(t, fake.objects, "/updates/release v1/nested/index v1.caibx")
	fake.mu.Unlock()
}

func TestIndexErrorsAndRetry(t *testing.T) {
	for _, tt := range []struct {
		name    string
		status  int
		code    string
		missing bool
	}{
		{"missing blob", http.StatusNotFound, "BlobNotFound", true},
		{"missing container", http.StatusNotFound, "ContainerNotFound", false},
		{"permission denied", http.StatusForbidden, "AuthorizationPermissionMismatch", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeBlobs{objects: make(map[string][]byte), status: tt.status, code: tt.code}
			store := newTestIndexStore(t, fake, desync.StoreOptions{ErrorRetry: 2})
			_, err := store.GetIndexReader("index.caibx")
			require.Error(t, err)
			assert.Equal(t, tt.missing, errors.Is(err, fs.ErrNotExist))
			assert.NotContains(t, err.Error(), "secret")
			if !tt.missing {
				var response *azcore.ResponseError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.status, response.StatusCode)
			}
			err = store.StoreIndex("index.caibx", testIndex(t))
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
			fake.mu.Lock()
			assert.Len(t, fake.requests, 2)
			fake.mu.Unlock()
		})
	}

	fake := &fakeBlobs{objects: make(map[string][]byte)}
	var gets, puts atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var attempt int32
		switch r.Method {
		case http.MethodGet:
			attempt = gets.Add(1)
		case http.MethodPut:
			attempt = puts.Add(1)
		}
		if attempt == 1 {
			w.Header().Set("x-ms-error-code", "ServerBusy")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fake.ServeHTTP(w, r)
	})
	store := newTestIndexStore(t, handler, desync.StoreOptions{ErrorRetry: 1})
	idx := testIndex(t)
	require.NoError(t, store.StoreIndex("index.caibx", idx))
	got, err := store.GetIndex("index.caibx")
	require.NoError(t, err)
	assert.Equal(t, idx, got)
	assert.EqualValues(t, 2, puts.Load())
	assert.EqualValues(t, 2, gets.Load())
}

func TestIndexReaderLifetimeAndSanitization(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, "data")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	store := newTestIndexStore(t, handler, desync.StoreOptions{Timeout: 100 * time.Millisecond})
	reader, err := store.GetIndexReader("index.caibx")
	require.NoError(t, err)
	_, err = io.ReadAll(reader)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotContains(t, err.Error(), "secret")
	require.NoError(t, reader.Close())

	reader = indexReader{
		body:   io.NopCloser(errorReader{}),
		cancel: func() {},
	}
	_, err = io.ReadAll(reader)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
	require.NoError(t, reader.Close())
}

func TestIndexReaderCloseCancelsRequest(t *testing.T) {
	stopped := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, "data")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
		close(stopped)
	})
	store := newTestIndexStore(t, handler, desync.StoreOptions{})
	reader, err := store.GetIndexReader("index.caibx")
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	select {
	case <-stopped:
	case <-time.After(time.Second):
		assert.Fail(t, "closing the index reader did not stop the request")
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) {
	return 0, errors.New("secret+signature in response")
}

func TestIndexRejectsEncryptionAndInvalidNames(t *testing.T) {
	location, err := url.Parse("azure+https://account.example/updates")
	require.NoError(t, err)
	_, err = NewIndexStore(location, testSAS, desync.StoreOptions{Encryption: true})
	require.ErrorContains(t, err, "encryption")

	fake := &fakeBlobs{objects: make(map[string][]byte)}
	store := newTestIndexStore(t, fake, desync.StoreOptions{})
	for _, name := range []string{"", ".", ".."} {
		_, err := store.GetIndexReader(name)
		require.Error(t, err)
		require.Error(t, store.StoreIndex(name, desync.Index{}))
	}
	fake.mu.Lock()
	assert.Empty(t, fake.requests)
	fake.mu.Unlock()
}

type stagedIndexBlobs struct {
	mu       sync.Mutex
	blocks   map[string][]byte
	object   []byte
	failOnce bool
	stages   int
	commits  int
}

func (f *stagedIndexBlobs) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodPut && r.URL.Query().Get("comp") == "block":
		f.stages++
		if f.failOnce {
			f.failOnce = false
			w.Header().Set("x-ms-error-code", "ServerBusy")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.blocks[r.URL.Query().Get("blockid")] = data
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodPut && r.URL.Query().Get("comp") == "blocklist":
		var list struct {
			Latest []string `xml:"Latest"`
		}
		if err := xml.NewDecoder(r.Body).Decode(&list); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var data []byte
		for _, id := range list.Latest {
			block, ok := f.blocks[id]
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data = append(data, block...)
		}
		f.object = data
		f.commits++
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodGet:
		w.Header().Set("Content-Length", strconv.Itoa(len(f.object)))
		_, _ = w.Write(f.object)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestLargeIndexStreamingAndRetry(t *testing.T) {
	fake := &stagedIndexBlobs{blocks: make(map[string][]byte), failOnce: true}
	store := newTestIndexStore(t, fake, desync.StoreOptions{ErrorRetry: 1})
	idx := testIndex(t)
	chunk := idx.Chunks[0]
	idx.Chunks = make([]desync.IndexChunk, 110000)
	for n := range idx.Chunks {
		chunk.Start = uint64(n) * chunk.Size
		idx.Chunks[n] = chunk
	}
	require.NoError(t, store.StoreIndex("large.caibx", idx))
	got, err := store.GetIndex("large.caibx")
	require.NoError(t, err)
	assert.Equal(t, idx, got)
	fake.mu.Lock()
	assert.GreaterOrEqual(t, fake.stages, 3)
	assert.Equal(t, 1, fake.commits)
	assert.Greater(t, len(fake.object), 4<<20)
	fake.mu.Unlock()

	fake.mu.Lock()
	fake.failOnce = true
	fake.mu.Unlock()
	store.opt.ErrorRetry = 0
	err = store.StoreIndex("large.caibx", idx)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secret")
	got, err = store.GetIndex("large.caibx")
	require.NoError(t, err)
	assert.Equal(t, idx, got)
}
