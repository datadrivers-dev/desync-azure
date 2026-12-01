package azure

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/folbricht/desync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryChunkOperations(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			data := []byte("chunk to retry")
			chunk := desync.NewChunk(data)
			id := chunk.ID()
			fake := &fakeBlobs{objects: map[string][]byte{
				"/updates/prefix/" + id.String()[:4] + "/" + id.String(): data,
			}}
			var attempts atomic.Int32
			var mu sync.Mutex
			var bodies [][]byte
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := attempts.Add(1)
				if r.Method == http.MethodPut {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					mu.Lock()
					bodies = append(bodies, body)
					mu.Unlock()
					r.Body = io.NopCloser(bytes.NewReader(body))
				}
				if attempt <= 2 {
					w.Header().Set("x-ms-error-code", "ServerBusy")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				fake.ServeHTTP(w, r)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{Uncompressed: true, ErrorRetry: 2})
			switch method {
			case http.MethodGet:
				got, err := store.GetChunk(id)
				require.NoError(t, err)
				plain, err := got.Data()
				require.NoError(t, err)
				assert.Equal(t, data, plain)
			case http.MethodHead:
				present, err := store.HasChunk(id)
				require.NoError(t, err)
				assert.True(t, present)
			case http.MethodPut:
				require.NoError(t, store.StoreChunk(chunk))
				mu.Lock()
				defer mu.Unlock()
				require.Len(t, bodies, 3)
				for _, body := range bodies {
					assert.Equal(t, data, body)
				}
			}
			assert.EqualValues(t, 3, attempts.Load())
		})
	}
}

func TestPermanentErrorsForEachOperation(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		code   string
	}{
		{"missing blob", 404, "BlobNotFound"},
		{"missing container", 404, "ContainerNotFound"},
		{"permission denied", 403, "AuthorizationPermissionMismatch"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("x-ms-error-code", tt.code)
				w.WriteHeader(tt.status)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{ErrorRetry: 3})
			chunk := desync.NewChunk([]byte("data"))

			present, err := store.HasChunk(chunk.ID())
			assert.False(t, present)
			if tt.code == "BlobNotFound" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			assert.EqualValues(t, 1, attempts.Load())

			err = store.StoreChunk(chunk)
			require.Error(t, err)
			assert.EqualValues(t, 2, attempts.Load())
		})
	}
}

type failingTransport struct {
	next     http.RoundTripper
	attempts atomic.Int32
	failures int32
}

func (t *failingTransport) Do(req *http.Request) (*http.Response, error) {
	if t.attempts.Add(1) <= t.failures {
		return nil, &url.Error{Op: req.Method, URL: req.URL.String(), Err: errors.New("connection failed")}
	}
	return t.next.RoundTrip(req)
}

func TestRetryTransportFailures(t *testing.T) {
	for _, tt := range []struct {
		name     string
		failures int32
		success  bool
	}{
		{"recover", 2, true},
		{"exhausted", 3, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("network retry")
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(data)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{Uncompressed: true, ErrorRetry: 2})
			transport := &failingTransport{next: store.transport, failures: tt.failures}
			location, err := url.Parse(store.String())
			require.NoError(t, err)
			base, err := newStoreBase(location, testSAS, &container.ClientOptions{
				ClientOptions: policy.ClientOptions{Transport: transport, Retry: policy.RetryOptions{MaxRetries: -1}},
			})
			require.NoError(t, err)
			base.opt, base.transport = store.opt, store.transport
			store.StoreBase = base
			got, err := store.GetChunk(desync.NewChunk(data).ID())
			if tt.success {
				require.NoError(t, err)
				actual, err := got.Data()
				require.NoError(t, err)
				assert.Equal(t, data, actual)
			} else {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "secret")
			}
			assert.EqualValues(t, 3, transport.attempts.Load())
		})
	}
}

func TestRetryExhaustionAndPermanentErrors(t *testing.T) {
	for _, tt := range []struct {
		name     string
		status   int
		code     string
		retries  int
		attempts int
		missing  bool
	}{
		{"zero retries", 503, "ServerBusy", 0, 1, false},
		{"throttled", 429, "ServerBusy", 2, 3, false},
		{"server error", 500, "InternalError", 2, 3, false},
		{"request timeout", 408, "", 2, 3, false},
		{"permission denied", 403, "AuthorizationPermissionMismatch", 2, 1, false},
		{"missing blob", 404, "BlobNotFound", 2, 1, true},
		{"missing container", 404, "ContainerNotFound", 2, 1, false},
		{"bad request", 400, "", 2, 1, false},
		{"forbidden with missing code", 403, "BlobNotFound", 2, 1, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("x-ms-error-code", tt.code)
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, "secret+signature")
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{ErrorRetry: tt.retries})
			id := desync.NewChunk([]byte("data")).ID()
			_, err := store.GetChunk(id)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
			if tt.missing {
				assert.ErrorIs(t, err, desync.ChunkMissing{ID: id})
			} else {
				var response *azcore.ResponseError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, tt.status, response.StatusCode)
			}
			assert.EqualValues(t, tt.attempts, attempts.Load())
		})
	}
}

func TestRetryInvalidAndInterruptedBodies(t *testing.T) {
	for _, tt := range []struct {
		name      string
		truncated bool
		recover   bool
	}{
		{"invalid then success", false, true},
		{"interrupted then success", true, true},
		{"invalid exhaustion", false, false},
		{"interrupted exhaustion", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte("correct chunk contents")
			id := desync.NewChunk(data).ID()
			var attempts atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := attempts.Add(1)
				body := data
				if !tt.recover || attempt < 3 {
					body = []byte("bad")
				}
				length := len(body)
				if tt.truncated && (!tt.recover || attempt < 3) {
					length += 10
				}
				w.Header().Set("Content-Length", strconv.Itoa(length))
				_, _ = w.Write(body)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{Uncompressed: true, ErrorRetry: 2})
			got, err := store.GetChunk(id)
			assert.EqualValues(t, 3, attempts.Load())
			if tt.recover {
				require.NoError(t, err)
				actual, err := got.Data()
				require.NoError(t, err)
				assert.Equal(t, data, actual)
			} else if tt.truncated {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				var invalid desync.ChunkInvalid
				require.ErrorAs(t, err, &invalid)
				assert.Equal(t, id, invalid.ID)
			}
		})
	}
}

func TestRetryPerAttemptTimeout(t *testing.T) {
	for _, stalledBody := range []bool{false, true} {
		t.Run(fmt.Sprintf("stalled body: %t", stalledBody), func(t *testing.T) {
			data := []byte("eventual success")
			var attempts atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Add(1) < 3 {
					if stalledBody {
						w.Header().Set("Content-Length", strconv.Itoa(len(data)))
						_, _ = w.Write(data[:1])
						if flusher, ok := w.(http.Flusher); ok {
							flusher.Flush()
						}
					}
					<-r.Context().Done()
					return
				}
				_, _ = w.Write(data)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{
				Uncompressed: true, ErrorRetry: 2, Timeout: 150 * time.Millisecond,
			})
			got, err := store.GetChunk(desync.NewChunk(data).ID())
			require.NoError(t, err)
			actual, err := got.Data()
			require.NoError(t, err)
			assert.Equal(t, data, actual)
			assert.EqualValues(t, 3, attempts.Load())
		})
	}
}

func TestRetryAfterHeaders(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name    string
		headers http.Header
		base    time.Duration
		want    time.Duration
	}{
		{"linear delay", nil, 100 * time.Millisecond, 200 * time.Millisecond},
		{"azure milliseconds", http.Header{"X-Ms-Retry-After-Ms": {"500"}}, 100 * time.Millisecond, 500 * time.Millisecond},
		{"generic milliseconds", http.Header{"Retry-After-Ms": {"350"}}, 100 * time.Millisecond, 350 * time.Millisecond},
		{"seconds", http.Header{"Retry-After": {"2"}}, 0, 2 * time.Second},
		{"date", http.Header{"Retry-After": {now.Add(3 * time.Second).Format(http.TimeFormat)}}, 0, 3 * time.Second},
		{"shorter than backoff", http.Header{"Retry-After-Ms": {"10"}}, 100 * time.Millisecond, 200 * time.Millisecond},
		{"invalid falls through", http.Header{"Retry-After-Ms": {"invalid"}, "Retry-After": {"1"}}, 0, time.Second},
		{"overflow", http.Header{"Retry-After": {strconv.FormatInt(math.MaxInt64, 10)}}, 0, time.Duration(math.MaxInt64)},
		{"numeric overflow", http.Header{"Retry-After-Ms": {"999999999999999999999999"}}, 0, time.Duration(math.MaxInt64)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := &azcore.ResponseError{StatusCode: 429, RawResponse: &http.Response{Header: tt.headers}}
			assert.Equal(t, tt.want, retryDelay(err, 2, tt.base, now))
		})
	}
}

func TestRetryLinearBackoff(t *testing.T) {
	data := []byte("data")
	var mu sync.Mutex
	var times []time.Time
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		times = append(times, time.Now())
		attempt := len(times)
		mu.Unlock()
		if attempt <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write(data)
	})
	base := 30 * time.Millisecond
	store := newTestStoreWithHandler(t, handler, desync.StoreOptions{
		Uncompressed: true, ErrorRetry: 2, ErrorRetryBaseInterval: base,
	})
	_, err := store.GetChunk(desync.NewChunk(data).ID())
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 3)
	assert.GreaterOrEqual(t, times[1].Sub(times[0]), base)
	assert.GreaterOrEqual(t, times[2].Sub(times[1]), 2*base)
}

func TestRetryAfterDelaysNextRequest(t *testing.T) {
	data := []byte("data")
	var mu sync.Mutex
	var times []time.Time
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		times = append(times, time.Now())
		attempt := len(times)
		mu.Unlock()
		if attempt == 1 {
			w.Header().Set("x-ms-retry-after-ms", "80")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write(data)
	})
	store := newTestStoreWithHandler(t, handler, desync.StoreOptions{Uncompressed: true, ErrorRetry: 1})
	_, err := store.GetChunk(desync.NewChunk(data).ID())
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 2)
	assert.GreaterOrEqual(t, times[1].Sub(times[0]), 80*time.Millisecond)
}

func TestRetryableCancellation(t *testing.T) {
	err := &url.Error{Op: "Get", URL: "https://example.test/?" + testSAS, Err: context.Canceled}
	assert.False(t, retryable(err))
	assert.True(t, retryable(fmt.Errorf("body: %w", chunkReadError{io.ErrUnexpectedEOF})))
	assert.True(t, retryable(&url.Error{Op: "Get", Err: errors.New("connection failed")}))

	certErr := &url.Error{Op: "Get", URL: "https://example.test/?" + testSAS,
		Err: &tls.CertificateVerificationError{Err: errors.New("secret+signature")}}
	assert.False(t, retryable(certErr))
	safe := requestError("download chunk", certErr)
	assert.Contains(t, safe.Error(), "TLS certificate verification failed")
	assert.NotContains(t, safe.Error(), "secret")
}

func TestAdaptiveConnectionPool(t *testing.T) {
	data := []byte("connection reuse")
	var mu sync.Mutex
	var connections []string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		connections = append(connections, r.RemoteAddr)
		mu.Unlock()
		_, _ = w.Write(data)
	})
	store := newTestStoreWithHandler(t, handler, desync.StoreOptions{
		Uncompressed: true, N: desync.AdaptiveConcurrency,
	})
	assert.GreaterOrEqual(t, store.transport.MaxIdleConnsPerHost, 128)
	assert.GreaterOrEqual(t, store.transport.MaxIdleConns, 128)
	id := desync.NewChunk(data).ID()
	_, err := store.GetChunk(id)
	require.NoError(t, err)
	_, err = store.GetChunk(id)
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, connections, 2)
	assert.Equal(t, connections[0], connections[1])
}
