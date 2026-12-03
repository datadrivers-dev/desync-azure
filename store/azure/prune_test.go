package azure

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/folbricht/desync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type prunePage struct {
	names  []string
	marker string
}

type pruneService struct {
	mu             sync.Mutex
	pages          map[string]prunePage
	objects        map[string]bool
	listAttempts   map[string]int
	deleteAttempts map[string]int
	listFailures   map[string]int
	deleteFailures map[string]int
	listStatus     int
	deleteStatus   int
	prefixes       []string
}

func (f *pruneService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method == http.MethodGet && r.URL.Query().Get("comp") == "list" {
		f.prefixes = append(f.prefixes, r.URL.Query().Get("prefix"))
		marker := r.URL.Query().Get("marker")
		f.listAttempts[marker]++
		if f.listStatus != 0 || f.listFailures[marker] > 0 {
			status := f.listStatus
			if status == 0 {
				status = http.StatusServiceUnavailable
				f.listFailures[marker]--
			}
			w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "secret+signature")
			return
		}
		page := f.pages[marker]
		_, _ = io.WriteString(w, "<EnumerationResults><Blobs>")
		for _, name := range page.names {
			_, _ = io.WriteString(w, "<Blob><Name>")
			_ = xml.EscapeText(w, []byte(name))
			_, _ = io.WriteString(w, "</Name></Blob>")
		}
		_, _ = io.WriteString(w, "</Blobs><NextMarker>")
		_ = xml.EscapeText(w, []byte(page.marker))
		_, _ = io.WriteString(w, "</NextMarker></EnumerationResults>")
		return
	}
	if r.Method == http.MethodDelete {
		name := strings.TrimPrefix(r.URL.Path, "/updates/")
		f.deleteAttempts[name]++
		if f.deleteStatus != 0 || f.deleteFailures[name] > 0 {
			status := f.deleteStatus
			if status == 0 {
				status = http.StatusServiceUnavailable
				f.deleteFailures[name]--
			}
			w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "secret+signature")
			return
		}
		if !f.objects[name] {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(f.objects, name)
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.WriteHeader(http.StatusMethodNotAllowed)
}

func newPruneService() *pruneService {
	return &pruneService{
		pages:          make(map[string]prunePage),
		objects:        make(map[string]bool),
		listAttempts:   make(map[string]int),
		deleteAttempts: make(map[string]int),
		listFailures:   make(map[string]int),
		deleteFailures: make(map[string]int),
	}
}

func TestPrunePaginationAndObjectSafety(t *testing.T) {
	fake := newPruneService()
	store := newTestStoreWithHandler(t, fake, desync.StoreOptions{ErrorRetry: 1})
	keep := desync.NewChunk([]byte("keep")).ID()
	remove := desync.NewChunk([]byte("remove")).ID()
	other := desync.NewChunk([]byte("other")).ID()
	keepName, removeName := store.nameFromID(keep), store.nameFromID(remove)
	survivors := []string{
		keepName,
		"prefix/indexes/update.caidx",
		"prefix/not-a-chunk",
		"prefix/" + other.String()[:2] + "/" + other.String() + store.extension,
		"prefix/" + strings.ToUpper(other.String()[:4]) + "/" + strings.ToUpper(other.String()) + store.extension,
		"prefix/" + other.String()[:4] + "/" + other.String() + ".different",
		"outside/" + other.String()[:4] + "/" + other.String() + store.extension,
	}
	for _, name := range append(survivors, removeName) {
		fake.objects[name] = true
	}
	fake.pages[""] = prunePage{names: append([]string{removeName}, survivors[:3]...), marker: "page 2"}
	fake.pages["page 2"] = prunePage{names: survivors[3:]}
	fake.listFailures["page 2"] = 1
	fake.deleteFailures[removeName] = 1
	require.NoError(t, store.Prune(context.Background(), map[desync.ChunkID]struct{}{keep: {}}))
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.NotContains(t, fake.objects, removeName)
	for _, name := range survivors {
		assert.Contains(t, fake.objects, name)
	}
	assert.Equal(t, 2, fake.listAttempts["page 2"])
	assert.Equal(t, 2, fake.deleteAttempts[removeName])
	assert.Len(t, fake.deleteAttempts, 1)
	assert.Equal(t, []string{"prefix/", "prefix/", "prefix/"}, fake.prefixes)
}

func TestPruneOnlyConfiguredFormat(t *testing.T) {
	for _, tt := range []struct {
		name string
		opt  desync.StoreOptions
	}{
		{"uncompressed", desync.StoreOptions{Uncompressed: true}},
		{"encrypted", desync.StoreOptions{Encryption: true, EncryptionKey: strings.Repeat("12", 32)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newPruneService()
			store := newTestStoreWithHandler(t, fake, tt.opt)
			id := desync.NewChunk([]byte("data")).ID()
			current := store.nameFromID(id)
			different := "prefix/" + id.String()[:4] + "/" + id.String() + ".other"
			fake.pages[""] = prunePage{names: []string{current, different}}
			fake.objects[current], fake.objects[different] = true, true
			require.NoError(t, store.Prune(context.Background(), nil))
			fake.mu.Lock()
			defer fake.mu.Unlock()
			assert.NotContains(t, fake.objects, current)
			assert.Contains(t, fake.objects, different)
		})
	}
}

func TestPruneMissingAndPermanentErrors(t *testing.T) {
	for _, tt := range []struct {
		name       string
		listStatus int
		delStatus  int
		missing    bool
	}{
		{"already missing", 0, 0, true},
		{"list denied", http.StatusForbidden, 0, false},
		{"delete denied", 0, http.StatusForbidden, false},
		{"blob has snapshots", 0, http.StatusConflict, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake := newPruneService()
			store := newTestStoreWithHandler(t, fake, desync.StoreOptions{ErrorRetry: 2})
			name := store.nameFromID(desync.NewChunk([]byte("data")).ID())
			fake.pages[""] = prunePage{names: []string{name}}
			fake.objects[name] = !tt.missing
			fake.listStatus, fake.deleteStatus = tt.listStatus, tt.delStatus
			err := store.Prune(context.Background(), nil)
			if tt.missing {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "secret")
				var response *azcore.ResponseError
				require.ErrorAs(t, err, &response)
				assert.Equal(t, max(tt.listStatus, tt.delStatus), response.StatusCode)
			}
			fake.mu.Lock()
			assert.Equal(t, 1, fake.listAttempts[""])
			if tt.listStatus != 0 {
				assert.Empty(t, fake.deleteAttempts)
			} else {
				assert.Equal(t, 1, fake.deleteAttempts[name])
			}
			fake.mu.Unlock()
		})
	}
}

func TestPruneCancelAndRetryDelay(t *testing.T) {
	for _, phase := range []string{"list", "delete"} {
		t.Run(phase, func(t *testing.T) {
			fake := newPruneService()
			started := make(chan struct{})
			var once sync.Once
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase == "list" && r.Method == http.MethodGet || phase == "delete" && r.Method == http.MethodDelete {
					once.Do(func() { close(started) })
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				fake.ServeHTTP(w, r)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{ErrorRetry: 2, ErrorRetryBaseInterval: time.Hour})
			name := store.nameFromID(desync.NewChunk([]byte("data")).ID())
			fake.pages[""] = prunePage{names: []string{name}}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- store.Prune(ctx, nil) }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				cancel()
				require.FailNow(t, "request did not start")
			}
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, desync.Interrupted{})
			case <-time.After(5 * time.Second):
				require.FailNow(t, "prune did not stop after cancellation")
			}
		})
	}
}

func TestPruneCancelInFlight(t *testing.T) {
	started := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	store := newTestStoreWithHandler(t, handler, desync.StoreOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- store.Prune(ctx, nil) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		cancel()
		require.FailNow(t, "request did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, desync.Interrupted{})
	case <-time.After(5 * time.Second):
		require.FailNow(t, "prune did not cancel its request")
	}
}

func TestPruneRejectsMalformedListings(t *testing.T) {
	for _, body := range []string{
		"<EnumerationResults></EnumerationResults>",
		"<EnumerationResults><Blobs><Blob></Blob></Blobs></EnumerationResults>",
	} {
		t.Run(fmt.Sprintf("length %d", len(body)), func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, body)
			})
			store := newTestStoreWithHandler(t, handler, desync.StoreOptions{})
			err := store.Prune(context.Background(), nil)
			require.ErrorContains(t, err, "list chunks")
		})
	}
}

func TestPruneRepeatedMarkerAndLaterPageFailure(t *testing.T) {
	for _, repeated := range []bool{false, true} {
		t.Run(fmt.Sprintf("repeated marker: %t", repeated), func(t *testing.T) {
			fake := newPruneService()
			store := newTestStoreWithHandler(t, fake, desync.StoreOptions{ErrorRetry: 1})
			name := store.nameFromID(desync.NewChunk([]byte("data")).ID())
			fake.pages[""] = prunePage{names: []string{name}, marker: "next"}
			fake.objects[name] = true
			if repeated {
				fake.pages["next"] = prunePage{marker: "next"}
			} else {
				fake.listFailures["next"] = 2
			}
			err := store.Prune(context.Background(), nil)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
			if repeated {
				assert.ErrorContains(t, err, "repeated continuation marker")
			}
			fake.mu.Lock()
			assert.NotContains(t, fake.objects, name)
			fake.mu.Unlock()
		})
	}
}
