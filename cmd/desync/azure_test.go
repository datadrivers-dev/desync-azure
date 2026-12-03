package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/folbricht/desync"
	"github.com/folbricht/desync/store/azure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fakeAzureSAS = "sv=2024-11-04&sr=c&si=fleet&sig=unit%2Btoken"

func TestAzureStoreLocation(t *testing.T) {
	oldCfg := cfg
	cfg = Config{}
	t.Cleanup(func() { cfg = oldCfg })
	var opt cmdStoreOptions
	cmd := newTestOptionsCommand(&opt)
	cmd.SetArgs([]string{"-n", "10"})
	_, err := cmd.ExecuteC()
	require.NoError(t, err)
	location := "azure+https://account.example/updates/chunks"

	t.Setenv("DESYNC_AZURE_SAS_TOKEN", "")
	_, err = storeFromLocation(location, opt)
	require.ErrorContains(t, err, "DESYNC_AZURE_SAS_TOKEN")

	t.Setenv("DESYNC_AZURE_SAS_TOKEN", "?"+fakeAzureSAS)
	s, err := storeFromLocation(location, opt)
	require.NoError(t, err)
	assert.IsType(t, azure.Store{}, s)
	assert.Equal(t, location, s.String())
	require.NoError(t, s.Close())
	assert.True(t, isRemoteLocation(location))

	opt.workers = desync.MaxAdaptiveConcurrency
	s, err = transferStoreFromLocation(location, opt)
	require.NoError(t, err)
	assert.IsType(t, &desync.LimitedWriteStore{}, s)
	require.NoError(t, s.Close())

	var adaptive cmdStoreOptions
	cmd = newTestOptionsCommand(&adaptive)
	cmd.SetArgs([]string{"-n", "-1"})
	_, err = cmd.ExecuteC()
	require.NoError(t, err)
	workers, err := adaptive.storeWorkers(location)
	require.NoError(t, err)
	assert.Equal(t, desync.MaxAdaptiveConcurrency, workers)
	adaptive.workers = workers
	s, err = transferStoreFromLocation(location, adaptive)
	require.NoError(t, err)
	assert.IsType(t, &desync.LimitedWriteStore{}, s)
	require.NoError(t, s.Close())

	cfg.StoreOptions = map[string]desync.StoreOptions{location: {N: desync.AdaptiveConcurrency}}
	var configured cmdStoreOptions
	cmd = newTestOptionsCommand(&configured)
	_, err = cmd.ExecuteC()
	require.NoError(t, err)
	workers, err = configured.storeWorkers(location)
	require.NoError(t, err)
	assert.Equal(t, desync.MaxAdaptiveConcurrency, workers)
	configured.workers = workers
	s, err = transferStoreFromLocation(location, configured)
	require.NoError(t, err)
	assert.IsType(t, &desync.LimitedWriteStore{}, s)
	require.NoError(t, s.Close())
}

func TestAzureLocationRejectsCredentials(t *testing.T) {
	oldCfg := cfg
	cfg = Config{StoreOptions: map[string]desync.StoreOptions{
		"azure+https://account.example/*":        {},
		"azure+https://account.example/updates*": {},
	}}
	t.Cleanup(func() { cfg = oldCfg })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	var opt cmdStoreOptions
	cmd := newTestOptionsCommand(&opt)
	_, err := cmd.ExecuteC()
	require.NoError(t, err)
	const secret = "sensitive-token"

	for _, location := range []string{
		"azure+http://account.example/updates?sig=" + secret,
		"azure+https://account.example/updates?sig=" + secret,
		"azure+https://account.example/updates%ZZ?sig=" + secret,
		"azure+https://user:" + secret + "@account.example/updates",
		"azure+https://account.example/updates#" + secret,
	} {
		t.Run(location[:min(len(location), 35)], func(t *testing.T) {
			_, err := storeFromLocation(location, opt)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			_, err = transferStoreFromLocation(location, opt)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			err = validateIndexLocation(location)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			_, _, err = indexStoreFromLocation(location, opt)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
		})
	}
}

type fakeAzureChunks struct {
	mu       sync.Mutex
	objects  map[string][]byte
	requests []string
	offline  bool
}

func (f *fakeAzureChunks) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path)
	if f.offline || r.URL.Query().Get("sig") != "unit+token" {
		w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Get("comp") == "list" {
		prefix := r.URL.Query().Get("prefix")
		var names []string
		for name := range f.objects {
			name = strings.TrimPrefix(name, "/updates/")
			if strings.HasPrefix(name, prefix) {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		_, _ = io.WriteString(w, "<EnumerationResults><Blobs>")
		for _, name := range names {
			_, _ = io.WriteString(w, "<Blob><Name>")
			_ = xml.EscapeText(w, []byte(name))
			_, _ = io.WriteString(w, "</Name></Blob>")
		}
		_, _ = io.WriteString(w, "</Blobs><NextMarker></NextMarker></EnumerationResults>")
		return
	}
	switch r.Method {
	case http.MethodHead, http.MethodGet:
		data, found := f.objects[r.URL.Path]
		if !found {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.objects[r.URL.Path] = data
		w.WriteHeader(http.StatusCreated)
	case http.MethodDelete:
		if _, found := f.objects[r.URL.Path]; !found {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		delete(f.objects, r.URL.Path)
		w.WriteHeader(http.StatusAccepted)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestAzureCLIPruneWithRemoteIndex(t *testing.T) {
	oldCfg := cfg
	cfg = Config{}
	t.Cleanup(func() { cfg = oldCfg })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	indexFile, err := os.Open(filepath.Join("testdata", "blob1.caibx"))
	require.NoError(t, err)
	idx, err := desync.IndexFromReader(indexFile)
	require.NoError(t, err)
	require.NoError(t, indexFile.Close())
	require.GreaterOrEqual(t, len(idx.Chunks), 2)
	keep := idx.Chunks[0].ID.String()
	keep2 := idx.Chunks[1].ID.String()
	second := idx
	idx.Chunks = idx.Chunks[:1]
	second.Chunks = second.Chunks[1:2]
	var firstData, secondData bytes.Buffer
	_, err = idx.WriteTo(&firstData)
	require.NoError(t, err)
	_, err = second.WriteTo(&secondData)
	require.NoError(t, err)
	remove := desync.NewChunk([]byte("unreferenced")).ID().String()
	keepPath := "/updates/chunks/" + keep[:4] + "/" + keep + ".cacnk"
	keepPath2 := "/updates/chunks/" + keep2[:4] + "/" + keep2 + ".cacnk"
	removePath := "/updates/chunks/" + remove[:4] + "/" + remove + ".cacnk"
	indexPath := "/updates/indexes/current.caidx"
	indexPath2 := "/updates/indexes/previous.caidx"
	fake := &fakeAzureChunks{objects: map[string][]byte{
		keepPath: []byte("keep"), keepPath2: []byte("keep"), removePath: []byte("remove"),
		indexPath: firstData.Bytes(), indexPath2: secondData.Bytes(),
	}}
	server := httptest.NewTLSServer(fake)
	t.Cleanup(server.Close)
	base := "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates"

	cmd := newPruneCommand(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"-s", base + "/chunks", "--trust-insecure", "--error-retry", "0", "--yes", base + "/indexes/current.caidx", base + "/indexes/missing.caidx"})
	_, err = cmd.ExecuteC()
	require.Error(t, err)
	fake.mu.Lock()
	assert.Contains(t, fake.objects, removePath)
	fake.mu.Unlock()

	cmd = newPruneCommand(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"-s", base + "/chunks", "--trust-insecure", "--error-retry", "0", "--yes", base + "/indexes/current.caidx", base + "/indexes/previous.caidx"})
	_, err = cmd.ExecuteC()
	require.NoError(t, err)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Contains(t, fake.objects, keepPath)
	assert.Contains(t, fake.objects, keepPath2)
	assert.Contains(t, fake.objects, indexPath)
	assert.Contains(t, fake.objects, indexPath2)
	assert.NotContains(t, fake.objects, removePath)
}

func TestAzureCLIPublishExtractAndCache(t *testing.T) {
	oldCfg, oldStderr := cfg, stderr
	cfg, stderr = Config{}, io.Discard
	t.Cleanup(func() { cfg, stderr = oldCfg, oldStderr })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	fake := &fakeAzureChunks{objects: make(map[string][]byte)}
	server := httptest.NewTLSServer(fake)
	t.Cleanup(server.Close)
	location := "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates/chunks"
	emptyLocation := "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates/empty"

	// Invalid index destinations must fail before uploading chunks.
	cmd := newMakeCommand(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"-s", location, "--trust-insecure", "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates", "testdata/blob1"})
	_, err := cmd.ExecuteC()
	require.ErrorContains(t, err, "container and index name")
	fake.mu.Lock()
	assert.Empty(t, fake.requests)
	fake.mu.Unlock()

	index := filepath.Join(t.TempDir(), "update.caibx")
	cmd = newMakeCommand(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"-s", location, "--trust-insecure", "-n", "2", index, "testdata/blob1"})
	_, err = cmd.ExecuteC()
	require.NoError(t, err)
	fake.mu.Lock()
	objectCount := len(fake.objects)
	fake.mu.Unlock()
	require.Positive(t, objectCount)

	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	cache := t.TempDir()
	out := filepath.Join(t.TempDir(), "update")
	extract := newExtractCommand(context.Background())
	extract.SetOut(io.Discard)
	extract.SetErr(io.Discard)
	extract.SetArgs([]string{
		"-s", emptyLocation, "-s", location, "-c", cache, "--trust-insecure",
		"--error-retry", "0", "-n", "-1", index, out,
	})
	_, err = extract.ExecuteC()
	require.NoError(t, err)
	actual, err := os.ReadFile(out)
	require.NoError(t, err)
	assert.Equal(t, expected, actual)

	fake.mu.Lock()
	var emptyGets, fullGets int
	for _, request := range fake.requests {
		if strings.HasPrefix(request, "GET /updates/empty/") {
			emptyGets++
		}
		if strings.HasPrefix(request, "GET /updates/chunks/") {
			fullGets++
		}
	}
	requests := len(fake.requests)
	fake.offline = true
	fake.mu.Unlock()
	assert.Positive(t, emptyGets)
	assert.Positive(t, fullGets)

	cachedOut := filepath.Join(t.TempDir(), "cached-update")
	extract = newExtractCommand(context.Background())
	extract.SetOut(io.Discard)
	extract.SetErr(io.Discard)
	extract.SetArgs([]string{
		"-s", location, "-c", cache, "--trust-insecure",
		"--error-retry", "0", "-n", "2", index, cachedOut,
	})
	_, err = extract.ExecuteC()
	require.NoError(t, err)
	actual, err = os.ReadFile(cachedOut)
	require.NoError(t, err)
	assert.Equal(t, expected, actual)
	fake.mu.Lock()
	assert.Len(t, fake.requests, requests)
	fake.mu.Unlock()
}

func TestAzureCLIRemoteIndex(t *testing.T) {
	oldCfg, oldStderr := cfg, stderr
	cfg, stderr = Config{}, io.Discard
	t.Cleanup(func() { cfg, stderr = oldCfg, oldStderr })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	fake := &fakeAzureChunks{objects: make(map[string][]byte)}
	server := httptest.NewTLSServer(fake)
	t.Cleanup(server.Close)
	base := "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates"
	chunks := base + "/chunks"
	index := base + "/release%20v1/nested%2Ffolder//index%20v1.caibx"

	cmd := newMakeCommand(context.Background())
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"-s", chunks, "--trust-insecure", "-n", "2", index, "testdata/blob1"})
	_, err := cmd.ExecuteC()
	require.NoError(t, err)
	fake.mu.Lock()
	assert.Contains(t, fake.objects, "/updates/release v1/nested/folder//index v1.caibx")
	fake.mu.Unlock()

	out := filepath.Join(t.TempDir(), "output")
	extract := newExtractCommand(context.Background())
	extract.SetOut(io.Discard)
	extract.SetErr(io.Discard)
	extract.SetArgs([]string{"-s", chunks, "--trust-insecure", "-n", "2", index, out})
	_, err = extract.ExecuteC()
	require.NoError(t, err)
	actual, err := os.ReadFile(out)
	require.NoError(t, err)
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	assert.Equal(t, expected, actual)
}

func TestAzureIndexLocationValidation(t *testing.T) {
	oldCfg := cfg
	cfg = Config{}
	t.Cleanup(func() { cfg = oldCfg })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	var opt cmdStoreOptions
	cmd := newTestOptionsCommand(&opt)
	_, err := cmd.ExecuteC()
	require.NoError(t, err)
	for _, location := range []string{
		"azure+https://account.example",
		"azure+https:///updates/index.caibx",
		"azure+https://account.example/updates",
		"azure+https://account.example/updates/",
		"azure+https://account.example/updates/.",
		"azure+https://account.example/updates/%2E%2E",
		"azure+https://account.example/Invalid/index.caibx",
	} {
		t.Run(location, func(t *testing.T) {
			require.Error(t, validateIndexLocation(location))
			_, _, err := indexStoreFromLocation(location, opt)
			require.Error(t, err)
		})
	}

	location := "azure+https://account.example/updates/index.caibx"
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", "")
	_, _, err = indexStoreFromLocation(location, opt)
	require.ErrorContains(t, err, "DESYNC_AZURE_SAS_TOKEN")

	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	parent := "azure+https://account.example/updates/release%20v1"
	cfg.StoreOptions = map[string]desync.StoreOptions{parent: {Encryption: true}}
	_, _, err = indexStoreFromLocation(parent+"/index.caibx", opt)
	require.ErrorContains(t, err, "encryption")
}

func TestAzureAsCache(t *testing.T) {
	oldCfg, oldStderr := cfg, stderr
	cfg, stderr = Config{}, io.Discard
	t.Cleanup(func() { cfg, stderr = oldCfg, oldStderr })
	t.Setenv("DESYNC_AZURE_SAS_TOKEN", fakeAzureSAS)
	fake := &fakeAzureChunks{objects: make(map[string][]byte)}
	server := httptest.NewTLSServer(fake)
	t.Cleanup(server.Close)
	cache := "azure+https" + strings.TrimPrefix(server.URL, "https") + "/updates/cache"
	expected, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)

	for _, source := range []string{"testdata/blob1.store", t.TempDir()} {
		out := filepath.Join(t.TempDir(), "output")
		cmd := newExtractCommand(context.Background())
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		cmd.SetArgs([]string{
			"-s", source, "-c", cache, "--trust-insecure", "--error-retry", "0",
			"testdata/blob1.caibx", out,
		})
		_, err := cmd.ExecuteC()
		require.NoError(t, err)
		actual, err := os.ReadFile(out)
		require.NoError(t, err)
		assert.Equal(t, expected, actual)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.NotEmpty(t, fake.objects)
}
