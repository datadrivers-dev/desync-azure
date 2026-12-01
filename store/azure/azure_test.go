package azure

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewStoreBase(t *testing.T) {
	const token = "sv=2024-11-04&sr=c&si=fleet&sig=a%2Bb%2F%3D"
	tests := []struct {
		name      string
		location  string
		token     string
		prefix    string
		container string
		blob      string
	}{
		{"container", "azure+https://account.blob.core.windows.net/updates", token, "", "/updates", "abcd/chunk"},
		{"leading question mark", "azure+https://account.blob.core.windows.net/updates/", "?" + token, "", "/updates", "abcd/chunk"},
		{"nested prefix", "azure+https://account.blob.core.windows.net/updates/a/b/", token, "a/b/", "/updates", "a/b/abcd/chunk"},
		{"escaped prefix", "azure+https://account.blob.core.windows.net/updates/a%20b/%E2%98%83", token, "a b/\u2603/", "/updates", "a b/\u2603/abcd/chunk"},
		{"custom endpoint", "azure+https://localhost:10443/updates", token, "", "/updates", "abcd/chunk"},
		{"root container", "azure+https://account.blob.core.windows.net/$root", token, "", "/$root", "abcd/chunk"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			location, err := url.Parse(tt.location)
			require.NoError(t, err)
			store, err := NewStoreBase(location, tt.token)
			require.NoError(t, err)
			assert.Equal(t, tt.location, store.String())
			assert.Equal(t, tt.prefix, store.prefix)

			clientURL, err := url.Parse(store.client.URL())
			require.NoError(t, err)
			assert.Equal(t, "https", clientURL.Scheme)
			assert.Equal(t, location.Host, clientURL.Host)
			assert.Equal(t, tt.container, clientURL.Path)
			assert.Equal(t, token, clientURL.RawQuery)

			blobURL, err := url.Parse(store.client.NewBlobClient(tt.blob).URL())
			require.NoError(t, err)
			assert.Equal(t, tt.container+"/"+tt.blob, blobURL.Path)
			assert.Equal(t, token, blobURL.RawQuery)
			assert.NotContains(t, store.String(), token)
		})
	}
}

func TestNewStoreBaseInvalidLocation(t *testing.T) {
	const secret = "secret-signature"
	for _, location := range []string{
		"azure+http://account.example/updates",
		"https://account.example/updates",
		"azure+https:///updates",
		"azure+https://account.example",
		"azure+https://account.example//updates",
		"azure+https://account.example/ab",
		"azure+https://account.example/Uppercase",
		"azure+https://account.example/a--b",
		"azure+https://account.example/updates?sig=" + secret,
		"azure+https://user:" + secret + "@account.example/updates",
		"azure+https://account.example/updates#" + secret,
	} {
		t.Run(location[:min(len(location), 35)], func(t *testing.T) {
			u, err := url.Parse(location)
			require.NoError(t, err)
			store, err := NewStoreBase(u, "sv=1&sig="+secret)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			assert.NotContains(t, store.String(), secret)
		})
	}
	_, err := NewStoreBase(nil, "sv=1&sig="+secret)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
}

func TestNewStoreBaseInvalidSAS(t *testing.T) {
	location, err := url.Parse("azure+https://account.example/updates")
	require.NoError(t, err)
	const secret = "secret-signature"
	for _, token := range []string{
		"", "?", "sig=" + secret, "sv=1", "sv=1&sig=", "sv=1&sig=" + secret + "&sig=other",
		"sv=1&sv=2&sig=" + secret, "sv=1&sig=" + secret + "%ZZ", "sv=1&sig=" + secret + "#fragment",
		"sv=1&sig=" + secret + "\n", "??sv=1&sig=" + secret,
	} {
		t.Run(token[:min(len(token), 10)], func(t *testing.T) {
			store, err := NewStoreBase(location, token)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), secret)
			assert.NotContains(t, store.String(), secret)
		})
	}
}
