// Package azure implements stores backed by Azure Blob Storage.
package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/folbricht/desync"
)

var _ desync.WriteStore = Store{}

// StoreBase holds the connection shared by Azure chunk and index stores.
type StoreBase struct {
	location string
	client   *container.Client
	prefix   string
}

// NewStoreBase initializes a container client for an azure+https location.
// The SAS token is supplied separately and can optionally start with '?'.
// Client construction does not contact Azure or validate the token's permissions.
func NewStoreBase(location *url.URL, sasToken string) (StoreBase, error) {
	return newStoreBase(location, sasToken, nil)
}

func newStoreBase(location *url.URL, sasToken string, options *container.ClientOptions) (StoreBase, error) {
	if location == nil {
		return StoreBase{}, errors.New("Azure store location is required")
	}
	if location.Scheme != "azure+https" || location.Opaque != "" {
		return StoreBase{}, errors.New("Azure store location must use azure+https")
	}
	if location.User != nil || location.RawQuery != "" || location.ForceQuery || location.Fragment != "" {
		return StoreBase{}, errors.New("Azure store location must not contain credentials, a query, or a fragment")
	}
	endpoint, err := url.Parse("https://" + location.Host)
	if err != nil || endpoint.Host != location.Host || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return StoreBase{}, errors.New("Azure store location must contain a valid endpoint")
	}
	if !strings.HasPrefix(location.Path, "/") {
		return StoreBase{}, errors.New("Azure store location must contain a container name")
	}
	name, prefix, _ := strings.Cut(strings.TrimPrefix(location.Path, "/"), "/")
	if !validContainerName(name) {
		return StoreBase{}, errors.New("Azure store location must contain a valid container name")
	}
	prefix = strings.Trim(prefix, "/")
	if prefix != "" {
		prefix += "/"
	}

	token := strings.TrimPrefix(sasToken, "?")
	if token == "" || strings.ContainsAny(token, " \t\r\n#?") {
		return StoreBase{}, errors.New("a valid Azure SAS token is required")
	}
	values, err := url.ParseQuery(token)
	if err != nil || len(values["sv"]) != 1 || values.Get("sv") == "" || len(values["sig"]) != 1 || values.Get("sig") == "" {
		return StoreBase{}, errors.New("a valid Azure SAS token with a version and signature is required")
	}

	endpoint.Path = "/" + name
	endpoint.RawQuery = token
	client, err := container.NewClientWithNoCredential(endpoint.String(), options)
	if err != nil {
		// SDK errors could include the authenticated URL.
		return StoreBase{}, fmt.Errorf("failed to initialize Azure Blob client (%T)", err)
	}
	return StoreBase{location: location.String(), client: client, prefix: prefix}, nil
}

func validContainerName(name string) bool {
	if name == "$root" || name == "$web" || name == "$logs" {
		return true
	}
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if c != '-' || i == 0 || i == len(name)-1 || name[i-1] == '-' {
			return false
		}
	}
	return true
}

// String returns the store location without the SAS token.
func (s StoreBase) String() string {
	return s.location
}

// Store reads and writes chunks in an Azure Blob container.
type Store struct {
	StoreBase
	opt        desync.StoreOptions
	converters desync.Converters
	extension  string
	transport  *http.Transport
}

// NewStore initializes a chunk store. The SAS must grant the permissions
// required by the operations the caller uses.
func NewStore(location *url.URL, sasToken string, opt desync.StoreOptions) (Store, error) {
	converters, err := opt.StorageConverters()
	if err != nil {
		return Store{}, err
	}
	tlsConfig, err := opt.TLSClientConfig()
	if err != nil {
		return Store{}, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	transport.MaxIdleConnsPerHost = max(transport.MaxIdleConnsPerHost, opt.MaxConcurrency())
	transport.MaxIdleConns = max(transport.MaxIdleConns, opt.MaxConcurrency())

	options := &container.ClientOptions{
		ClientOptions: policy.ClientOptions{
			Transport: &http.Client{Transport: transport},
			// Retry integration with StoreOptions is implemented separately.
			Retry: policy.RetryOptions{MaxRetries: -1},
		},
	}
	base, err := newStoreBase(location, sasToken, options)
	if err != nil {
		return Store{}, err
	}
	return Store{
		StoreBase: base, opt: opt, converters: converters,
		extension: converters.StorageExtension(), transport: transport,
	}, nil
}

// Close releases idle connections used by the store.
func (s Store) Close() error {
	s.transport.CloseIdleConnections()
	return nil
}

func (s Store) nameFromID(id desync.ChunkID) string {
	name := id.String()
	return s.prefix + name[:4] + "/" + name + s.extension
}

// GetChunk downloads and validates a chunk.
func (s Store) GetChunk(id desync.ChunkID) (*desync.Chunk, error) {
	ctx, cancel := s.opt.ContextWithTimeout(context.Background())
	defer cancel()
	response, err := s.client.NewBlobClient(s.nameFromID(id)).DownloadStream(ctx, nil)
	if bloberror.HasCode(err, bloberror.BlobNotFound) {
		return nil, desync.ChunkMissing{ID: id}
	}
	if err != nil {
		return nil, requestError("download chunk", err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, requestError("read chunk body", err)
	}
	return desync.NewChunkFromStorage(id, data, s.converters, s.opt.SkipVerify)
}

// HasChunk reports whether a chunk exists, without treating other errors as misses.
func (s Store) HasChunk(id desync.ChunkID) (bool, error) {
	ctx, cancel := s.opt.ContextWithTimeout(context.Background())
	defer cancel()
	_, err := s.client.NewBlobClient(s.nameFromID(id)).GetProperties(ctx, nil)
	if bloberror.HasCode(err, bloberror.BlobNotFound) {
		return false, nil
	}
	if err != nil {
		return false, requestError("check chunk", err)
	}
	return true, nil
}

// StoreChunk writes a chunk, replacing any existing blob with the same name.
func (s Store) StoreChunk(chunk *desync.Chunk) error {
	data, err := chunk.Storage(s.converters)
	if err != nil {
		return err
	}
	ctx, cancel := s.opt.ContextWithTimeout(context.Background())
	defer cancel()
	_, err = s.client.NewBlockBlobClient(s.nameFromID(chunk.ID())).Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), nil)
	if err != nil {
		return requestError("upload chunk", err)
	}
	return nil
}

// requestError omits URLs and response bodies, which may contain the SAS.
func requestError(operation string, err error) error {
	var response *azcore.ResponseError
	if errors.As(err, &response) {
		code := ""
		switch response.ErrorCode {
		case string(bloberror.BlobNotFound), string(bloberror.ContainerNotFound),
			string(bloberror.AuthenticationFailed), string(bloberror.AuthorizationFailure),
			string(bloberror.AuthorizationPermissionMismatch):
			code = response.ErrorCode
		}
		return azureResponseError{operation: operation, status: response.StatusCode, code: code}
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", operation, context.DeadlineExceeded)
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", operation, context.Canceled)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("%s: %w", operation, io.ErrUnexpectedEOF)
	default:
		var dnsErr *net.DNSError
		if errors.As(err, &dnsErr) {
			return fmt.Errorf("%s: Azure Blob DNS lookup failed", operation)
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return fmt.Errorf("%s: Azure Blob network timeout", operation)
		}
		return fmt.Errorf("%s: Azure Blob request failed (%T)", operation, err)
	}
}

type azureResponseError struct {
	operation string
	status    int
	code      string
}

func (e azureResponseError) Error() string {
	if e.code != "" {
		return fmt.Sprintf("%s: Azure Blob request failed (HTTP %d, %s)", e.operation, e.status, e.code)
	}
	return fmt.Sprintf("%s: Azure Blob request failed (HTTP %d)", e.operation, e.status)
}

func (e azureResponseError) Unwrap() error {
	return &azcore.ResponseError{StatusCode: e.status, ErrorCode: e.code}
}
