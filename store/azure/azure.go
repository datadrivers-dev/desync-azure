// Package azure implements stores backed by Azure Blob Storage.
package azure

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/folbricht/desync"
)

var _ desync.WriteStore = Store{}
var _ desync.PruneStore = Store{}

// StoreBase holds the connection shared by Azure chunk and index stores.
type StoreBase struct {
	location  string
	client    *container.Client
	prefix    string
	opt       desync.StoreOptions
	transport *http.Transport
}

// NewStoreBase initializes a container client for an azure+https location.
// The SAS token is supplied separately and can optionally start with '?'.
// Client construction does not contact Azure or validate the token's permissions.
func NewStoreBase(location *url.URL, sasToken string) (StoreBase, error) {
	return newStoreBase(location, sasToken, nil)
}

func newStoreBase(location *url.URL, sasToken string, options *container.ClientOptions) (StoreBase, error) {
	if err := ValidateLocation(location); err != nil {
		return StoreBase{}, err
	}
	endpoint, _ := url.Parse("https://" + location.Host)
	name, prefix, _ := strings.Cut(strings.TrimPrefix(location.Path, "/"), "/")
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

// ValidateLocation validates an Azure container and optional prefix without
// contacting Azure or requiring credentials.
func ValidateLocation(location *url.URL) error {
	if location == nil {
		return errors.New("Azure store location is required")
	}
	if location.Scheme != "azure+https" || location.Opaque != "" {
		return errors.New("Azure store location must use azure+https")
	}
	if location.User != nil || location.RawQuery != "" || location.ForceQuery || location.Fragment != "" {
		return errors.New("Azure store location must not contain credentials, a query, or a fragment")
	}
	endpoint, err := url.Parse("https://" + location.Host)
	if err != nil || endpoint.Host != location.Host || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return errors.New("Azure store location must contain a valid endpoint")
	}
	if !strings.HasPrefix(location.Path, "/") {
		return errors.New("Azure store location must contain a container name")
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(location.Path, "/"), "/")
	if !validContainerName(name) {
		return errors.New("Azure store location must contain a valid container name")
	}
	return nil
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

// Close releases idle connections used by the store.
func (s StoreBase) Close() error {
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
	return nil
}

// Store reads and writes chunks in an Azure Blob container.
type Store struct {
	StoreBase
	converters desync.Converters
	extension  string
}

// NewStore initializes a chunk store. The SAS must grant the permissions
// required by the operations the caller uses.
func NewStore(location *url.URL, sasToken string, opt desync.StoreOptions) (Store, error) {
	converters, err := opt.StorageConverters()
	if err != nil {
		return Store{}, err
	}
	base, err := newConfiguredStoreBase(location, sasToken, opt)
	if err != nil {
		return Store{}, err
	}
	return Store{StoreBase: base, converters: converters, extension: converters.StorageExtension()}, nil
}

func newConfiguredStoreBase(location *url.URL, sasToken string, opt desync.StoreOptions) (StoreBase, error) {
	tlsConfig, err := opt.TLSClientConfig()
	if err != nil {
		return StoreBase{}, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	transport.MaxIdleConnsPerHost = max(transport.MaxIdleConnsPerHost, opt.MaxConcurrency())
	transport.MaxIdleConns = max(transport.MaxIdleConns, opt.MaxConcurrency())

	options := &container.ClientOptions{
		ClientOptions: policy.ClientOptions{
			Transport: &http.Client{Transport: transport},
			// The store retries whole operations, including reading and validation.
			Retry: policy.RetryOptions{MaxRetries: -1},
		},
	}
	base, err := newStoreBase(location, sasToken, options)
	if err != nil {
		return StoreBase{}, err
	}
	base.opt = opt
	base.transport = transport
	return base, nil
}

func (s Store) nameFromID(id desync.ChunkID) string {
	name := id.String()
	return s.prefix + name[:4] + "/" + name + s.extension
}

// GetChunk downloads and validates a chunk.
func (s Store) GetChunk(id desync.ChunkID) (*desync.Chunk, error) {
	var chunk *desync.Chunk
	err := s.retry(func(ctx context.Context) error {
		response, err := s.client.NewBlobClient(s.nameFromID(id)).DownloadStream(ctx, nil)
		if isMissingBlob(err) {
			return desync.ChunkMissing{ID: id}
		}
		if err != nil {
			return err
		}
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		if err != nil {
			return chunkReadError{err}
		}
		chunk, err = desync.NewChunkFromStorage(id, data, s.converters, s.opt.SkipVerify)
		return err
	})
	if err != nil {
		var missing desync.ChunkMissing
		var invalid desync.ChunkInvalid
		if errors.As(err, &missing) || errors.As(err, &invalid) {
			return nil, err
		}
		return nil, requestError("download chunk", err)
	}
	return chunk, nil
}

// HasChunk reports whether a chunk exists, without treating other errors as misses.
func (s Store) HasChunk(id desync.ChunkID) (bool, error) {
	present := false
	err := s.retry(func(ctx context.Context) error {
		_, err := s.client.NewBlobClient(s.nameFromID(id)).GetProperties(ctx, nil)
		if isMissingBlob(err) {
			return nil
		}
		present = err == nil
		return err
	})
	if err != nil {
		return false, requestError("check chunk", err)
	}
	return present, nil
}

// StoreChunk writes a chunk, replacing any existing blob with the same name.
func (s Store) StoreChunk(chunk *desync.Chunk) error {
	data, err := chunk.Storage(s.converters)
	if err != nil {
		return err
	}
	err = s.retry(func(ctx context.Context) error {
		_, err := s.client.NewBlockBlobClient(s.nameFromID(chunk.ID())).Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), nil)
		return err
	})
	if err != nil {
		return requestError("upload chunk", err)
	}
	return nil
}

func isMissingBlob(err error) bool {
	var response *azcore.ResponseError
	return errors.As(err, &response) && response.StatusCode == http.StatusNotFound &&
		bloberror.HasCode(err, bloberror.BlobNotFound)
}

// chunkReadError marks failures while consuming a response body as retryable.
type chunkReadError struct{ error }

func (e chunkReadError) Unwrap() error { return e.error }

func (s StoreBase) retry(operation func(context.Context) error) error {
	cancel, err := s.retryWithContext(operation)
	if cancel != nil {
		cancel()
	}
	return err
}

func (s StoreBase) retryWithContext(operation func(context.Context) error) (context.CancelFunc, error) {
	return s.retryWithParent(context.Background(), operation)
}

func (s StoreBase) retryWithParent(parent context.Context, operation func(context.Context) error) (context.CancelFunc, error) {
	for attempt := 0; ; attempt++ {
		ctx, cancel := s.opt.ContextWithTimeout(parent)
		err := operation(ctx)
		if err == nil {
			return cancel, nil
		}
		cancel()
		if parent.Err() != nil {
			return nil, parent.Err()
		}
		if attempt >= s.opt.ErrorRetry || !retryable(err) {
			return nil, err
		}
		timer := time.NewTimer(retryDelay(err, attempt+1, s.opt.ErrorRetryBaseInterval, time.Now()))
		select {
		case <-timer.C:
		case <-parent.Done():
			timer.Stop()
			return nil, parent.Err()
		}
	}
}

func retryable(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return false
	}
	var response *azcore.ResponseError
	if errors.As(err, &response) {
		return response.StatusCode == http.StatusRequestTimeout ||
			response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 && response.StatusCode <= 599
	}
	var invalid desync.ChunkInvalid
	var readErr chunkReadError
	var urlErr *url.Error
	var netErr net.Error
	return errors.As(err, &invalid) || errors.As(err, &readErr) ||
		errors.As(err, &urlErr) || errors.As(err, &netErr) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func retryDelay(err error, attempt int, base time.Duration, now time.Time) time.Duration {
	var delay time.Duration
	if base > 0 {
		if int64(attempt) > math.MaxInt64/int64(base) {
			delay = time.Duration(math.MaxInt64)
		} else {
			delay = time.Duration(attempt) * base
		}
	}
	var response *azcore.ResponseError
	if !errors.As(err, &response) || response.RawResponse == nil {
		return delay
	}
	headers := response.RawResponse.Header
	for _, spec := range []struct {
		name string
		unit time.Duration
	}{
		{"Retry-After-Ms", time.Millisecond},
		{"X-Ms-Retry-After-Ms", time.Millisecond},
		{"Retry-After", time.Second},
	} {
		value := headers.Get(spec.name)
		if value == "" {
			continue
		}
		if n, parseErr := strconv.ParseInt(value, 10, 64); n > 0 && (parseErr == nil || errors.Is(parseErr, strconv.ErrRange)) {
			if n > math.MaxInt64/int64(spec.unit) {
				return time.Duration(math.MaxInt64)
			}
			return max(delay, time.Duration(n)*spec.unit)
		}
		if spec.name == "Retry-After" {
			if date, parseErr := http.ParseTime(value); parseErr == nil && date.After(now) {
				return max(delay, date.Sub(now))
			}
		}
	}
	return delay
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
		var certErr *tls.CertificateVerificationError
		if errors.As(err, &certErr) {
			return fmt.Errorf("%s: Azure Blob TLS certificate verification failed", operation)
		}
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
