package azure

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/folbricht/desync"
)

var _ desync.IndexWriteStore = IndexStore{}

// IndexStore reads and writes indexes in an Azure Blob container.
type IndexStore struct {
	StoreBase
}

// NewIndexStore initializes an index store. Indexes are stored unencrypted.
func NewIndexStore(location *url.URL, sasToken string, opt desync.StoreOptions) (IndexStore, error) {
	if err := opt.ValidateIndexOptions(); err != nil {
		return IndexStore{}, err
	}
	base, err := newConfiguredStoreBase(location, sasToken, opt)
	if err != nil {
		return IndexStore{}, err
	}
	_, prefix, hasPrefix := strings.Cut(strings.TrimPrefix(location.Path, "/"), "/")
	if hasPrefix && prefix != "" {
		base.prefix = strings.TrimSuffix(prefix, "/") + "/"
	} else {
		base.prefix = ""
	}
	return IndexStore{StoreBase: base}, nil
}

func validateIndexName(name string) error {
	if name == "" || name == "." || name == ".." {
		return errors.New("Azure index name is required")
	}
	return nil
}

// GetIndexReader returns a streaming reader whose timeout lasts until Close.
func (s IndexStore) GetIndexReader(name string) (io.ReadCloser, error) {
	if err := validateIndexName(name); err != nil {
		return nil, err
	}
	var body io.ReadCloser
	cancel, err := s.retryWithContext(func(ctx context.Context) error {
		response, err := s.client.NewBlobClient(s.prefix+name).DownloadStream(ctx, nil)
		if isMissingBlob(err) {
			return desync.NoSuchObject{Location: name}
		}
		if err == nil {
			body = response.Body
		}
		return err
	})
	if err != nil {
		var missing desync.NoSuchObject
		if errors.As(err, &missing) {
			return nil, err
		}
		return nil, requestError("download index", err)
	}
	return indexReader{body: body, cancel: cancel}, nil
}

type indexReader struct {
	body   io.ReadCloser
	cancel context.CancelFunc
}

func (r indexReader) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if err != nil && err != io.EOF {
		return n, requestError("read index", err)
	}
	return n, err
}

func (r indexReader) Close() error {
	err := r.body.Close()
	r.cancel()
	if err != nil {
		return requestError("close index", err)
	}
	return nil
}

// GetIndex downloads and parses an index.
func (s IndexStore) GetIndex(name string) (desync.Index, error) {
	reader, err := s.GetIndexReader(name)
	if err != nil {
		return desync.Index{}, err
	}
	defer reader.Close()
	return desync.IndexFromReader(reader)
}

// StoreIndex streams an index into a block blob, replacing any existing blob.
func (s IndexStore) StoreIndex(name string, idx desync.Index) error {
	if err := validateIndexName(name); err != nil {
		return err
	}
	err := s.retry(func(ctx context.Context) error {
		reader, writer := io.Pipe()
		done := make(chan error, 1)
		go func() {
			_, err := idx.WriteTo(writer)
			_ = writer.CloseWithError(err)
			done <- err
		}()
		_, uploadErr := s.client.NewBlockBlobClient(s.prefix+name).UploadStream(ctx, reader, &blockblob.UploadStreamOptions{
			BlockSize: 4 << 20, Concurrency: 1,
		})
		_ = reader.Close()
		writeErr := <-done
		if uploadErr != nil {
			return uploadErr
		}
		return writeErr
	})
	if err != nil {
		return requestError("upload index", err)
	}
	return nil
}
