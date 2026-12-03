package azure

import (
	"context"
	"errors"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/folbricht/desync"
)

// Prune removes chunks in this store's format that are absent from ids.
func (s Store) Prune(ctx context.Context, ids map[desync.ChunkID]struct{}) error {
	var marker *string
	seenMarkers := make(map[string]struct{})
	for {
		if ctx.Err() != nil {
			return desync.Interrupted{}
		}
		var page container.ListBlobsFlatResponse
		cancel, err := s.retryWithParent(ctx, func(attempt context.Context) error {
			// A pager becomes unusable after an error; recreate it for each attempt.
			pager := s.client.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
				Prefix: &s.prefix, Marker: marker,
			})
			var err error
			page, err = pager.NextPage(attempt)
			return err
		})
		if cancel != nil {
			cancel()
		}
		if ctx.Err() != nil {
			return desync.Interrupted{}
		}
		if err != nil {
			return requestError("list chunks", err)
		}
		if page.Segment == nil {
			return errors.New("list chunks: Azure Blob response is missing the blob list")
		}
		for _, object := range page.Segment.BlobItems {
			if ctx.Err() != nil {
				return desync.Interrupted{}
			}
			if object == nil || object.Name == nil {
				return errors.New("list chunks: Azure Blob response contains an unnamed blob")
			}
			name := *object.Name
			id, err := desync.ChunkIDFromObjectName(name, s.prefix, s.extension)
			if err != nil || name != s.nameFromID(id) {
				continue
			}
			if _, keep := ids[id]; keep {
				continue
			}
			cancel, err := s.retryWithParent(ctx, func(attempt context.Context) error {
				_, err := s.client.NewBlobClient(name).Delete(attempt, nil)
				if isMissingBlob(err) {
					return nil
				}
				return err
			})
			if cancel != nil {
				cancel()
			}
			if ctx.Err() != nil {
				return desync.Interrupted{}
			}
			if err != nil {
				return requestError("delete chunk", err)
			}
		}
		if page.NextMarker == nil || *page.NextMarker == "" {
			return nil
		}
		if _, seen := seenMarkers[*page.NextMarker]; seen {
			return errors.New("list chunks: Azure Blob returned a repeated continuation marker")
		}
		seenMarkers[*page.NextMarker] = struct{}{}
		marker = page.NextMarker
	}
}
