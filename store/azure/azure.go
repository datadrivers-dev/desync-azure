// Package azure provides the foundation for Azure Blob Storage stores.
package azure

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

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
	client, err := container.NewClientWithNoCredential(endpoint.String(), nil)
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
