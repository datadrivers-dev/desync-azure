# Azure Blob Storage

Azure Blob Storage can be used as a chunk store. The location format is:

```text
azure+https://account.blob.core.windows.net/container/optional/prefix
```

`azure+https` selects the Azure backend; Azure itself uses an HTTPS URL. The
container must already exist. Supply a SAS token in `DESYNC_AZURE_SAS_TOKEN`,
with or without a leading `?`. Do not put credentials in the location URL.
All Azure stores in one process use this same token.

The backend can read, write, and check chunks. It uses the same chunk layout,
compression, encryption, and verification options as other object stores.
Remote indexes and pruning are not yet supported; keep indexes locally or in a
different index store.

```sh
# Publish chunks; keep the index locally.
desync make -s azure+https://account.blob.core.windows.net/updates/chunks \
  update.caibx update.bin

# Read chunks with a local cache; retrieve the index separately.
desync extract -s azure+https://account.blob.core.windows.net/updates/chunks \
  -c /var/tmp/desync-cache update.caibx update.bin
```

Chunk reads, writes, and existence checks use `error-retry` and
`error-retry-base-interval`. Transient request failures, interrupted reads,
and invalid chunks are retried; missing blobs and authorization failures are
not. Each attempt has its own `timeout`, including the response body. The retry
delay increases linearly and respects Azure retry-after headers when they
request a longer wait. SDK retries are disabled so the configured retry count
is the total number of retries.

A service SAS linked to a stored access policy can be used for long-lived fleet
deployments. Use a container-scoped, read-only SAS for download clients and
separate credentials with read and write permissions for publishers, which
check for existing chunks before uploading. SAS tokens are bearer credentials:
protect them and plan for their expiry and rotation. See Microsoft's
[SAS overview](https://learn.microsoft.com/en-us/azure/storage/common/storage-sas-overview)
and [stored access policy documentation](https://learn.microsoft.com/en-us/rest/api/storageservices/define-stored-access-policy).
