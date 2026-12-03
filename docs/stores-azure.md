# Azure Blob Storage

Azure Blob Storage can be used for chunks and remote indexes. The store
location format is:

```text
azure+https://account.blob.core.windows.net/container/optional/prefix
```

`azure+https` selects the Azure backend; Azure itself uses an HTTPS URL. The
container must already exist. Supply a SAS token in `DESYNC_AZURE_SAS_TOKEN`,
with or without a leading `?`. Do not put credentials in the location URL.
All Azure stores in one process use this same token.

The backend can read, write, check, and prune chunks and read and write indexes.
It uses the same chunk layout, compression, encryption, and verification
options as other object stores.

```sh
# Publish chunks and an index.
desync make -s azure+https://account.blob.core.windows.net/updates/chunks \
  azure+https://account.blob.core.windows.net/updates/indexes/update.caibx \
  update.bin

# Read the remote index and chunks, caching chunks locally.
desync extract -s azure+https://account.blob.core.windows.net/updates/chunks \
  -c /var/tmp/desync-cache \
  azure+https://account.blob.core.windows.net/updates/indexes/update.caibx \
  update.bin
```

Indexes are stored as plaintext blobs, even when chunks are encrypted. Index
stores reject encryption options; configure separate prefixes for chunks and
indexes if needed. Store options for an index are matched against its parent
location, not its full filename.

Chunk reads, writes, existence checks and pruning, and index requests use `error-retry` and
`error-retry-base-interval`. Transient request failures, interrupted reads,
and invalid chunks are retried; missing blobs and authorization failures are not.
Index uploads are streamed and retried from the beginning. An index download
request can be retried before its reader is returned, but an interrupted read
afterward is reported to the caller rather than restarted. Each attempt has its
own `timeout`, including the response body. The retry delay increases linearly
and respects Azure retry-after headers when they request a longer wait. SDK
retries are disabled so the configured retry count is the total number of retries.

## Pruning

`prune` removes chunks not referenced by any of the supplied indexes. For
example:

```sh
desync prune -s azure+https://account.blob.core.windows.net/updates/chunks \
  azure+https://account.blob.core.windows.net/updates/indexes/current.caidx \
  azure+https://account.blob.core.windows.net/updates/indexes/previous.caidx
```

This is destructive: include every index for every version that must remain
usable, and do not prune concurrently with publishing or consuming the store.
The command asks for confirmation unless `--yes` is supplied; there is no
dry-run option. A failure or interruption can leave some chunks already
deleted. Only blobs with the exact chunk layout and the configured storage
format are considered. Indexes, blobs with other names, and chunks in other
formats are left alone. A blob matching that layout is treated as a chunk, so
do not place unrelated data under chunk-shaped names. Azure may retain deleted
blobs under its versioning or soft-delete policies; blobs with snapshots cause
deletion to fail rather than deleting the snapshots.

The pruning SAS needs list and delete permissions on the chunk container, and
read permission for any Azure-hosted indexes. All Azure locations in the command
use the same SAS token; it must cover each container involved.

A service SAS linked to a stored access policy can be used for long-lived fleet
deployments. Use a container-scoped, read-only SAS for download clients and
separate credentials with read and write permissions for publishers, which
check for existing chunks before uploading. SAS tokens are bearer credentials:
protect them and plan for their expiry and rotation. See Microsoft's
[SAS overview](https://learn.microsoft.com/en-us/azure/storage/common/storage-sas-overview)
and [stored access policy documentation](https://learn.microsoft.com/en-us/rest/api/storageservices/define-stored-access-policy).
