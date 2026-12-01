# Azure Blob Storage

Azure Blob Storage support is in development and is not yet available through
the desync CLI. The planned store location format is:

```text
azure+https://account.blob.core.windows.net/container/optional/prefix
```

`azure+https` selects the Azure backend; Azure itself uses an HTTPS URL. The
container must already exist. The planned CLI authentication method is a SAS
token supplied separately in `DESYNC_AZURE_SAS_TOKEN`, with or without a leading
`?`. Do not put credentials in the location URL. The Azure backend constructor
currently accepts the token explicitly; it does not read environment variables.

The backend can read, write, and check chunks. It uses the same chunk layout,
compression, encryption, and verification options as other object stores. CLI
integration, remote indexes, and pruning are not yet available.

Chunk reads, writes, and existence checks use `error-retry` and
`error-retry-base-interval`. Transient request failures, interrupted reads,
and invalid chunks are retried; missing blobs and authorization failures are
not. Each attempt has its own `timeout`, including the response body. The retry
delay increases linearly and respects Azure retry-after headers when they
request a longer wait. SDK retries are disabled so the configured retry count
is the total number of retries.

A service SAS linked to a stored access policy can be used for long-lived fleet
deployments. Use a container-scoped, read-only SAS for download clients and
separate write credentials for publishers. SAS tokens are bearer credentials:
protect them and plan for their expiry and rotation. See Microsoft's
[SAS overview](https://learn.microsoft.com/en-us/azure/storage/common/storage-sas-overview)
and [stored access policy documentation](https://learn.microsoft.com/en-us/rest/api/storageservices/define-stored-access-policy).
