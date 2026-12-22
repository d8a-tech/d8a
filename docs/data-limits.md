# Data limits

This article describes data limits applied to fields in d8a.

## String field limits

All string fields in d8a are subject to a hardcoded maximum length of **8,192 characters**. This limit is enforced consistently across all warehouse backends (ClickHouse and BigQuery) to ensure data portability and predictable behavior.

When a string value exceeds this limit:
- The value is truncated to 8,192 characters
- No error is raised
- The truncation happens before data reaches the warehouse


## Hit size limits

Individual hits (tracking requests) are subject to a configurable maximum size limit. This limit controls the total size of a single tracking event, including:
- URL and query parameters
- Request headers
- Request body
- Metadata
 

## Request limits

Two configurable limits apply to a whole tracking request. A request that exceeds either one is rejected with `413 Payload Too Large` and nothing from it is stored:
- `--receiver-max-hits-per-request` (default 2000): the maximum number of hits in one request, for example the lines of a GA4 batch or the entries of a Matomo bulk request. A request with exactly this many hits is accepted.
- `--receiver-max-request-kbytes` (default 8192): the maximum size of the request body in kilobytes. A body of exactly this size is accepted.

## Related configuration

See the [Configuration](./config.md) article for details on available configuration options.

