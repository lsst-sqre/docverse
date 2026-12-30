### Bug fixes

- Retry transient Cloudflare errors (520 through 524) with the existing backoff so a single failed Workers KV read no longer aborts an entire organization's edition reconciliation (#898).
