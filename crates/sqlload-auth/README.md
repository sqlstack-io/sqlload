# sqlload-auth

Sign-in for [SQLLoad](https://github.com/sqlstack-io/sqlload)'s warehouses and storage, published so that
`sqlload` and the programs that embed its engine share one implementation.

- `auth`: Snowflake tokens, key pairs and OAuth, and Google user tokens with their cache file.
- `google_identity`: Google service account, workload identity and environment credentials, and their access tokens.
- `http`: the HTTP client these share, its TLS provider and response checks.

Its API follows SQLLoad's releases and may change in any of them; it carries SQLLoad's version.
