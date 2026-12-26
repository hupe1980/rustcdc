+++
title = "Security model"
description = "How rustcdc protects credentials and data: TLS by default, SCRAM, signed webhooks, secret references, the WASM sandbox and dependency policy."
weight = 120

[extra]
seo_title = "CDC security: TLS, secrets and masking"
+++

rustcdc encrypts source connections with TLS by default, refuses secrets written into its config file, runs WebAssembly transforms in a
sandbox and contains no `unsafe` code. This page lists what is enforced and where the limits are.

## Is every connection encrypted? {#transport-defaults}

Source connections use TLS unless you configure `mode = "plaintext"` (`TransportConfig::plaintext()`). There is
no silent fallback: against a server without TLS the connection fails.

| Need | Setting |
|---|---|
| Private CA | `ca_cert_path`, or `TransportConfig::tls_with_ca_cert_path(...)` |
| Mutual TLS | `client_cert_path` and `client_key_path`, or `TransportConfig::mtls(...)` |
| Skip verification (test only) | `allow_invalid_certificates`. PostgreSQL refuses it and always verifies |
| Skip only the host name check | `allow_invalid_hostnames`. MySQL only. SQL Server refuses it without `allow_invalid_certificates` |

## How does rustcdc authenticate to PostgreSQL? {#authentication-code-this-crate-owns}

| Method | Behaviour |
|---|---|
| SCRAM-SHA-256 | Preferred. The server is verified too. Iteration counts above 1,000,000 are refused, because the server could otherwise make the client burn CPU |
| SCRAM-SHA-256-PLUS (channel binding) | Not implemented for the replication connection. A server that offers both gets SCRAM-SHA-256 and a log entry; one that offers only `-PLUS` is refused. `wal_transport = "sql_peek"` works with it |
| MD5 | Works and logs a warning: the stored hash is equivalent to a password |
| Cleartext | Refused without TLS |

rustcdc contains its own SCRAM implementation for the replication connection, tested against the RFC 7677
vectors.

### How are outbound webhooks signed? {#outbound-webhook-signing}

With a signing key configured, the HTTP sink signs requests according to
[Standard Webhooks](https://www.standardwebhooks.com/), with HMAC-SHA256 (`v1`) or Ed25519 (`v1a`). Every attempt
gets a fresh timestamp and signature. A key whose prefix belongs to the other scheme is refused.

Prefer Ed25519 when someone else runs the receiver: it holds only the public key, so it cannot forge events.
Generate a key with `rustcdc webhook-keygen`.

## How are secrets handled? {#secrets}

- Every secret in the config is a reference, `{ env = "VAR" }` or `{ file = "path" }`. A literal value is refused
  at load, and the error names the key but not the value.
- Secrets are redacted in logs, in debug output and on
  [`/config`](@/docs/operations.md#what-status-redaction-actually-covers), and wiped from memory when dropped.
- Schema registry OIDC tokens are fetched over `https://` only, without following redirects.

## How is a WASM transform sandboxed? {#wasm-sandbox}

A transform is a core WebAssembly module in wasmtime with a time limit per call and a memory limit. The component
model, GC, threads and stack switching are not compiled in. See the
[WASM transform SDK](@/docs/wasm-transform-sdk.md).

## Which TLS stack does rustcdc use? {#one-tls-stack-in-every-build}

One: `rustls` 0.23 with `aws-lc-rs`, for every source, sink, registry and the admin listener. It negotiates
post-quantum key exchange. A test fails the build if a dependency adds a second `rustls`. An application that
embeds the library can install another crypto provider.

## Which dependency policy does CI enforce? {#dependency-policy}

`cargo deny check` runs on every pull request with all features enabled and covers advisories, licences, bans and
sources.

## Which advisories does `deny.toml` suppress? {#what-deny-toml-still-suppresses}

Four:

| Advisory | Crate | Where | Why it stays |
|---|---|---|---|
| [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436) | `paste` | Proc-macro, compile time only | No fixed release exists |
| [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071) | `rsa` 0.9 | Azure Blob request signing, through OpenDAL | A timing side-channel in RSA *decryption*; signing does not decrypt. Clears when the signer moves to `rsa` 0.10 |
| [RUSTSEC-2026-0440](https://rustsec.org/advisories/RUSTSEC-2026-0440) | `astral-tokio-tar` | `testcontainers`, a dev-dependency | Unmaintained notice; in no published crate and no image |
| [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543) | `chrono` | The Iceberg sink's Arrow and Parquet stack | Unmaintained notice, no advisory against its code; rustcdc's own code does not use it |

## How do I report a vulnerability? {#reporting}

Use the repository's private security advisory channel, not a public issue.
[`SECURITY.md`](https://github.com/hupe1980/rustcdc/blob/main/SECURITY.md) says what to include.

## Does rustcdc contain `unsafe` code? {#no-unsafe-code}

No. Every library and binary declares `#![forbid(unsafe_code)]`, and a test fails the build if one does not.
Dependencies can still contain `unsafe`.
