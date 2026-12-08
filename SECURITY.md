# Security policy

## Reporting a vulnerability

Report it privately through GitHub: **Security → Report a vulnerability** on
[hupe1980/rustcdc](https://github.com/hupe1980/rustcdc/security). Do not open a public issue
for it.

Include what you can of:

- the version (`rustcdc --version`, or the crate version) and whether it is the library or the
  server;
- the source, sink and settings involved, with secrets removed;
- what an attacker needs: network position, a database role, write access to the config file;
- a reproduction, or the code path you believe is affected.

You get an acknowledgement, then an assessment with a fix plan or the reason it is not a
vulnerability. A fix is released before the advisory is published, and the advisory credits you
unless you ask otherwise.

## Supported versions

rustcdc is before 1.0. Fixes go into the next release from `main`; earlier minor versions do not
receive backports. Upgrade to the latest release to receive a fix.

## Scope

In scope: the `rustcdc` crate and the `rustcdc-server` binary and container image built from this
repository. That covers what they do with data they capture, credentials they hold, the admin
API and console, the WASM transform sandbox, and the configuration loader.

Out of scope: vulnerabilities in a dependency that rustcdc does not make reachable (report those
upstream; `cargo deny` tracks the advisories), and a deployment that disables a documented
safeguard.

## What the project does by default

[Security](https://hupe1980.github.io/rustcdc/docs/security/) on the docs site describes it: TLS
defaults, the authentication code this repository owns, how secrets are held and referenced, the
dependency policy and the advisories `deny.toml` still suppresses. No crate in the repository
contains `unsafe` code, and every library and binary forbids it.
