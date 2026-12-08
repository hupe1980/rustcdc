# AGENTS.md — rustcdc

## What this repository is

A Cargo workspace shipping change data capture two ways from one version:

| Crate | What |
|---|---|
| `crates/rustcdc` | The library. Published to crates.io |
| `crates/rustcdc-server` | The server binary and container image. `publish = false` |
| `crates/crash-workers` | Binaries the process-crash suites spawn; a test cannot `SIGKILL` itself |
| `crates/xtask` | `cargo xtask <task>` — the repository's gates |

Everything that decides correctness is in the library. The server adds configuration,
sinks, state backends and an operational surface on top.

Rust 1.97.0, edition 2024. Every command runs from the repository root.

## Priorities

Correctness and replay safety over convenience. Data loss, silent corruption and
uncontrolled duplication are release-critical.

- Preserve the commit-barrier ordering: the durable checkpoint never advances past an event
  the sink has not acknowledged.
- Keep delivery semantics explicit. Do not imply exactly-once where the mechanism does not
  provide it.
- Prefer deterministic behaviour and explicit policy knobs over hidden heuristics.
- **State limits next to guarantees.** A guarantee that silently does not hold is worse
  than one that is absent.

## Validation

```bash
cargo fmt --all
cargo xtask gate    # what CI fails a pull request on, minus Docker: fmt, clippy, the library's
                    # unit tests, every server test target, the policy checks. Exit code is the verdict
```

Also run when relevant:

- Touched the library's public API, or any published `.md`: `cargo test -p rustcdc --doc --all-features`
- Touched the library's file layout, `build.rs`, or anything it reads: `cargo package -p rustcdc --locked`
- Touched benchmarks: `cargo xtask bench --no-run` to compile them, `cargo xtask benchmark-gate`
  to compare against the baseline. Never plain `cargo bench`: benchmarks are a release-profile
  build and `test-harnesses` arrives through a dev-dependency, which the guard in
  `fault_injection` rejects. `xtask bench` opens the documented hatch and scopes the package.
- Touched release evidence: `cargo xtask evidence`
- Touched latency evidence: `cargo xtask latency-gate`
- Touched dependencies: `cargo deny check`

### Container-backed suites

**None of the commands above run them**, and they are where connector behaviour is actually
pinned. Run them for any change to event shape, connector capture, checkpointing or
snapshot/stream handoff.

```bash
# Build every crash worker in one command. Building them one feature at a time leaves the
# others as `#[cfg]`-gated no-op binaries, and a suite spawning one then times out.
cargo build -p crash-workers --features postgres,mysql,mariadb,sqlserver

CDC_RS_RUN_DOCKER_TESTS=1 cargo test -p rustcdc --all-features --test <suite> -- --test-threads=1
RUSTCDC_INTEGRATION=1     cargo test -p rustcdc-server --all-features --test <suite> -- --test-threads=1
```

Three ways these mislead:

- **Without the env var they skip and report `ok` in 0.00s.** A green line proves nothing;
  check the duration.
- **The crash workers are a separate package.** `cargo test -p rustcdc --bins` does not
  rebuild them, so a source change can be invisible to the suite that exercises it.
- **`--test-threads=1` is required for the server suites.** In parallel they contend for
  container names and ports and fail for reasons unrelated to the change.

## Releasing

1. Bump the version and write the `CHANGELOG.md` entry on a branch; merge its pull request.
2. Wait for CI **on main** for the merge commit (~70 min). The pull request's run does not count:
   the release reads the evidence only main's run uploads.
3. `cargo xtask release-ready` answers whether that commit can be tagged, and prints the command
   when it can.
4. Push the tag; `release.yml` does the rest, checking the same thing first.

## Standing rules

1. **Test the path the user crosses.** A unit test of a helper is not coverage of a feature.
2. **A guard that cannot fire is worse than no guard** — it reads as coverage. Verify every
   new guard against a *planted* violation before trusting it.
3. **Two implementations of one semantic must be reduced to one**, or asserted to agree.
4. **Prose is not data.** Anything compared, routed or keyed on must be a stable value, not
   a human-readable string.
5. **Name the test that pins a number.** If you cannot, write "not measured".
6. **Reproduce before repairing**, then plant the defect against the new test. A regression
   test that passes against the old code is not a regression test.

## Writing style

- Comments explain **why**, not what. Delete a comment that restates the code.
- No essays. If a comment needs three paragraphs, the code probably needs changing.
- Published docs under `site/content/docs/` are **not a changelog**. Describe current
  behaviour; do not narrate what a previous release did wrong.
- Every Rust block in `README.md` and `site/content/docs/` is compiled by
  `cargo test --doc`. Mark a block that genuinely cannot run `ignore` with a one-line reason.

## Do not

- Add a Git dependency — it makes the crate unpublishable.
- Add `unsafe` code. Every crate forbids it, and `crates/rustcdc-server/tests/architecture.rs`
  fails the build if a crate root stops forbidding it.
- Relax a safety check silently. Change the policy and its CI guard together.
- Introduce deprecated APIs or usage patterns.
