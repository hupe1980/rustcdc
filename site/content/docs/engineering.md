+++
title = "How defects are prevented"
description = "The structural tests that keep whole classes of defects out of rustcdc: unused settings, panics, unsafe code, plaintext secrets, dead alerts, blind spots."
weight = 80
+++

rustcdc uses structural tests that fail the build when code *can* do a specific wrong thing, such as accepting a setting
that nothing reads. They run with every `cargo test` and need no database, broker or network. Each has a blind spot,
listed next to it.

Unless another file is named, the tests are in `crates/rustcdc-server/tests/architecture.rs`.

## Which defects does the build refuse?

| Refused | Test | Does not catch |
|---|---|---|
| A configuration setting that no code reads | `every_configuration_setting_is_read_by_something` | A setting that is read and then ignored; names shared by two structs |
| `unwrap`, `expect`, `panic!` or `unreachable!` in the server's production code | `production_code_has_no_explicit_panics` | Overflow, slice indexing, `RefCell` borrows |
| `unsafe` code, or a crate root without `#![forbid(unsafe_code)]` | `no_workspace_crate_uses_unsafe_and_every_root_forbids_it` | `unsafe` in dependencies |
| A secret-named setting that is not typed as a secret | `a_secret_named_setting_is_typed_as_a_secret` | A secret in a neutrally named field |
| A redaction exception for a field that does not exist or needs none | `every_redaction_exception_names_a_field_that_exists` in `src/redaction.rs` | |
| A second `rustls` or `rustls-webpki` in the default or the image build | `the_default_build_has_one_tls_stack`, `the_all_features_build_has_one_tls_stack` | TLS libraries other than rustls; `cargo deny` refuses those |
| An admin route missing from `/openapi.json` | `every_admin_route_appears_in_the_openapi_document` | A documented payload that differs from the real one |
| An alert on a metric the server does not export | `every_alert_rule_references_a_metric_the_server_emits` in `tests/alert_rules.rs` | A metric that is exported but never changes |
| A module that starts its own Tokio runtime | `no_module_spawns_a_detached_thread_with_its_own_runtime` | A `tokio::spawn` whose handle is dropped |
| A server source file above 3,600 lines, or a test file above 3,850 | `no_source_file_grows_past_the_point_of_navigability` | Files of the library |
| A version or MSRV that differs from `Cargo.toml` | `every_statement_of_the_release_version_matches_cargo_toml`, `every_statement_of_the_msrv_matches_cargo_toml` | A version in running text |
| An integration suite that CI does not run, or runs without `RUSTCDC_INTEGRATION=1` | `every_integration_suite_is_run_by_ci` | A single test that skips itself |

## How are the alert rules tested?

`cargo xtask alert-rules` runs `promtool` on `monitoring/rustcdc_slo_alerts.yml`: the syntax, and the cases in
`monitoring/rustcdc_slo_alerts_test.yml`, which check that a rule fires on its condition and clears after it.

## How are the guards themselves tested?

A guard that searches the wrong text passes forever. `sink_config_enum_body_is_extracted_not_the_whole_file` checks that
the sink guards found the code they inspect, and `the_tls_stack_check_fires_on_a_second_rustls` checks the TLS guard
against a planted violation.

These tests do not replace running against real databases; see [reliability testing](@/docs/reliability-testing.md).
