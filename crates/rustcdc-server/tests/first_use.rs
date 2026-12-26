//! The first commands of a new user, through the binary in an empty directory.

use std::path::Path;
use std::process::{Command, Output};

fn rustcdc(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .args(args)
        .current_dir(dir)
        .env_remove("RUSTCDC_LOG_LEVEL")
        .env_remove("RUSTCDC_LOG_FORMAT")
        .env("POSTGRES_PASSWORD", "secret")
        .output()
        .expect("run rustcdc")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// What `init` wrote is found without naming it, and stays apart from the logs.
#[test]
fn the_written_configuration_is_the_one_that_is_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    let init = rustcdc(dir.path(), &["init"]);
    assert!(init.status.success(), "{}", stderr(&init));
    assert!(dir.path().join("state").is_dir());

    let check = rustcdc(dir.path(), &["validate-config", "--print-json"]);
    assert!(check.status.success(), "{}", stderr(&check));
    let json: serde_json::Value =
        serde_json::from_slice(&check.stdout).expect("standard output is the document only");
    assert_eq!(json["source"]["database"], "mydb");
}

/// The closing message describes the profile that was written.
#[test]
fn the_message_of_init_matches_its_profile() {
    for (profile, expected, foreign) in [
        (
            "dev",
            "development configuration",
            "RUSTCDC_ADMIN_READ_TOKEN",
        ),
        ("prod", "RUSTCDC_ADMIN_READ_TOKEN", "development"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let init = rustcdc(dir.path(), &["init", "--profile", profile]);
        let message = String::from_utf8_lossy(&init.stdout).into_owned();
        assert!(message.contains(expected), "{profile}: {message}");
        assert!(!message.contains(foreign), "{profile}: {message}");
    }
}

/// A missing file is named, and one in a parent directory is not read instead.
#[test]
fn a_named_file_that_does_not_exist_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(rustcdc(dir.path(), &["init"]).status.success());
    let below = dir.path().join("below");
    std::fs::create_dir(&below).expect("directory");
    let output = rustcdc(&below, &["validate-config", "--config-file", "cdc.toml"]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("cdc.toml does not exist"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn a_state_directory_that_cannot_be_created_is_named() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("occupied"), "").expect("file");
    let output = rustcdc(dir.path(), &["init", "--state-dir", "occupied/state"]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("occupied/state"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn a_misspelled_log_option_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(rustcdc(dir.path(), &["init"]).status.success());
    for option in [["--log-level", "inof"], ["--log-format", "jsonn"]] {
        let output = rustcdc(dir.path(), &[option[0], option[1], "validate-config"]);
        assert!(!output.status.success(), "{option:?} was accepted");
        assert!(stderr(&output).contains(option[0]), "{}", stderr(&output));
    }
}
