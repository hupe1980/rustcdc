//! `cargo xtask notes`: do the design notes still describe this tree?
//!
//! The notes are gitignored, so nothing builds them and CI never sees them. Its claims go stale
//! by being copied forward past the commit that falsified them. These checks hold the
//! claims that have a source of truth in the tree to that source:
//!
//! - a crate named with a version is on that version in `Cargo.lock`; any other version is
//!   written `crate@version`, Cargo's own spelling for one particular version;
//! - the tested column of `COMPATIBILITY.md` is the matrix the suites run;
//! - a container image named `image:tag` is pulled somewhere in the tree;
//! - no test count is printed: a count is measured by a command, and a copied one is stale
//!   by the next change.
//!
//! Without the notes the check says it skipped: they live on a maintainer's disk.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

use crate::support_window::{MATRIX, parse_matrix, release_of};

/// The gitignored folder the design notes live in.
const NOTES: &str = "concepts";

pub(crate) fn run(_args: &[String]) -> Result<(), String> {
    let root = Path::new(".");
    let notes = root.join(NOTES);
    if !notes.is_dir() {
        println!(
            "notes check skipped: {NOTES} is absent (it is gitignored; run where the notes are)"
        );
        return Ok(());
    }
    let lock = read(&root.join("Cargo.lock"))?;
    let locked = locked_versions(&lock);
    let direct = direct_dependencies(root)?;

    let mut findings = Vec::new();
    let mut files: Vec<_> = std::fs::read_dir(&notes)
        .map_err(|error| format!("{NOTES}: {error}"))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "md"))
        .collect();
    files.sort();
    for path in &files {
        let text = read(path)?;
        let name = path.display().to_string();
        for (index, line) in text.lines().enumerate() {
            let at = format!("{name}:{}", index + 1);
            findings.extend(version_claims(line, &locked, &direct).map(|m| format!("{at}: {m}")));
            findings.extend(printed_counts(line).map(|m| format!("{at}: {m}")));
            for image in image_tags(line) {
                if !tracked_text_contains(&image)? {
                    findings.push(format!(
                        "{at}: `{image}` is pulled by nothing in the tree (tests, scripts, docker/, workflows)"
                    ));
                }
            }
        }
    }
    let compatibility = notes.join("COMPATIBILITY.md");
    if compatibility.is_file() {
        findings.extend(tested_column(&read(&compatibility)?, MATRIX)?);
    }

    if findings.is_empty() {
        println!("notes check passed: {} notes", files.len());
        return Ok(());
    }
    for finding in &findings {
        eprintln!("{finding}");
    }
    Err(format!(
        "{} claim(s) in {NOTES} disagree with the tree",
        findings.len()
    ))
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))
}

/// Every version of every package in the lock.
fn locked_versions(lock: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut locked: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut name = None;
    for line in lock.lines() {
        if let Some(value) = quoted_value(line, "name") {
            name = Some(value);
        } else if let (Some(value), Some(current)) = (quoted_value(line, "version"), name.take()) {
            locked.entry(current).or_default().insert(value);
        }
    }
    locked
}

fn quoted_value(line: &str, key: &str) -> Option<String> {
    let rest = line
        .strip_prefix(key)?
        .trim_start()
        .strip_prefix('=')?
        .trim();
    Some(rest.strip_prefix('"')?.strip_suffix('"')?.to_string())
}

/// Packages a workspace manifest depends on by name. A bare word in prose counts as a crate
/// only when it is one of these: `either` is a crate, and also a word.
fn direct_dependencies(root: &Path) -> Result<BTreeSet<String>, String> {
    let mut manifests = vec![root.join("Cargo.toml")];
    for entry in
        std::fs::read_dir(root.join("crates")).map_err(|error| format!("crates/: {error}"))?
    {
        let manifest = entry
            .map_err(|error| error.to_string())?
            .path()
            .join("Cargo.toml");
        if manifest.is_file() {
            manifests.push(manifest);
        }
    }
    let mut names = BTreeSet::new();
    for manifest in manifests {
        let mut in_dependencies = false;
        for line in read(&manifest)?.lines() {
            let line = line.trim();
            if line.starts_with('[') {
                in_dependencies = line.contains("dependencies");
            } else if in_dependencies && let Some((name, _)) = line.split_once('=') {
                names.insert(name.trim().to_string());
            }
        }
    }
    Ok(names)
}

/// `name 1.2.3` pairs whose version is not the locked one.
fn version_claims<'a>(
    line: &'a str,
    locked: &'a BTreeMap<String, BTreeSet<String>>,
    direct: &'a BTreeSet<String>,
) -> impl Iterator<Item = String> + 'a {
    let words: Vec<&str> = line.split_whitespace().collect();
    (0..words.len().saturating_sub(1)).filter_map(move |i| {
        let word = words[i];
        if word.contains('@') {
            return None;
        }
        let backticked = word.starts_with('`');
        let name = word.trim_matches(['`', '*', '(', ',']);
        let version = version_of(words[i + 1])?;
        let versions = locked.get(name)?;
        if !backticked && !direct.contains(name) {
            return None;
        }
        let matches = versions
            .iter()
            .any(|v| v == version || v.starts_with(&format!("{version}.")));
        (!matches).then(|| {
            let on: Vec<_> = versions.iter().map(String::as_str).collect();
            format!(
                "`{name}` {version}, but the lock has {}; write `{name}@{version}` for another version",
                on.join(", ")
            )
        })
    })
}

/// `1.2` or `1.2.3`, with a leading `v` and trailing punctuation allowed.
fn version_of(word: &str) -> Option<&str> {
    let word = word
        .trim_start_matches('`')
        .trim_start_matches('v')
        .trim_end_matches([',', '.', ';', ':', ')', '`', '*']);
    let parts: Vec<_> = word.split('.').collect();
    let numeric = |part: &&str| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit());
    (matches!(parts.len(), 2 | 3) && parts.iter().all(numeric)).then_some(word)
}

/// A number within a few words of `tests`, `doctests` or `blocks`.
fn printed_counts(line: &str) -> impl Iterator<Item = String> + '_ {
    let words: Vec<String> = line
        .split_whitespace()
        .map(|word| {
            word.trim_matches(|c: char| !c.is_alphanumeric())
                .to_lowercase()
        })
        .collect();
    let counted = ["tests", "doctests", "blocks"];
    let hit = words.iter().enumerate().find_map(|(i, word)| {
        let number = !word.is_empty() && word.chars().all(|c| c.is_ascii_digit());
        let noun = words
            .iter()
            .skip(i + 1)
            .take(4)
            .find(|w| counted.contains(&w.as_str()));
        (number && noun.is_some()).then(|| {
            format!(
                "a printed count ({word} … {}): name the command that measures it instead",
                noun.map_or("", String::as_str)
            )
        })
    });
    hit.into_iter()
}

/// Backticked `image:tag` tokens.
fn image_tags(line: &str) -> Vec<String> {
    line.split('`')
        .skip(1)
        .step_by(2)
        .filter(|token| {
            let Some((image, tag)) = token.split_once(':') else {
                return false;
            };
            !token.contains("::")
                && !token.contains("//")
                && !image.is_empty()
                && !tag.is_empty()
                && image
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "./-_".contains(c))
                && tag
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
                && tag
                    .chars()
                    .any(|c| c.is_ascii_digit() || c.is_ascii_alphabetic())
                && !image.chars().all(|c| c.is_ascii_digit())
        })
        .map(str::to_string)
        .collect()
}

fn tracked_text_contains(needle: &str) -> Result<bool, String> {
    let status = Command::new("git")
        .args(["grep", "--quiet", "--fixed-strings", "-e", needle])
        .status()
        .map_err(|error| format!("could not run git grep: {error}"))?;
    Ok(status.success())
}

/// The `| Engine | Tested … |` table against the matrix: the same releases, the bold one the
/// full suites run on.
fn tested_column(compatibility: &str, matrix: &str) -> Result<Vec<String>, String> {
    let engines = [
        ("PostgreSQL", "postgres"),
        ("MySQL", "mysql"),
        ("MariaDB", "mariadb"),
        ("SQL Server", "sqlserver"),
        ("Apache Kafka", "kafka"),
        ("Redpanda", "redpanda"),
    ];
    let matrix = parse_matrix(matrix)?;
    let mut findings = Vec::new();
    let mut seen = 0;
    for line in compatibility.lines() {
        let cells: Vec<_> = line.split('|').map(str::trim).collect();
        let (Some(label), Some(tested)) = (cells.get(1), cells.get(2)) else {
            continue;
        };
        let Some((_, engine)) = engines.iter().find(|(name, _)| name == label) else {
            continue;
        };
        let Some(row) = matrix.iter().find(|row| row.engine == *engine) else {
            findings.push(format!("COMPATIBILITY.md: {label} is not in the matrix"));
            continue;
        };
        seen += 1;
        let mut listed = BTreeSet::new();
        let mut bold = Vec::new();
        for item in tested.split(',') {
            let token = item
                .split('(')
                .next()
                .unwrap_or_default()
                .trim()
                .trim_matches(|c| matches!(c, '*' | '`'));
            let release = release_of(engine, token);
            if item.contains("**") {
                bold.push(release.clone());
            }
            listed.insert(release);
        }
        let expected: BTreeSet<_> = row
            .tested
            .iter()
            .map(|tag| release_of(engine, tag))
            .collect();
        let full = release_of(engine, &row.full);
        if listed != expected || bold != [full.clone()] {
            findings.push(format!(
                "COMPATIBILITY.md: {label} reads tested {} (bold {}), the matrix runs {} with the full suites on {full}",
                listed.into_iter().collect::<Vec<_>>().join(", "),
                bold.join(", "),
                expected.into_iter().collect::<Vec<_>>().join(", "),
            ));
        }
    }
    if seen == 0 {
        findings.push("COMPATIBILITY.md: no `| Engine | Tested |` rows found to check".into());
    }
    Ok(findings)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lock() -> BTreeMap<String, BTreeSet<String>> {
        locked_versions(
            "[[package]]\nname = \"krafka\"\nversion = \"0.33.0\"\n\n[[package]]\nname = \"either\"\nversion = \"1.19.0\"\n",
        )
    }

    fn direct() -> BTreeSet<String> {
        ["krafka".to_string()].into()
    }

    fn claims(line: &str) -> Vec<String> {
        version_claims(line, &lock(), &direct()).collect()
    }

    #[test]
    fn a_crate_version_must_be_the_locked_one() {
        assert!(claims("moved to `krafka` 0.33.0 today").is_empty());
        assert!(claims("krafka 0.33 is current").is_empty());
        assert_eq!(claims("moved to `krafka` 0.29.0 today").len(), 1);
        assert_eq!(claims("krafka 0.28, the same maintainer").len(), 1);
    }

    #[test]
    fn another_version_is_written_with_an_at() {
        assert!(claims("waits on `krafka@0.40` upstream").is_empty());
    }

    #[test]
    fn a_word_that_is_also_a_crate_needs_backticks() {
        assert!(claims("either 0.20.0 or 0.21.0").is_empty());
        assert_eq!(claims("`either` 0.20.0").len(), 1);
    }

    #[test]
    fn a_printed_test_count_is_found() {
        assert_eq!(printed_counts("| **1 354** tests, green |").count(), 1);
        assert_eq!(
            printed_counts("- 1 354 library and 755 server unit tests").count(),
            1
        );
        assert_eq!(
            printed_counts("168 blocks: 143 compiled and run").count(),
            1
        );
        assert_eq!(
            printed_counts("the unit tests, measured by the gate").count(),
            0
        );
        assert_eq!(printed_counts("18 of 29 metrics did not exist").count(), 0);
    }

    #[test]
    fn image_tags_are_backticked_name_colon_tag() {
        assert_eq!(
            image_tags("against `postgres:18-alpine` by"),
            ["postgres:18-alpine"]
        );
        assert!(image_tags("`rustcdc::Error` and `https://x.y` and `10:30`").is_empty());
    }

    const MATRIX: &str = "postgres 19-alpine 15-alpine 16-alpine 17-alpine 18-alpine 19-alpine\nsqlserver 2025-CU10-ubuntu-24.04 2017-CU31-ubuntu-18.04 2025-CU10-ubuntu-24.04\n";

    #[test]
    fn the_tested_column_is_the_matrix() {
        let current = "| PostgreSQL | 15, 16, 17, 18, **19** | x | y |\n| SQL Server | 2017, **2025** | x | y |\n";
        assert!(tested_column(current, MATRIX).unwrap().is_empty());
        let stale = "| PostgreSQL | 15, 16, 17, **18** | x | y |\n| SQL Server | 2017, **2025** | x | y |\n";
        let findings = tested_column(stale, MATRIX).unwrap();
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert!(findings[0].contains("full suites on 19"), "{findings:?}");
        let unlisted =
            "| PostgreSQL | 15, 16, 17, 18, **19** | x | y |\n| SQL Server | **2025** | x | y |\n";
        assert_eq!(tested_column(unlisted, MATRIX).unwrap().len(), 1);
    }

    #[test]
    fn a_tag_that_looks_like_an_option_is_searched_for_not_obeyed() {
        // Built at run time so the needle is in no tracked file, this one included.
        let needle = ["-ve", ":1"].concat();
        assert_eq!(
            image_tags(&format!("`{needle}`")),
            std::slice::from_ref(&needle)
        );
        assert!(!tracked_text_contains(&needle).unwrap());
    }

    #[test]
    fn a_table_with_no_engine_rows_is_a_finding_not_a_pass() {
        assert_eq!(tested_column("no table here", MATRIX).unwrap().len(), 1);
    }
}
