use std::process::Command;

fn check(config: &str, code: &str, status: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sentinel.toml");
    std::fs::write(&path, config).unwrap();
    let run = |json: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rustcdc"));
        cmd.current_dir(dir.path())
            .args(["doctor", "state", "-c"])
            .arg(&path)
            .env("DOCTOR_PASSWORD", "sentinel")
            .env("RUSTCDC_LOG_LEVEL", "trace");
        if json {
            cmd.arg("--json");
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stderr.is_empty());
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(!text.contains("sentinel"));
        text
    };
    let report: serde_json::Value = serde_json::from_str(&run(true)).unwrap();
    assert_eq!(report["code"], code, "{report}");
    assert_eq!(report["status"], status);
    assert_eq!(report["scope"], "state.offset");
    let text = run(false);
    for field in [
        "code",
        "status",
        "scope",
        "owner",
        "guarantee",
        "action",
        "verify",
    ] {
        assert!(text.contains(report[field].as_str().unwrap()));
    }
    assert!(
        report["observed_at"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .is_ok()
    );
    assert!(!dir.path().join("state").exists());
}

const BASE: &str = r#"api_version = "v1"
[source.postgres]
host = "localhost"
user = "cdc"
password = { env = "DOCTOR_PASSWORD" }
database = "mydb"
replication_slot_name = "cdc_slot"
publication_name = "cdc_pub"
[source.postgres.transport]
mode = "plaintext"
[sink]
type = "stdout"
[state.offset]
dir = "state"
[state.schema_history]
dir = "state"
"#;

#[test]
fn doctor_redacts_configuration_and_refuses_unsupported_state() {
    check("secret = 'sentinel", "configuration_invalid", "fail");
    check(BASE, "checkpoint_unsupported", "unsupported");
}

#[test]
fn stalled_peer_cannot_pass_or_wait_forever() {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let config =
        format!("{BASE}\n[state.offset.backend.redis]\nurl = {{ env = \"DOCTOR_REDIS\" }}\n");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(&path, config).unwrap();
    let start = std::time::Instant::now();
    let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .current_dir(dir.path())
        .args(["doctor", "state", "--json", "-c"])
        .arg(path)
        .env("DOCTOR_PASSWORD", "sentinel")
        .env(
            "DOCTOR_REDIS",
            format!("redis://{}", socket.local_addr().unwrap()),
        )
        .output()
        .unwrap();
    assert!(start.elapsed() < std::time::Duration::from_secs(12));
    socket.set_nonblocking(true).unwrap();
    assert!(socket.accept().is_ok(), "{out:?}");
    assert_eq!(out.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["status"], "unknown");
    assert!(out.stderr.is_empty());
}

#[test]
fn pipeline_preserves_independent_findings_and_redacts_errors() {
    let dir = tempfile::tempdir().unwrap();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let redis = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let probe = |config: &str| {
        let path = dir.path().join("sentinel.toml");
        std::fs::write(&path, config).unwrap();
        let start = std::time::Instant::now();
        let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
            .current_dir(dir.path())
            .args(["doctor", "pipeline", "--json", "-c"])
            .arg(path)
            .env("DOCTOR_PASSWORD", "sentinel")
            .env(
                "DOCTOR_REDIS",
                format!("redis://{}", redis.local_addr().unwrap()),
            )
            .env("RUSTCDC_LOG_LEVEL", "trace")
            .output()
            .unwrap();
        assert!(start.elapsed() < std::time::Duration::from_secs(9));
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("sentinel"));
        serde_json::from_slice::<Vec<serde_json::Value>>(&out.stdout).unwrap()
    };
    assert_eq!(
        probe("secret = 'sentinel")[0]["code"],
        "configuration_invalid"
    );
    let config = BASE.replace(
        "host = \"localhost\"",
        &format!(
            "host = \"127.0.0.1\"\nfailover_slot = true\nport = {}",
            socket.local_addr().unwrap().port()
        ),
    );
    let config = config.replace(
        r#"type = "stdout""#,
        r#"type = "kafka"
brokers = "127.0.0.1:1"
topic = "sentinel.${table}""#,
    );
    let rows = probe(&format!(
        "snapshot_tables = ['public.sentinel']\n{config}\n[state.offset.backend.redis]\nurl = {{ env = \"DOCTOR_REDIS\" }}\n"
    ));
    redis.set_nonblocking(true).unwrap();
    assert!(redis.accept().is_ok(), "{rows:?}");
    socket.set_nonblocking(true).unwrap();
    assert!(socket.accept().is_ok(), "{rows:?}");
    assert_eq!(rows[0]["status"], "unknown");
    assert_eq!(rows[2]["code"], "postgres_slot_unknown");
    assert_eq!(rows[4]["code"], "postgres_tables_unknown");
    assert_eq!(rows[7]["code"], "postgres_snapshot_unknown");
    assert_eq!(rows[8]["code"], "postgres_failover_unknown");
    assert_eq!(rows[9]["code"], "kafka_selection_unknown");
    assert_eq!(rows[10]["scope"], "state.offset");
    assert_eq!(rows[10]["status"], "unknown");

    // A literal topic must still be inspected when the source hangs.
    let broker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let literal = config
        .replace("sentinel.${table}", "sentinel.literal")
        .replace("127.0.0.1:1", &broker.local_addr().unwrap().to_string());
    let rows = probe(&literal);
    broker.set_nonblocking(true).unwrap();
    assert!(broker.accept().is_ok(), "{rows:?}");
    let topic = rows.last().unwrap();
    assert_eq!(topic["code"], "kafka_topic_unknown");
    assert_eq!(topic["topics"]["write"], "unknown");
    assert!(topic["topics"]["missing"].is_null());
    assert!(!dir.path().join("state").exists());
}

#[cfg(feature = "mysql")]
#[test]
fn binlog_deadline_preserves_destination_and_hides_driver_details() {
    stalled_source(
        "mysql",
        "server_id=17\ngtid_mode_enabled=true",
        &[
            "binlog_logging_unknown",
            "binlog_gtid_unknown",
            "binlog_position_unknown",
        ],
    );
}

#[cfg(feature = "sqlserver")]
#[test]
fn sqlserver_deadline_preserves_destination_and_hides_driver_details() {
    stalled_source(
        "sqlserver",
        "",
        &[
            "sqlserver_cdc_unknown",
            "sqlserver_catalog_unknown",
            "sqlserver_topology_unknown",
        ],
    );
}

#[cfg(any(feature = "mysql", feature = "sqlserver"))]
fn stalled_source(driver: &str, options: &str, expected: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let path = dir.path().join("sentinel.toml");
    std::fs::write(
        &path,
        format!(
            r#"api_version="v1"
[source.{driver}]
host="127.0.0.1"
port={}
user="sentinel"
password={{env="DOCTOR_PASSWORD"}}
database="sentinel"
{options}
[sink]
type="stdout"
[state]
dir="state"
"#,
            socket.local_addr().unwrap().port()
        ),
    )
    .unwrap();
    let start = std::time::Instant::now();
    let out = Command::new(env!("CARGO_BIN_EXE_rustcdc"))
        .current_dir(dir.path())
        .args(["doctor", "pipeline", "--json", "-c"])
        .arg(path)
        .env("DOCTOR_PASSWORD", "sentinel")
        .env("RUSTCDC_LOG_LEVEL", "trace")
        .output()
        .unwrap();
    assert!(start.elapsed() < std::time::Duration::from_secs(9));
    socket.set_nonblocking(true).unwrap();
    assert!(socket.accept().is_ok(), "{out:?}");
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty());
    assert!(!String::from_utf8_lossy(&out.stdout).contains("sentinel"));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap();
    for code in expected.iter().copied().chain(["sink_unsupported"]) {
        assert!(rows.iter().any(|r| r["code"] == code), "{rows:?}");
    }
    assert!(!dir.path().join("state").exists());
}

#[test]
#[cfg(feature = "postgres")]
fn jsonl_diagnosis_is_read_only_and_redacts_paths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipeline.toml");
    let probe = |target: &str, code: &str, status: &str| {
        let config = BASE
            .replace("host = \"localhost\"", "host = \"127.0.0.1\"\nport = 1")
            .replace(
                "type = \"stdout\"",
                &format!("type = \"file_jsonl\"\npath = '{target}'"),
            );
        std::fs::write(&path, config).unwrap();
        for json in [true, false] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_rustcdc"));
            command
                .current_dir(dir.path())
                .args(["doctor", "pipeline", "-c"])
                .arg(&path)
                .env("DOCTOR_PASSWORD", "sentinel");
            if json {
                command.arg("--json");
            }
            let out = command.output().unwrap();
            assert_eq!(out.status.code(), Some(1)); // source unavailable
            assert!(out.stderr.is_empty());
            let text = String::from_utf8(out.stdout).unwrap();
            assert!(!text.contains("sentinel"));
            if json {
                let rows: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
                let row = rows.last().unwrap();
                assert_eq!(row["code"], code, "{row}");
                assert_eq!(row["status"], status);
                assert_eq!(row["scope"], "sink.file");
            } else {
                assert!(text.contains(code) && text.contains("sink.file"), "{text}");
            }
        }
    };
    probe("sentinel/new/events.jsonl", "file_jsonl_missing", "pass");
    assert!(!dir.path().join("sentinel").exists());
    let file = dir.path().join("sentinel");
    std::fs::write(&file, b"keep\n").unwrap();
    probe("sentinel", "file_jsonl_regular", "pass");
    probe("sentinel/child", "file_jsonl_parent_invalid", "fail");
    probe("sentinel/", "file_jsonl_invalid", "fail");
    std::fs::create_dir(dir.path().join("sentinel_dir")).unwrap();
    probe("sentinel_dir", "file_jsonl_not_regular", "fail");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&file, dir.path().join("sentinel_link")).unwrap();
        probe("sentinel_link", "file_jsonl_not_regular", "fail");
    }
    assert_eq!(std::fs::read(file).unwrap(), b"keep\n");
    assert!(!dir.path().join("state").exists());
}

#[tokio::test]
async fn kafka_permissions_are_reported_on_both_describe_paths() {
    use krafka::admin::AclOperation::{Describe, Write};
    use krafka::testing::{ApiKey, FakeBroker};

    for metadata in [true, false] {
        let broker = FakeBroker::start().await.unwrap();
        if metadata {
            broker.set_node_api_versions(0, ApiKey::DescribeTopicPartitions, None);
            broker.set_api_versions(ApiKey::Metadata, 0, 12);
        }
        let topic = "sensitive.orders";
        broker.create_topic(topic, 1);
        let dir = tempfile::tempdir().unwrap();
        let config = BASE
            .replace("host = \"localhost\"", "host = \"127.0.0.1\"\nport = 1")
            .replace(
                "type = \"stdout\"",
                &format!(
                    "type = \"kafka\"\nbrokers = \"{}\"\ntopic = \"{topic}\"",
                    broker.bootstrap_servers()
                ),
            );
        std::fs::write(dir.path().join("cdc.toml"), config).unwrap();
        for (operations, code, status, write) in [
            (
                Some([Describe, Write].into_iter().collect()),
                "kafka_topic_visible",
                "pass",
                "allowed",
            ),
            (
                Some([Describe].into_iter().collect()),
                "kafka_write_denied",
                "fail",
                "denied",
            ),
            (None, "kafka_topic_visible", "pass", "unknown"),
            (
                Some([Write].into_iter().collect()),
                "kafka_topic_unknown",
                "unknown",
                "unknown",
            ),
        ] {
            assert!(broker.set_topic_authorized_operations(topic, operations));
            for json in [true, false] {
                let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_rustcdc"));
                cmd.current_dir(dir.path())
                    .args(["doctor", "pipeline", "-c", "cdc.toml"])
                    .env("DOCTOR_PASSWORD", "sentinel");
                if json {
                    cmd.arg("--json");
                }
                let out = cmd.output().await.unwrap();
                assert_eq!(out.status.code(), Some(1)); // Independent source fault.
                assert!(out.stderr.is_empty());
                let text = String::from_utf8(out.stdout).unwrap();
                assert!(!text.contains("sentinel") && !text.contains(topic));
                if json {
                    let rows: Vec<serde_json::Value> = serde_json::from_str(&text).unwrap();
                    let row = rows.last().unwrap();
                    assert_eq!(row["code"], code, "{text}");
                    assert_eq!(row["status"], status);
                    assert_eq!(row["topics"]["write"], write);
                    assert_eq!(row["topics"]["missing"].is_null(), status == "unknown");
                } else {
                    assert!(text.contains(&format!("topic WRITE {write}")), "{text}");
                }
            }
        }
        assert_eq!(
            broker.request_count(ApiKey::DescribeTopicPartitions) > 0,
            !metadata
        );
        for key in [
            ApiKey::Produce,
            ApiKey::InitProducerId,
            ApiKey::CreateTopics,
        ] {
            assert_eq!(broker.request_count(key), 0);
        }
    }
}
