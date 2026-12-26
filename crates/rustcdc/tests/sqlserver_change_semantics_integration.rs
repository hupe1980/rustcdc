//! What SQL Server records about a change, and what the connector makes of it: transactions,
//! large values, commit times, and where a snapshot meets the stream. Every case here depends
//! on what the server does, which a unit test can only assume.

#![cfg(feature = "sqlserver")]

#[path = "sqlserver_testkit.rs"]
mod sqlserver_testkit;

use std::{
    collections::BTreeMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rustcdc::{
    Event, IncrementalSnapshotConfig, Operation, SqlServerConnection, SqlServerSourceConfig,
    checkpoint::SqlServerOffset,
    source::{Source, StreamHandle},
};
use sqlserver_testkit::{SqlClient, sql_exec_with_retry};
use testcontainers::{ContainerAsync, GenericImage};

const DATABASE: &str = "rustcdc_semantics";

struct Server {
    _container: ContainerAsync<GenericImage>,
    admin: SqlClient,
    config: SqlServerSourceConfig,
}

impl Server {
    /// `None` when the container suites are off.
    async fn start(tables: &[(&str, &str)]) -> rustcdc::Result<Option<Self>> {
        if sqlserver_testkit::skip_docker_test("sqlserver change semantics test") {
            return Ok(None);
        }
        let container =
            sqlserver_testkit::start_sqlserver_container(sqlserver_testkit::full_tag()).await?;
        let (host, port) = sqlserver_testkit::host_and_port(&container).await?;
        sqlserver_testkit::enable_cdc(&host, port, DATABASE).await?;
        let admin =
            sqlserver_testkit::connect_admin_with_retry(&host, port, 40, Duration::from_secs(1))
                .await?;
        let mut server = Self {
            _container: container,
            admin,
            config: sqlserver_testkit::source_config(host, port, DATABASE.into(), 30),
        };
        for (table, columns) in tables {
            server
                .run(&format!("CREATE TABLE dbo.[{table}] ({columns})"))
                .await?;
            server
                .run(&format!(
                    "EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{table}', \
                     @role_name=NULL, @supports_net_changes=0"
                ))
                .await?;
        }
        Ok(Some(server))
    }

    async fn run(&mut self, sql: &str) -> rustcdc::Result<()> {
        sql_exec_with_retry(&mut self.admin, &format!("USE {DATABASE}; {sql}")).await
    }

    async fn connect(&self) -> rustcdc::Result<SqlServerConnection> {
        let connection = SqlServerConnection::new(self.config.clone());
        connection.connect().await?;
        Ok(connection)
    }

    /// The next `count` row events, or those that arrived within two minutes.
    async fn changes(
        &mut self,
        stream: &mut dyn StreamHandle,
        count: usize,
    ) -> rustcdc::Result<Vec<Event>> {
        let mut changes = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(120);
        while changes.len() < count && Instant::now() < deadline {
            let batch = stream.next_events(500).await?;
            if batch.is_empty() {
                // The capture job is slow to notice; it refuses while it scans itself.
                let _ = self.run("EXEC sys.sp_cdc_scan").await;
            }
            changes.extend(
                batch
                    .into_iter()
                    .filter(|event| !event.op.is_schema_change()),
            );
        }
        Ok(changes)
    }
}

fn text(event: &Event, column: &str) -> String {
    match &event.after.as_ref().expect("an after image")[column] {
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

#[tokio::test]
async fn a_transaction_over_two_tables_resumes_in_its_middle() -> rustcdc::Result<()> {
    let columns = "id INT NOT NULL PRIMARY KEY";
    let Some(mut server) = Server::start(&[("orders", columns), ("items", columns)]).await? else {
        return Ok(());
    };
    server.config.max_events_per_poll = 2;
    let mut connection = server.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    server
        .run(
            "SET XACT_ABORT ON; BEGIN TRANSACTION; \
             INSERT INTO dbo.orders VALUES (1); INSERT INTO dbo.items VALUES (1), (2); \
             INSERT INTO dbo.orders VALUES (2); INSERT INTO dbo.items VALUES (3), (4); COMMIT",
        )
        .await?;

    let mut events = server.changes(stream.as_mut(), 2).await?;
    let position = stream
        .resume_offset_for(events.last().expect("a first page"))
        .expect("a position");
    drop(stream);
    connection.close().await;

    // The same connection object again, as a reconnect does.
    connection.connect().await?;
    let mut stream = connection
        .start_stream(Some(&SqlServerOffset::new(position)))
        .await?;
    let rest = 6 - events.len();
    events.extend(server.changes(stream.as_mut(), rest).await?);

    let transactions: Vec<_> = events
        .iter()
        .map(|event| event.transaction.as_ref().expect("transaction metadata"))
        .collect();
    assert_eq!(events.len(), 6, "every change once");
    assert!(
        transactions
            .iter()
            .all(|transaction| transaction.tx_id == transactions[0].tx_id)
    );
    let indices: Vec<_> = transactions
        .iter()
        .map(|transaction| transaction.event_index)
        .collect();
    assert_eq!(indices, [0, 1, 2, 3, 4, 5]);
    assert_eq!(transactions[5].total_events, Some(6));
    let mut offsets: Vec<_> = events.iter().map(|event| &event.source.offset).collect();
    offsets.dedup();
    assert_eq!(offsets.len(), 6, "an offset names one change");
    connection.close().await;
    Ok(())
}

/// SQL Server adds `__$command_id` to an existing change table when it is upgraded, and leaves it
/// empty in the changes captured before.
#[tokio::test]
async fn changes_from_before_the_command_id_are_read_and_resumed() -> rustcdc::Result<()> {
    let Some(mut server) = Server::start(&[("orders", "id INT NOT NULL PRIMARY KEY")]).await?
    else {
        return Ok(());
    };
    server.config.max_events_per_poll = 1;
    let mut connection = server.connect().await?;
    let start = {
        let stream = connection.start_stream(None).await?;
        stream.position_offset().expect("a position")
    };
    server
        .run("INSERT INTO dbo.orders VALUES (1), (2), (3)")
        .await?;
    let deadline = Instant::now() + Duration::from_secs(120);
    while let Err(error) = server
        .run(
            "IF (SELECT COUNT(*) FROM cdc.dbo_orders_CT) < 3 THROW 50000, 'not captured yet', 1; \
             UPDATE cdc.dbo_orders_CT SET [__$command_id] = NULL",
        )
        .await
    {
        assert!(Instant::now() < deadline, "{error}");
        let _ = server.run("EXEC sys.sp_cdc_scan").await;
    }

    let mut stream = connection.start_stream(Some(start.as_ref())).await?;
    let first = server.changes(stream.as_mut(), 1).await?;
    assert_eq!(text(&first[0], "id"), "1");
    let position = stream.resume_offset_for(&first[0]).expect("a position");
    drop(stream);
    let mut stream = connection
        .start_stream(Some(&SqlServerOffset::new(position)))
        .await?;
    let rest = server.changes(stream.as_mut(), 2).await?;
    let ids: Vec<_> = rest.iter().map(|event| text(event, "id")).collect();
    assert_eq!(ids, ["2", "3"]);
    connection.close().await;
    Ok(())
}

#[tokio::test]
async fn an_update_keeps_the_large_value_it_did_not_change() -> rustcdc::Result<()> {
    let Some(mut server) = Server::start(&[(
        "docs",
        "id INT NOT NULL PRIMARY KEY, n INT, doc NVARCHAR(MAX), [dotted.name] INT, \
         twice AS n * 2",
    )])
    .await?
    else {
        return Ok(());
    };
    let mut connection = server.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    server
        .run("INSERT INTO dbo.docs VALUES (1, 1, N'kept', 7)")
        .await?;
    server.run("UPDATE dbo.docs SET n = 2").await?;
    server.run("UPDATE dbo.docs SET doc = N'new'").await?;

    let events = server.changes(stream.as_mut(), 3).await?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_millis() as u64;
    let documents: Vec<_> = events
        .iter()
        .map(|event| {
            (
                event
                    .before
                    .row()
                    .map(|row| row["doc"].clone())
                    .unwrap_or_default(),
                text(event, "doc"),
            )
        })
        .collect();
    assert_eq!(
        documents,
        [
            (serde_json::Value::Null, "kept".to_string()),
            ("kept".into(), "kept".into()),
            ("kept".into(), "new".into()),
        ]
    );
    for event in &events {
        assert_eq!(text(event, "dotted.name"), "7");
        assert!(
            event.after.as_ref().unwrap().get("twice").is_none(),
            "a computed column is always NULL in a change table"
        );
        assert!(
            now.abs_diff(event.source.timestamp) < 10 * 60 * 1000,
            "the commit time is not UTC: {} against {now}",
            event.source.timestamp
        );
    }
    connection.close().await;
    Ok(())
}

#[tokio::test]
async fn both_snapshots_page_through_every_key_type() -> rustcdc::Result<()> {
    let keys = [
        (
            "k_dec",
            "DECIMAL(38,10)",
            [
                "-1.5",
                "9",
                "10",
                "1234567890123456789012345678.0000000001",
                "1234567890123456789012345678.0000000002",
            ],
        ),
        (
            "k_float",
            "FLOAT",
            [
                "-1e300",
                "0.1",
                "0.30000000000000004",
                "0.3000000000000001",
                "1e300",
            ],
        ),
        (
            "k_bin",
            "VARBINARY(8)",
            ["0x00", "0x00FF", "0x80", "0xC328", "0xFFFF"],
        ),
        (
            "k_text",
            "VARCHAR(20) COLLATE Latin1_General_CI_AS",
            ["'a'", "'B'", "'c'", "'d e'", "'x''y'"],
        ),
        (
            "k_time",
            "DATETIME2(7)",
            [
                "'2026-01-01 00:00:00.0000001'",
                "'2026-01-01 00:00:00.0000002'",
                "'2026-01-01 00:00:00.1'",
                "'2026-01-02'",
                "'2027-01-01'",
            ],
        ),
        (
            "k_old_time",
            "DATETIME",
            [
                "'2026-01-01 00:00:00.003'",
                "'2026-01-01 00:00:00.007'",
                "'2026-01-01 00:00:00.010'",
                "'2026-01-02'",
                "'2027-01-01'",
            ],
        ),
        (
            "k_guid",
            "UNIQUEIDENTIFIER",
            [
                "'FF000000-0000-0000-0000-000000000001'",
                "'00000000-0000-0000-0000-000000000002'",
                "'11000000-0000-0000-0000-0000000000FF'",
                "'00000000-0000-0000-0000-010000000000'",
                "'00000000-0000-0000-0000-FF0000000000'",
            ],
        ),
    ];
    let columns: Vec<String> = keys
        .iter()
        .map(|(_, key_type, _)| format!("id {key_type} NOT NULL PRIMARY KEY, n INT"))
        .collect();
    let tables: Vec<(&str, &str)> = keys
        .iter()
        .zip(&columns)
        .map(|((table, _, _), columns)| (*table, columns.as_str()))
        .collect();
    let Some(mut server) = Server::start(&tables).await? else {
        return Ok(());
    };
    for (table, _, values) in keys {
        for (n, value) in values.iter().enumerate() {
            server
                .run(&format!("INSERT INTO dbo.{table} VALUES ({value}, {n})"))
                .await?;
        }
    }
    // An incremental snapshot needs a harvested change for its first watermark.
    let mut probe = server.connect().await?;
    let mut stream = probe.start_stream(None).await?;
    server.changes(stream.as_mut(), 1).await?;
    drop(stream);
    probe.close().await;

    let mut problems = Vec::new();
    for (table, _, _) in keys {
        let name = format!("dbo.{table}");
        let mut connection = server.connect().await?;

        let mut snapshot = connection.start_snapshot(&[&name]).await?;
        let mut bulk = Vec::new();
        loop {
            let page = snapshot.next_chunk(2).await?;
            if page.is_empty() || bulk.len() > 10 {
                break;
            }
            bulk.extend(page.iter().map(|event| text(event, "n")));
        }
        drop(snapshot);

        let mut handle = connection
            .start_incremental_snapshot(
                IncrementalSnapshotConfig::new(vec![name]).with_chunk_size(2),
                None,
            )
            .await?;
        let mut incremental = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            incremental.extend(
                handle
                    .next_events(50)
                    .await?
                    .iter()
                    .filter(|event| event.op == Operation::Read)
                    .map(|event| text(event, "n")),
            );
        }
        connection.close().await;

        for (kind, mut rows) in [("bulk", bulk), ("incremental", incremental)] {
            rows.sort();
            if rows != ["0", "1", "2", "3", "4"] {
                problems.push(format!("{table}, {kind}: read rows {rows:?}"));
            }
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
    Ok(())
}

/// Rows change while the snapshot reads: it and the stream together must end in the table.
#[tokio::test]
async fn a_snapshot_and_its_stream_end_in_the_table() -> rustcdc::Result<()> {
    let Some(mut server) =
        Server::start(&[("stock", "id INT NOT NULL PRIMARY KEY, n INT NOT NULL")]).await?
    else {
        return Ok(());
    };
    for isolation in ["OFF", "ON"] {
        server
            .run(&format!(
                "ALTER DATABASE {DATABASE} SET ALLOW_SNAPSHOT_ISOLATION {isolation}"
            ))
            .await?;
        server.run("DELETE FROM dbo.stock").await?;
        server
            .run("INSERT INTO dbo.stock VALUES (1, 0), (2, 0), (3, 0), (4, 0)")
            .await?;

        let mut connection = server.connect().await?;
        let mut snapshot = connection.start_snapshot(&["dbo.stock"]).await?;
        let mut events = snapshot.next_chunk(2).await?;
        server
            .run(
                "UPDATE dbo.stock SET n = 1 WHERE id IN (1, 3); \
                 DELETE FROM dbo.stock WHERE id = 4; INSERT INTO dbo.stock VALUES (5, 1)",
            )
            .await?;
        loop {
            let page = snapshot.next_chunk(2).await?;
            if page.is_empty() {
                break;
            }
            events.extend(page);
        }
        if isolation == "ON" {
            let read: Vec<_> = events
                .iter()
                .map(|event| (text(event, "id"), text(event, "n")))
                .collect();
            let zero = ["1", "2", "3", "4"].map(|id| (id.to_string(), "0".to_string()));
            assert_eq!(read, zero, "a snapshot is one point in time");
        }

        let start = snapshot.stream_start().expect("a stream start");
        let mut stream = connection.start_stream(Some(start.as_ref())).await?;
        connection
            .perform_handoff(snapshot.as_mut(), stream.as_mut())
            .await?;
        // A last row marks the end: how many changes precede it depends on what had been
        // harvested when the snapshot began.
        server.run("INSERT INTO dbo.stock VALUES (6, 6)").await?;
        while !events
            .iter()
            .any(|event| event.op == Operation::Insert && text(event, "id") == "6")
        {
            let more = server.changes(stream.as_mut(), 1).await?;
            assert!(!more.is_empty(), "the change after the handoff is lost");
            events.extend(more);
        }

        let mut table = BTreeMap::new();
        for event in &events {
            if event.op == Operation::Delete {
                let before = event.before.row().expect("a deleted row");
                table.remove(before["id"].to_string().trim_matches('"'));
            } else {
                table.insert(text(event, "id"), text(event, "n"));
            }
        }
        let expected = [("1", "1"), ("2", "0"), ("3", "1"), ("5", "1"), ("6", "6")]
            .map(|(id, n)| (id.to_string(), n.to_string()));
        assert_eq!(
            table,
            BTreeMap::from(expected),
            "with isolation {isolation}"
        );
        connection.close().await;
    }
    Ok(())
}

/// An `UPDATE` that moves keys onto each other is recorded as deletes and inserts of the same
/// keys. Applied in any order but the one they were made in, they leave another table behind.
/// How the server logs them depends on the indexes, so each kind has its table.
#[tokio::test]
async fn an_update_that_shifts_keys_ends_in_the_table() -> rustcdc::Result<()> {
    const TABLES: [(&str, &str); 3] = [
        ("one_key", "id INT NOT NULL PRIMARY KEY, n INT NOT NULL"),
        (
            "heap",
            "id INT NOT NULL PRIMARY KEY NONCLUSTERED, n INT NOT NULL",
        ),
        (
            "two_keys",
            "id INT NOT NULL PRIMARY KEY, n INT NOT NULL UNIQUE",
        ),
    ];
    let Some(mut server) = Server::start(&TABLES).await? else {
        return Ok(());
    };
    for (name, _) in TABLES {
        for statement in [
            format!("INSERT INTO dbo.{name} VALUES (1, 1), (2, 2), (3, 3)"),
            format!("UPDATE dbo.{name} SET id = id + 1, n = n + 1"),
            format!("INSERT INTO dbo.{name} VALUES (9, 9)"),
        ] {
            server.run(&statement).await?;
        }
    }
    let runs = TABLES.iter().flat_map(|(name, _)| {
        [(1_000, false), (1, false), (1, true), (3, true)]
            .map(|(page, restart)| (*name, page, restart))
    });
    let mut problems = Vec::new();
    for (name, page, restart) in runs {
        server.config.max_events_per_poll = page;
        server.config.table_include_list = vec![format!("dbo.{name}")];
        // Without a position a stream starts at the oldest change, so every run reads them all.
        let mut connection = server.connect().await?;
        let mut stream = connection.start_stream(None).await?;
        let mut events: Vec<Event> = Vec::new();
        while !events
            .iter()
            .any(|event| event.op == Operation::Insert && text(event, "id") == "9")
        {
            let more = server.changes(stream.as_mut(), 1).await?;
            assert!(!more.is_empty(), "the last change never arrived");
            if restart {
                let position = stream
                    .resume_offset_for(more.last().expect("a change"))
                    .expect("a position");
                drop(stream);
                stream = connection
                    .start_stream(Some(&SqlServerOffset::new(position)))
                    .await?;
            }
            events.extend(more);
        }
        let changes: Vec<String> = events
            .iter()
            .map(|event| {
                let row = event.after.as_ref().or(event.before.row()).expect("a row");
                format!("{:?} {}", event.op, row["id"])
            })
            .collect();
        let mut table = BTreeMap::new();
        for event in &events {
            if event.op == Operation::Delete {
                let before = event.before.row().expect("a deleted row");
                table.remove(before["id"].to_string().trim_matches('"'));
            } else {
                table.insert(text(event, "id"), text(event, "n"));
            }
        }
        let want = [("2", "2"), ("3", "3"), ("4", "4"), ("9", "9")]
            .map(|(id, n)| (id.to_string(), n.to_string()));
        let mut offsets: Vec<_> = events.iter().map(|event| &event.source.offset).collect();
        offsets.sort();
        offsets.dedup();
        // Every change once: three inserts, three deletes with their inserts, one insert. A lost
        // delete whose key is inserted again would not show in the table.
        if table != BTreeMap::from(want) || events.len() != 10 || offsets.len() != 10 {
            problems.push(format!(
                "{name}, page {page}, restart {restart}: {table:?} from {changes:?}"
            ));
        }
        drop(stream);
        connection.close().await;
    }
    assert!(problems.is_empty(), "{problems:#?}");
    Ok(())
}

/// The grants of the connector's page, and nothing else.
#[tokio::test]
async fn the_documented_grants_are_enough() -> rustcdc::Result<()> {
    let Some(mut server) =
        Server::start(&[("orders", "id INT NOT NULL PRIMARY KEY, note VARCHAR(MAX)")]).await?
    else {
        return Ok(());
    };
    let password = "Reader-Passw0rd!";
    server
        .run(&format!(
            "CREATE LOGIN cdc_user WITH PASSWORD = '{password}'; \
             CREATE USER cdc_user FOR LOGIN cdc_user; \
             GRANT SELECT ON cdc.change_tables TO cdc_user; \
             GRANT SELECT ON cdc.captured_columns TO cdc_user; \
             GRANT SELECT ON cdc.index_columns TO cdc_user; \
             GRANT SELECT ON dbo.orders TO cdc_user; \
             GRANT SELECT ON cdc.dbo_orders_CT TO cdc_user"
        ))
        .await?;
    server.config.user = "cdc_user".into();
    server.config.password = password.into();
    let mut connection = server.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    server
        .run("INSERT INTO dbo.orders VALUES (1, 'a'); UPDATE dbo.orders SET note = 'b'")
        .await?;
    let changes = server.changes(stream.as_mut(), 2).await?;
    let ops: Vec<_> = changes.iter().map(|event| event.op).collect();
    assert_eq!(ops, [Operation::Insert, Operation::Update]);
    drop(stream);
    connection.close().await;
    Ok(())
}

/// `FOR JSON` writes a float with 16 digits, one too few for every value to survive.
#[tokio::test]
async fn a_float_survives_the_snapshot_and_the_stream() -> rustcdc::Result<()> {
    let Some(mut server) =
        Server::start(&[("floats", "id INT NOT NULL PRIMARY KEY, f FLOAT, r REAL")]).await?
    else {
        return Ok(());
    };
    let doubles = [0.1 + 0.2, 1.0 / 3.0, 1e300, -1.7976931348623157e308, 0.0];
    let singles = [0.1f32, 1.0 / 3.0, -3.4e38, 16_777_217.0, 0.0];
    let rows: Vec<String> = doubles
        .iter()
        .zip(singles)
        .enumerate()
        .map(|(id, (double, single))| format!("({id}, {double:e}, {single:e})"))
        .collect();
    server
        .run(&format!(
            "INSERT INTO dbo.floats VALUES {}",
            rows.join(", ")
        ))
        .await?;
    let mut connection = server.connect().await?;
    let mut snapshot = connection.start_snapshot(&["dbo.floats"]).await?;
    let mut paths = vec![("snapshot", snapshot.next_chunk(100).await?)];
    drop(snapshot);
    let mut stream = connection.start_stream(None).await?;
    server
        .run("DELETE FROM dbo.floats WHERE id < 0; UPDATE dbo.floats SET id = id + 100")
        .await?;
    let moved = server.changes(stream.as_mut(), 10).await?;
    paths.push((
        "stream",
        moved
            .into_iter()
            .filter(|event| event.op == Operation::Insert && text(event, "id").len() == 3)
            .collect(),
    ));

    let mut problems = Vec::new();
    for (path, events) in paths {
        assert_eq!(events.len(), 5, "{path}");
        for event in &events {
            let n = text(event, "id").parse::<usize>().unwrap() % 100;
            let (f, r) = (text(event, "f"), text(event, "r"));
            if f.parse() != Ok(doubles[n]) || r.parse() != Ok(singles[n]) {
                problems.push(format!(
                    "{path}: {f} for {:e}, {r} for {:e}",
                    doubles[n], singles[n]
                ));
            }
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
    connection.close().await;
    Ok(())
}

/// Cleanup removed a change a running stream had not read: an error, never a gap.
#[tokio::test]
async fn a_change_removed_before_it_was_read_stops_the_stream() -> rustcdc::Result<()> {
    let Some(mut server) =
        Server::start(&[("orders", "id INT NOT NULL PRIMARY KEY, n INT NOT NULL")]).await?
    else {
        return Ok(());
    };
    let mut connection = server.connect().await?;
    let mut stream = connection.start_stream(None).await?;
    server.run("INSERT INTO dbo.orders VALUES (1, 1)").await?;
    assert_eq!(server.changes(stream.as_mut(), 1).await?.len(), 1);

    // Two changes nobody reads; cleanup keeps the second.
    server.run("INSERT INTO dbo.orders VALUES (2, 2)").await?;
    server.run("INSERT INTO dbo.orders VALUES (3, 3)").await?;
    for _ in 0..60 {
        let _ = server.run("EXEC sys.sp_cdc_scan").await;
        let harvested = server
            .run(
                "IF (SELECT COUNT(*) FROM cdc.dbo_orders_CT) < 3 \
                 THROW 50000, 'not harvested', 1",
            )
            .await;
        if harvested.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    server
        .run(
            "DECLARE @low binary(10) = (SELECT MAX(__$start_lsn) FROM cdc.dbo_orders_CT); \
             EXEC sys.sp_cdc_cleanup_change_table 'dbo_orders', @low, 5000",
        )
        .await?;

    let ended = loop {
        match stream.next_events(500).await {
            Ok(events) => assert!(
                events.iter().all(|event| event.op.is_schema_change()),
                "a change was passed over: {events:?}"
            ),
            Err(error) => break error,
        }
    };
    assert!(
        matches!(ended, rustcdc::Error::Unrecoverable(_)),
        "{ended:?}"
    );
    assert!(ended.to_string().contains("dbo_orders"), "{ended}");
    drop(stream);
    connection.close().await;
    Ok(())
}
