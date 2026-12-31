//! Concurrent writers to one row: a lost write-write race must surface as a
//! retryable `40001` error, never as an acknowledged-but-dropped write, and the
//! loser must not leave intents behind that strand the row for later writers.

use nodus_testkit::TestServer;
use std::time::Duration;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, NoTls};

async fn connect(addr: &std::net::SocketAddr) -> Client {
    let conn_str = format!(
        "host={} port={} user=nodus password=nodus dbname=default",
        addr.ip(),
        addr.port()
    );
    for _ in 0..30 {
        if let Ok((client, connection)) = tokio_postgres::connect(&conn_str, NoTls).await {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            return client;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("could not connect to pgwire");
}

async fn value(client: &Client) -> Option<i32> {
    client
        .query_opt("SELECT v FROM cc WHERE id = 1", &[])
        .await
        .unwrap_or_else(|e| panic!("read failed: {e:?}"))
        .map(|row| row.get(0))
}

async fn assert_serialization_failure(client: &Client, sql: &str) {
    let err = client
        .simple_query(sql)
        .await
        .expect_err(&format!("`{sql}` must lose the write-write race"));
    assert_eq!(
        err.as_db_error().map(|e| e.code()),
        Some(&SqlState::T_R_SERIALIZATION_FAILURE),
        "`{sql}`: {err:?}"
    );
}

async fn setup() -> (TestServer, Client, Client) {
    let server = TestServer::start().await.expect("server starts");
    let a = connect(&server.pgwire_addr).await;
    let b = connect(&server.pgwire_addr).await;
    a.batch_execute("CREATE TABLE cc (id INT PRIMARY KEY, v INT)")
        .await
        .unwrap();
    a.batch_execute("INSERT INTO cc VALUES (1, 10)")
        .await
        .unwrap();
    (server, a, b)
}

#[tokio::test(flavor = "multi_thread")]
async fn write_to_a_row_with_a_pending_intent_is_rejected_not_lost() {
    let (_server, a, b) = setup().await;
    a.batch_execute("BEGIN; UPDATE cc SET v = 100 WHERE id = 1")
        .await
        .unwrap();

    assert_serialization_failure(&b, "UPDATE cc SET v = v + 1 WHERE id = 1").await;
    assert_serialization_failure(&b, "DELETE FROM cc WHERE id = 1").await;
    b.batch_execute("BEGIN").await.unwrap();
    assert_serialization_failure(&b, "UPDATE cc SET v = 7 WHERE id = 1").await;
    b.batch_execute("ROLLBACK").await.unwrap();

    a.batch_execute("COMMIT").await.unwrap();
    assert_eq!(
        value(&b).await,
        Some(100),
        "the intent holder's commit wins"
    );

    b.batch_execute("UPDATE cc SET v = 42 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(value(&a).await, Some(42), "the row stays writable");
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_conflict_releases_the_losers_intents() {
    let (_server, a, b) = setup().await;
    a.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT v FROM cc")
        .await
        .unwrap();
    b.batch_execute("UPDATE cc SET v = 5 WHERE id = 1")
        .await
        .unwrap();
    a.batch_execute("UPDATE cc SET v = 6 WHERE id = 1")
        .await
        .unwrap();
    assert_serialization_failure(&a, "COMMIT").await;
    assert_eq!(value(&b).await, Some(5), "the first committer wins");

    // Before the fix the loser's orphaned intent silently swallowed these.
    b.batch_execute("UPDATE cc SET v = 7 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(value(&a).await, Some(7));
    b.batch_execute("DELETE FROM cc WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(value(&a).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn statement_snapshots_advance_without_losing_own_writes() {
    let (_server, a, b) = setup().await;
    a.batch_execute("BEGIN; INSERT INTO cc VALUES (2, 20)")
        .await
        .unwrap();
    let clock_sql = "SELECT transaction_timestamp()::text";
    let started: String = a.query_one(clock_sql, &[]).await.unwrap().get(0);
    assert_eq!(value(&a).await, Some(10));
    b.batch_execute("UPDATE cc SET v = 11 WHERE id = 1; INSERT INTO cc VALUES (3, 30)")
        .await
        .unwrap();
    assert_eq!(value(&a).await, Some(11));
    let after: String = a.query_one(clock_sql, &[]).await.unwrap().get(0);
    assert_eq!(after, started);
    let count: i64 = a
        .query_one("SELECT count(*) FROM cc", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 3);
    a.batch_execute("UPDATE cc SET v = v + 1 WHERE id = 1; COMMIT")
        .await
        .unwrap();
    assert_eq!(value(&b).await, Some(12));

    a.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap();
    b.batch_execute("UPDATE cc SET v = 13 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(value(&a).await, Some(13));
    b.batch_execute("UPDATE cc SET v = 14 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(value(&a).await, Some(13));
    a.batch_execute("COMMIT").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn streamed_scans_use_statement_snapshots_and_fix_isolation() {
    let (_server, a, b) = setup().await;
    a.batch_execute("BEGIN").await.unwrap();
    let scan = "SELECT v FROM cc";
    assert_eq!(a.query(scan, &[]).await.unwrap().len(), 1);
    b.batch_execute("INSERT INTO cc VALUES (2, 20)")
        .await
        .unwrap();
    assert_eq!(a.query(scan, &[]).await.unwrap().len(), 2);
    let error = a
        .batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .unwrap_err();
    assert_eq!(error.code().map(|code| code.code()), Some("25001"));
    a.batch_execute("ROLLBACK").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_isolation_and_locks_report_feature_not_supported() {
    let (server, a, _) = setup().await;
    let statements = [
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET default_transaction_isolation = 'serializable'",
        "ALTER ROLE nodus SET default_transaction_isolation = 'serializable'",
        "SELECT set_config('transaction_isolation', 'serializable', false)",
        "BEGIN; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "BEGIN; LOCK TABLE cc IN ACCESS EXCLUSIVE MODE",
        "BEGIN; LOCK TABLE cc IN SHARE MODE NOWAIT",
        "SELECT 1; LOCK TABLE cc IN SHARE MODE NOWAIT",
    ];
    for sql in statements {
        let err = a.batch_execute(sql).await.expect_err(sql);
        assert_eq!(
            err.code(),
            Some(&SqlState::FEATURE_NOT_SUPPORTED),
            "{sql}: {err}"
        );
        a.batch_execute("ROLLBACK").await.unwrap();
    }

    let mut config = tokio_postgres::Config::new();
    config
        .host(server.pgwire_addr.ip().to_string())
        .port(server.pgwire_addr.port())
        .user("nodus")
        .password("nodus")
        .dbname("default")
        .options("-c default_transaction_isolation=serializable");
    let err = config
        .connect(NoTls)
        .await
        .err()
        .expect("unsupported startup default");
    assert_eq!(err.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
    config.options(r"-c default_transaction_isolation=repeatable\ read");
    let (b, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(connection);
    let row = b
        .query_one("SHOW transaction_isolation", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "repeatable read");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_reads_and_unique_writes_do_not_deadlock() {
    let (_server, a, b) = setup().await;
    let mut clients = vec![a, b];
    for _ in 2..8 {
        clients.push(connect(&_server.pgwire_addr).await);
    }
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(9));
    let mut tasks = Vec::new();
    for (worker, client) in clients.into_iter().enumerate() {
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for i in (worker..40).step_by(8) {
                if i % 5 == 0 {
                    let id = (worker * 100 + i) as i32 + 10;
                    client
                        .execute("INSERT INTO cc VALUES ($1, $1)", &[&id])
                        .await
                        .unwrap();
                } else {
                    client
                        .query_one("SELECT v FROM cc WHERE id = $1", &[&1i32])
                        .await
                        .unwrap();
                }
            }
        }));
    }
    barrier.wait().await;
    tokio::time::timeout(
        Duration::from_secs(20),
        futures_util::future::join_all(tasks),
    )
    .await
    .expect("mixed reads and writes deadlocked")
    .into_iter()
    .collect::<Result<Vec<_>, _>>()
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_deferred_constraint_checks_do_not_deadlock() {
    let (_server, a, b) = setup().await;
    a.batch_execute(
        "CREATE TABLE dc (id INT PRIMARY KEY, u INT UNIQUE DEFERRABLE INITIALLY DEFERRED)",
    )
    .await
    .unwrap();
    let mut clients = vec![std::sync::Arc::new(a), std::sync::Arc::new(b)];
    for _ in 2..8 {
        clients.push(std::sync::Arc::new(connect(&_server.pgwire_addr).await));
    }
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(9));

    for round in 0..2 {
        let mut tasks = Vec::new();
        for (worker, client) in clients.iter().cloned().enumerate() {
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                for i in (worker..16).step_by(8) {
                    let id = (round * 1_000 + worker * 100 + i) as i32 + 10;
                    if round == 1 {
                        client.batch_execute("BEGIN").await.unwrap();
                    }
                    client
                        .execute("INSERT INTO dc VALUES ($1, $1)", &[&id])
                        .await
                        .unwrap();
                    if round == 1 {
                        client.batch_execute("COMMIT").await.unwrap();
                    }
                }
            }));
        }
        barrier.wait().await;
        tokio::time::timeout(
            Duration::from_secs(20),
            futures_util::future::join_all(tasks),
        )
        .await
        .expect("deferred constraint checks deadlocked")
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn constraint_claims_cover_unique_and_foreign_key_races() {
    for v6 in [false, true] {
        let server = if v6 {
            TestServer::start_with_transactional_ddl().await.unwrap()
        } else {
            TestServer::start().await.unwrap()
        };
        let a = connect(&server.pgwire_addr).await;
        let b = connect(&server.pgwire_addr).await;
        for sql in [
            "CREATE TABLE uq (id INT PRIMARY KEY, code INT UNIQUE)",
            "CREATE TABLE parent (id INT PRIMARY KEY)",
            "CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))",
            "INSERT INTO parent VALUES (9),(10)",
            "BEGIN; INSERT INTO uq VALUES (1,23)",
        ] {
            a.batch_execute(sql).await.unwrap();
        }
        assert_serialization_failure(&b, "INSERT INTO uq VALUES (2,23)").await;
        a.batch_execute("COMMIT").await.unwrap();
        b.batch_execute("INSERT INTO uq VALUES (3,NULL),(4,NULL)")
            .await
            .unwrap();
        a.batch_execute("BEGIN; INSERT INTO child VALUES (1,9)")
            .await
            .unwrap();
        assert_serialization_failure(&b, "DELETE FROM parent WHERE id=9").await;
        assert_serialization_failure(&b, "TRUNCATE parent CASCADE").await;
        a.batch_execute("COMMIT").await.unwrap();
        b.batch_execute("BEGIN; DELETE FROM parent WHERE id=10")
            .await
            .unwrap();
        assert_serialization_failure(&a, "INSERT INTO child VALUES (2,10)").await;
        b.batch_execute("ROLLBACK").await.unwrap();
        a.batch_execute("INSERT INTO child VALUES (2,10)")
            .await
            .unwrap();
        // An older snapshot sees no row but the newer committed claim must
        // still reject it after the first transaction has released its intent.
        a.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT * FROM uq")
            .await
            .unwrap();
        b.batch_execute("INSERT INTO uq VALUES(5,42)")
            .await
            .unwrap();
        a.batch_execute("INSERT INTO uq VALUES(6,42)")
            .await
            .unwrap();
        assert_serialization_failure(&a, "COMMIT").await;
        for sql in [
            "SELECT count(*) FROM uq WHERE code=23",
            "SELECT count(*) FROM uq WHERE code=42",
        ] {
            assert_eq!(b.query_one(sql, &[]).await.unwrap().get::<_, i64>(0), 1);
        }
        assert_eq!(
            b.query_one(
                "SELECT count(*) FROM child JOIN parent ON pid=parent.id",
                &[]
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            2
        );
        drop((a, b));
        server.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn oversize_proposal_leaves_the_row_and_session_reusable() {
    let server = TestServer::start().await.unwrap();
    let c = connect(&server.pgwire_addr).await;
    c.batch_execute("CREATE TABLE big_row (id INT PRIMARY KEY, data TEXT)")
        .await
        .unwrap();
    let large = "a".repeat(768 * 1024);
    let insert = "INSERT INTO big_row VALUES (1, $1)";
    let error = c.execute(insert, &[&large]).await.unwrap_err();
    assert!(
        error.as_db_error().unwrap().message().contains("2 MiB"),
        "{error:?}"
    );
    c.execute(insert, &[&"small"]).await.unwrap();
    let row = c.query_one("SELECT data FROM big_row", &[]).await.unwrap();
    assert_eq!(row.get::<_, String>(0), "small");
    server.shutdown().await;
}
