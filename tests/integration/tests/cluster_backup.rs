//! A journaled backup taken on a real three-node mTLS cluster covers every
//! shard exactly once (per-shard objects + manifest coverage), and restores
//! into a fresh cluster.

use nodus_testkit::cluster::{ADMIN_TOKEN, ClusterFixture};
use serde_json::Value;
use tokio_postgres::NoTls;

async fn connect(addr: std::net::SocketAddr) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} user=nodus password=nodus dbname=default",
            addr.ip(),
            addr.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn post(cluster: &ClusterFixture, idx: usize, path: &str) -> Value {
    cluster.admin_post(idx, path).await.unwrap()
}

async fn rows_on(client: &tokio_postgres::Client, expect: usize) -> Vec<i32> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let rows: Option<Vec<i32>> = match client.query("SELECT id FROM t ORDER BY id", &[]).await {
            Ok(rows) => Some(rows.iter().map(|r| r.get(0)).collect()),
            Err(_) => None,
        };
        if let Some(rows) = rows
            && rows.len() == expect
        {
            return rows;
        }
        assert!(std::time::Instant::now() < deadline, "rows never visible");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial]
async fn cluster_backup_covers_every_shard_exactly_once() {
    backup_round_trip(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial]
async fn tracked_cluster_backup_restores_rows_indexes_and_new_transaction_writes() {
    backup_round_trip(true).await;
}

async fn backup_round_trip(tracked: bool) {
    let dir = tempfile::tempdir().unwrap();
    let certs = nodus_testkit::write_test_certs(dir.path());
    let repo = tempfile::tempdir().unwrap();
    let repo_uri = format!("file://{}", repo.path().to_string_lossy());
    let cluster = ClusterFixture::start_cluster_mtls(3, &certs, {
        let repo_uri = repo_uri.clone();
        move |config| {
            config.backup.repository_uri = repo_uri.clone();
            config.cluster.raft_heartbeat_ms = 200;
            config.cluster.raft_election_timeout_min_ms = 2000;
            config.cluster.raft_election_timeout_max_ms = 4000;
        }
    })
    .await
    .unwrap();

    cluster.upgrade_to("migration-v3").await.unwrap();
    if tracked {
        cluster
            .upgrade_to("transaction-authority-v5")
            .await
            .unwrap();
    }

    let seed = connect(cluster.nodes[0].pgwire_addr()).await;
    seed.batch_execute("CREATE TABLE t (id INT PRIMARY KEY, note TEXT)")
        .await
        .unwrap();
    let table: Value = reqwest::Client::new()
        .get(format!(
            "http://{}/api/v1/catalog/table?name=t",
            cluster.nodes[0].http_addr()
        ))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let table = table["id"].as_str().unwrap().to_string();
    let body = post(&cluster, 0, &format!("/api/v1/shards/{table}/init")).await;
    assert!(body["error"].is_null(), "init: {body}");
    seed.batch_execute("INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c')")
        .await
        .unwrap();

    // Split so the table has two shards, then write on both sides.
    let map: Value = reqwest::Client::new()
        .get(format!(
            "http://{}/api/v1/shards/{table}",
            cluster.nodes[0].http_addr()
        ))
        .bearer_auth(ADMIN_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let source = map["shards"][0]["id"].as_str().unwrap().to_string();
    let body = post(
        &cluster,
        0,
        &format!("/api/v1/shards/{table}/split?shard={source}&key={table}:2"),
    )
    .await;
    // Group elections can outlast the synchronous part of an accepted
    // request. Wait for the journal's routing publication before issuing SQL.
    assert!(
        body["operation"].is_string(),
        "split was not journaled: {body}"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
    loop {
        let map = cluster
            .admin_get(0, &format!("/api/v1/shards/{table}"))
            .await
            .unwrap();
        if map["shards"].as_array().is_some_and(|shards| {
            shards.len() == 2
                && [&body["left"], &body["right"]]
                    .iter()
                    .all(|id| shards.iter().any(|s| &s["id"] == *id))
        }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "split {body} did not publish: {map}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }
    // Routing publication precedes release of the destination fences. A
    // serialization failure aborts the insert, so retry it as a fresh
    // transaction until the migrated shards can accept writes.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
    loop {
        match seed
            .batch_execute("INSERT INTO t VALUES (10,'x'),(20,'y')")
            .await
        {
            Ok(()) => break,
            Err(error)
                if error.code()
                    == Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE)
                    && std::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            }
            Err(error) => panic!("post-split insert failed: {error:?}"),
        }
    }
    let ids = rows_on(&seed, 5).await;
    assert_eq!(ids, [1, 2, 3, 10, 20]);

    seed.batch_execute("CREATE INDEX t_note_idx ON t (note)")
        .await
        .unwrap();
    for (index, node) in cluster.nodes.iter().enumerate() {
        let client = connect(node.pgwire_addr()).await;
        let mut indexed = false;
        for _ in 0..75 {
            if let Ok(rows) = client.query("SELECT id FROM t WHERE note = 'b'", &[]).await
                && rows.len() == 1
                && rows[0].get::<_, i32>(0) == 2
            {
                indexed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        assert!(indexed, "node {} missing post-split index row", index + 1);
    }

    // The journaled backup on the meta leader covers every shard exactly once.
    let body = post(&cluster, 0, "/api/v1/backups").await;
    assert_eq!(body["status"], "Completed", "backup: {body}");
    let backup_id = body["backup_id"].as_str().unwrap().to_string();
    let manifest: Value = serde_json::from_slice(
        &std::fs::read(repo.path().join(&backup_id).join("manifest.json")).unwrap(),
    )
    .unwrap();
    let coverage = manifest["shard_coverage"].as_array().unwrap();
    assert_eq!(
        coverage.len(),
        2,
        "every shard covered exactly once: {manifest}"
    );
    let total: u64 = coverage.iter().map(|c| c["rows"].as_u64().unwrap()).sum();
    assert_eq!(total, 5, "row counts add up to the full table");
    for entry in coverage {
        let object = entry["object"].as_str().unwrap();
        assert!(
            repo.path()
                .join(&backup_id)
                .join("data")
                .join(object)
                .exists(),
            "covered object {object} exists"
        );
    }

    // Restore into a fresh cluster replicates to every member.
    let mut restored = ClusterFixture::start_cluster_mtls(3, &certs, {
        let repo_uri = repo_uri.clone();
        move |config| {
            config.backup.repository_uri = repo_uri.clone();
            config.cluster.raft_heartbeat_ms = 200;
            config.cluster.raft_election_timeout_min_ms = 2000;
            config.cluster.raft_election_timeout_max_ms = 4000;
        }
    })
    .await
    .unwrap();
    let response = restored
        .admin_post(1, &format!("/api/v1/backups/{backup_id}/restore"))
        .await
        .unwrap();
    assert!(response["error"].is_null(), "restore: {response}");
    for node in &restored.nodes {
        let client = connect(node.pgwire_addr()).await;
        assert_eq!(rows_on(&client, 5).await, [1, 2, 3, 10, 20]);
        assert_eq!(
            client
                .query_one("SELECT id FROM t WHERE note = 'b'", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            2
        );
    }
    if tracked {
        restored
            .upgrade_to("transaction-authority-v5")
            .await
            .unwrap();
        let client = connect(restored.nodes[1].pgwire_addr()).await;
        client
            .batch_execute("INSERT INTO t VALUES (30,'restored-write')")
            .await
            .unwrap();
        for node in &restored.nodes {
            let client = connect(node.pgwire_addr()).await;
            assert_eq!(rows_on(&client, 6).await, [1, 2, 3, 10, 20, 30]);
            assert_eq!(
                client
                    .query_one("SELECT id FROM t WHERE note='restored-write'", &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
                30
            );
        }
        drop(client);
        restored.restart(1).await.unwrap();
        let client = connect(restored.nodes[1].pgwire_addr()).await;
        assert_eq!(rows_on(&client, 6).await, [1, 2, 3, 10, 20, 30]);
        assert_eq!(
            client
                .query_one("SELECT id FROM t WHERE note='restored-write'", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            30
        );
    }
}
