//! A journaled backup taken on a real three-node mTLS cluster covers every
//! shard exactly once (per-shard objects + manifest coverage), and restores
//! into a fresh cluster.

use nodus_testkit::cluster::{ADMIN_TOKEN, ClusterFixture, insert_after_routing};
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

// A journaled request can return 202 before the election and routing change.
async fn wait_for_routing(cluster: &ClusterFixture, table: &str, body: &Value, expected: &[&str]) {
    assert!(
        body["operation"].is_string(),
        "operation was not journaled: {body}"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let map = cluster
            .admin_get(0, &format!("/api/v1/shards/{table}"))
            .await
            .unwrap();
        if map["shards"].as_array().is_some_and(|shards| {
            shards.len() == expected.len()
                && expected
                    .iter()
                    .all(|id| shards.iter().any(|s| s["id"].as_str() == Some(*id)))
        }) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "routing {body} did not publish: {map}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }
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
    let source = body["shard_id"].as_str().expect("journaled initial shard");
    wait_for_routing(&cluster, &table, &body, &[source]).await;
    insert_after_routing(&seed, "INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c')")
        .await
        .unwrap();

    // Split so the table has two shards, then write on both sides.
    let body = post(
        &cluster,
        0,
        &format!("/api/v1/shards/{table}/split?shard={source}&key={table}:2"),
    )
    .await;
    let left = body["left"].as_str().expect("journaled left shard");
    let right = body["right"].as_str().expect("journaled right shard");
    assert_ne!(left, right);
    wait_for_routing(&cluster, &table, &body, &[left, right]).await;
    insert_after_routing(&seed, "INSERT INTO t VALUES (10,'x'),(20,'y')")
        .await
        .unwrap();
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
