//! Catalog visibility and index backfill through pgwire on the production Raft path.
use anyhow::{Context, Result, ensure};
use nodus_testkit::cluster::{ClusterFixture, insert_after_routing};
use std::time::{Duration, Instant};
use tokio_postgres::{Client, error::SqlState};

fn transient_meta_error(error: &anyhow::Error) -> bool {
    let status = error
        .downcast_ref::<reqwest::Error>()
        .and_then(reqwest::Error::status);
    if !matches!(
        status,
        Some(reqwest::StatusCode::SERVICE_UNAVAILABLE | reqwest::StatusCode::INTERNAL_SERVER_ERROR)
    ) {
        return false;
    }
    let reason = error.to_string();
    reason.contains("not enough for a quorum")
        || reason.contains("has to forward request to")
        || reason.contains("meta leadership changed during backup")
        || (reason.contains("linearizable barrier") && reason.contains("did not converge"))
}

/// These operations require a linearizable read on the current meta leader.
async fn post_to_meta_leader(cluster: &ClusterFixture, path: &str) -> Result<serde_json::Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for idx in 0..cluster.nodes.len() {
            match cluster.admin_post(idx, path).await {
                Err(error) if Instant::now() < deadline && transient_meta_error(&error) => {}
                result => return result,
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn init_first_shard(cluster: &ClusterFixture, table: &str) -> Result<()> {
    let details = cluster
        .admin_get(0, &format!("/api/v1/catalog/table?name={table}"))
        .await?;
    let id = details["id"]
        .as_str()
        .context("table missing from catalog")?;
    let path = format!("/api/v1/shards/{id}");
    let init = post_to_meta_leader(cluster, &format!("{path}/init")).await?;
    ensure!(
        init["operation"].is_string(),
        "shard init was not journaled: {init}"
    );
    // Both 200 and 202 carry a journaled operation. Its destination may still
    // be electing its first leader, so wait for the authoritative publication.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.admin_get(0, &path).await?["shards"]
            .as_array()
            .is_some_and(|s| !s.is_empty())
        {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "journaled shard init did not publish: {init}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn ids(client: &Client, sql: &str) -> Result<Vec<i32>> {
    Ok(client
        .query(sql, &[])
        .await
        .with_context(|| sql.to_owned())?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

async fn index_exists(client: &Client, index: &str) -> Result<bool> {
    let sql = format!("SELECT indexname FROM pg_catalog.pg_indexes WHERE indexname = '{index}'");
    Ok(client
        .simple_query(&sql)
        .await?
        .iter()
        .any(|row| matches!(row, tokio_postgres::SimpleQueryMessage::Row(_))))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactional_catalog_visibility_savepoints_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let certs = nodus_testkit::write_test_certs(dir.path());
    let mut cluster = ClusterFixture::start_cluster_mtls(1, &certs, |_| {}).await?;
    let writer = cluster.pg_client(0).await?;
    writer.batch_execute("BEGIN").await?;
    let error = writer
        .batch_execute("CREATE TABLE early (id INT)")
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
    writer.batch_execute("ROLLBACK").await?;
    cluster.upgrade_to("transactional-ddl-v6").await?;

    let reader = cluster.pg_client(0).await?;
    writer.batch_execute("BEGIN; CREATE TABLE rolled_back (id INT PRIMARY KEY); INSERT INTO rolled_back VALUES (1)").await?;
    assert_eq!(ids(&writer, "SELECT id FROM rolled_back").await?, [1]);
    assert!(
        reader
            .query("SELECT id FROM rolled_back", &[])
            .await
            .is_err()
    );
    writer.batch_execute("ROLLBACK").await?;
    assert!(
        reader
            .query("SELECT id FROM rolled_back", &[])
            .await
            .is_err()
    );

    writer.batch_execute("BEGIN; CREATE TABLE durable (id INT PRIMARY KEY, note TEXT); INSERT INTO durable VALUES (1,'keep'),(2,'find'); SAVEPOINT s; CREATE INDEX undone ON durable(note)").await?;
    assert!(index_exists(&writer, "undone").await?);
    writer
        .batch_execute("ROLLBACK TO SAVEPOINT s; COMMIT")
        .await?;
    assert!(!index_exists(&reader, "undone").await?);
    assert_eq!(
        ids(&reader, "SELECT id FROM durable WHERE note='find'").await?,
        [2]
    );

    writer.batch_execute("BEGIN; DROP TABLE durable").await?;
    assert_eq!(
        ids(&reader, "SELECT id FROM durable ORDER BY id").await?,
        [1, 2]
    );
    writer.batch_execute("ROLLBACK").await?;
    writer
        .batch_execute("BEGIN; CREATE INDEX kept ON durable(note)")
        .await?;
    assert!(!index_exists(&reader, "kept").await?);
    writer.batch_execute("COMMIT").await?;
    assert!(index_exists(&reader, "kept").await?);
    assert_eq!(
        ids(&reader, "SELECT id FROM durable WHERE note='find'").await?,
        [2]
    );

    // Catalog bytes exceed one normal Raft batch. Replace and restore the
    // image at a savepoint before verifying it through a persistent reopen.
    let comment = "x".repeat(1_100_000);
    writer.batch_execute(&format!("BEGIN; COMMENT ON TABLE durable IS '{comment}'; SAVEPOINT large; COMMENT ON TABLE durable IS 'discard'; ROLLBACK TO large; COMMIT")).await?;
    writer.batch_execute("BEGIN; SAVEPOINT empty_catalog; CREATE INDEX discarded_first ON durable(id); ROLLBACK TO empty_catalog; COMMIT").await?;
    drop(reader);
    drop(writer);
    cluster.restart(0).await?;
    ensure!(
        cluster.wait_ready(0, Duration::from_secs(30)).await,
        "restarted seed did not become ready"
    );
    let reader = cluster.pg_client(0).await?;
    assert!(
        reader
            .query("SELECT id FROM rolled_back", &[])
            .await
            .is_err()
    );
    let restored = reader
        .query_one(
            "SELECT obj_description('durable'::regclass, 'pg_class')",
            &[],
        )
        .await?;
    let restored_comment: String = restored.get(0);
    assert_eq!(restored_comment.len(), comment.len());
    assert!(restored_comment == comment);
    assert!(!index_exists(&reader, "discarded_first").await?);
    assert!(!index_exists(&reader, "undone").await?);
    assert!(index_exists(&reader, "kept").await?);
    assert_eq!(
        ids(&reader, "SELECT id FROM durable WHERE note='find'").await?,
        [2]
    );
    assert_eq!(
        ids(&reader, "SELECT id FROM durable ORDER BY id").await?,
        [1, 2]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial]
async fn sharded_catalog_and_index_publish_with_their_row_changes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let certs = nodus_testkit::write_test_certs(dir.path());
    let cluster = ClusterFixture::start_cluster_mtls(3, &certs, |config| {
        config.cluster.raft_heartbeat_ms = 500;
        config.cluster.raft_election_timeout_min_ms = 5000;
        config.cluster.raft_election_timeout_max_ms = 8000;
    })
    .await?;
    cluster.upgrade_to("transactional-ddl-v6").await?;
    let writer = cluster.pg_client(0).await?;
    let reader = cluster.pg_client(0).await?;
    writer
        .batch_execute("CREATE TABLE sharded (id INT PRIMARY KEY, note TEXT)")
        .await?;
    init_first_shard(&cluster, "sharded").await?;
    insert_after_routing(&writer, "INSERT INTO sharded VALUES (1,'a'),(2,'b')").await?;
    for (index, finish) in [("aborted_idx", "ROLLBACK"), ("durable_idx", "COMMIT")] {
        writer
            .batch_execute(&format!(
                "BEGIN; CREATE INDEX {index} ON sharded(note); INSERT INTO sharded VALUES (3,'b')"
            ))
            .await?;
        assert!(!index_exists(&reader, index).await?);
        assert_eq!(
            ids(&reader, "SELECT id FROM sharded WHERE note='b' ORDER BY id").await?,
            [2]
        );
        writer.batch_execute(finish).await?;
        assert_eq!(index_exists(&reader, index).await?, finish == "COMMIT");
    }
    assert_eq!(
        ids(&reader, "SELECT id FROM sharded WHERE note='b' ORDER BY id").await?,
        [2, 3]
    );
    assert_eq!(
        ids(&reader, "SELECT id FROM sharded ORDER BY id").await?,
        [1, 2, 3]
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if cluster
            .nodes
            .iter()
            .all(|node| node.local_index_entry_count("sharded", "durable_idx").ok() == Some(3))
        {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "index rows did not reach all three replicas"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial]
async fn journaled_snapshot_restores_one_side_of_a_distributed_ddl_commit() -> Result<()> {
    let cert_dir = tempfile::tempdir()?;
    let certs = nodus_testkit::write_test_certs(cert_dir.path());
    let repo = tempfile::tempdir()?;
    let uri = format!("file://{}", repo.path().display());
    let configure = |config: &mut nodus_config::NodusConfig| {
        config.cluster.raft_heartbeat_ms = 500;
        config.cluster.raft_election_timeout_min_ms = 5000;
        config.cluster.raft_election_timeout_max_ms = 8000;
    };
    let source = ClusterFixture::start_cluster_mtls(3, &certs, {
        let uri = uri.clone();
        move |config| {
            configure(config);
            config.backup.repository_uri = uri.clone();
        }
    })
    .await?;
    source.upgrade_to("transactional-ddl-v6").await?;
    let writer = source.pg_client(0).await?;
    writer
        .batch_execute("CREATE TABLE captured (id INT PRIMARY KEY, note TEXT)")
        .await?;
    init_first_shard(&source, "captured").await?;
    insert_after_routing(&writer, "INSERT INTO captured VALUES (1,'match')").await?;
    writer.batch_execute("BEGIN; CREATE INDEX captured_idx ON captured(note); INSERT INTO captured VALUES (2,'match')").await?;
    let full = post_to_meta_leader(&source, "/api/v1/backups").await?;
    let full_id = full["backup_id"]
        .as_str()
        .context("pending DDL full backup")?;
    let delta_path = format!("/api/v1/backups?parent_backup_id={full_id}");
    let (racing, commit) = tokio::join!(
        post_to_meta_leader(&source, &delta_path),
        writer.batch_execute("COMMIT")
    );
    commit?;
    let racing = racing?;
    let racing_id = racing["backup_id"].as_str().context("racing incremental")?;
    let completed = post_to_meta_leader(
        &source,
        &format!("/api/v1/backups?parent_backup_id={racing_id}"),
    )
    .await?;
    let completed_id = completed["backup_id"]
        .as_str()
        .context("committed incremental")?;

    for (id, expected) in [
        (full_id, Some(false)),
        (racing_id, None),
        (completed_id, Some(true)),
    ] {
        let mut dst = ClusterFixture::start_cluster_mtls(1, &certs, {
            let uri = uri.clone();
            move |config| config.backup.repository_uri = uri.clone()
        })
        .await?;
        let restored = dst
            .admin_post(0, &format!("/api/v1/backups/{id}/restore"))
            .await?;
        ensure!(restored["error"].is_null(), "restore {id}: {restored}");
        dst.restart(0).await?;
        ensure!(
            dst.wait_ready(0, Duration::from_secs(30)).await,
            "restored node not ready"
        );
        let client = dst.pg_client(0).await?;
        let has_index = index_exists(&client, "captured_idx").await?;
        if let Some(expected) = expected {
            assert_eq!(has_index, expected);
        }
        let expected_rows = if has_index { vec![1, 2] } else { vec![1] };
        assert_eq!(
            ids(&client, "SELECT id FROM captured ORDER BY id").await?,
            expected_rows
        );
        assert_eq!(
            ids(
                &client,
                "SELECT id FROM captured WHERE note='match' ORDER BY id"
            )
            .await?,
            expected_rows
        );
        if has_index {
            assert_eq!(
                dst.nodes[0].local_index_entry_count("captured", "captured_idx")?,
                2
            );
        }
        drop(client);
        dst.stop(0).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial]
async fn placement_upgrade_rebalances_a_live_cluster_and_preserves_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let certs = nodus_testkit::write_test_certs(dir.path());
    let mut cluster = ClusterFixture::start_cluster_mtls(3, &certs, |_| {}).await?;
    cluster.upgrade_to("placement-cas-v7").await?;
    let writer = cluster.pg_client(0).await?;
    writer
        .batch_execute("CREATE TABLE placed (id INT PRIMARY KEY)")
        .await?;
    init_first_shard(&cluster, "placed").await?;
    insert_after_routing(&writer, "INSERT INTO placed VALUES (1), (2)").await?;
    let info = cluster
        .admin_get(0, "/api/v1/catalog/table?name=placed")
        .await?;
    let id = info["id"].as_str().context("missing table")?;
    // Force the placement request to find a leader other than the seed.
    // Wait for election before restarting the seed so it cannot retain its term.
    drop(writer);
    cluster.stop(0).await?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if cluster.admin_get(1, "/api/v1/upgrade").await?["phase"].is_string()
            || cluster.admin_get(2, "/api/v1/upgrade").await?["phase"].is_string()
        {
            break;
        }
        ensure!(Instant::now() < deadline, "no replacement meta leader");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    cluster.restart(0).await?;
    ensure!(
        cluster.wait_ready(0, Duration::from_secs(60)).await,
        "seed failed to rejoin"
    );
    ensure!(
        cluster.wait_nodes_live(3, Duration::from_secs(60)).await,
        "cluster did not recover"
    );
    let path = format!("/api/v1/shards/{id}");
    let map = cluster.admin_get(0, &path).await?;
    let source = map["shards"][0]["id"]
        .as_str()
        .context("missing placement")?;
    let split = cluster
        .post_to_meta_leader(&format!("{path}/split?shard={source}&key={id}:2"))
        .await?;
    cluster
        .wait_for_shards(id, &split, &["left", "right"], Duration::from_secs(60))
        .await?;
    let response = cluster.rebalance_after_split(id, "2,1").await?;
    let writer = cluster.pg_client(0).await?;
    ensure!(
        response["assignments"]
            .as_array()
            .is_some_and(|assignments| assignments.len() == 2
                && ["1", "2"]
                    .iter()
                    .all(|node| assignments.iter().any(|a| a["node"] == *node))),
        "unexpected rebalance {response}"
    );
    assert_eq!(
        ids(&writer, "SELECT id FROM placed ORDER BY id").await?,
        [1, 2]
    );
    Ok(())
}
