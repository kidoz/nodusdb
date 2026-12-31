//! SQL recovery on a fresh persistent cluster without any upgrade operation.
use anyhow::Result;
use nodus_testkit::cluster::ClusterFixture;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_integrity_is_automatic_on_a_fresh_cluster() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let certs = nodus_testkit::write_test_certs(dir.path());
    let mut cluster = ClusterFixture::start_cluster_mtls(1, &certs, |_| {}).await?;
    let client = cluster.pg_client(0).await?;
    client
        .batch_execute("CREATE TABLE verified (id INT PRIMARY KEY)")
        .await?;
    client.batch_execute("BEGIN; INSERT INTO verified VALUES (1); INSERT INTO verified VALUES (3); COMMIT; BEGIN; INSERT INTO verified VALUES (2); ROLLBACK").await?;
    drop(client);
    cluster.restart(0).await?;
    assert!(cluster.wait_ready(0, Duration::from_secs(30)).await);
    let state = cluster.admin_get(0, "/api/v1/upgrade").await?;
    assert_eq!(state["cluster_version"], 1);
    let client = cluster.pg_client(0).await?;
    let rows = client
        .query("SELECT id FROM verified ORDER BY id", &[])
        .await?;
    assert_eq!(
        rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(),
        [1, 3]
    );
    client
        .batch_execute("INSERT INTO verified VALUES (4)")
        .await?;
    Ok(())
}
