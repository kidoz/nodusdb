//! Multi-node cluster tests over the in-process [`ClusterFixture`]: real servers,
//! real Raft over loopback, real join protocol. These validate the harness and
//! the genuinely-distributed properties — formation, replication, and quorum
//! fault-tolerance.

use nodus_testkit::cluster::ClusterFixture;
use serial_test::serial;
use std::time::Duration;

/// Installs a pre-existing shard fixture through the internal Raft protocol.
/// Public shard mutations are intentionally disabled until migration is safe.
/// Call only on a fresh fixture, before inserting any SQL rows; this is not a
/// test of online initialization and must never become a server bypass option.
async fn seed_shard_fixture(cluster: &ClusterFixture, table: &str) {
    let http = reqwest::Client::new();
    let url = format!(
        "http://{}/raft/shard-meta/write",
        cluster.nodes[0].http_addr()
    );
    let shard = serde_json::json!({
        "id": table,
        "name": "fixture-shard",
        "version": 1,
        "created_at": "2026-09-12T00:00:00Z",
        "updated_at": "2026-09-12T00:00:00Z",
        "state": "Public",
        "table_id": table,
        "start_key": [],
        "end_key": []
    });
    // No clients write to these tables during setup. The periodic production
    // reconciler creates replicas from the replicated placement below.
    for command in [
        serde_json::json!({"UpdateShardMap": {"table_id": table, "shards": [shard]}}),
        serde_json::json!({"UpdateShardPlacements": {table: "1"}}),
    ] {
        let response: serde_json::Value = http
            .post(&url)
            // The internal Raft ingress requires the cluster credential, same
            // as the admin API on the shared listener.
            .bearer_auth(nodus_testkit::cluster::ADMIN_TOKEN)
            .json(&command)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["success"], true);
    }
}

/// Three nodes form a cluster and a write on the leader replicates to a follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn three_node_cluster_forms_and_replicates() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(
        cluster.wait_nodes_live(3, Duration::from_secs(45)).await,
        "all three nodes should be live"
    );

    // Write on the seed/leader.
    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE repl (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    leader
        .simple_query("INSERT INTO repl (id, v) VALUES (1, 'hello')")
        .await
        .unwrap();

    // Read it back on a follower — the write must have replicated there (allow a
    // moment for the apply to land).
    let follower = cluster.pg_client(1).await.unwrap();
    let mut seen: Option<String> = None;
    for _ in 0..50 {
        if let Ok(rows) = follower.query("SELECT v FROM repl WHERE id = 1", &[]).await
            && let Some(row) = rows.first()
        {
            seen = Some(row.get::<_, String>(0));
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        seen.as_deref(),
        Some("hello"),
        "follower should observe the replicated write"
    );
}

/// A linearizable read (`SET nodus.linearizable_reads = on`) observes a write
/// the instant it is committed — without any client-side polling. The read's
/// ReadIndex barrier blocks the follower until its state machine has caught up to
/// the leader's commit, so read-your-writes holds across nodes deterministically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn linearizable_read_observes_a_fresh_write_without_polling() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE lin (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();

    // A follower connection that demands linearizable reads.
    let follower = cluster.pg_client(1).await.unwrap();
    follower
        .simple_query("SET nodus.linearizable_reads = on")
        .await
        .unwrap();

    // Write on the leader, then read on the follower with no retry loop: the
    // barrier must make the just-committed row visible on the very first read.
    leader
        .simple_query("INSERT INTO lin (id, v) VALUES (1, 'fresh')")
        .await
        .unwrap();
    let rows = follower
        .query("SELECT v FROM lin WHERE id = 1", &[])
        .await
        .expect("linearizable read succeeds");
    assert_eq!(
        rows.first().map(|r| r.get::<_, String>(0)),
        Some("fresh".to_string()),
        "a linearizable read must observe the committed write on the first try"
    );
}

/// With one follower down the leader keeps quorum (2/3) and still serves writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn cluster_tolerates_a_follower_failure() {
    let mut cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE q (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    leader
        .simple_query("INSERT INTO q (id, v) VALUES (1, 'a')")
        .await
        .unwrap();

    // Stop a follower; the remaining two nodes are a majority, so the leader must
    // still commit writes.
    cluster.stop(2).await.unwrap();
    leader
        .simple_query("INSERT INTO q (id, v) VALUES (2, 'b')")
        .await
        .expect("leader retains quorum with one follower down");

    let rows = leader
        .query("SELECT v FROM q ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "a");
    assert_eq!(rows[1].get::<_, String>(0), "b");
}

/// A stopped node restarts from its data dir — durable Raft log/vote + KV +
/// catalog — rejoins the cluster, and serves the data written while it was a
/// member. This only works because the Raft log/vote/applied-state is durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn a_restarted_node_rejoins_and_recovers_its_data() {
    let mut cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE d (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    leader
        .simple_query("INSERT INTO d (id, v) VALUES (1, 'durable')")
        .await
        .unwrap();

    // Restart a follower on its same ports + data directory.
    cluster.stop(2).await.unwrap();
    cluster.restart(2).await.unwrap();

    // It rejoins (membership recovered from its durable Raft state)...
    assert!(
        cluster.wait_nodes_live(3, Duration::from_secs(60)).await,
        "the restarted node should rejoin the cluster"
    );

    // ...and serves the replicated row (recovered or caught up after rejoin).
    let rejoined = cluster.pg_client(2).await.unwrap();
    let mut seen: Option<String> = None;
    for _ in 0..200 {
        if let Ok(rows) = rejoined.query("SELECT v FROM d WHERE id = 1", &[]).await
            && let Some(row) = rows.first()
        {
            seen = Some(row.get::<_, String>(0));
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        seen.as_deref(),
        Some("durable"),
        "the restarted node should recover the replicated write"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn an_mtls_restarted_node_rebinds_its_peer_listener_and_recovers_data() {
    let certs_dir = tempfile::tempdir().unwrap();
    let certs = nodus_testkit::write_test_certs(certs_dir.path());
    let mut cluster = ClusterFixture::start_cluster_mtls(3, &certs, |_| {})
        .await
        .expect("3-node mTLS cluster forms");
    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE mtls_restart (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    leader
        .simple_query("INSERT INTO mtls_restart (id, v) VALUES (1, 'durable')")
        .await
        .unwrap();

    cluster.stop(2).await.unwrap();
    cluster.restart(2).await.unwrap();
    assert!(cluster.wait_ready(2, Duration::from_secs(60)).await);
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(60)).await);
    let rejoined = cluster.pg_client(2).await.unwrap();
    rejoined
        .simple_query("SET nodus.linearizable_reads = on")
        .await
        .unwrap();
    let row = rejoined
        .query_one("SELECT v FROM mtls_restart WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "durable");

    leader
        .simple_query("INSERT INTO mtls_restart (id, v) VALUES (2, 'after-restart')")
        .await
        .unwrap();
    let row = rejoined
        .query_one("SELECT v FROM mtls_restart WHERE id = 2", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "after-restart");
}

/// A durable voter can recover and form a quorum while the original
/// join address is unavailable. Repeating the join would never reach it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn restarted_follower_recovers_without_the_original_seed() {
    let dir = tempfile::tempdir().unwrap();
    let certs = nodus_testkit::write_test_certs(dir.path());
    let mut cluster = ClusterFixture::start_cluster_mtls(3, &certs, |_| {})
        .await
        .unwrap();
    let seed = cluster.pg_client(0).await.unwrap();
    seed.batch_execute("CREATE TABLE no_seed (id INT PRIMARY KEY)")
        .await
        .unwrap();
    seed.batch_execute("INSERT INTO no_seed VALUES (31)")
        .await
        .unwrap();
    let follower = cluster.pg_client(2).await.unwrap();
    follower
        .batch_execute("SET nodus.linearizable_reads = on")
        .await
        .unwrap();
    assert_eq!(
        follower
            .query_one("SELECT id FROM no_seed", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        31
    );
    drop(follower);
    drop(seed);
    cluster.stop(2).await.unwrap();
    cluster.stop(0).await.unwrap();
    cluster.restart(2).await.unwrap();
    assert!(cluster.wait_ready(2, Duration::from_secs(30)).await);
    let recovered = cluster.pg_client(2).await.unwrap();
    recovered
        .batch_execute("SET nodus.linearizable_reads = on")
        .await
        .unwrap();
    assert_eq!(
        recovered
            .query_one("SELECT id FROM no_seed", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        31
    );
}

/// Killing the leader does not lose committed data: the surviving majority
/// re-elects a new leader that keeps serving, and the pre-failure write is still
/// readable. This is the consensus payoff of the harness + durable log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn cluster_survives_leader_failure_and_reelects() {
    let mut cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    // Commit a row through the original leader (the seed, node 0).
    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE f (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    leader
        .simple_query("INSERT INTO f (id, v) VALUES (1, 'before')")
        .await
        .unwrap();

    // Kill the leader. The surviving two nodes (1, 2) are a majority and must
    // re-elect; one of them starts accepting writes.
    cluster.stop(0).await.unwrap();
    let new_leader = cluster
        .write_on_any(
            &[1, 2],
            "INSERT INTO f (id, v) VALUES (2, 'after')",
            Duration::from_secs(60),
        )
        .await
        .expect("a surviving node should win the election and accept writes");

    // The new leader serves both the pre-failure and post-failover rows — no
    // committed data was lost across the leadership change.
    let client = cluster.pg_client(new_leader).await.unwrap();
    let mut rows = Vec::new();
    for _ in 0..50 {
        if let Ok(r) = client.query("SELECT v FROM f ORDER BY id", &[]).await
            && r.len() == 2
        {
            rows = r;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(rows.len(), 2, "both rows should be present after failover");
    assert_eq!(rows[0].get::<_, String>(0), "before");
    assert_eq!(rows[1].get::<_, String>(0), "after");
}

/// A shard map created on one node replicates through the meta Raft group so
/// every node routes identically. Before Phase 1 this write was node-local.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn shard_map_replicates_across_the_cluster() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    // A fixed table id (no catalog row needed — the shard map is keyed by id).
    let table = "11111111-1111-1111-1111-111111111111";

    seed_shard_fixture(&cluster, table).await;

    // A different node now sees the same shard map (allow time for the apply).
    let mut shards_seen = 0;
    for _ in 0..60 {
        if let Ok(map) = cluster
            .admin_get(2, &format!("/api/v1/shards/{table}"))
            .await
        {
            shards_seen = map
                .get("shards")
                .and_then(|s| s.as_array())
                .map(|a| a.len())
                .unwrap_or(0);
            if shards_seen > 0 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        shards_seen, 1,
        "the shard map should replicate to another node"
    );
}

/// A data shard placed on one node forms a Raft group replicated across the
/// whole cluster: the primary drives every other node to host a replica and
/// folds them in as voters. Before Phase 2 a data group was single-node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn data_shard_forms_a_multi_node_group() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    let table = "22222222-2222-2222-2222-222222222222";

    seed_shard_fixture(&cluster, table).await;

    // The primary (node 0) should report the data group with all three nodes as
    // voters once formation completes.
    let mut primary_voters = 0;
    for _ in 0..75 {
        if let Ok(groups) = cluster.admin_get(0, "/api/v1/cluster/groups").await {
            primary_voters = groups
                .get("groups")
                .and_then(|g| g.as_array())
                .and_then(|a| a.first())
                .and_then(|g| g.get("voters"))
                .and_then(|v| v.as_array())
                .map(|v| v.len())
                .unwrap_or(0);
            if primary_voters == 3 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        primary_voters, 3,
        "the data group should span all three nodes as voters"
    );

    // A non-primary node (node 2) must now host its own replica of the group —
    // proof the primary instantiated it cross-node, not just locally.
    let mut replica_hosted = false;
    for _ in 0..75 {
        if let Ok(groups) = cluster.admin_get(2, "/api/v1/cluster/groups").await {
            replica_hosted = groups
                .get("groups")
                .and_then(|g| g.as_array())
                .map(|a| !a.is_empty())
                .unwrap_or(false);
            if replica_hosted {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        replica_hosted,
        "a follower should host a replica of the data group"
    );
}

/// The single data group's voter count in a `/api/v1/cluster/groups` body, or 0
/// if the node hosts no data group. Convenience for tests with one data group.
fn any_group_voters(groups: &serde_json::Value) -> usize {
    groups
        .get("groups")
        .and_then(|g| g.as_array())
        .and_then(|a| a.first())
        .and_then(|g| g.get("voters"))
        .and_then(|v| v.as_array())
        .map(|v| v.len())
        .unwrap_or(0)
}

/// Voter count for the group with `group_id` in a `/api/v1/cluster/groups`
/// body, or 0 if the node doesn't host it.
fn voters_of(groups: &serde_json::Value, group_id: &str) -> usize {
    groups
        .get("groups")
        .and_then(|g| g.as_array())
        .into_iter()
        .flatten()
        .find(|g| g.get("id").and_then(|i| i.as_str()) == Some(group_id))
        .and_then(|g| g.get("voters"))
        .and_then(|v| v.as_array())
        .map(|v| v.len())
        .unwrap_or(0)
}

/// Every replica rejects unsafe public topology changes, including repeated
/// initialization of an existing shard. The existing replicated group stays live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn shard_mutations_are_rejected_on_every_replica() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    let table = "33333333-3333-3333-3333-333333333333";
    seed_shard_fixture(&cluster, table).await;
    let source_group = format!("shard-{table}");
    let mut formed = false;
    for _ in 0..100 {
        let mut all = true;
        for node in 0..3 {
            let groups = cluster
                .admin_get(node, "/api/v1/cluster/groups")
                .await
                .unwrap();
            all &= voters_of(&groups, &source_group) == 3;
        }
        if all {
            formed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(formed, "fixture source group must form on all replicas");
    let http = reqwest::Client::new();
    for node in 0..3 {
        let before = cluster
            .admin_get(node, &format!("/api/v1/shards/{table}"))
            .await
            .unwrap();
        for operation in [
            "init".to_string(),
            format!("split?shard={table}&key=128"),
            format!("merge?left={table}&right={table}"),
            "rebalance?nodes=2,3".to_string(),
        ] {
            let response = http
                .post(format!(
                    "http://{}/api/v1/shards/{table}/{operation}",
                    cluster.nodes[node].http_addr()
                ))
                .basic_auth("nodus", Some("nodus"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::NOT_IMPLEMENTED);
        }
        let after = cluster
            .admin_get(node, &format!("/api/v1/shards/{table}"))
            .await
            .unwrap();
        assert_eq!(before, after, "rejected mutations must preserve the map");
        let groups = cluster
            .admin_get(node, "/api/v1/cluster/groups")
            .await
            .unwrap();
        assert_eq!(groups["groups"].as_array().unwrap().len(), 1);
        assert_eq!(voters_of(&groups, &source_group), 3);
    }
}

/// The full multi-replica payoff: a real SQL table is sharded onto a multi-node
/// data group, rows INSERTed on the leader route to that group and replicate to
/// a follower's replica, and after the data-group leader is killed the survivors
/// re-elect, keep the committed rows, and accept new writes. This exercises
/// Phases 1-3 end to end at the SQL level.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn sharded_table_replicates_and_survives_leader_failure() {
    let mut cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    // Create the table on the seed/meta leader; the catalog write replicates to
    // every node so all of them can plan queries against it.
    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE sharded (id INT PRIMARY KEY, val TEXT)")
        .await
        .unwrap();

    // Resolve the table's catalog id (row keys and the shard APIs are keyed by
    // it), then shard it and place the single shard on node 1 (the seed).
    let resolved = cluster
        .admin_get(0, "/api/v1/catalog/table?name=sharded")
        .await
        .expect("resolve table id");
    let table = resolved
        .get("id")
        .and_then(|v| v.as_str())
        .expect("table id")
        .to_string();
    seed_shard_fixture(&cluster, &table).await;

    // Wait until the data group is replicated across all three nodes — node 0
    // leads it, and the followers host replicas (so their reads route to the
    // data group, not the meta fallback).
    let mut formed = false;
    for _ in 0..100 {
        let a = cluster.admin_get(0, "/api/v1/cluster/groups").await;
        let b = cluster.admin_get(1, "/api/v1/cluster/groups").await;
        let c = cluster.admin_get(2, "/api/v1/cluster/groups").await;
        if let (Ok(a), Ok(b), Ok(c)) = (a, b, c)
            && any_group_voters(&a) == 3
            && any_group_voters(&b) == 3
            && any_group_voters(&c) == 3
        {
            formed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(formed, "data group should form across all three nodes");

    // Insert rows on the data-group leader (node 0). Their keys are
    // `{table_id}:{pk}`, so they route to the data group and replicate.
    leader
        .simple_query("INSERT INTO sharded (id, val) VALUES (1, 'one'), (2, 'two')")
        .await
        .expect("insert routes to the data-group leader");

    // A follower serves both rows from its local replica of the data group. This
    // only succeeds if the rows actually landed in the data group: the follower
    // routes the read there too (it hosts the group), so a meta-fallback write
    // would read back empty.
    let follower = cluster.pg_client(1).await.unwrap();
    let mut seen = 0;
    for _ in 0..75 {
        if let Ok(rows) = follower
            .query("SELECT val FROM sharded ORDER BY id", &[])
            .await
        {
            seen = rows.len();
            if seen == 2 {
                assert_eq!(rows[0].get::<_, String>(0), "one");
                assert_eq!(rows[1].get::<_, String>(0), "two");
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        seen, 2,
        "follower should serve both replicated sharded rows"
    );

    leader
        .simple_query("CREATE INDEX sharded_val_idx ON sharded (val)")
        .await
        .unwrap();
    for index in 0..cluster.nodes.len() {
        let client = cluster.pg_client(index).await.unwrap();
        let mut indexed = false;
        for _ in 0..75 {
            if let Ok(rows) = client
                .query("SELECT id FROM sharded WHERE val = 'two'", &[])
                .await
                && rows.len() == 1
                && rows[0].get::<_, i32>(0) == 2
            {
                indexed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(indexed, "node {} missing secondary-index row", index + 1);
    }

    // Kill the data-group (and meta) leader. The surviving two nodes are a
    // majority of both groups.
    cluster.stop(0).await.unwrap();

    // A survivor accepts a NEW sharded write after the failover. The data-group
    // and meta-group leaders re-elect independently and may land on different
    // survivors, but the write path forwards each command to its group's leader,
    // so any survivor can serve the INSERT regardless of leader colocation.
    let new_leader = cluster
        .write_on_any(
            &[1, 2],
            "INSERT INTO sharded (id, val) VALUES (3, 'three')",
            Duration::from_secs(60),
        )
        .await
        .expect("a survivor accepts the forwarded sharded write after failover");

    // It serves the pre-failure rows (no committed data lost) plus the new one.
    let client = cluster.pg_client(new_leader).await.unwrap();
    let mut vals: Vec<String> = Vec::new();
    for _ in 0..75 {
        if let Ok(rows) = client
            .query("SELECT val FROM sharded ORDER BY id", &[])
            .await
            && rows.len() == 3
        {
            vals = rows.iter().map(|r| r.get::<_, String>(0)).collect();
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        vals,
        vec!["one".to_string(), "two".to_string(), "three".to_string()],
        "all rows survive the failover and the new write lands across the data group"
    );
}

/// A cluster with data refuses restore before the backup is even loaded
/// (`restore_clustered_not_empty`, 409): the replay would merge onto live
/// state while peers keep serving. A fresh cluster proceeds to the backup
/// lookup — an unknown backup id fails as an ordinary restore error instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn restore_on_a_cluster_requires_a_fresh_cluster() {
    let cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    let http = reqwest::Client::new();
    // Fresh cluster: the freshness gate passes and the unknown backup id is
    // what fails (no cluster-level refusal).
    let resp = http
        .post(format!(
            "http://{}/api/v1/backups/any-backup/restore",
            cluster.nodes[1].http_addr()
        ))
        .bearer_auth(nodus_testkit::cluster::ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_ne!(body["code"], "restore_clustered_not_empty");
    assert!(body["error"].as_str().is_some());

    // With data present, the freshness gate refuses before loading the backup.
    let client = cluster.pg_client(0).await.unwrap();
    client
        .batch_execute("CREATE TABLE guard_t (id INT PRIMARY KEY)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO guard_t VALUES (1)")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let resp = http
        .post(format!(
            "http://{}/api/v1/backups/any-backup/restore",
            cluster.nodes[1].http_addr()
        ))
        .bearer_auth(nodus_testkit::cluster::ADMIN_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["code"], "restore_clustered_not_empty");
}

/// Node removal is the operator recourse for a permanently dead node: it is
/// expelled from the meta roster (so no reconcile pass ever folds it back in)
/// and from every data group's voter set, while the surviving majority keeps
/// quorum and serves writes. Guards reject unknown nodes and self-removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn removing_a_dead_node_keeps_quorum_and_is_not_readded() {
    let mut cluster = ClusterFixture::start(3)
        .await
        .expect("3-node cluster forms");
    assert!(cluster.wait_nodes_live(3, Duration::from_secs(45)).await);

    // A sharded table whose data group spans all three nodes, so removal must
    // shrink both the meta group and a real data group.
    let leader = cluster.pg_client(0).await.unwrap();
    leader
        .simple_query("CREATE TABLE rm (id INT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    let resolved = cluster
        .admin_get(0, "/api/v1/catalog/table?name=rm")
        .await
        .expect("resolve table id");
    let table = resolved
        .get("id")
        .and_then(|v| v.as_str())
        .expect("table id")
        .to_string();
    seed_shard_fixture(&cluster, &table).await;
    let group_id = format!("shard-{table}");
    let mut formed = false;
    for _ in 0..100 {
        let a = cluster.admin_get(0, "/api/v1/cluster/groups").await;
        let c = cluster.admin_get(2, "/api/v1/cluster/groups").await;
        if let (Ok(a), Ok(c)) = (a, c)
            && voters_of(&a, &group_id) == 3
            && voters_of(&c, &group_id) == 3
        {
            formed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(formed, "data group should span all three nodes");
    leader
        .simple_query("INSERT INTO rm (id, v) VALUES (1, 'before')")
        .await
        .unwrap();

    // Guards: an unknown node is 404, and removing the node serving the request
    // is 409 (the removal must be issued against a surviving peer).
    let http = reqwest::Client::new();
    let remove_url = format!(
        "http://{}/api/v1/cluster/remove",
        cluster.nodes[0].http_addr()
    );
    for (node_id, expected) in [
        (99_u64, reqwest::StatusCode::NOT_FOUND),
        (1, reqwest::StatusCode::CONFLICT),
    ] {
        let resp = http
            .post(&remove_url)
            .bearer_auth(nodus_testkit::cluster::ADMIN_TOKEN)
            .json(&serde_json::json!({ "node_id": node_id }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), expected, "removal guard for node {node_id}");
    }

    // Kill node 3 (idx 2), then expel it. Removal never contacts the target, so
    // the dead node cannot block its own expulsion; retry past a transient
    // leadership handoff (503).
    cluster.stop(2).await.unwrap();
    let mut removed = serde_json::Value::Null;
    for _ in 0..50 {
        let resp = http
            .post(&remove_url)
            .bearer_auth(nodus_testkit::cluster::ADMIN_TOKEN)
            .json(&serde_json::json!({ "node_id": 3 }))
            .send()
            .await
            .unwrap();
        if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        }
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        removed = resp.json().await.unwrap();
        break;
    }
    assert_eq!(removed["removed"], true, "removal must succeed");

    // The surviving two nodes are still a quorum: writes keep committing.
    leader
        .simple_query("INSERT INTO rm (id, v) VALUES (2, 'after')")
        .await
        .expect("the surviving majority still serves writes");

    // The meta roster converges to two nodes...
    let mut total = 3_u64;
    for _ in 0..150 {
        if let Ok(ov) = cluster.overview(0).await {
            total = ov["nodes_total"].as_u64().unwrap_or(3);
            if total == 2 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(total, 2, "meta roster should shrink to the survivors");

    // ...and so does the data group's voter set on both survivors.
    let mut shrunk = false;
    for _ in 0..100 {
        let a = cluster.admin_get(0, "/api/v1/cluster/groups").await;
        let b = cluster.admin_get(1, "/api/v1/cluster/groups").await;
        if let (Ok(a), Ok(b)) = (a, b)
            && voters_of(&a, &group_id) == 2
            && voters_of(&b, &group_id) == 2
        {
            shrunk = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        shrunk,
        "the removed node should lose its data-group voter slot"
    );

    // Across several reconcile passes (the loop ticks every 10s), the removed
    // node must not be re-added — neither to the roster nor to the data group.
    tokio::time::sleep(Duration::from_secs(21)).await;
    let ov = cluster.overview(0).await.unwrap();
    assert_eq!(
        ov["nodes_total"].as_u64(),
        Some(2),
        "reconcile must not re-add the removed node"
    );
    let groups = cluster
        .admin_get(0, "/api/v1/cluster/groups")
        .await
        .unwrap();
    assert_eq!(voters_of(&groups, &group_id), 2);

    // Both rows survive and stay readable on the leader.
    let rows = leader
        .query("SELECT v FROM rm ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "before");
    assert_eq!(rows[1].get::<_, String>(0), "after");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn stale_writer_on_another_coordinator_loses_after_remote_commit() {
    let cluster = ClusterFixture::start(3).await.unwrap();
    let writer = cluster.pg_client(0).await.unwrap();
    writer
        .batch_execute("CREATE TABLE remote_occ (id INT PRIMARY KEY, v INT);")
        .await
        .unwrap();
    writer
        .batch_execute("INSERT INTO remote_occ VALUES (1, 10)")
        .await
        .unwrap();
    let stale = cluster.pg_client(1).await.unwrap();
    stale
        .batch_execute("SET nodus.linearizable_reads = on")
        .await
        .unwrap();
    for change in [
        "UPDATE remote_occ SET v = 11 WHERE id = 1",
        "DELETE FROM remote_occ WHERE id = 1",
    ] {
        stale
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await
            .unwrap();
        let row = stale
            .query_one("SELECT v FROM remote_occ WHERE id = 1", &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 10);
        writer.batch_execute(change).await.unwrap();
        stale
            .batch_execute("UPDATE remote_occ SET v = 99 WHERE id = 1")
            .await
            .unwrap();
        let error = stale
            .batch_execute("COMMIT")
            .await
            .expect_err("stale writer committed");
        assert_eq!(
            error.code().map(|code| code.code()),
            Some("40001"),
            "{error:?}"
        );
        let current = writer
            .query_opt("SELECT v FROM remote_occ WHERE id = 1", &[])
            .await
            .unwrap();
        if change.starts_with("UPDATE") {
            assert_eq!(current.unwrap().get::<_, i32>(0), 11);
            writer
                .batch_execute("UPDATE remote_occ SET v = 10 WHERE id = 1")
                .await
                .unwrap();
        } else {
            assert!(current.is_none());
            writer
                .batch_execute("INSERT INTO remote_occ VALUES (1, 10)")
                .await
                .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial(cluster)]
async fn remote_constraint_claims_block_conflicting_unique_and_fk_writes() {
    let cluster = ClusterFixture::start(3).await.unwrap();
    let writer = cluster.pg_client(0).await.unwrap();
    let other = cluster.pg_client(1).await.unwrap();
    for client in [&writer, &other] {
        client
            .batch_execute("SET nodus.linearizable_reads = on")
            .await
            .unwrap();
    }
    for sql in [
        "CREATE TABLE remote_parent (id INT PRIMARY KEY, code INT UNIQUE)",
        "CREATE TABLE remote_child (id INT PRIMARY KEY, pid INT REFERENCES remote_parent(id))",
        "INSERT INTO remote_parent VALUES (1, 23)",
        "BEGIN",
        "INSERT INTO remote_parent VALUES (2, 45)",
        "INSERT INTO remote_child VALUES (1, 1)",
    ] {
        writer.batch_execute(sql).await.unwrap();
    }
    for sql in [
        "INSERT INTO remote_parent VALUES (3, 45)",
        "DELETE FROM remote_parent WHERE id = 1",
    ] {
        let err = other.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().map(|s| s.code()), Some("40001"), "{sql} {err:?}");
    }
    writer.batch_execute("ROLLBACK").await.unwrap();
    other
        .batch_execute("INSERT INTO remote_parent VALUES (3, 45)")
        .await
        .unwrap();
    other
        .batch_execute("DELETE FROM remote_parent WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(
        writer
            .query_one("SELECT id FROM remote_parent", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        3
    );
}
