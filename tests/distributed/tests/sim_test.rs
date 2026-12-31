use axum::{
    Extension, Json,
    extract::State,
    routing::{get, post},
};
use nodus_raftstore::NodusRaftStore;
use nodus_raftstore::network::{NodusNetwork, NodusNetworkFactory};
use nodus_raftstore::server::{NodusRaft, RaftState, raft_routes};
use nodus_raftstore::{NodusTypeConfig, ShardCommand};
use openraft::error::{NetworkError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Config};
use porcupine_rs::{Model, Operation, check_operations};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use tokio::time::{Duration, sleep};

#[derive(Clone, Debug, PartialEq, Eq)]
enum RegisterOp {
    Read(i32),
    Write(i32),
}

#[derive(Clone)]
struct RegisterModel;

impl Model for RegisterModel {
    type State = i32;
    type Op = RegisterOp;
    type Metadata = ();

    fn init() -> Self::State {
        0
    }

    fn step(state: &Self::State, op: &Self::Op) -> (bool, Self::State) {
        match op {
            RegisterOp::Read(v) => {
                if *state == *v {
                    (true, *state)
                } else {
                    (false, *state)
                }
            }
            RegisterOp::Write(v) => (true, *v),
        }
    }
}

async fn read_val(
    State(state): State<RaftState>,
    Extension(store): Extension<NodusRaftStore>,
) -> Result<Json<i32>, axum::http::StatusCode> {
    let raft = state.rafts.read().await.get("shard-meta").cloned().unwrap();
    raft.ensure_linearizable()
        .await
        .map_err(|_| axum::http::StatusCode::SERVICE_UNAVAILABLE)?;
    let sm = store.state_machine.read().await;
    let value = sm.kv.as_ref().unwrap().get(b"register", u64::MAX).unwrap();
    Ok(Json(value.map_or(0, |bytes| {
        std::str::from_utf8(&bytes).unwrap().parse().unwrap()
    })))
}

async fn write_val(State(state): State<RaftState>, Json(val): Json<i32>) -> Json<bool> {
    let txn_id = uuid::Uuid::new_v4().to_string();
    let cmd1 = ShardCommand::PutIntent {
        txn_id: txn_id.clone(),
        key: b"register".to_vec(),
        value: val.to_string().into_bytes(),
        shard_id: None,
    };
    let cmd2 = ShardCommand::CommitTxn {
        txn_id,
        commit_ts: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64,
        shard_id: None,
    };
    let raft = state.rafts.read().await.get("shard-meta").cloned().unwrap();
    for command in [cmd1, cmd2] {
        if !raft
            .client_write(command)
            .await
            .is_ok_and(|reply| reply.data.success)
        {
            return Json(false);
        }
    }
    Json(true)
}

async fn init_cluster(
    State(state): State<RaftState>,
    Json(addrs): Json<Vec<String>>,
) -> Json<bool> {
    let mut nodes = BTreeMap::new();
    for (i, addr) in addrs.into_iter().enumerate() {
        nodes.insert((i + 1) as u64, BasicNode { addr });
    }

    let raft = state.rafts.read().await.get("shard-meta").cloned().unwrap();
    Json(raft.initialize(nodes).await.is_ok())
}

// A network interceptor that can simulate partitions
pub struct FaultyNetwork {
    inner: NodusNetwork,
    partitioned: Arc<AtomicBool>,
    isolate_link: bool,
}

impl RaftNetwork<NodusTypeConfig> for FaultyNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<NodusTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.partitioned.load(Ordering::SeqCst) && self.isolate_link {
            return Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("Partitioned"),
            )));
        }
        self.inner.append_entries(rpc, option).await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<NodusTypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, openraft::error::InstallSnapshotError>>,
    > {
        if self.partitioned.load(Ordering::SeqCst) && self.isolate_link {
            return Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("Partitioned"),
            )));
        }
        self.inner.install_snapshot(rpc, option).await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.partitioned.load(Ordering::SeqCst) && self.isolate_link {
            return Err(RPCError::Network(NetworkError::new(
                &std::io::Error::other("Partitioned"),
            )));
        }
        self.inner.vote(rpc, option).await
    }
}

pub struct FaultyNetworkFactory {
    source: u64,
    inner: NodusNetworkFactory,
    partitioned: Arc<AtomicBool>,
}

impl RaftNetworkFactory<NodusTypeConfig> for FaultyNetworkFactory {
    type Network = FaultyNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        let inner = self.inner.new_client(target, node).await;
        FaultyNetwork {
            inner,
            partitioned: self.partitioned.clone(),
            isolate_link: self.source == 3 || target == 3,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cluster_partition_linearizability() {
    let mut nodes = vec![];
    let raft_config = Arc::new(
        Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            ..Default::default()
        }
        .validate()
        .unwrap(),
    );

    let mut stores = BTreeMap::new();
    let partitioned = Arc::new(AtomicBool::new(false));

    for i in 1..=3 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let kv = Arc::new(nodus_storage_mem::MemKvEngine::new());
        let catalog = std::sync::Arc::new(nodus_catalog::MemoryCatalog::new());
        let store =
            NodusRaftStore::with_kv_and_catalog(kv, catalog.clone(), catalog.clone()).unwrap();
        stores.insert(i as u64, store.clone());
        let raft_config_clone = raft_config.clone();
        let part_clone = partitioned.clone();

        tokio::spawn(async move {
            let (log_store, state_machine) = openraft::storage::Adaptor::new(store.clone());
            let raft_network = FaultyNetworkFactory {
                source: i as u64,
                inner: NodusNetworkFactory::new(
                    "shard-meta".to_string(),
                    nodus_raftstore::network::RaftTransport::default(),
                ),
                partitioned: part_clone,
            };

            let raft = NodusRaft::new(
                i as u64,
                raft_config_clone,
                raft_network,
                log_store,
                state_machine,
            )
            .await
            .expect("Raft new failed");

            let raft_state = RaftState::new();
            raft_state
                .rafts
                .write()
                .await
                .insert("shard-meta".to_string(), raft);

            // Loopback-only model-check fixture: no credential required.
            let app = raft_routes(nodus_raftstore::server::RaftRouteAuth::AdminToken {
                token: None,
                allow_insecure: true,
            })
            .route("/test/init", post(init_cluster))
            .route("/test/write", post(write_val))
            .route("/test/read", get(read_val))
            .layer(Extension(store))
            .with_state(raft_state);

            let res = axum::serve(listener, app).await;
            println!("Axum serve ended for node {}: {:?}", i, res);
        });
        nodes.push((i as u64, addr));
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let addrs: Vec<String> = nodes.iter().map(|(_, a)| a.to_string()).collect();
    let initialized = client
        .post(format!("http://{}/test/init", nodes[0].1))
        .json(&addrs)
        .send()
        .await
        .unwrap()
        .json::<bool>()
        .await
        .unwrap();
    assert!(initialized);

    // All three voters must have joined before isolating the third.
    wait_for_leader(&client, &nodes).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = stores[&3].state_machine.read().await;
            if state.last_membership.membership().voter_ids().count() == 3 {
                break;
            }
            drop(state);
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("third voter never joined");

    partitioned.store(true, Ordering::SeqCst);
    let leader = wait_for_leader(&client, &nodes[..2]).await;
    let start = Instant::now();
    let (write, concurrent_read) = tokio::join!(
        observe(&client, leader, start, Some(42)),
        observe(&client, leader, start, None)
    );
    assert!(
        write.call_time < concurrent_read.return_time
            && concurrent_read.call_time < write.return_time
    );
    let after_write = observe(&client, leader, start, None).await;
    assert_eq!(after_write.op, RegisterOp::Read(42));
    assert!(
        stores[&3]
            .state_machine
            .read()
            .await
            .kv
            .as_ref()
            .unwrap()
            .get(b"register", u64::MAX)
            .unwrap()
            .is_none()
    );

    partitioned.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = stores[&3].state_machine.read().await;
            let value = state
                .kv
                .as_ref()
                .unwrap()
                .get(b"register", u64::MAX)
                .unwrap();
            if value.as_deref() == Some(b"42") {
                break;
            }
            drop(state);
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("third voter did not apply the committed write after healing");
    let healed = wait_for_leader(&client, &nodes).await;
    let after_heal = observe(&client, healed, start, None).await;
    let history = [write, concurrent_read, after_write, after_heal];
    assert!(check_operations::<RegisterModel>(&history));
}

async fn wait_for_leader(client: &reqwest::Client, nodes: &[(u64, SocketAddr)]) -> SocketAddr {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for (_, addr) in nodes {
                if client
                    .get(format!("http://{addr}/test/read"))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    return *addr;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no voter could serve a quorum read")
}

async fn observe(
    client: &reqwest::Client,
    leader: SocketAddr,
    start: Instant,
    write: Option<i32>,
) -> Operation<RegisterModel> {
    let call_time = start.elapsed().as_nanos() as i64;
    let op = if let Some(value) = write {
        // Never retry or omit an ambiguous write. Fail the trial if the response
        // does not establish that both commands applied successfully.
        let accepted = client
            .post(format!("http://{leader}/test/write"))
            .json(&value)
            .send()
            .await
            .expect("indeterminate write outcome")
            .error_for_status()
            .unwrap()
            .json::<bool>()
            .await
            .unwrap();
        assert!(accepted, "write failed or outcome indeterminate");
        RegisterOp::Write(value)
    } else {
        let value = client
            .get(format!("http://{leader}/test/read"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        RegisterOp::Read(value)
    };
    Operation {
        op,
        client_id: Some(if write.is_some() { 1 } else { 2 }),
        call_time,
        return_time: start.elapsed().as_nanos() as i64,
        metadata: None,
    }
}

#[test]
fn rejects_stale_read_after_completed_write() {
    let history = [
        Operation {
            op: RegisterOp::Write(42),
            client_id: Some(1),
            call_time: 0,
            return_time: 1,
            metadata: None,
        },
        Operation {
            op: RegisterOp::Read(0),
            client_id: Some(2),
            call_time: 2,
            return_time: 3,
            metadata: None,
        },
    ];
    assert!(!check_operations::<RegisterModel>(&history));
}
