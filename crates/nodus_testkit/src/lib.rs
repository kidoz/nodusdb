#![allow(clippy::collapsible_if)]

pub mod benchmark;
pub mod cluster;
pub mod fault;
pub mod soak;
mod upgrade;

use nodus_security::SessionRegistry;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Applies openraft's fast default Raft timers to a test config. Loopback has
/// none of the cold-connection/WAL latency the production defaults guard
/// against, so tests keep elections and failover quick (and avoid the slower
/// recovery the wider production window would add).
pub fn apply_fast_raft_timers(config: &mut nodus_config::NodusConfig) {
    config.cluster.raft_heartbeat_ms = 50;
    config.cluster.raft_election_timeout_min_ms = 150;
    config.cluster.raft_election_timeout_max_ms = 300;
}

/// Plain-HTTP readiness probe over a raw socket (`GET /readyz`), returning true
/// only when the server answers `200`. Deliberately avoids `reqwest`: building
/// any reqwest client pulls in the rustls + aws-lc-rs TLS stack, whose first
/// per-process native-library load on macOS goes through a Gatekeeper
/// code-signing assessment that can stall the first server start for tens of
/// seconds. The default (non-TLS) test config never needs TLS to reach a
/// loopback admin port, so a hand-rolled GET keeps that stack out of the path.
async fn readyz_http(port: u16) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok(mut stream) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
        return false;
    };
    let req = "GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    if stream.write_all(req.as_bytes()).await.is_err() {
        return false;
    }
    // The status line is the first bytes of the response; one read of a loopback
    // reply reliably contains it.
    let mut buf = [0u8; 64];
    let Ok(n) = stream.read(&mut buf).await else {
        return false;
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
}

/// HTTPS readiness probe for the TLS test config, accepting the throwaway
/// self-signed test certificate. `danger_accept_invalid_certs` also installs a
/// no-op verifier rather than the platform one, so this doesn't reach the system
/// trust store.
async fn readyz_https(port: u16) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
    else {
        return false;
    };
    let url = format!("https://127.0.0.1:{port}/readyz");
    matches!(client.get(&url).send().await, Ok(resp) if resp.status().is_success())
}

pub struct TestServer {
    pub pgwire_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub registry: Arc<SessionRegistry>,
    #[allow(dead_code)]
    pgwire_task: JoinHandle<anyhow::Result<()>>,
    #[allow(dead_code)]
    http_task: JoinHandle<std::io::Result<()>>,
    /// GC, WAL archiver, Raft, etc. They hold the storage handles, so
    /// [`TestServer::shutdown`] must await them for the data dir to be fully
    /// released and flushed before another server reopens it.
    background_tasks: Vec<JoinHandle<()>>,
    shutdown_tx: tokio::sync::watch::Sender<()>,
    peer_certs: Option<tempfile::TempDir>,
}

impl TestServer {
    pub async fn start() -> anyhow::Result<Self> {
        let mut config = nodus_config::NodusConfig::default();
        config.admin.password = Some("nodus".into());
        // Test harness: allow the unauthenticated admin API (anonymous superuser)
        // so tests can call admin endpoints without wiring a token.
        config.admin.allow_insecure = true;
        apply_fast_raft_timers(&mut config);
        Self::start_with_config(config).await
    }

    /// Start a disposable, authenticated single-member Raft cluster and finalize
    /// every upgrade through transactional DDL using the production admin API.
    pub async fn start_with_transactional_ddl() -> anyhow::Result<Self> {
        let mut config = nodus_config::NodusConfig::default();
        config.admin.password = Some("nodus".into());
        config.admin.allow_insecure = true;
        Self::start_with_config_and_transactional_ddl(config).await
    }

    pub async fn start_with_config_and_transactional_ddl(
        mut config: nodus_config::NodusConfig,
    ) -> anyhow::Result<Self> {
        let dir = tempfile::tempdir()?;
        let (cert, key, ca) = write_test_certs(dir.path());
        let token = config.admin.token.clone();
        let id = config.cluster.node_id;
        apply_fast_raft_timers(&mut config);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        config.cluster.raft_advertise_addr = addr.clone();
        config.cluster.raft_listen_addr = Some(addr);
        config.cluster.tls = nodus_config::ClusterTlsConfig {
            enabled: true,
            cert_path: Some(cert),
            key_path: Some(key),
            ca_path: Some(ca),
        };
        let mut server = Self::start_with_listener(config, Some(listener)).await?;
        server.peer_certs = Some(dir);
        upgrade::finalize_through(
            server.http_addr,
            token.as_deref(),
            &[id],
            "transactional-ddl-v6",
        )
        .await?;
        Ok(server)
    }

    pub async fn start_with_config(config: nodus_config::NodusConfig) -> anyhow::Result<Self> {
        Self::start_with_listener(config, None).await
    }

    async fn start_with_listener(
        config: nodus_config::NodusConfig,
        peer: Option<TcpListener>,
    ) -> anyhow::Result<Self> {
        let pgwire_listener = TcpListener::bind("127.0.0.1:0").await?;
        let http_listener = TcpListener::bind("127.0.0.1:0").await?;

        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

        // TLS is a single global config applied to BOTH the pgwire and admin
        // HTTP listeners, so when it's on the readiness probe must speak HTTPS
        // (and accept the throwaway self-signed test cert).
        let tls_enabled = config.tls.enabled;

        let handle = nodus_server::run_server_full(
            pgwire_listener,
            http_listener,
            peer,
            config,
            shutdown_rx,
        )
        .await?;

        // Wait for the server to be ready (`/readyz` → 200) before returning.
        let http_port = handle.http_addr.port();
        let mut ready = false;
        for _ in 0..50 {
            let ok = if tls_enabled {
                readyz_https(http_port).await
            } else {
                readyz_http(http_port).await
            };
            if ok {
                ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        if !ready {
            anyhow::bail!("Server did not become ready in time");
        }

        Ok(Self {
            pgwire_addr: handle.pgwire_addr,
            http_addr: handle.http_addr,
            registry: handle.registry,
            pgwire_task: handle.pgwire_task,
            http_task: handle.http_task,
            background_tasks: handle.background_tasks,
            shutdown_tx,
            peer_certs: None,
        })
    }

    /// Signals shutdown and waits for every server task — the listeners and the
    /// background loops holding the storage/Raft handles — to finish, so the
    /// data dir is fully flushed and released. Tests that restart a server on
    /// the same data directory must call this (rather than relying on `Drop`,
    /// which only signals and cannot await) to avoid racing the old server's
    /// teardown.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(());
        let _ = (&mut self.pgwire_task).await;
        let _ = (&mut self.http_task).await;
        for task in &mut self.background_tasks {
            let _ = task.await;
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(());
    }
}

/// Builds a tiny PKI — a CA plus one leaf certificate signed by it (valid for
/// both server and client auth, with a `127.0.0.1` IP SAN) — and writes the
/// leaf cert, leaf key, and CA cert PEMs into `dir`. The one leaf doubles as
/// every node's identity, which is all a one-host mTLS test cluster needs.
pub fn write_test_certs(dir: &std::path::Path) -> (String, String, String) {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::new(ca_params, ca_key);

    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let mut leaf_params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    leaf_params.extended_key_usages = vec![
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_issuer).unwrap();

    let cert_path = dir.join("node.crt");
    let key_path = dir.join("node.key");
    let ca_path = dir.join("ca.crt");
    std::fs::write(&cert_path, leaf_cert.pem()).unwrap();
    std::fs::write(&key_path, leaf_key.serialize_pem()).unwrap();
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();
    (
        cert_path.to_string_lossy().into_owned(),
        key_path.to_string_lossy().into_owned(),
        ca_path.to_string_lossy().into_owned(),
    )
}
