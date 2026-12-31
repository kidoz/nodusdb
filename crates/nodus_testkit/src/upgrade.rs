//! Exercise each durable compatibility transition through the running server.
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde_json::Value;
use std::net::SocketAddr;

pub(crate) async fn finalize_through(
    addr: SocketAddr,
    token: Option<&str>,
    members: &[u64],
    target: &str,
) -> Result<()> {
    let http = Client::new();
    let base = format!("http://{addr}/api/v1/upgrade");
    let request = |req: reqwest::RequestBuilder| {
        if let Some(token) = token {
            req.bearer_auth(token)
        } else {
            req
        }
    };
    let initial: Value = request(http.get(&base))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let current = initial["cluster_version"]
        .as_u64()
        .context("read durable cluster version")?;
    let targets = [
        "snapshot-v2",
        "migration-v3",
        "write-batching-v4",
        "transaction-authority-v5",
        "transactional-ddl-v6",
        "placement-cas-v7",
    ];
    let last = targets
        .iter()
        .position(|name| *name == target)
        .context("unknown test upgrade target")?;
    for (level, target) in (2..)
        .zip(&targets[..=last])
        .filter(|(level, _)| *level > current)
    {
        let mut operations = vec![format!("start?target={target}")];
        operations.extend(members.iter().map(|id| format!("node-upgraded?node={id}")));
        operations.push("finalize".to_string());
        for op in operations {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            let record = loop {
                let response = request(http.post(format!("{base}/{op}"))).send().await?;
                let status = response.status();
                let record: Value = response.json().await?;
                if status.is_success() && record["error"].is_null() {
                    break record;
                }
                // Followers can still be draining prior work when probed
                // immediately after membership, restore, or finalization.
                ensure!(
                    tokio::time::Instant::now() < deadline
                        && record["error"].as_str().is_some_and(
                            |e| e.contains("not enough for a quorum") || e.contains("upgrade preflight requires drained intents")
                                || (*target == "transactional-ddl-v6" && e.contains("requires an authenticated transaction protocol version 2 reader"))
                        ),
                    "upgrade {target} {op}: {status} {record}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            };
            if op == "finalize" {
                ensure!(
                    record["cluster_version"] == level,
                    "{target} did not finalize: {record}"
                );
            }
        }
    }
    let state: Value = request(http.get(&base))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        state["cluster_version"]
            .as_u64()
            .is_some_and(|v| v >= last as u64 + 2),
        "upgrade target {target} was not reached: {state}"
    );
    Ok(())
}
