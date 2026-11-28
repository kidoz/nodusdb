use nodus_testkit::TestServer;
use reqwest::Client;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn test_server_health_endpoints() {
    let server = TestServer::start().await.expect("Failed to start server");

    let client = Client::new();

    // Wait for the server to start with retries
    let mut is_up = false;
    for _ in 0..30 {
        if let Ok(res) = client
            .get(format!("http://{}/healthz", server.http_addr))
            .send()
            .await
            && res.status().is_success()
        {
            is_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(is_up, "Server did not start in time");

    let res = client
        .get(format!("http://{}/healthz", server.http_addr))
        .send()
        .await
        .expect("Failed to fetch healthz");
    assert!(res.status().is_success());
    assert_eq!(res.text().await.unwrap(), "OK");

    let res = client
        .get(format!("http://{}/readyz", server.http_addr))
        .send()
        .await
        .expect("Failed to fetch readyz");
    assert!(res.status().is_success());
    assert_eq!(res.text().await.unwrap(), "OK");

    let res = client
        .get(format!("http://{}/metrics", server.http_addr))
        .send()
        .await
        .expect("Failed to fetch metrics");
    assert!(res.status().is_success());
    let metrics_body = res.text().await.unwrap();
    assert!(metrics_body.contains("nodus_query_latency_seconds"));

    // Slow-query log endpoint is available and returns a JSON array.
    let res = client
        .get(format!("http://{}/api/v1/queries", server.http_addr))
        .send()
        .await
        .expect("Failed to fetch slow queries");
    assert!(res.status().is_success());
    let body: serde_json::Value = res.json().await.unwrap();
    assert!(body.is_array());

    // Cluster overview is served from live ClusterState (single-node default).
    let res = client
        .get(format!(
            "http://{}/api/v1/cluster/overview",
            server.http_addr
        ))
        .send()
        .await
        .expect("Failed to fetch cluster overview");
    assert!(res.status().is_success());
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(body["cluster_status"], "Healthy");
    assert_eq!(body["nodes_total"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_disabled_keeps_health_routes_available() {
    let mut config = nodus_config::NodusConfig::default();
    config.admin.password = Some("nodus".into());
    config.observability.metrics_enabled = false;
    let server = TestServer::start_with_config(config).await.unwrap();
    let client = Client::new();
    for (path, expected) in [("metrics", 404), ("healthz", 200), ("readyz", 200)] {
        let response = client
            .get(format!("http://{}/{path}", server.http_addr))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected, "{path}");
    }
}
