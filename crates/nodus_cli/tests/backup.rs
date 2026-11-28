use nodus_testkit::TestServer;
use reqwest::StatusCode;
use serde_json::Value;
use std::process::{Command, Output};

fn backup(args: &[&str], addr: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nodus_cli"))
        .arg("backup")
        .args(args)
        .args(["--addr", addr])
        .output()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verification_failures_reach_http_cli_and_audit() {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path().join("repository");
    let mut config = nodus_config::NodusConfig::default();
    config.admin.password = Some("nodus".into());
    config.admin.allow_insecure = true;
    config.backup.repository_uri = format!("file://{}", repository.display());
    let server = TestServer::start_with_config(config).await.unwrap();
    let addr = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let backups = format!("{addr}/api/v1/backups");
    let empty = backup(&["list"], &addr);
    assert!(empty.status.success());
    assert_eq!(String::from_utf8_lossy(&empty.stdout).trim(), "No backups.");

    let manifest: Value = http
        .post(&backups)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = manifest["backup_id"].as_str().unwrap();
    assert!(backup(&["verify", "--id", id], &addr).status.success());
    assert!(
        !backup(&["verify", "--id", "missing-backup"], &addr)
            .status
            .success()
    );
    let object = repository.join(id).join("data/catalog.json");
    std::fs::remove_file(&object).unwrap();
    for corrupt in [false, true] {
        if corrupt {
            std::fs::write(&object, b"changed").unwrap();
        }
        let url = format!("{backups}/{id}/verify");
        let response = http.post(&url).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["verified"], false);
        let reason = body["error"].as_str().unwrap();
        assert!(reason.contains("data/catalog.json"), "{reason}");
        if corrupt {
            assert!(reason.contains("checksum mismatch"), "{reason}");
        }
        let failed = backup(&["verify", "--id", id], &addr);
        assert!(!failed.status.success());
        assert!(String::from_utf8_lossy(&failed.stderr).contains(reason));
    }
    let events: Vec<Value> = http
        .get(format!("{addr}/api/v1/audit?result=Failure"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let reason = format!("POST /api/v1/backups/{id}/verify");
    assert_eq!(
        events
            .iter()
            .filter(|event| event["reason"] == reason && event["result"] == "Failure")
            .count(),
        4
    );

    // An installed repository that cannot be enumerated must not look empty.
    std::fs::rename(&repository, temp.path().join("saved")).unwrap();
    std::fs::write(&repository, b"not a directory").unwrap();
    assert_eq!(
        http.get(&backups).send().await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let failed = backup(&["list"], &addr);
    assert!(!failed.status.success());
    assert!(failed.stdout.is_empty());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_rejects_unsuccessful_verification_from_older_servers() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let router = axum::Router::new().route(
        "/api/v1/backups/b/verify",
        axum::routing::post(|| async {
            axum::Json(serde_json::json!({"verified":false,"error":"checksum mismatch"}))
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let failed = backup(&["verify", "--id", "b"], &addr);
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("checksum mismatch"));
    task.abort();
}
