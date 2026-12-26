use std::sync::Mutex;

use nodus_testkit::TestServer;
use serde_json::Value;
use tokio_postgres::{Client, Config, NoTls};

async fn login(server: &TestServer, user: &str, password: &str) -> Client {
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(server.pgwire_addr.port())
        .dbname("default")
        .user(user)
        .password(password)
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}

async fn inspector(server: &TestServer, endpoint: &str) -> Vec<Value> {
    reqwest::get(format!("http://{}/api/v1/{endpoint}", server.http_addr))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_diagnostics_keep_passwords_out_of_logs_and_inspectors() {
    let capture = tempfile::NamedTempFile::new().unwrap();
    tracing_subscriber::fmt()
        .with_env_filter("nodus=debug")
        .without_time()
        .with_ansi(false)
        .with_target(false)
        .with_level(false)
        .with_writer(Mutex::new(capture.reopen().unwrap()))
        .init();
    let simple_marker = "disposable-simple-marker";
    let prepared_marker = "disposable-prepared-marker";
    for redact in [true, false] {
        let mut config = nodus_config::NodusConfig::default();
        config.admin.allow_insecure = true;
        config.admin.password = Some("nodus".into());
        config.observability.log_redaction = redact;
        let server = TestServer::start_with_config(config).await.unwrap();
        let admin = login(&server, "nodus", "nodus").await;
        admin
            .batch_execute(&format!(
                "CREATE ROLE sample LOGIN PASSWORD '{simple_marker}'"
            ))
            .await
            .unwrap();
        let sessions = inspector(&server, "sessions").await;
        assert_eq!(sessions[0]["current_query"], "[password statement]");
        drop(login(&server, "sample", simple_marker).await);

        let change = admin
            .prepare(&format!("ALTER ROLE sample PASSWORD '{prepared_marker}'"))
            .await
            .unwrap();
        admin.execute(&change, &[]).await.unwrap();
        let sessions = inspector(&server, "sessions").await;
        assert!(
            sessions
                .iter()
                .any(|s| s["user_name"] == "nodus" && s["current_query"] == "[password statement]")
        );
        drop(login(&server, "sample", prepared_marker).await);

        // Guarantee an entry above the 200 ms threshold independently of how
        // quickly this machine can hash a role password.
        let before = inspector(&server, "queries").await.len();
        admin
            .simple_query(&format!(
                "SELECT pg_sleep(0.3) /* PASSWORD {simple_marker} */"
            ))
            .await
            .unwrap();
        let slow = admin
            .prepare(&format!(
                "SELECT pg_sleep(0.3) /* PASSWORD {prepared_marker} */"
            ))
            .await
            .unwrap();
        admin.query(&slow, &[]).await.unwrap();
        let history = inspector(&server, "queries").await;
        assert!(history.len() >= before + 2);
        assert!(
            history[before..]
                .iter()
                .all(|row| row["sql"] == "[password statement]")
        );
        for row in history {
            assert!(!row.to_string().contains(simple_marker));
            assert!(!row.to_string().contains(prepared_marker));
        }

        admin.simple_query("SELECT 'ordinary-value'").await.unwrap();
        let sessions = inspector(&server, "sessions").await;
        let admin_session = sessions.iter().find(|s| s["user_name"] == "nodus").unwrap();
        assert_eq!(
            admin_session["current_query"],
            if redact {
                "SELECT ?"
            } else {
                "SELECT 'ordinary-value'"
            }
        );
        server.shutdown().await;
    }

    // Isolate startup diagnostics from the SQL statements captured above.
    let startup_offset = capture.as_file().metadata().unwrap().len() as usize;
    TestServer::start_with_config(nodus_config::NodusConfig::default())
        .await
        .unwrap()
        .shutdown()
        .await;
    let logs = std::fs::read_to_string(capture.path()).unwrap();
    let startup_password_messages: Vec<_> = logs[startup_offset..]
        .lines()
        .filter(|line| line.to_ascii_lowercase().contains("password"))
        .collect();
    assert_eq!(
        startup_password_messages,
        ["Set admin.password to enable operator login with a known bootstrap password"]
    );
    assert!(logs.contains("[password statement]"));
    assert!(!logs.contains(simple_marker));
    assert!(!logs.contains(prepared_marker));
}
