//! End-to-end SCRAM-SHA-256 authentication coverage driven by a real PostgreSQL
//! client (`tokio-postgres`). The server only advertises SASL/SCRAM-SHA-256, so a
//! successful connection proves the full challenge/response — including the
//! server-signature the client verifies — works against an actual driver. This
//! runs in-process (no JVM), so it always exercises the live auth code.

use nodus_testkit::TestServer;
use tokio_postgres::NoTls;

async fn try_connect(server: &TestServer, user: &str, password: &str) -> Result<(), String> {
    let conn_str = format!(
        "host={} port={} user={user} password={password} dbname=default",
        server.pgwire_addr.ip(),
        server.pgwire_addr.port(),
    );
    match tokio_postgres::connect(&conn_str, NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            // A live, authenticated session must serve a trivial query.
            client
                .simple_query("SELECT 1;")
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        }
        Err(e) => Err(e.to_string()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scram_accepts_correct_password_and_rejects_wrong_one() {
    let server = TestServer::start().await.expect("server starts");

    // The default superuser password set by `TestServer` is `nodus`.
    try_connect(&server, "nodus", "nodus")
        .await
        .expect("SCRAM auth should succeed with the correct password");

    let wrong = try_connect(&server, "nodus", "not-the-password").await;
    assert!(
        wrong.is_err(),
        "SCRAM auth must reject an incorrect password"
    );

    let unknown = try_connect(&server, "ghost", "whatever").await;
    assert!(unknown.is_err(), "SCRAM auth must reject an unknown user");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn login_observes_role_expiry_connection_limit_and_cleared_password() {
    let server = TestServer::start_with_transactional_ddl().await.unwrap();
    let open = |user: &str| {
        format!(
            "host={} port={} user={user} password=nodus dbname=default",
            server.pgwire_addr.ip(),
            server.pgwire_addr.port()
        )
    };
    let (admin, connection) = tokio_postgres::connect(&open("nodus"), NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    admin.batch_execute("CREATE ROLE limited LOGIN PASSWORD 'nodus' CONNECTION LIMIT 1 VALID UNTIL '2999-01-01'").await.unwrap();
    let (first, session) = tokio_postgres::connect(&open("limited"), NoTls)
        .await
        .unwrap();
    let session = tokio::spawn(session);
    assert!(try_connect(&server, "limited", "nodus").await.is_err());
    drop(first);
    session.await.unwrap().unwrap();
    try_connect(&server, "limited", "nodus").await.unwrap();
    admin
        .batch_execute("ALTER ROLE limited CONNECTION LIMIT -1 VALID UNTIL '2000-01-01T00:00:00Z'")
        .await
        .unwrap();
    assert!(try_connect(&server, "limited", "nodus").await.is_err());
    admin
        .batch_execute("ALTER ROLE limited VALID UNTIL 'infinity'")
        .await
        .unwrap();
    try_connect(&server, "limited", "nodus").await.unwrap();
    admin
        .batch_execute("ALTER ROLE limited PASSWORD NULL")
        .await
        .unwrap();
    assert!(try_connect(&server, "limited", "nodus").await.is_err());
    let denied = admin
        .batch_execute("ALTER ROLE nodus NOLOGIN")
        .await
        .unwrap_err();
    assert_eq!(denied.code().unwrap().code(), "0A000");
    server.shutdown().await;
}
