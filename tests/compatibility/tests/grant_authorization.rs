//! SQL GRANT preflights every privilege and target before publishing grants.

use nodus_testkit::TestServer;
use tokio_postgres::{Client, NoTls};

async fn connect(server: &TestServer, user: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={} port={} user={user} password=nodus dbname=default",
            server.pgwire_addr.ip(),
            server.pgwire_addr.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move { connection.await.unwrap() });
    client
}

async fn fixture() -> (TestServer, Client, Client) {
    let server = TestServer::start_with_transactional_ddl().await.unwrap();
    let admin = connect(&server, "nodus").await;
    admin
        .batch_execute(
            "CREATE ROLE delegator LOGIN PASSWORD 'nodus';
         CREATE ROLE recipient LOGIN PASSWORD 'nodus';
         CREATE ROLE recipient2 LOGIN PASSWORD 'nodus';
         CREATE ROLE owner_role LOGIN PASSWORD 'nodus';
         CREATE TABLE grant_a (id INT PRIMARY KEY, v INT);
         CREATE TABLE grant_b (id INT PRIMARY KEY, v INT);
         INSERT INTO grant_a VALUES (1, 10);
         GRANT SELECT ON grant_a TO delegator WITH GRANT OPTION;",
        )
        .await
        .unwrap();
    let delegator = connect(&server, "delegator").await;
    (server, admin, delegator)
}

async fn no_recipient_grants(admin: &Client) {
    let count: i64 = admin
        .query_one(
            "SELECT COUNT(*) FROM information_schema.table_privileges
         WHERE grantee IN ('recipient', 'recipient2') AND table_name IN ('grant_a', 'grant_b')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 0, "a rejected GRANT must not publish any privileges");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn role_attribute_delegation_rechecks_authority_at_execution() {
    let server = TestServer::start_with_transactional_ddl().await.unwrap();
    let admin = connect(&server, "nodus").await;
    admin
        .batch_execute("CREATE ROLE role_admin LOGIN PASSWORD 'nodus' CREATEROLE CREATEDB")
        .await
        .unwrap();
    let delegated = connect(&server, "role_admin").await;
    let statement = delegated
        .prepare("CREATE ROLE db_creator CREATEDB")
        .await
        .unwrap();
    admin
        .batch_execute("ALTER ROLE role_admin NOCREATEDB")
        .await
        .unwrap();
    let error = delegated.execute(&statement, &[]).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42501");
    let count: i64 = admin
        .query_one(
            "SELECT COUNT(*) FROM pg_roles WHERE rolname = 'db_creator'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 0);
    delegated
        .batch_execute("CREATE ROLE db_creator LOGIN")
        .await
        .unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_privileges_cannot_escalate_delegation() {
    let (server, admin, delegator) = fixture().await;
    for privileges in ["SELECT, UPDATE", "UPDATE, SELECT", "ALL"] {
        let error = delegator
            .batch_execute(&format!(
                "GRANT {privileges} ON grant_a TO recipient, recipient2"
            ))
            .await
            .expect_err("SELECT grant option cannot delegate UPDATE");
        assert_eq!(error.code().unwrap().code(), "42501");
        no_recipient_grants(&admin).await;
    }
    let recipient = connect(&server, "recipient").await;
    assert!(
        recipient
            .batch_execute("UPDATE grant_a SET v = 99")
            .await
            .is_err()
    );
    let value: i32 = admin
        .query_one("SELECT v FROM grant_a", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(value, 10);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unauthorized_later_target_leaves_no_partial_grants() {
    let (server, admin, delegator) = fixture().await;
    for statement in [
        "GRANT SELECT ON grant_a, grant_b TO recipient, recipient2",
        "GRANT SELECT ON ALL TABLES IN SCHEMA public TO recipient, recipient2",
    ] {
        let error = delegator
            .batch_execute(statement)
            .await
            .expect_err("delegator has no grant option on grant_b");
        assert_eq!(error.code().unwrap().code(), "42501");
        no_recipient_grants(&admin).await;
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_later_privilege_leaves_no_partial_grants() {
    let (server, admin, delegator) = fixture().await;
    assert!(
        delegator
            .batch_execute("GRANT SELECT, USAGE ON TABLE grant_a TO recipient, recipient2")
            .await
            .is_err()
    );
    no_recipient_grants(&admin).await;
    let public_before: i64 = admin
        .query_one(
            "SELECT COUNT(*) FROM pg_roles WHERE rolname = 'public'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        delegator
            .batch_execute("GRANT SELECT, UPDATE ON grant_a TO PUBLIC")
            .await
            .is_err()
    );
    assert!(
        delegator
            .batch_execute("GRANT SELECT ON grant_a TO PUBLIC, no_such_recipient")
            .await
            .is_err()
    );
    let public_after: i64 = admin
        .query_one(
            "SELECT COUNT(*) FROM pg_roles WHERE rolname = 'public'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(public_before, public_after, "denial must not create PUBLIC");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_all_without_grant_option_cannot_delegate() {
    let (server, admin, delegator) = fixture().await;
    admin
        .batch_execute("REVOKE ALL ON grant_a FROM delegator; GRANT ALL ON grant_a TO delegator")
        .await
        .unwrap();
    let error = delegator
        .batch_execute("GRANT SELECT ON grant_a TO recipient")
        .await
        .expect_err("object ALL does not include grant management");
    assert_eq!(error.code().unwrap().code(), "42501");
    no_recipient_grants(&admin).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inherited_grant_options_allow_all_and_are_rechecked_after_revoke() {
    let (server, admin, delegator) = fixture().await;
    admin
        .batch_execute(
            "REVOKE ALL ON grant_a FROM delegator;
         CREATE ROLE grant_holder;
         GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
             ON grant_a, grant_b TO grant_holder WITH GRANT OPTION;
         GRANT grant_holder TO delegator;",
        )
        .await
        .unwrap();
    delegator
        .batch_execute("GRANT ALL ON grant_a, grant_b TO recipient WITH GRANT OPTION")
        .await
        .unwrap();
    let recipient = connect(&server, "recipient").await;
    let error = recipient
        .batch_execute("DROP TABLE grant_a")
        .await
        .expect_err("delegated ALL data privileges do not convey ownership");
    assert_eq!(error.code().unwrap().code(), "42501");
    recipient
        .batch_execute("UPDATE grant_a SET v = 20; GRANT SELECT ON grant_a TO recipient2")
        .await
        .unwrap();
    let reader = connect(&server, "recipient2").await;
    assert_eq!(
        reader
            .query_one("SELECT v FROM grant_a", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        20
    );
    admin
        .batch_execute("REVOKE ALL ON grant_a FROM recipient2")
        .await
        .unwrap();
    let prepared = delegator
        .prepare("GRANT SELECT ON grant_a TO recipient2")
        .await
        .unwrap();
    admin
        .batch_execute("REVOKE GRANT OPTION FOR SELECT ON grant_a FROM grant_holder")
        .await
        .unwrap();
    let error = delegator
        .execute(&prepared, &[])
        .await
        .expect_err("revocation must affect prepared execution");
    assert_eq!(error.code().unwrap().code(), "42501");
    assert!(reader.query("SELECT v FROM grant_a", &[]).await.is_err());
    delegator
        .batch_execute("GRANT SELECT ON grant_b TO recipient2")
        .await
        .unwrap();
    assert!(
        reader
            .query("SELECT * FROM grant_b", &[])
            .await
            .unwrap()
            .is_empty()
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owner_and_superuser_can_grant_without_explicit_grant_options() {
    let (server, admin, _delegator) = fixture().await;
    admin
        .batch_execute(
            "ALTER TABLE grant_a OWNER TO owner_role;
         CREATE ROLE sql_admin LOGIN SUPERUSER PASSWORD 'nodus';",
        )
        .await
        .unwrap();
    let owner = connect(&server, "owner_role").await;
    owner
        .batch_execute("GRANT SELECT, UPDATE ON grant_a TO recipient")
        .await
        .unwrap();
    let superuser = connect(&server, "sql_admin").await;
    superuser
        .batch_execute("GRANT SELECT ON grant_b TO recipient2")
        .await
        .unwrap();
    let recipient = connect(&server, "recipient").await;
    recipient
        .batch_execute("UPDATE grant_a SET v = 30")
        .await
        .unwrap();
    assert_eq!(
        recipient
            .query_one("SELECT v FROM grant_a", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        30
    );
    let recipient2 = connect(&server, "recipient2").await;
    assert!(
        recipient2
            .query("SELECT * FROM grant_b", &[])
            .await
            .unwrap()
            .is_empty()
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncate_and_references_require_their_own_privileges() {
    let (server, admin, delegator) = fixture().await;
    admin
        .batch_execute(
            "GRANT DELETE ON grant_a TO delegator; GRANT CREATE ON SCHEMA public TO delegator",
        )
        .await
        .unwrap();
    let child = "CREATE TABLE child_ref (id INT PRIMARY KEY, parent_id INT REFERENCES grant_a(id))";
    for sql in ["TRUNCATE grant_a", child] {
        let err = delegator.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "42501", "{err:?}");
    }
    admin
        .batch_execute("GRANT TRUNCATE, REFERENCES ON grant_a TO delegator")
        .await
        .unwrap();
    delegator.batch_execute("TRUNCATE grant_a").await.unwrap();
    delegator.batch_execute(child).await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schema_create_is_separate_from_ownership() {
    let (server, admin, delegator) = fixture().await;
    admin.batch_execute("CREATE SCHEMA shared; GRANT CREATE, USAGE ON SCHEMA shared TO delegator; GRANT ALL ON grant_a TO delegator").await.unwrap();
    delegator.batch_execute("CREATE TABLE shared.mine (id INT); INSERT INTO shared.mine VALUES (1); ALTER TABLE shared.mine ADD COLUMN v INT").await.unwrap();
    for sql in [
        "DROP TABLE grant_a",
        "ALTER TABLE grant_a OWNER TO delegator",
        "ALTER TABLE shared.mine OWNER TO recipient",
        "ALTER SCHEMA shared OWNER TO delegator",
        "DROP SCHEMA shared CASCADE",
    ] {
        let error = delegator.batch_execute(sql).await.unwrap_err();
        assert_eq!(error.code().unwrap().code(), "42501", "{sql} {error:?}");
    }
    delegator
        .batch_execute("DROP TABLE shared.mine")
        .await
        .unwrap();
    admin.batch_execute("DROP SCHEMA shared").await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn noinherit_preserves_membership_but_requires_set_role() {
    let (server, admin, _) = fixture().await;
    admin.batch_execute("CREATE ROLE reader; GRANT SELECT ON grant_a TO reader; GRANT reader TO recipient; ALTER ROLE recipient NOINHERIT").await.unwrap();
    let client = connect(&server, "recipient").await;
    let sql = "SELECT id FROM grant_a";
    let err = client.batch_execute(sql).await.unwrap_err();
    assert_eq!(err.code().unwrap().code(), "42501");
    let row = client.query_one("SELECT pg_has_role('recipient', 'reader', 'MEMBER'), pg_has_role('recipient', 'reader', 'USAGE')", &[]).await.unwrap();
    assert!(row.get::<_, bool>(0));
    assert!(!row.get::<_, bool>(1));
    client.batch_execute("SET ROLE reader").await.unwrap();
    client.batch_execute(sql).await.unwrap();
    client.batch_execute("RESET ROLE").await.unwrap();
    admin
        .batch_execute("ALTER ROLE recipient INHERIT")
        .await
        .unwrap();
    client.batch_execute(sql).await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequence_access_is_checked_before_mutation_and_after_revoke() {
    let (server, admin, user) = fixture().await;
    admin.batch_execute("CREATE SEQUENCE ticket").await.unwrap();
    let next = "SELECT nextval('ticket')";
    let set = "SELECT setval('ticket', 20)";
    for sql in [next, set] {
        let err = user.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "42501", "{err:?}");
    }
    admin
        .batch_execute("GRANT USAGE ON SEQUENCE ticket TO delegator")
        .await
        .unwrap();
    assert_eq!(user.query_one(next, &[]).await.unwrap().get::<_, i64>(0), 1);
    user.batch_execute("SELECT currval('ticket'), lastval()")
        .await
        .unwrap();
    assert!(user.batch_execute(set).await.is_err());
    admin.batch_execute("REVOKE USAGE ON SEQUENCE ticket FROM delegator; GRANT UPDATE ON SEQUENCE ticket TO delegator").await.unwrap();
    for sql in ["SELECT currval('ticket')", "SELECT lastval()"] {
        let err = user.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "42501", "{err:?}");
    }
    user.batch_execute(set).await.unwrap();
    assert_eq!(
        user.query_one(next, &[]).await.unwrap().get::<_, i64>(0),
        21
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schema_usage_and_database_temp_are_independent() {
    let (server, admin, user) = fixture().await;
    admin.batch_execute("CREATE SCHEMA restricted; CREATE TABLE restricted.demo (id INT); GRANT SELECT ON restricted.demo TO delegator; REVOKE TEMP ON DATABASE \"default\" FROM PUBLIC").await.unwrap();
    let select = "SELECT * FROM restricted.demo";
    let temporary = "CREATE TEMP TABLE temp_test(id INT)";
    for sql in [select, temporary] {
        let err = user.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "42501", "{err:?}");
    }
    admin.batch_execute("GRANT USAGE ON SCHEMA restricted TO delegator; GRANT TEMP ON DATABASE \"default\" TO delegator").await.unwrap();
    user.batch_execute(select).await.unwrap();
    user.batch_execute(temporary).await.unwrap();
    admin
        .batch_execute("REVOKE USAGE ON SCHEMA restricted FROM delegator")
        .await
        .unwrap();
    assert!(user.batch_execute(select).await.is_err());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_object_pages_and_functions_respect_ownership() {
    let (server, admin, owner) = fixture().await;
    let other = connect(&server, "recipient").await;
    owner
        .batch_execute("SELECT lo_from_bytea(90001, 'abc'::bytea)")
        .await
        .unwrap();
    for sql in [
        "SELECT lo_get(90001)",
        "SELECT lo_put(90001,0,'x'::bytea)",
        "SELECT lo_open(90001,262144)",
        "SELECT lo_unlink(90001)",
    ] {
        let err = other.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "42501", "{sql} {err:?}");
    }
    let count = "SELECT count(*) FROM pg_largeobject WHERE loid=90001";
    for (client, n) in [(&other, 0), (&owner, 1), (&admin, 1)] {
        assert_eq!(
            client.query_one(count, &[]).await.unwrap().get::<_, i64>(0),
            n
        );
    }
    admin
        .batch_execute("SELECT lo_put(90001,3,'d'::bytea)")
        .await
        .unwrap();
    owner
        .batch_execute("SELECT lo_unlink(90001)")
        .await
        .unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_role_edits_fail_before_first_publication() {
    let server = TestServer::start().await.unwrap();
    let admin = connect(&server, "nodus").await;
    for sql in [
        "CREATE ROLE group_one",
        "CREATE ROLE group_two",
        "CREATE ROLE recipient",
        "CREATE TABLE grant_a (id INT PRIMARY KEY)",
        "GRANT SELECT ON grant_a TO recipient WITH GRANT OPTION",
        "GRANT UPDATE ON grant_a TO recipient",
    ] {
        admin.batch_execute(sql).await.unwrap();
    }
    for sql in [
        "GRANT group_one, group_two TO recipient",
        "DROP ROLE group_one, group_two",
        "REVOKE SELECT, UPDATE ON grant_a FROM recipient",
        "REVOKE GRANT OPTION FOR SELECT ON grant_a FROM recipient",
        "GRANT INSERT, DELETE ON grant_a TO recipient",
    ] {
        let err = admin.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "0A000", "{sql}: {err:?}");
    }
    let row = admin.query_one("SELECT pg_has_role('recipient', 'group_one', 'MEMBER'), pg_has_role('recipient', 'group_two', 'MEMBER')", &[]).await.unwrap();
    assert!(!row.get::<_, bool>(0));
    assert!(!row.get::<_, bool>(1));
    let grants = admin.query("SELECT privilege_type, is_grantable FROM information_schema.table_privileges WHERE table_name = 'grant_a' AND grantee = 'recipient' ORDER BY privilege_type", &[]).await.unwrap();
    assert_eq!(grants.len(), 2);
    assert_eq!(grants[0].get::<_, String>(0), "SELECT");
    assert_eq!(grants[0].get::<_, String>(1), "YES");
    assert_eq!(grants[1].get::<_, String>(0), "UPDATE");
    admin
        .batch_execute("GRANT group_one TO recipient")
        .await
        .unwrap();
    let err = admin
        .batch_execute("REVOKE group_one, group_two FROM recipient")
        .await;
    // The second membership is absent, so the single effective edit is safe.
    err.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn role_edit_batches_follow_transaction_and_savepoint_boundaries() {
    let (server, admin, _) = fixture().await;
    let observer = connect(&server, "nodus").await;
    admin
        .batch_execute("CREATE ROLE group_one; CREATE ROLE group_two")
        .await
        .unwrap();
    admin.batch_execute("BEGIN; GRANT group_one, group_two TO recipient; GRANT SELECT, SELECT, UPDATE ON grant_a TO recipient, recipient; SAVEPOINT keep; REVOKE ALL ON grant_a FROM recipient; DROP ROLE group_one, group_two; ROLLBACK TO keep").await.unwrap();
    no_recipient_grants(&observer).await;
    let members = "SELECT pg_has_role('recipient', 'group_one', 'MEMBER'), pg_has_role('recipient', 'group_two', 'MEMBER')";
    let row = observer.query_one(members, &[]).await.unwrap();
    assert!(!row.get::<_, bool>(0));
    assert!(!row.get::<_, bool>(1));
    admin.batch_execute("COMMIT").await.unwrap();
    let row = observer.query_one(members, &[]).await.unwrap();
    assert!(row.get::<_, bool>(0));
    assert!(row.get::<_, bool>(1));
    let grants = observer.query("SELECT privilege_type FROM information_schema.table_privileges WHERE table_name = 'grant_a' AND grantee = 'recipient'", &[]).await.unwrap();
    assert_eq!(grants.len(), 2);
    admin.batch_execute("REVOKE ALL ON grant_a FROM recipient; REVOKE group_one, group_two FROM recipient; DROP ROLE group_one, group_two").await.unwrap();
    no_recipient_grants(&observer).await;
    let count = observer
        .query_one(
            "SELECT count(*) FROM pg_roles WHERE rolname IN ('group_one', 'group_two')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(count.get::<_, i64>(0), 0);
    server.shutdown().await;
}
