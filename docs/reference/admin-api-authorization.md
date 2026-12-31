# Admin API authorization

Every route under `/api/v1/` is authenticated, mapped to a privilege, and — when
it mutates state — audited. The liveness endpoints (`/healthz`, `/readyz`) and
`/metrics` are outside this path.

## Authentication schemes

| Scheme | Header | Resolves to |
| --- | --- | --- |
| Admin token | `Authorization: Bearer <admin.token>` | The `nodus` superuser principal. The token is compared in constant time. |
| Database credentials | `Authorization: Basic <base64(user:password)>` | The authenticated database user. |
| None | *(no header)* | `401 Unauthorized`, unless `[admin] token` is unset **and** `[admin] allow_insecure = true`, in which case the request runs as the `nodus` superuser. |

The anonymous fallback is deliberately narrow: an unauthenticated request is
never silently elevated to superuser just because it arrived on loopback. A
configuration that binds the admin port beyond loopback without a token is
rejected at startup unless `allow_insecure` is set explicitly.

An invalid token, an undecodable Basic header, or credentials that fail
authentication all return `401 Unauthorized`.

## Internal Raft routes (`/raft/...`)

The inter-node Raft endpoints (consensus RPCs, forwarded writes, read-index
probes) are authenticated too, because a forwarded write can carry shard-map
and transaction commands:

- When `cluster.raft_listen_addr` is **unset** (the default), the Raft routes
  share the public HTTP listener and require the admin bearer token — the same
  credential as `/api/v1/*`. Internode RPCs and forwarded writes attach it
  automatically. With no token configured, anonymous Raft access is possible
  only under the same explicit `[admin] allow_insecure = true` opt-in that
  opens the admin API; otherwise every Raft request is refused with `401`.
- When `cluster.raft_listen_addr` **is** set, the dedicated peer listener
  speaks mandatory client-certificate mTLS (`cluster.tls`), and the
  cluster-CA-signed certificate is the peer credential — no bearer token is
  required there, so rolling upgrades that mix with older binaries (which
  present certificates but no token) keep working. A dedicated listener
  *without* `cluster.tls` falls back to the bearer-token requirement above.

> **Rolling-upgrade caveat.** Binaries from before Raft-route authentication
> never send a bearer token. On the **shared** listener (no
> `cluster.raft_listen_addr`), an upgraded node therefore refuses old peers'
> votes/appends with `401` while versions are mixed — quorum can stall
> mid-upgrade. Before rolling a token-configured cluster onto a release with
> Raft-route auth, move internode traffic to the dedicated mTLS listener
> (`cluster.raft_listen_addr` + `cluster.tls`), whose certificate credential
> needs no token. If you cannot, plan for a Raft availability gap and upgrade
> fast enough that a quorum of upgraded nodes forms quickly (new → old traffic
> still works, since old servers ignore the header).

The configured bootstrap password (`admin.password`) is an operator credential
for `nodus`, shared by SQL SCRAM authentication and HTTP Basic authentication.
New logins resolve the current catalog identity only if it is an active global
user named `nodus` with a direct `ALL` grant on `System`. This allows a node to
keep accepting bootstrap logins after a Raft snapshot replaces its locally
created administrator ID with the cluster's ID. Login never creates that user
or restores its grants. Removing the user or revoking that grant disables new
bootstrap password logins while the server is running; the existing startup
bootstrap still creates/grants the administrator when the server restarts.

Set `admin.password` (or `NODUS_ADMIN__PASSWORD`) to use a known bootstrap
password. When it is unset, the server generates a random password at startup
and keeps it out of the logs.

For the configured bootstrap user, SQL password changes and NOLOGIN return
`0A000`. Rotate `admin.password` on all nodes through deployment configuration.
Ordinary SQL roles can clear their password verifier with `ALTER ROLE ...
PASSWORD NULL`. A role administrator must have authority to alter the role.

New logins check VALID UNTIL. Dates and offset-free ISO timestamps use UTC,
explicit offsets identify an instant and `infinity` removes the expiration.
The connection limit is per server process and principal. A limit of -1 is
unlimited. The check and admission of a pgwire connection share the session
registry lock. Superuser roles are exempt. Existing sessions remain active.

Statement tracing at debug level, `/api/v1/sessions`, and `/api/v1/queries`
use the same SQL display text. With the default `observability.log_redaction = true`,
it shows keywords and punctuation, masks literals and identifiers, and omits
comments. Setting it to `false` exposes ordinary SQL text to these diagnostics.
In either mode, SQL containing the text `password` (case-insensitive) is shown
as `[password statement]`, and SQL over 16 KiB is shown as `[large SQL statement]`.

Ordinary passwords remain bound to immutable principal IDs. Deleting a user or
replacing it with a same-name user does not transfer its password. Existing SQL
sessions also keep their original IDs and subsequent privileged operations must
pass authorization against the current catalog. Reconnect after snapshot identity
replacement. These rules do not change the separate admin-token mechanism.

## Database-scoped SQL identities

A SQL startup request names an existing database. If the startup packet omits
one, NodusDB uses `default`; an unknown database is rejected. A principal with a
`database_id` can authenticate only against that database, while a global
principal is not restricted to one database.

The server assigns each connection its session ID. Startup parameter names
beginning with `nodus_` are reserved, including case variants and settings in
the startup `options` field. The server rejects these with SQLSTATE `08P01`
before registering a session.

Authorization uses the database recorded at login. Database-scoped roles,
grants, ownership, and system-wide `ALL` grants contribute only in their own
database, including when they are inherited through another role. Global roles
and `PUBLIC` grants remain applicable in every database. An existing session
keeps its original principal and database identity; reconnect to pick up a
replacement identity or a different database.

## Container and sequence privileges

New SQL connections require CONNECT on the selected database. Creating a
temporary relation requires TEMP. Accessing a named persistent relation
requires USAGE on its schema as well as the object privilege. The initial
database grants PUBLIC the CONNECT and TEMP privileges and USAGE on the public
schema. Starting the node again leaves revoked grants absent.

**Before upgrading an existing store**, inspect the grants on the database
and each schema. In particular, older stores may lack the PUBLIC grant on the
public schema. Grant CONNECT, TEMP and schema USAGE to the intended roles.
For example, to allow a reader to connect and resolve names in the public
schema, an administrator can run the following SQL.

```sql
GRANT CONNECT ON DATABASE "default" TO reader;
GRANT USAGE ON SCHEMA public TO reader;
```

Sequence functions check privileges when executed. `nextval` requires USAGE
or UPDATE, `setval` requires UPDATE and `currval` and `lastval` require USAGE
or SELECT. The pgwire metadata probes leave sequence values unchanged.

## Large objects

New large objects record the effective role as their owner. Access to page
data, descriptors and deletion requires that owner, its inherited privileges
or a system administrator. The metadata catalog still lists the objects.
Per-object GRANT and REVOKE are unsupported.

Version 2 of the large-object metadata JSON retains the size and display OID
and adds a version and the owner's immutable principal ID. A legacy record
with only a display OID is accessible to system administrators. Older writers
can discard the owner ID on resize. Upgrade all SQL nodes before relying on
owner checks or creating objects for ordinary roles.

## SQL privilege delegation

A role with `CREATEROLE` can create ordinary login and group roles. Only a
superuser can create a role with `SUPERUSER`, `REPLICATION`, or `BYPASSRLS`,
or change those attributes on an existing role. A delegated role administrator
must also hold `CREATEDB` to confer it on a new role or change it on a role
they administer. A denied attribute request returns SQLSTATE `42501` before
the catalog change.

SQL `GRANT` validates every requested privilege, target, and grantee before
publishing grants. The caller must own the target, hold explicit authority to
manage grants on the target or globally, be a superuser, or hold the grant option
for every requested privilege. Ordinary object `ALL` privileges do not include grant
management. Delegating `ALL` requires grant options for all privileges supported
by that object kind, and publishes those explicit privileges instead of a
wildcard grant. New table `ALL` grants confer neither ownership nor destructive
DDL authority. `TEMP` and `TEMPORARY` name the same database privilege.

Creating a SQL table, view or schema records its owner. The effective role
owns a new object unless an explicit schema authorization names another role.
Before catalog transactions are enabled, table creation and owner assignment
are separate catalog writes. Legacy ownerless objects require a superuser to
assign an owner. Altering or dropping a relation or schema requires ownership
or superuser authority. A schema CREATE grant permits creating objects there.
TRUNCATE and REFERENCES require their respective privileges.

NOINHERIT stops automatic privilege inheritance at that role. Membership still
permits an explicit SET ROLE. This model uses the current role attribute for
all its memberships. It does not store per-membership inheritance flags.
Multi-target REVOKE, DROP ROLE and role membership grants validate the request
before changing the catalog. Legacy publication can still fail between writes.

Existing object wildcard grants remain readable and are not rewritten
automatically. An owner or grant administrator can replace a legacy wildcard by
revoking it and regranting the intended object privileges.

An unauthorized request fails with SQLSTATE `42501` and publishes no grants,
including on earlier authorized targets or to earlier grantees. An invalid
privilege or grantee also fails before grants are published. NodusDB rejects the
whole request when any requested privilege cannot be delegated. These guarantees
cover preflight failures; they do not make catalog publication transactional
across storage failures.

Grant options inherited through roles apply only in those roles' database scope.
`PUBLIC` grants confer access without delegation authority. Prepared execution
checks current authorization, so revoking a grant option prevents later
delegation through an already prepared statement. Audit events record the final
allow or deny decision, including authorization through grant options.

### Updatable views and role DDL authorization

An automatically updatable view checks privileges on both the view and its base
table:

- View `UPDATE` and `DELETE` require `UPDATE` or `DELETE` on the view, plus
  `SELECT` and `UPDATE` (or `DELETE`) on the base table. All checks run before
  base rows are scanned, even when the view selects only plain columns. View
  `RETURNING` also requires `SELECT` on the view.
- View `INSERT` requires `INSERT` on the view and `INSERT` on the base table it
  writes. `ON CONFLICT DO UPDATE` also requires `UPDATE` on the base table;
  `ON CONFLICT DO NOTHING` does not. View `RETURNING` requires `SELECT` on the
  view.

On plain tables, `INSERT ... ON CONFLICT DO UPDATE` requires both `INSERT` and
`UPDATE` on the target table (`DO NOTHING` requires only `INSERT`). `RETURNING`
on `INSERT`, `UPDATE`, `DELETE`, and `MERGE` requires `SELECT` on the target
table in addition to the statement's write privileges; statements without
`RETURNING` do not add that `SELECT` requirement.

SQL role and membership DDL (`CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE` of
role membership, and `SET`/`RESET` of `ROLE` or `SESSION AUTHORIZATION`) records
one audit event per statement with result `Success`, `Denied` (authorization
denial), or `Failure` (other execution error). These events name the action and
target role names only — never SQL text, passwords, or password verifiers.
Allowed plain `SELECT` authorization decisions record no audit event; denied
reads are still audited as `Denied`.

## Route privileges

Admin route checks use cluster scope. A database named in the request
cannot expand the caller's administrative privileges. For callers with
`ReadAudit`, `GET /api/v1/authz/explain` accepts `database` and `schema`
alongside `table`. These default to `default` and `public`. The explanation
uses the resolved table's database ID for the subject's authorization check.
A missing relation returns a negative decision. Omitting `table` requests
a cluster-wide decision.

| Route prefix | Required action |
| --- | --- |
| `/api/v1/sessions` | `ManageSessions` |
| `/api/v1/audit` | `ReadAudit` |
| `/api/v1/authz/explain` | `ReadAudit` |
| `/api/v1/queries` | `ReadAudit` |
| `/api/v1/roles` | `ManageGrants` |
| `/api/v1/grants` | `ManageGrants` |
| `/api/v1/backups` | `ManageBackups` |
| `/api/v1/import` | `ManageBackups` |
| `/api/v1/upgrade` | `ManageUpgrades` |
| `/api/v1/shards` | `ManageShards` |
| `/api/v1/catalog` | `ManageShards` |
| `/api/v1/node` | `ManageNode` |
| `/api/v1/cluster` | `ManageCluster` |
| any other `/api/v1/` path | — request is refused with `403 Forbidden` |

Authorization is deny-by-default: an unmapped path has no action to check, so it
is refused rather than allowed.

## Status codes

| Code | Meaning |
| --- | --- |
| `401 Unauthorized` | No credentials, or credentials that failed authentication. |
| `403 Forbidden` | Authenticated, but the principal lacks the required action — or the path maps to no known action. |
| `500 Internal Server Error` | The authorization engine itself failed. |
| `503 Service Unavailable` | The audit search failed. The response has code `audit_unavailable` and omits record contents and file paths. |

## Auditing

Every mutating request — anything other than `GET`, `HEAD`, or `OPTIONS` —
records an audit event carrying the actor, the action, the method and path, and
the result. The authorization middleware also records denied reads as
`Denied` with the reason. It omits query strings. Successful reads do not
generate audit events. Authentication failures occur before authorization.

`GET /api/v1/audit` returns an empty array for a successful search with no
matches. If reading or decoding a segment fails, the whole search returns
`503`. Check the server logs and the configured audit files before retrying.

The default in-memory audit sink retains the most recent 10,000 events per
process. Set `audit.file_path` for a persistent trail with file rotation. On
Unix, the server creates new files with mode `0600` subject to the process
umask. Existing files retain their permissions. Check the live file and
rotated segments when upgrading, including access for log collectors. If an
audit write fails, the server emits an error log with the event ID, actor and
sink error. The operation keeps its own result so clients can distinguish a
completed mutation from one that needs retrying.

## Cluster membership: join, remove, drain

Membership mutations live under `/api/v1/cluster` (`ManageCluster`) and are
audited like every other mutation.

- `POST /api/v1/cluster/join` — adds a node (`node_id`, `raft_advertise_addr`)
  to the meta group. Idempotent; retryable `503` until the meta leader is
  reachable.
- `POST /api/v1/cluster/remove` — expels a permanently dead node (`node_id`)
  from cluster membership: the meta group's voter set shrinks with
  `retain = false` (the roster reconcile reads, so the node is never folded
  back in), and every data group this node leads is shrunk in the same call;
  groups led by other live nodes converge on their leaders' next reconcile
  pass. The target is never contacted, so a dead node cannot block its own
  expulsion. Guards: `404` for a node that is not a member, `409` when asked to
  remove the node serving the request (issue the removal against a surviving
  peer), when it would remove the last meta voter, or while an upgrade has
  frozen the roster (`Idle` phase required); `503` when this node is not the
  meta leader. Removal does **not** move data — shard placements are unchanged,
  so shards whose primary was the removed node keep serving through their
  failover leaders.
- `POST /api/v1/node/drain` (`ManageNode`) — for a *live* node: stops new
  traffic, cancels sessions, and transfers leadership off the node, but keeps
  its membership. Drain a live node before decommissioning it; remove a node
  only when it is gone for good.

`nodusctl cluster remove-node --id <N>` maps to the remove endpoint.

## Client support

`nodusctl` accepts a bearer token through the global `--token` option or the
`NODUS_ADMIN_TOKEN` environment variable. The token is sent as an
`Authorization: Bearer ...` header on every HTTP request, including `/api/v1/`
subcommands (`backup`, `import`, `shard`, `role`, `grant`, `session`, `audit`,
`upgrade`, `node`, `queries`, `cluster`). If neither source is set, protected
subcommands return `401 Unauthorized`. `nodusctl health` works without a token
because `/healthz` is outside the authorized surface.

```bash
NODUS_ADMIN_TOKEN=nodus-dev-token nodusctl backup list
# or, without placing the token in the process environment:
nodusctl --token nodus-dev-token backup list
```
