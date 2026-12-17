# Persistence, Partitioning and Archiving

oms-core keeps all of its state in one PostgreSQL database. Liquibase owns the schema:

- `oms-core/src/main/resources/db/changelog/`, starting from `db.changelog-master.yaml`.
- Hibernate runs with `ddl-auto: validate`, so oms-core refuses to start against a schema that does
  not match its entities.
- To change the schema, add a new numbered changelog file and include it from the master. Never edit
  an applied changeset.

```mermaid
flowchart LR
  core["oms-core (default profile)"]:::container
  ret["RetentionJob (SCHEDULER leader)"]
  hb["ReplicationHeartbeat (every instance, 1 s)"]
  pri[("postgres primary orders, order_events, executions, command_log, projection, replication_heartbeat")]:::ext
  pub(["publication oms_history insert, update only"])
  rep[("postgres-replica keeps every order")]:::ext
  q["oms-query (profile query, port 8093)"]:::container
  clients["oms-ui / API clients"]:::ext

  core --"JDBC: one tx per command" --> pri
  hb --"JDBC: UPDATE beat_at" --> pri
  pri --> pub
  pub --"logical replication subscription oms_history" --> rep
  ret --"JDBC: verify history" --> rep
  ret --"JDBC: DELETE closed orders" --> pri
  q --"JDBC read-only session" --> rep
  clients --"REST /api/query/**" --> q

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef ext fill:#8a8a8a,stroke:#6b6b6b,color:#fff
```

Deletes are not published, so what `RetentionJob` removes from the primary stays on the replica, and
`oms-query` can still serve it. The heartbeat row travels the same replication stream as the orders,
so its age on the replica is the lag `oms-query` reports.

## Tables

| Table | Entity | Purpose |
|---|---|---|
| `orders` | `org.example.common.model.Order` | Current order state. `txNr` = version of the latest event |
| `executions` | `org.example.common.model.Execution` | Venue fills, unique on `(order_id, exec_id)`. Each carries the order's resulting `cumQty`/`leavesQty`/`avgPx`, its `status` (APPLIED, busted…), the applying event version and its Kafka key |
| `order_events` | `oms.model.OrderEvent` | Append-only event log, partitioned monthly. See [Event Log, Versioning and Replay](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) |
| `order_event_keys` | — (trigger-maintained) | The event log's unique keys `(order_id, version)` and `(order_id, command_id)` |
| `outbox` | `oms.model.OutboxMessage` | Rows staged for Kafka. See [Transactional Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing) |
| `command_log` | `oms.model.CommandLogEntry` | Every command attempt and its outcome. See [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing) |
| `order_execution_projection` | `oms.model.OrderExecutionProjectionRow` | Read model of fills joined with their order. See [Query API, Metamodel and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections) |
| `replication_heartbeat` | — (`ReplicationHeartbeat`, plain JDBC) | One row whose `beat_at` the primary sets every second; replicated so the query service can measure lag (changelog 022, SPEC-0021) |

Order trees (SPEC-0022, SPEC-0023) added `leg`, `place_qty`, `avg_px`, `pending_order_qty` and
`pending_price` to `orders`, and `root_order_id`, `caused_by_order_id` and `caused_by_version` to
`order_events` (changelogs 023 and 024).

Every quantity and price column is `decimal(18,8)` (changelog 008, SPEC-0039).

### Concurrency on the order row

- **Optimistic.** `Order.txNr` has no Hibernate `@Version`. The optimistic lock is the event log
  instead: two writers that read the same version both try to append `txNr + 1`, and the unique
  `(order_id, version)` key lets only one of them commit. That is why every write of an order must
  append an event.
- **Pessimistic.** Every pipeline that changes an order locks it through `TreeLock`: the tree's root
  row first, then the order's, each with `OrderRepository.findLockedByOrderId` (`PESSIMISTIC_WRITE`,
  i.e. `SELECT … FOR UPDATE`). Concurrent commands on one tree then queue behind each other instead
  of losing the version race, and the fixed lock order rules out deadlocks. A queued redelivery sees
  the first copy's committed event and is refused as a duplicate. See [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees).

### Ids

`order_seq` and `execution_seq` hand out ids in blocks of 50 (changelog 015, SPEC-0047). Hibernate
uses the `pooled-lo` optimizer and JDBC batching (`batch_size: 50`, ordered inserts and updates). A
fill therefore does not pay one sequence round trip per row. Pooled ids can be out of commit order
across instances, which is why the outbox claim enforces per-order **version** order, not id order.

## Monthly partitions of `order_events`

Changelog 017 (SPEC-0052) turns `order_events` into a table **partitioned by month on
`time_stamp`** (UTC), with a default partition. Uniqueness moves to `order_event_keys`, because
PostgreSQL only enforces uniqueness on a partitioned table when the key includes the partition key.

`PartitionMaintenance` runs every `oms.partitions.interval-ms` (1 h), **on the scheduler leader
only**:

- **Ahead.** It keeps the current month and the next `oms.partitions.months-ahead` (2) partitions in
  place. Once rows for a month have landed in the default partition, that month's partition can no
  longer be created, so a failure here is logged at ERROR.
- **Behind.** It detaches and drops a monthly partition that ended before both the retention period
  and the current month, **and** that archiving has emptied. A partition still holding a retained
  order's event stays. The default partition is never dropped.

Disable it with `oms.partitions.enabled=false`.

## The archive replica

The archive replica (SPEC-0052) is a second PostgreSQL instance (`postgres-replica`, host port 5433)
that keeps **every order ever written**. It is off by default (`oms.replica.enabled`). The root
docker-compose turns it on.

- **Schema.** At startup `ReplicaSchema` migrates the replica with the **same changelog** in Liquibase
  context `replica`. The primary runs context `primary`, so primary-only changesets such as the
  publication are skipped there. DDL is not replicated.
- **Replication.** The primary publishes `oms_history` for `orders`, `order_events`,
  `order_event_keys`, `executions`, `command_log` and `order_execution_projection` with
  `publish = 'insert, update'`. **Deletes are not replicated**, so the replica keeps what the
  primary archives. `ReplicaSchema` subscribes the replica once, using
  `oms.replica.primary-conninfo`. On later starts it runs `ALTER SUBSCRIPTION … REFRESH PUBLICATION`,
  because a subscription never picks up tables added to the publication by itself (such as
  `replication_heartbeat`).
- **Relaxed keys.** Changelog 018 drops the `(session_id, cl_ord_id)` uniqueness on the replica only.
  After archiving, a client may reuse a clOrdId on the primary, and the replica must accept that row.
  Every other natural key includes the order id, which is never reused.
- **Connection.** `ReplicaDatabase` is a read-only connection that is deliberately **not** a
  `DataSource` bean, because a second one would make Spring Boot's auto-configuration back off from
  the primary.
- **Unreachable replica.** It is logged and oms-core still starts, but archiving then refuses,
  because it cannot verify anything.

## Replication heartbeat and lag (SPEC-0021)

The read-only query service on the replica must know how stale it is. `ReplicationHeartbeat` runs on
every primary instance with the replica on (no leadership needed: several instances updating one row
is harmless). It sets `replication_heartbeat.beat_at` to the database clock every second, and waits
until `ReplicaSchema` has migrated and subscribed the replica in this run, so it never changes a
table the replica lacks. Failures count in `oms.replica.heartbeat.failures`.

On `oms-query`, `ReplicationHealthIndicator` (health component `replication`, group
`/actuator/health/replica`) reads `clock_timestamp() - beat_at` and `pg_stat_subscription`:

| Situation | Health |
|---|---|
| No subscription named `oms.query.subscription` | DOWN `no-subscription`: this database is not the replica |
| No heartbeat yet | DOWN `no-heartbeat` |
| Heartbeat within `oms.query.max-replication-lag` (30 s) | UP |
| Heartbeat older, but the apply worker runs, is caught up and heard from the primary within `oms.query.stream-silence-limit` (2 min) | UP `primary-idle`: only the primary's oms-core is down |
| Otherwise | DOWN `lag-exceeded` |

`oms.query.replication.lag` (ms) exposes the same figure as a gauge. Lag is measured with the
replica's clock against the primary's, so clock skew between hosts shifts it.

## Retention

`RetentionJob` runs every `oms.retention.interval-ms` (10 min), on the scheduler leader only. It
takes up to `oms.retention.batch-size` (200) orders that are CLOSED, whose CLOSE event is older than
`oms.retention.closed-order-days` (30), and that have no pending outbox row. For each one:

1. `ReplicaVerifier` checks that the replica holds the order's complete history. For each history
   table it compares the row count and a content checksum computed identically on both databases.
   Both run the same changelog, so each row's JSON text matches.
2. `ArchivePreconditions` must not refuse it. Optionally (`oms.retention.require-analytics`, off),
   it also requires post-trade analytics to hold the history via `AnalyticsHistoryCheck`. Nothing
   implements that check yet.
3. In one transaction it locks the order, re-checks that the order is still CLOSED at the verified
   version, and deletes the order's rows from every history table on the **primary**.

A failing order keeps all its rows. It is counted in `oms.retention.failures`, logged at WARN, and
retried after orders that never failed, so it cannot starve the batch. **Without a replica nothing
is archived.**

## Leadership: one instance per singleton job

Several oms-core instances can share one database. `Leadership` gives each **`Role`** to exactly one
of them using a **session-level PostgreSQL advisory lock**:

| Role | Lock key | Guards |
|---|---|---|
| `OUTBOX_RELAY` | `0x4F4D5301` | Draining the outbox, which keeps per-aggregate order |
| `SCHEDULER` | `0x4F4D5302` | End of day and GTD expiry, event-log reconciler, partition maintenance, retention |

How it works:

- Each lock is held on a dedicated JDBC connection opened outside the Hikari pool. The pool keeps its
  size, and the connection is never recycled behind the lock's back. TCP keepalive and a socket
  timeout make a dead leader's session detectable.
- `holds(role)` answers from what this instance holds, after checking the session is still alive.
  If it does not hold the role, it tries to take the lock. An instance therefore never acts on a lock
  it has lost.
- If the leader stops or its session dies, PostgreSQL releases the lock and another instance takes
  the role on its next attempt.
- On graceful shutdown the roles are released after the relay has stopped. See the relay's lifecycle
  in [Transactional Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).

`/actuator/health/leadership` shows which roles this instance holds. The `LeadershipMetrics` and
`LeadershipHealthIndicator` classes expose the same information.

## Configuration summary

| Property | Default | Effect |
|---|---|---|
| `DB_URL`, `DB_USER`, `DB_PASSWORD` | localhost:5432/postgres | Primary database |
| `REPLICA_ENABLED` | false | Archive replica and retention |
| `REPLICA_DB_URL` / `_USER` / `_PASSWORD` / `REPLICA_PRIMARY_CONNINFO` / `REPLICA_SUBSCRIPTION` | — | Replica connection and subscription |
| `OMS_QUERY_MAX_REPLICATION_LAG`, `OMS_QUERY_STREAM_SILENCE_LIMIT` | PT30S, PT2M | Query service health thresholds |
| `OMS_PARTITIONS_ENABLED`, `OMS_PARTITIONS_MONTHS_AHEAD` | true, 2 | Partition maintenance |
| `OMS_RETENTION_ENABLED`, `OMS_RETENTION_CLOSED_ORDER_DAYS` | true, 30 | Retention, which also needs the replica |

## Tests

In `oms-core/src/test/java/org/example/oms/integration`:

- Migrations: `LiquibaseMigrationIntegrationTest` and the `*MigrationIntegrationTest` classes.
- Partitions: `PartitionMigrationIntegrationTest`, `PartitionMaintenanceIntegrationTest`,
  `PartitionUniquenessIntegrationTest`.
- Replica and retention: `ReplicaIntegrationTest`, `RetentionJobIntegrationTest`,
  `RetentionLeadershipIntegrationTest`.
- Ids and versions: `PooledSequenceIntegrationTest`, `TwoInstanceIntegrationTest`,
  `OrderVersionTwoInstanceIntegrationTest`.

`AbstractArchiveIntegrationTest` starts the primary and replica containers.
