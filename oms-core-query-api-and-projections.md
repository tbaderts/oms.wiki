# Query API, Metamodel and Projections

Reads in oms-core use separate APIs and DTOs from commands. The read models are:

- The `orders` and `executions` tables, which commands also write.
- One **projection** table, `order_execution_projection`.

oms-core on 8090 reads the primary. The same jar in profile `query` (the `oms-query` container on
8093, SPEC-0021) serves the same `/api/query/**` contract read-only from the
[archive replica](https://github.com/tbaderts/oms/wiki/oms-core-persistence-and-archiving), which also keeps orders archived from the primary.
oms-ui, the streaming service and the load tools still call oms-core on 8090; the query service is
there for anyone who can live with replication lag.

Response DTOs are generated from `oms-contracts/src/main/openapi/oms-query-api.yml` into
`org.example.common.model.query`. oms-core implements the generated `SearchApi`, `ExecutionsApi`,
order/event and `AdminApi` interfaces under the base path **`/api/query`**.

## Endpoints

| Endpoint | Controller | Returns |
|---|---|---|
| `GET /api/query/search` | `QueryController` | Paged orders matching dynamic filters, each with its `eventVersion` |
| `GET /api/query/orders/{orderId}` | `OrderQueryController` | One order with its `eventVersion`; 404 problem detail when unknown (or archived, on the primary) |
| `GET /api/query/orders/{orderId}/tree` | `OrderQueryController` | The root and every order whose `rootOrderId` is it, flat, root first, then creation order. Rebuild the hierarchy from `parentOrderId`. See [Order Trees](https://github.com/tbaderts/oms/wiki/oms-core-order-trees) |
| `GET /api/query/orders/{orderId}/events[?execId=]` | `OrderQueryController` | The order's event log in version order. See [Event Log](https://github.com/tbaderts/oms/wiki/oms-core-event-log-and-versioning) |
| `GET /api/query/orders/{orderId}/commands` | `OrderQueryController` | The order's command log |
| `GET /api/query/executions` | `ExecutionViewController` | Fills with the order as of each fill, from the projection (for booking and downstream systems) |
| `GET /api/query/executions/search` | `ExecutionViewController` | Stored fills, searched like orders (SPEC-0070) |
| `GET /api/query/admin/...` | `AdminController` | Outbox and dead-letter inspection, not on the query service. See [Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters) |
| `GET /api/v1/metamodel`, `/api/v1/metamodel/{entity}`, `/api/v1/metamodel/entities` | `MetamodelController` | Field metadata for UI filter builders |

The old hidden `OrderController` (`/api/orders/**`) was removed in SPEC-0021; use
`GET /api/query/orders/{orderId}`.

## Dynamic search language

`/search` and `/executions/search` share one filter syntax, implemented by `OrderSpecifications` and
`ExecutionSpecifications`. Every query parameter except `page`, `size` and `sort` is a filter.

- `field=value` means **equals**.
- `field__op=value` applies `op`, one of `like`, `gt`, `gte`, `lt`, `lte` or `between`. `between`
  takes `a,b`, and either side may be empty.

Each field type supports a fixed set of operations:

| Field type | Order fields | Operations |
|---|---|---|
| String | `orderId`, `rootOrderId`, `parentOrderId`, `clOrdId`, `account`, `symbol`, `securityId` | eq, like (case-insensitive) |
| Numeric | `price`, `orderQty`, `cashOrderQty` | eq, gt, gte, lt, lte, between |
| Date-time | `sendingTime`, `transactTime`, `expireTime`, and the SLA stamps `orderReceivedTime`, `ackTime`, `marketSendTime`, `marketAckTime` | eq, gt, gte, lt, lte, between |
| Enum | `side`, `ordType`, `state`, `cancelState` | eq |

Some inputs are ignored rather than rejected:

- **Unknown fields** are ignored, with a WARN log.
- **Blank values** are ignored.
- On executions, a malformed number or time is ignored too. An enum value that does not exist
  matches nothing.

Paging uses a default `size` of 50 and a maximum of 500. Larger or invalid sizes fall back to 50.
`sort` is `field[,asc|desc]`. Separate several sort fields with `;`. Without `sort`, results are
ordered by `id` descending, newest first.

Examples:

```http
GET /api/query/search?symbol=AAPL&state=LIVE&orderQty__gte=100&sort=transactTime,desc&size=20
GET /api/query/search?transactTime__between=2026-11-01T00:00:00Z,
GET /api/query/executions/search?orderId=ORD-123
```

`tools/api-templates/*.http` and `oms-core/rest.http` hold runnable examples.

## Reading your own writes

A command answer carries the `eventVersion` it produced. On oms-core (primary) a read right after it
always shows that version or newer. On `oms-query` it may lag: compare the order's `eventVersion` with
the one the command returned and read again if it is older. The server does not wait for you, and
`/actuator/health/replica` shows the current lag.

**Version on every row.** Each order in a search result carries `eventVersion`, the order row's own
`txNr`. The appender writes it in the same transaction as the state, so the version always belongs to
the state on the page. The streaming service relies on this: it drops live events at or below the
snapshot's version without ever discarding a newer state. Clients send the same number back as
`expectedVersion`. See [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).

## Metamodel API

`MetamodelService` reflects over the `Order` and `Execution` entity classes. For each field it
describes:

- the field's type;
- which filter operations apply;
- the enum values, where the field is an enum;
- UI hints.

The UI builds its blotter columns and filter controls from this, instead of hard-coding them. See
[OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui). Results are served as `EntityMetadataDto`, `FieldMetadataDto` and
`EnumValueDto` (`api/metamodel`).

## Projections

A **projection** (`projection/Projection`, SPEC-0020) is a read model derived **inside the command
transaction**. It is therefore consistent with the order by construction.

- `ProjectTask` (order 700) runs after the event is recorded in the fill pipeline and the
  bust/whack/correction pipeline. It runs every projection bean with a `ProjectionContext`: the order
  after the change, the execution record, the event version, the command, and the staging time. A
  projection failure fails the pipeline, so the whole command rolls back.
- A projection returns rows to upsert and messages to stage. Messages go through
  `OrderEventAppender.stageMessage` into the outbox as `PROJECTION` rows. See
  [Transactional Outbox](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).
- **Naming rule (SPEC-0045).** A projection's name is its subject, such as `order_execution`. Its
  table is `<name>_projection`.

### `order_execution`

`OrderExecutionProjection` writes one row per applied fill with the order as of that fill. It stages
the `OrderExecution` Avro record of the same content to `oms_order_executions`. Both come from one
record built by `OrderExecutionMessageMapper`, so the row and the published message cannot
disagree. `/api/query/executions` reads these rows, filtered by `orderId`, `rootOrderId`, `account`
and a `transactTime` range.

Busts, whacks and corrections go through the projection too (SPEC-0030). For a bust or whack the
record is the execution taken off, as ExecType H naming itself in `execRefId`, with the order's
quantities after the event; for a correction it is the correcting execution with ExecType G. A client
order's fill events (caused by a market order) are not projected: the market order's own event
projects the fill.

### Rebuild

`ProjectionRebuilder` rebuilds a projection from the log. For every fill, bust, whack and correction
event of a non-client event (those without `caused_by_order_id`), it re-runs the projection from the
event's order snapshot and the matching `executions` row:

- Fills are matched to events by `order_events.exec_id`. A fill event without one fails the rebuild
  rather than guessing. A bust re-projects its execution's row as ExecType H; a correction projects
  the correcting execution applied at that version.
- Rows are upserted in place, keeping their ids, so the archive replica receives updates rather than
  deletes and inserts.
- Rows that no fill reproduced are deleted.
- It runs in one transaction that **locks the projection table**, so concurrent fills wait.
- It publishes nothing: the projection's messages are discarded.

Trigger it with the actuator endpoint:

```http
POST /actuator/projections/order_execution/rebuild
```

Management endpoints have no authentication today. That was accepted at proposal approval.

## Tests

In `oms-core/src/test/java/org/example/oms/integration`:

- Single order and tree: `OrderTreeQueryIntegrationTest`; the query profile: the
  `QueryProfile*` and `QueryService*` tests.
- Search: `OrderSpecificationsIntegrationTest`, `QuerySearchVersionIntegrationTest`,
  `ExecutionSearchIntegrationTest`.
- Execution views: `ExecutionViewQueryIntegrationTest`, `ExecutionBlotterIntegrationTest`.
- History endpoints: `OrderEventQueryIntegrationTest`.
- Projections: `ProjectionIntegrationTest`, `ProjectionRebuildIntegrationTest`,
  `ProjectionSchemaEvolutionIntegrationTest`.

The contract test `ExecutionViewContractTest` lives in oms-contracts.
