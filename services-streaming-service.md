# Streaming Service

`oms-streaming-service` feeds the UI's **live** blotters:

- HTTP on port **8092**.
- RSocket over WebSocket on port **7000**, at mapping path `/trade-blotter/stream`.

It is a reactive service built on Reactor Kafka and Spring RSocket. Since SPEC-0071 it **holds no
orders or executions**. Every snapshot is read from oms-core at the moment a client subscribes.

The container view is in the knowledge base's
[C4 Model](https://github.com/tbaderts/oms/blob/main/oms-knowledge-base/architecture/context/c4-model.md). Inside it:

```mermaid
flowchart LR
  ui["oms-ui SPA"]:::container
  core["oms-core :8090"]:::container
  ord(["Kafka oms_orders"]):::topic
  exe(["Kafka oms_executions"]):::topic
  dlt(["TOPIC.oms-streaming-service.DLT"]):::topic
  subgraph api["API"]
    ctl["TradeBlotterController RSocket orders.stream, executions.stream"]
  end
  subgraph app["Application"]
    prov["KafkaEventStreamProvider version map, dedupe"]
    filt["FilterService"]
  end
  subgraph msg["Messaging and clients"]
    rcv["KafkaReceivers + hot sinks (replay last 100)"]
    dec["AvroRecordDecoder, Order/ExecutionMessageMapper"]
    pol["RecordErrorPolicy"]
    qc["OmsQueryClient"]
  end
  ui --"RSocket over WebSocket :7000 /trade-blotter/stream" --> ctl
  ctl --> prov
  prov --> filt
  prov --"snapshot" --> qc
  qc --"REST /api/query/search, /executions/search" --> core
  ord --"OrderMessage (Avro)" --> rcv
  exe --"Execution (Avro)" --> rcv
  rcv --> dec --> prov
  rcv --> pol
  pol -."retries exhausted" .-> dlt

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef topic fill:#f5a623,stroke:#b87a14,color:#000
```

The service keeps no state between subscriptions: each one reads its own snapshot from oms-core and
then follows Kafka.

## RSocket routes

`TradeBlotterController`:

| Route | Pattern | Payload |
|---|---|---|
| `orders.stream` | request-stream | `StreamFilter` in, `OrderEvent`s out |
| `executions.stream` | request-stream | `StreamFilter` in, `ExecutionEvent`s out |
| `health` | request-response | liveness |

HTTP routes are `GET /trade-blotter/metadata[/orders|/executions]`, which returns the field metadata
of the streamed DTOs, and `GET /trade-blotter/status`.

## A subscription, step by step

```mermaid
sequenceDiagram
  participant UI as oms-ui SPA
  participant S as KafkaEventStreamProvider
  participant Q as oms-core query API
  participant K as Kafka sinks (oms_orders)

  UI->>S: RSocket request-stream orders.stream (StreamFilter, snapshot)
  S->>Q: REST GET /api/query/search (filter as query params, snapshotLimit)
  Q-->>S: orders, each with eventVersion
  S->>S: version map: orderId -> eventVersion
  S-->>UI: snapshot rows
  S->>K: join hot sink (replays its last 100 events)
  loop live
    K-->>S: OrderMessage (eventId)
    alt eventId <= snapshot version for that order
      S->>S: drop (snapshot already shows it)
    else newer or unknown order
      S-->>UI: OrderEvent (filtered by FilterService)
    end
  end
```

The sink's replay of its last 100 events is what closes the gap: anything published while the
snapshot was being read is either in the snapshot or replayed, and the version check drops the
overlap.

`KafkaEventStreamProvider` handles each subscription:

1. **Snapshot**, when the client asks for one. `OmsQueryClient` calls oms-core's
   `/api/query/search` for orders or `/api/query/executions/search` for executions. The filter is
   translated into oms-core's query parameters, and the row count is capped by the filter's
   `snapshotLimit` (no limit if absent, otherwise clamped to a maximum). If oms-core cannot answer,
   the subscription ends with an error. There is **no cached fallback**.
2. **Version map.** For each order in the snapshot, the provider remembers its event version
   (`eventId`, which oms-core fills from the order's `eventVersion`).
3. **Live events.** These come from hot Reactor sinks fed by the Kafka receivers. Each sink replays
   its last 100 events to a new subscriber, which covers events published while the snapshot was
   being read. Events are mapped to DTOs (`OrderMessageMapper`, `ExecutionMessageMapper`) and
   filtered by `FilterService`.
4. **Deduplication.** A live event at or below the snapshot's version for that order is dropped,
   because the snapshot already shows it or something newer. Kafka redeliveries after the snapshot
   are not filtered. The client upserts rows by key. This only works because oms-core puts the
   version in the same transaction as the state. See
   [Query API, Metamodel and Projections](https://github.com/tbaderts/oms/wiki/oms-core-query-api-and-projections).
5. **Back-pressure.** The client requests events in batches (RSocket request-n). For a subscriber
   that stops requesting, at most `streaming.subscriber.max-pending` (10 000) events are buffered.
   Past that, its stream **ends with an error** rather than growing server memory.

## Filtering

`StreamFilter` holds a logical operator (AND/OR) and conditions of the form
`{field, operator, value, value2}`. `FilterService` turns them into predicates with the same operators
as oms-core's query API:

- EQ;
- LIKE (case-insensitive substring);
- GT, GTE, LT, LTE;
- BETWEEN (inclusive).

Filter criteria are validated. The same filter shapes the snapshot query and the live stream.

## Kafka

| Setting | Value |
|---|---|
| Topics | `streaming.kafka.topics.orders` = `${ORDER_TOPIC:oms_orders}`, `.executions` = `${EXECUTION_TOPIC:oms_executions}`. The README's `orders`/`executions` defaults are outdated |
| Group | `${CONSUMER_GROUP:streaming-service-group}`, `auto-offset-reset: earliest` |
| Decoding | Values consumed as bytes, decoded by `AvroRecordDecoder` through the Schema Registry |
| Errors | `RecordErrorPolicy`: retry within the window, then dead-letter to `<topic>.oms-streaming-service.DLT`. An offset is committed only after its record was handled or dead-lettered. See [Kafka Error Policy and Dead Letters](https://github.com/tbaderts/oms/wiki/integrations-kafka-error-policy-and-dead-letters) |

`oms_executions` carries fills **as the venue reported them**, plus busts (ExecType H) and
corrections (ExecType G) since SPEC-0030. `ExecutionMessageMapper.statusOf` gives live records the
same status the execution search reports: a record naming another execution in `execRefId` is the
correcting execution and counts as APPLIED; otherwise H is BUSTED, G is CORRECTED, and anything else
APPLIED. The booking-oriented
`oms_order_executions` is not streamed. See
[Transactional Outbox and Kafka Publishing](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).

**Mock mode.** With `streaming.kafka.enabled=false` (or `KAFKA_ENABLED=false`), no Kafka is needed.
`TestStreamController` exists for development.

## Configuration

| Property / env | Default |
|---|---|
| `SERVER_PORT` | 8092 |
| `spring.rsocket.server.port` / transport / mapping-path | 7000 / websocket / `/trade-blotter/stream` |
| `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL` | localhost:9092, localhost:8081 |
| `OMS_CORE_URL` (`streaming.oms.base-url`) | http://localhost:8090 (compose: `http://oms-core:8090`) |
| `streaming.subscriber.max-pending` | 10000 |
| OTLP | as for every service. See [Observability](https://github.com/tbaderts/oms/wiki/operations-observability) |

`oms-streaming-service/.env` (committed) targets host-native runs. Compose overrides it.

## Contract with the UI

The UI's `streamedFields.json` lists the fields these DTOs carry, so the UI knows which blotter
columns live mode can fill. `StreamedFieldsTest` in this module fails if a listed field is missing
from the DTOs. See [OMS UI](https://github.com/tbaderts/oms/wiki/services-oms-ui).

## Running

```bash
cd oms-streaming-service
./gradlew bootRun                                         # needs Kafka, Schema Registry, oms-core
./gradlew bootRun --args='--streaming.kafka.enabled=false'   # mock mode
```
