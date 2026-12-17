# Kafka Error Policy and Dead Letters

Every Kafka consumer and producer in the OMS follows one error policy (SPEC-0077). A failure that
could succeed later is retried with exponential back-off until a time window has passed. A failure
that can never succeed goes to a dead-letter topic immediately. A record is never silently dropped.

## Topics, producers and consumers

oms-core creates its four topics at startup (`KafkaTopicsConfig`, SPEC-0048): `commands`,
`oms_orders`, `oms_executions` and `oms_order_executions`. Each consumer has its own dead-letter
topic next to the source.

```mermaid
flowchart LR
  sim["oms-exchange-simulator"]:::container
  core["oms-core"]:::container
  str["oms-streaming-service"]:::container
  mc["mission-control"]:::container
  book["booking adapter"]:::planned

  cmd(["commands"]):::topic
  ord(["oms_orders"]):::topic
  exe(["oms_executions"]):::topic
  oex(["oms_order_executions"]):::topic
  cmdDlt(["commands.oms-core.DLT"]):::topic

  sim -- "Kafka commands / *Cmd (Avro, CommandHeader)" --> cmd
  cmd -- "CommandListener" --> core
  core -. "retries exhausted / not retryable" .-> cmdDlt
  core -- "OutboxRelay: OrderMessage" --> ord
  core -- "OutboxRelay: Execution" --> exe
  core -- "OutboxRelay: OrderExecution" --> oex

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef planned fill:#8a8a8a,stroke:#6b6b6b,color:#fff,stroke-dasharray:5 5
  classDef topic fill:#f5a623,stroke:#b87a14,color:#000
```

```mermaid
flowchart LR
  ord(["oms_orders"]):::topic
  exe(["oms_executions"]):::topic
  oex(["oms_order_executions"]):::topic
  sim["oms-exchange-simulator"]:::container
  str["oms-streaming-service"]:::container
  mc["mission-control"]:::container
  book["booking adapter"]:::planned
  simDlt(["oms_orders.oms-exchange-simulator.DLT"]):::topic
  strDlt(["TOPIC.oms-streaming-service.DLT"]):::topic
  outDlt(["TOPIC.oms-core.DLT"]):::topic
  core["oms-core OutboxRelay"]:::container

  ord --"OrderMessage (MKT legs worked)" --> sim
  ord --"OrderMessage" --> str
  exe --"Execution" --> str
  ord --"OrderMessage" --> mc
  oex --"OrderExecution" --> mc
  oex -.-> book
  sim -."poison record" .-> simDlt
  str -."poison record" .-> strDlt
  core -."unpublishable outbox row" .-> outDlt

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef planned fill:#8a8a8a,stroke:#6b6b6b,color:#fff,stroke-dasharray:5 5
  classDef topic fill:#f5a623,stroke:#b87a14,color:#000
```

The first diagram is the command loop: the venue answers on `commands` and only oms-core consumes
it. The second shows who reads oms-core's output. `oms_order_executions` exists for booking, which
is not built yet; mission-control reads it today. The producer-side DLT is written by oms-core itself
when the outbox cannot publish a row (see below), so it sits next to the topic oms-core failed to
write, not next to a consumer.

## Policy classes per service

Each service has its own copy of the policy classes in a `kafka/errors` package:

| Service | Package |
|---|---|
| oms-core | `org.example.oms.kafka.errors` |
| oms-exchange-simulator | `org.example.simulator.kafka.errors` |
| oms-streaming-service | `org.example.streaming.kafka.errors` (Reactor Kafka variant: `RecordErrorPolicy`) |

The copies are meant to stay identical. `ErrorClassifierTest` pins the classification table, so a
change to one copy must be made in all three.

## Configuration

oms-core configures the policy under `kafka.error-policy` in `application.yml`:

| Property | Default | Meaning |
|---|---|---|
| `service-name` | `oms-core` | Middle part of the dead-letter topic name |
| `retry-for` (`KAFKA_RETRY_FOR`) | `PT2M` | Retry window for a retryable failure |
| `initial-interval` (`KAFKA_RETRY_INITIAL`) | `PT0.5S` | First back-off |
| `max-interval` (`KAFKA_RETRY_MAX`) | `PT30S` | Back-off cap |
| `multiplier` | `2.0` | Exponential growth |

`ErrorPolicyProperties.windowBackOff()` turns these into an `ExponentialBackOff` whose max elapsed
time is `retry-for`. For producers, `producerTimeouts()` sets `delivery.timeout.ms` to the window. It
shortens `request.timeout.ms` when the window is short, because Kafka requires
`delivery.timeout.ms >= linger.ms + request.timeout.ms`. Retries are unlimited inside that window.

## Classification: retry or dead-letter now

`ErrorClassifier.isRetryable` walks up to 32 levels of the cause chain. A failure is **not
retryable** if any cause in the chain is one of these:

- **Bad data.** Spring Kafka `DeserializationException`, Kafka `SerializationException`,
  `RecordTooLargeException`, `InvalidTopicException`, message-conversion errors, or an
  `AvroRuntimeException`. The exception is when the error was itself caused by an `IOException`:
  that means the schema registry is unreachable, so it is retryable.
- **Programming errors.** `NullPointerException`, `ClassCastException`,
  `IllegalArgumentException`, index errors and `UnsupportedOperationException`.
- **Permission errors.** Kafka `AuthorizationException`, `SecurityException`, a denied file,
  PostgreSQL SQLState `42501` (insufficient privilege), and Spring Security access-denied errors.

Everything else is retryable: timeouts, I/O, an unavailable broker or database. That includes
`IllegalStateException`, which is too broad to mean a bug, because transaction and JDBC failures use
it.

## oms-core command consumer

`KafkaConsumerConfig.commandErrorHandler` is a `DefaultErrorHandler` with a
`DeadLetterPublishingRecoverer`. It picks a back-off per failure, in this order:

1. **Concurrency failure** (`ConcurrencyFailureException` anywhere in the chain: a lost race for an
   order's next version, a lock timeout or a deadlock). It retries with exponential back-off capped
   at `kafka.consumer.concurrency-max-interval-ms` (5 s), with **no limit on attempts**, and is never
   dead-lettered. The competing command eventually commits, so this cannot be a poison message. From
   attempt `concurrency-error-after-attempts` (120, about 10 minutes at 5 s) it logs at ERROR instead
   of WARN. See `CommandBackOffs`.
2. **Not retryable.** `FixedBackOff(0, 0)`: dead-lettered at once.
3. **Otherwise** the window back-off, then dead-lettered.

Commands are consumed as raw bytes and decoded by `CommandDecoder`. The dead letter is therefore the
record exactly as it arrived, schema id included. A dedicated `KafkaTemplate<String, byte[]>` writes
it, kept apart from the Avro template the outbox uses so the value is not re-encoded. The listener
container runs one consumer per partition of the command topic. Commands are keyed by root order id,
so per-order ordering still holds. See [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing).

## Producer side: the outbox

oms-core's outbox relay is a producer. When an outbox message cannot be published,
`OutboxDeadLetterPublisher` writes it to `<topic>.oms-core.DLT` itself. The value is the Avro record
serialized under the source topic's subject. If that serialization is impossible, the value is a JSON
rendering of the row with `content-type: application/json`. The relay dead-letters a message when the
failure is not retryable, when the window has passed, or after `kafka.outbox.max-attempts` (50).
Broker outages cost no attempt. See
[Transactional Outbox and Kafka Publishing](https://github.com/tbaderts/oms/wiki/oms-core-outbox-and-kafka-publishing).

## Streaming service variant

The streaming service consumes with Reactor Kafka, so it has no `DefaultErrorHandler`. Instead,
`RecordErrorPolicy.process` wraps each record's handler in a `retryWhen`. A failure is retried with
`backOffBefore(n)` until it is not retryable or `retry-for` has elapsed since the first failure; then
the record goes to `StreamingDeadLetterPublisher`. The offset is acknowledged only after the record
was handled or dead-lettered. If the dead letter itself fails, the error propagates and the receiver
resumes from the last committed offset.

## Dead-letter topics

`DeadLetters.topicFor(source)` returns `<source topic>.<service-name>.DLT`, for example
`commands.oms-core.DLT` or `oms_orders.oms-exchange-simulator.DLT`. Putting the service in the name
keeps apart the dead letters of two services that consume the same topic.

Each dead letter carries:

- Spring Kafka's `kafka_dlt-*` headers: exception class, message, root-cause class, original topic
  and timestamp, and a stack trace. The stack trace is limited to 20 frames per throwable and 8 KiB
  in total. For producer failures these headers are written by hand.
- `dlt-source`: `consumer` or `producer`.
- `dlt-service`: the service name.

`DeadLetterTopicProvisioner` creates each service's DLTs at startup, so they exist and show up on the
dead-letter screen before the first failure. A DLT gets its source topic's partition count, because
the consumer recoverer writes to the same partition number. An existing DLT with fewer partitions is
grown. If a source topic does not exist yet (on a fresh stack, oms-core creates its topics after its
migrations), the provisioner waits briefly and then retries in the background. It never fails
startup.

## Metrics

`DeadLetterMetrics` registers two counters:

- `kafka.dead.letters`, tagged `service`, `topic` (source), `side` (consumer/producer) and
  `exception` (root-cause simple name).
- `kafka.dead.letters.failed`, for dead letters that could not be written.

See [Observability](https://github.com/tbaderts/oms/wiki/operations-observability).

## Operator API (read-only)

`AdminController` implements the Admin tag of `oms-query-api.yml` under `/api/query` (SPEC-0075):

| Endpoint | Returns |
|---|---|
| `GET /api/query/admin/outbox/summary` | Outbox counts by state |
| `GET /api/query/admin/outbox/messages?state=&page=&size=` | Paged waiting outbox messages (default size 50) |
| `GET /api/query/admin/outbox/messages/{id}` | One message, or 404 if it has already been published |
| `GET /api/query/admin/dead-letters` | Every topic ending in `.DLT`, with record counts |
| `GET /api/query/admin/dead-letters/{topic}/records?limit=` | The latest records of one DLT (default 50) |

`DeadLetterReader` reads without side effects. It assigns a short-lived consumer to the partitions,
with **no consumer group**, seeks back from the end offsets and then closes the consumer. It commits
no offsets and joins no group. It decodes values as Avro through the schema registry, falling back to
text and then hex. Every Kafka call has a deadline. An unreachable broker answers 503 through
`DeadLetterUnavailableException`, a non-DLT topic name answers 400, and an unknown id answers 404.
All errors come back as problem details. The UI's dead-letter monitor uses these endpoints.

## Replaying a dead letter

There is no replay endpoint. A dead letter keeps its original bytes and headers, so an operator can
republish it to the source topic with Kafka tooling once the cause is fixed. Commands are
idempotent by `commandId`, so a replayed duplicate is refused rather than applied twice (see
[Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing)).
