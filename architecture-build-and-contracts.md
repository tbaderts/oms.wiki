# Build and Shared Contracts

The repository is a **Gradle composite build**. Each module is an independent Gradle build with its own
wrapper, and all cross-service contracts live in one library module, `oms-contracts`. The design goal
is that a contract can only be edited in one place, and every service picks the change up on its next
compile.

## Composite build

The root [`settings.gradle`](https://github.com/tbaderts/oms/blob/main/settings.gradle) does not declare subprojects. It runs
`includeBuild` on each module: `oms-contracts`, `oms-core`, `oms-streaming-service`,
`oms-exchange-simulator`, `oms-ui` and `oms-price-service`. The root
[`build.gradle`](https://github.com/tbaderts/oms/blob/main/build.gradle) registers aggregate tasks that fan out to the included builds:

| Task | Effect |
|---|---|
| `cleanAll` | `:clean` in every included build (root `clean` depends on it) |
| `buildAll` | `:build` in every included build |
| `testAll` | `:test` in every included build |
| `bootJarAll` | `:bootJar` in every included build except `oms-contracts`, which is a plain library |

Every service module also has `includeBuild('../oms-contracts')` in its own `settings.gradle`, so
`cd <module> && ./gradlew build` works standalone. The services depend on the coordinate
`org.example.oms:oms-contracts`, which Gradle substitutes with the included build.

```mermaid
flowchart LR
  subgraph contracts["oms-contracts (java-library)"]
    specs["src/main/openapi oms-cmd-api.yml, oms-query-api.yml, oms-marketdata-api.yml, schema.yml"]
    avsc["src/main/avro *.avsc"]
    models["Generated models model.cmd / model.query / model.marketdata / model.msg"]
    reg["SchemaRegistrar (registry source set)"]
  end
  core["oms-core"]:::container
  stream["oms-streaming-service"]:::container
  sim["oms-exchange-simulator"]:::container
  price["oms-price-service"]:::container
  ui["oms-ui"]:::container
  sr["Schema Registry"]:::ext

  specs --"openApiGenerate (models only)" --> models
  avsc --"Avro plugin" --> models
  models --"jar: org.example.oms:oms-contracts" --> core & stream & sim & price & ui
  specs --"openApiGenerateCmd / Query (ExecuteApi, SearchApi)" --> core
  specs --"marketdata API interface" --> price & ui
  reg --"HTTP: registerSchemas" --> sr

  classDef container fill:#438dd5,stroke:#2e6295,color:#fff
  classDef ext fill:#8a8a8a,stroke:#6b6b6b,color:#fff
```

Models flow out of one place as a jar. Only the services that *serve* an API generate an
interface from the same spec files, so no service ever holds a second copy of a contract.

## What oms-contracts owns

```text
oms-contracts/
  src/main/openapi/   oms-cmd-api.yml, oms-query-api.yml, oms-marketdata-api.yml, schema.yml
  src/main/avro/      *.avsc  (namespace org.example.common.model.msg)
  src/registry/java/  SchemaRegistrar (own source set, not in the published jar)
  src/test/java/      schema and compatibility tests
```

### Commands in the contract

The command API (`POST /api/command/execute`) takes one polymorphic `Command`, discriminated by
`type`. The same commands exist as Avro records for the `commands` topic, each starting with the
shared `CommandHeader` (SPEC-0025):

| Group | Commands |
|---|---|
| Create and venue answers | `OrderCreateCmd`, `OrderAcceptCmd`, `OrderRejectCmd`, `ExecutionCreateCmd` |
| Cancel | `OrderCancelRequestCmd`, `OrderCancelCmd`, `OrderCancelRejectCmd` |
| End of life | `OrderExpireCmd`, `OrderCloseCmd` |
| Order trees (SPEC-0022) | `OrderPlaceCmd`: place a market order for part of a client order |
| Replace (SPEC-0023) | `OrderReplaceRequestCmd` (new `orderQty` and/or `price`), `OrderReplaceCmd` (venue confirms) |
| Execution lifecycle (SPEC-0030) | `ExecutionBustCmd`, `ExecutionWhackCmd`, `ExecutionCorrectCmd` |

The order-tree and replace work also added optional fields to the published records, all with
`default: null` so old readers and writers keep working: `leg` and `placeQty` on `OrderMessage` and
`Order`, `avgPx`, `pendingOrderQty` and `pendingPrice` on `OrderMessage`, and `execRefId` (FIX
ExecRefID 19, naming the execution a bust or correction refers to) on `Execution` and
`OrderExecution`. The query API (version 2.11.0) gained `GET /orders/{orderId}` and
`GET /orders/{orderId}/tree` (SPEC-0021).

It is a `java-library`, not a Spring Boot application. It imports the Spring Boot BOM only for
version alignment. The dependencies that appear on the generated models' public surface (Avro,
swagger annotations, jackson-databind-nullable, Jakarta validation, `spring-core`/`spring-context`)
are declared `api`, so consumers get them on their compile classpath.

### Generated models

Three OpenAPI generator tasks use the `spring` generator in **models-only** mode
(`globalProperties = [models: ""]`), and `compileJava` depends on all three:

| Spec | Package |
|---|---|
| `oms-cmd-api.yml` | `org.example.common.model.cmd` |
| `oms-query-api.yml` | `org.example.common.model.query` |
| `oms-marketdata-api.yml` | `org.example.common.model.marketdata` |

The shared generator options set `enumPropertyNaming: original`, an empty `modelNameSuffix`, and add
`@SuperBuilder @Jacksonized` to every model. That is why services build commands with
`OrderCreateCmd.builder()…` and deserialize them through Jackson. The Avro plugin compiles the
`.avsc` files into `org.example.common.model.msg`: commands (`*Cmd`), `CommandHeader`,
`OrderMessage`, `Execution`, `OrderExecution`, the enums, and the not-yet-implemented `Quote` and
`QuoteRequest`.

`processResources` also copies the raw specs and schemas into the jar under
`META-INF/oms-contracts/{openapi,avro}`, so a consumer resolved from a repository can still read
them.

### API interfaces stay in the services

`oms-contracts` deliberately generates no API interfaces. A service that *serves* a spec generates
its own interface (apis only) from `../oms-contracts/src/main/openapi`. It can override that location
with the `omsContractsSpecDir` property.

- **oms-core** generates `ExecuteApi` (command API) and `SearchApi` (query API) with
  `openApiGenerateCmd` and `openApiGenerateQuery`. Both run before `compileJava`.
- **oms-price-service** and **oms-ui** each generate the market-data API interface from
  `oms-marketdata-api.yml`.
- **oms-streaming-service** and **oms-exchange-simulator** only consume models.

## Guarding against duplicated contracts

`./gradlew check` in oms-contracts runs `verifyContracts`. It fails the build if `src/main/avro` or
`src/main/openapi` reappears in `oms-core`, `oms-streaming-service`, `oms-exchange-simulator` or
`oms-ui`. Note that `oms-price-service` is not in that list. The module exists because copies of the
specs had already drifted: the command envelope schema declared three command types in one service
and six in another, against one shared registry.

## Schema registration

The services run with `auto.register.schemas=false` by default (`KAFKA_AUTO_REGISTER_SCHEMAS`).
Schemas are registered from this module:

```bash
cd oms-contracts
./gradlew registerSchemas -PregistryUrl=http://<registry>:8081   # else $REGISTRY_URL, else localhost:8081
```

`SchemaRegistrar` builds one subject per command record, `commands-<full record name>`
(`TopicRecordNameStrategy` on the `commands` topic). It adds the three event subjects oms-core
publishes with `TopicNameStrategy`: `oms_orders-value`, `oms_executions-value` and
`oms_order_executions-value`. It tests every subject for compatibility first and registers nothing if
any is incompatible. It registers the generated **class** schema rather than the `.avsc` text,
because the generator adds properties such as `avro.java.string`. The docker-compose stack and the
integration-test bases turn auto-registration on, so local runs need no registration step.

## Compatibility tests

`src/test/java/org/example/common/contracts` holds the schema guards for architecture policy P-04
(compatible schema evolution):

- `OrderMessageCompatibilityTest`, `ExecutionCompatibilityTest` and
  `OrderExecutionCompatibilityTest` check the generated schema against a released baseline in
  `src/test/resources/compat/*-baseline.json`, in **both** directions. Producers and consumers roll
  out independently, so the new schema must read old data and the old schema must read new data.
- `CommandCompatibilityTest` does the same per command against `compat/commands/*.json`.
- `DecimalPrecisionContractTest`, `CommandBaseContractTest`, `LifecycleCommandsContractTest` and
  similar tests pin specific contract decisions, such as decimal precision and the command header.

Replace a baseline only when a new major version has actually been released.

## Changing a contract

1. Edit the spec or schema in `oms-contracts/src/main/`.
2. Run `cd oms-contracts && ./gradlew build`, or `./gradlew buildAll` from the root.
3. Give an added Avro field a `"default"`. Renames and removals are breaking even if they compile.
4. After editing an `.avsc` that other schemas embed, do a clean build of oms-contracts.
   Incremental Avro generation can leave stale embedded schemas.

Related: [System Overview](https://github.com/tbaderts/oms/wiki/architecture-system-overview), [Command Intake and Dispatch](https://github.com/tbaderts/oms/wiki/oms-core-command-processing),
[Testing Strategy](https://github.com/tbaderts/oms/wiki/testing-testing-strategy).
