# Files

- [Local Stack and Configuration](https://github.com/tbaderts/oms/wiki/operations-local-stack-and-configuration) - How to run the OMS locally from the root docker-compose.yml or host-native with bootRun. Covers which images need a prebuilt jar, every service's ports, env files and volumes, and the oms-core settings and feature flags (Kafka, replica, end of day, retention, partitions, OTLP).
- [Observability](https://github.com/tbaderts/oms/wiki/operations-observability) - How OMS services report traces, metrics and logs over OTLP to Grafana Alloy, which forwards them to Tempo, Mimir and Loki. Covers the provisioned Grafana dashboards, the OMS business, SLA, outbox and dead-letter metrics, log correlation fields, and the LGTM smoke test.
