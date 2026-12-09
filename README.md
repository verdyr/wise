# Event stream worker

This Spring Boot worker consumes string keys and Confluent-framed Avro `Event`
values. It checks every `occurrence.enterpriseObject.processingReferences`
entry for an absolute URI or IRI without fetching it, then forwards the original
record. Empty arrays are valid; Kafka tombstones pass through unchanged.
The schema in `src/main/avro/Event.avsc` generates the Java records at build time.

## Run

Use Java 17+ and Maven. Provision two distinct topics on a Kafka cluster and
make Schema Registry accessible to the worker. The defaults in
`src/main/resources/application.yml` are `events.in` -> `events.out`, Kafka at
`localhost:9092`, and Schema Registry at `http://localhost:8081`. The registry
client uses the default topic-value subject naming strategy and registers the
output schema on first use.

```sh
mvn verify
TOPIC_FROM=enterprise.events TOPIC_TO=enterprise.validated \
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 \
  java -jar target/event-stream-0.1.0-SNAPSHOT.jar
```

The topology tests use Kafka's test driver and an in-memory Schema Registry;
they do not require a broker. Confluent **4.1.4** is the legacy Avro serde and
registry client version, not the broker version. Boot manages the Apache Kafka
Streams version separately. Check this legacy combination against your deployed
broker, registry, and security requirements before production use.

## Failure and audit behavior

Malformed input and validation failures use Kafka Streams' fail-fast handlers.
A `StreamsUncaughtExceptionHandler` installed before startup logs terminal stream
thread failures and requests `SHUTDOWN_CLIENT`. It does not shut down other
instances, skip the record, or loop replacing the thread. Diagnose a persistent
bad record before restarting; it may be replayed.

The `audit.events` logger records validation, rejection, tombstones, and client
shutdown decisions separately from operational logs. Record audits identify the
source topic, partition, and offset, not the payload or reference URL. A
`validated` entry is a processing observation, not an output delivery receipt;
replay can produce duplicate audit entries.

## Event backbone simulation

`BackboneSimulation` (test sources, `simulation` package) models Kafka as the
integration layer for a payments platform. It starts a real embedded KRaft broker
with 6 partitions per topic and wires independent Kafka Streams applications,
each with its own consumer group and no direct calls between them. They run
`exactly_once_v2`; the services are stubs, so the fraud, AUP, and ledger rules
are placeholders and the simulation checks delivery semantics, not rule quality.
The decision services take a `RuleSet` interface; `FraudRules` and `AupRules`
extend the abstract `Rules`, which evaluates their `Rule` implementations
(`Watchlist`, `AmountLimit`, `ProhibitedPurpose`).

```
transfer.requests -> [ingest validator: this app] -> transfer.events (CREATED)
transfer.events -> [fraud-check] -> fraud.decisions --+
transfer.events -> [aup-check]   -> aup.decisions   --+-> [orchestrator, windowed join]
                                                          -> transfer.events (APPROVED | REJECTED)
transfer.events (APPROVED) -> [ledger] -> ledger.updates + transfer.events (COMPLETED)
```

Domain facts reuse the `Event` schema unchanged: each is a `ProcessingReference`
whose `type` names the fact (`transfer`, `fraud-check`, `aup-check`, `ledger-entry`)
and whose `description` holds `key=value` pairs. That encoding is simulation-only.

It covers, with assertions:

- every transfer follows exactly one valid state path, with no loss, duplicates, or reordering per key
- rejection reasons match the independent expectation, and ledger postings exist only for completed transfers and are balanced
- the ledger service is stopped mid-run, work queues in Kafka, and it drains after restart
- N independent subscriber groups each receive every `transfer.events` record
- a malformed event stops only the ingest validator; downstream services keep completing transfers

The simulation is not matched by Surefire's default patterns, so `mvn verify`
skips it. Run it explicitly (about a minute):

```sh
mvn test -Dtest=BackboneSimulation
mvn test -Dtest=BackboneSimulation -Dsim.transfers=1000 -Dsim.subscribers=50
```

The summary is printed with a `[SIM]` prefix.
