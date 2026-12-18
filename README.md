# Migrating a Kafka Streams application to StoatFlow

> **This is the `stoatflow` branch: the application after the port**, produced by following
> [`MIGRATING-TO-STOATFLOW.md`](MIGRATING-TO-STOATFLOW.md) on StoatFlow 1.0.0-rc.10. The Kafka Streams original is on
> [`main`](https://github.com/stoatflow/migrate-from-ks-example-1/tree/main). Running the tests and the application
> needs a StoatFlow licence (step 1 of the guide); the integration tests run with
> `STOATFLOW_LICENCE_ENVIRONMENT_CLASS=other ./gradlew integrationTest`.

This repository shows what it takes to move a real Kafka Streams application to
[StoatFlow](https://stoatflow.io): the same code, ported with StoatFlow's OpenRewrite recipe, then built and tested on
StoatFlow.

| Where | What |
|---|---|
| `main` | The **Kafka Streams** application, the starting point of the port |
| [`MIGRATING-TO-STOATFLOW.md`](MIGRATING-TO-STOATFLOW.md) | **The step-by-step port**: the recipe, the build change, the flags to review, the tests |
| [`stoatflow`](https://github.com/stoatflow/migrate-from-ks-example-1/tree/stoatflow) branch | **The result**: the same application on StoatFlow, after following the guide |

Compare the two with
[`main...stoatflow`](https://github.com/stoatflow/migrate-from-ks-example-1/compare/main...stoatflow): the topology,
processors, serdes and tests are unchanged; the port is imports, the entry point and the build's dependencies.

The application is deliberately not a toy. It exercises most of what a production Kafka Streams service uses:

- a re-key (`selectKey`) and the repartition it implies, a stream–table join and a `GlobalKTable`;
- the Processor API with custom state stores, prefix scans and wall-clock punctuators, and `merge`;
- Avro with Confluent Schema Registry, exactly-once processing;
- unit tests on `TopologyTestDriver` and integration tests on a Testcontainers Kafka broker.

## The application: user flight booking notifications

A Kafka Streams 4.4 application (Java 25, Gradle, Avro with Confluent Schema Registry) that joins flights, bookings,
airport information and flight status updates into user booking notifications.

Requirements: [docs/requirements.md](docs/requirements.md).

## Topology

![Topology of the user flight booking notification processor, drawn with KSTD](docs/user-flight-booking-notification-processor_v0.3.9.excalidraw.png)

*Drawn with [KSTD](https://kstd.thriving.dev/), the Kafka Streams Topology Design standard.*

| Input | Kind | Used for |
|---|---|---|
| `flight_v2` | `KStream` → filter passenger flights → enrich with airports → `KTable` | the flight side of the join |
| `airport_info_i18n_v5` | `GlobalKTable` (`airport-info`, in memory) | airport names, read by `AirportEnrichmentProcessor` |
| `user_flight_booking_v3` | `KStream` → re-key by `departureDate_flightNumber` → join the flights table | a notification per booking; bookings kept in `flight-bookings` |
| `flight_status_update_v1` | `KStream` → prefix scan of `flight-bookings` | a notification per booking of the updated flight |

Output: `user_flight_booking_notification_v1`, keyed by booking id. Exactly-once (`exactly_once_v2`).

## Build and test

```bash
./gradlew build             # compile, generate the Avro classes, unit tests (TopologyTestDriver, no Docker)
./gradlew integrationTest   # Testcontainers Kafka (needs Docker); Schema Registry is mocked (mock://)
```

## Run

Needs Kafka and a Schema Registry:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 ./gradlew run
```

Optional: `APPLICATION_ID` (default `user-flight-booking-notification-processor`), `NUM_STREAM_THREADS` (default 2).

## Licence

Apache License 2.0, see [LICENSE](LICENSE).
