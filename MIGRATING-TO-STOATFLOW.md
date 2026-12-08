# Migrating this application to StoatFlow with the OpenRewrite recipe

A step-by-step port of this Kafka Streams application to StoatFlow: the code with the
`stoatflow-openrewrite-recipe`, the build by hand, then the few things the recipe flags or cannot see.

Every step below was run against this repository: Kafka Streams 4.4.0 in, StoatFlow 1.0.0-rc.8 out, all 4
`TopologyTestDriver` tests and all 4 Testcontainers integration tests green afterwards, with no change to the
topology. The result is on the [`stoatflow`](https://github.com/stoatflow/migrate-from-ks-example-1/tree/stoatflow)
branch of this repository.

| Step | What | Who does it |
|---|---|---|
| 1 | Prerequisites | you, once |
| 2–4 | Preview the port, read the flags | the recipe |
| 5–6 | Apply it, review and clear the flags | the recipe, then you |
| 7 | Swap the dependencies | you (Gradle builds are not rewritten) |
| 8–9 | Build and test | you |
| 10 | Run it | you |

The **code half** of a port is this guide. The **data half**, carrying existing state stores across instead of
reprocessing, is the StoatFlow migration tool: see
[With data migration](https://stoatflow.io/docs/migration/with-data-migration).

---

## 1. Prerequisites

1. **A JDK from 17 to 25 for the migration run.** OpenRewrite has no parser for Java 26 or newer (on JDK 27 it
   fails with `Unable to construct Java25Parser`). This project builds on JDK 25, so nothing changes here.
2. **A green build on Kafka Streams.** The recipe matches on resolved types, so it needs sources that compile:

   ```bash
   ./gradlew build
   ```

3. **A StoatFlow licence and repository credentials.** Start a free 30-day trial at
   [stoatflow.io/trial](https://stoatflow.io/trial); the licence and your Maven repository credentials arrive by email.
4. **The repository credentials** in `~/.gradle/gradle.properties`:

   ```properties
   stoatflowRepoUser=<your user>
   stoatflowRepoToken=<your token>
   ```

   If you already build against StoatFlow with Maven, these are the username and password of the
   `stoatflow-releases` server in `~/.m2/settings.xml`.

5. **The licence**, for anything that starts the engine (the integration tests, `./gradlew run`). It is a single line
   starting with `sfl1.`, verified offline. Store it as an owner-only file:

   ```bash
   mkdir -p ~/.stoatflow
   printf '%s' 'sfl1....your licence...' > ~/.stoatflow/licence.key
   chmod 600 ~/.stoatflow/licence.key
   ```

   or set `STOATFLOW_LICENCE_KEY` (or `STOATFLOW_LICENCE_FILE`). Note the British spelling: `STOATFLOW_LICENSE_KEY`
   and `~/.stoatflow/license.key` are not read, and an older `key/…` licence is refused. Each deployment also declares
   its **environment class**: `production` (the default), `staging`, `development` or `other`. Steps 9 and 10 set it.
   See [Licence configuration](https://stoatflow.io/docs/getting-started/licence-configuration).

6. **A branch**, so the diff is easy to review and to throw away:

   ```bash
   git switch -c migrate-to-stoatflow
   ```

## 2. Create the init script

The init script applies the OpenRewrite Gradle plugin and the StoatFlow recipe without changing `build.gradle.kts`.
Keep it outside the repository, for example as `~/stoatflow-rewrite.init.gradle.kts`:

```kotlin
// Runs the StoatFlow migration recipe against a Gradle project without touching its build files.
initscript {
    repositories { maven { url = uri("https://plugins.gradle.org/m2") } }
    dependencies { classpath("org.openrewrite:plugin:7.39.0") }
}

rootProject {
    apply<org.openrewrite.gradle.RewritePlugin>()

    repositories {
        mavenCentral()
        maven {
            url = uri("https://maven.stoatflow.io/releases")
            credentials {
                username = providers.gradleProperty("stoatflowRepoUser").get()
                password = providers.gradleProperty("stoatflowRepoToken").get()
            }
        }
    }

    dependencies {
        // The recipe ships in lockstep with StoatFlow: use the version you are adopting.
        add("rewrite", "io.stoatflow:stoatflow-openrewrite-recipe:1.0.0-rc.8")
    }

    configure<org.openrewrite.gradle.RewriteExtension> {
        activeRecipe("io.stoatflow.rewrite.MigrateFromKafkaStreams")
        setExportDatatables(true)   // writes the PortingResiduals CSV next to the patch
    }
}
```

Two details matter:

- `apply<org.openrewrite.gradle.RewritePlugin>()` applies the plugin **by class**. Applying it by id,
  `apply(plugin = "org.openrewrite.rewrite")`, fails from an init script with
  `Plugin with id 'org.openrewrite.rewrite' not found`.
- `setExportDatatables(true)` is what produces the CSV in step 4. Without it you only get the patch.

## 3. Preview: the dry run

```bash
./gradlew --init-script ~/stoatflow-rewrite.init.gradle.kts rewriteDryRun
```

Nothing in `src/` changes. The run writes `build/reports/rewrite/rewrite.patch`; review it with
`git apply --stat build/reports/rewrite/rewrite.patch` or in your IDE. For this application it touches 8 files:

| File | What the recipe does |
|---|---|
| `BookingToFlightKVJoiner`, `PassengerFlightFilter` | `org.apache.kafka.streams.kstream.*` → `io.stoatflow.core.topology.*` |
| `AirportEnrichmentProcessor`, `FlightBookingProcessor`, `BookingNotificationProcessor` | Processor API → `io.stoatflow.core.processor.*`; stores, `KeyValue`, `ValueAndTimestamp` → `io.stoatflow.core.state.*` |
| `FlightBookingNotificationProcessorApp` | Imports, plus the entry point: `new KafkaStreams(builder.build(), props)` → `StoatFlow.fromBuilder(new StreamsConfig(props), builder)`. The uncaught-exception handler moves to `io.stoatflow.core.exception` and stays as it is |
| `FlightBookingNotificationProcessorAppTest` | `TopologyTestDriver`, `TestInputTopic`, `TestOutputTopic` → `io.stoatflow.testutils.*`; the test keeps `new TopologyTestDriver(builder.build(), props)` |
| `FlightBookingNotificationProcessorIntegrationTest` | `KafkaStreams` → `StoatFlow`, and `app.state() != KafkaStreams.State.RUNNING` → `app.kafkaStreamsState() != KafkaStreamsState.RUNNING` |

What it leaves alone, correctly: the topology itself, every `Serdes`, the Confluent Avro serdes, the Kafka clients
and Testcontainers code, the topic names, and `build.gradle.kts`.

The `state()` rewrite is the one worth a second look. StoatFlow's own `state()` returns a richer enum; the recipe
moves you to `kafkaStreamsState()`, which keeps Kafka Streams' states, so the comparison keeps its meaning.

## 4. Read the flags

The recipe never guesses. What needs your judgment goes into
`build/reports/rewrite/datatables/<timestamp>/io.stoatflow.rewrite.table.PortingResiduals.csv`, and into the code as
`/*~~(…)~~>*/` comments. Each row names the difference in its `kscId` column, the reference the
[Kafka Streams compatibility matrix](https://stoatflow.io/docs/reference/ks-compatibility-matrix) uses for it. This
application gets four rows, all in the tests:

| Flag (`kscId`) | Where | What it means here |
|---|---|---|
| **Serdes in the test driver** (`KSC-62`, twice) | `FlightBookingNotificationProcessorAppTest`, the driver | StoatFlow's `TopologyTestDriver` always runs records through the serdes, and commits after every `pipeInput`. Tests that pipe plain objects without serdes break. These tests set an Avro serde on every topic: **no change.** |
| **The processing-guarantee default** (`KSC-84`, twice) | both tests, at `props.put(...)` | StoatFlow defaults to exactly-once where Kafka Streams defaults to at-least-once, so the recipe asks you to set `processing.guarantee` explicitly. Here the properties come from `FlightBookingNotificationProcessorApp.streamsConfig(...)`, which already sets `exactly_once_v2`: the recipe cannot see across that call. **No change.** |

The main code gets no flags.

## 5. Apply

```bash
./gradlew --init-script ~/stoatflow-rewrite.init.gradle.kts rewriteRun
git diff --stat
```

## 6. Clear the flags

The flag comments stay in the source until you remove them. List them, then strip them once you have decided on
each:

```bash
grep -rn '/\*~~' src
perl -pi -e 's#/\*~~\(.*?\)~~>\*/##g' $(grep -rl '/\*~~' src)
```

## 7. Swap the dependencies

The recipe rewrites a Maven POM, but leaves Gradle build files to you. In `build.gradle.kts`:

```diff
 repositories {
     mavenCentral()
     maven("https://packages.confluent.io/maven/")
+    maven {
+        url = uri("https://maven.stoatflow.io/releases")
+        credentials {
+            username = providers.gradleProperty("stoatflowRepoUser").get()
+            password = providers.gradleProperty("stoatflowRepoToken").get()
+        }
+    }
 }

 val kafkaVersion = "4.4.0"
+val stoatflowVersion = "1.0.0-rc.8"

 dependencies {
-    implementation("org.apache.kafka:kafka-streams:$kafkaVersion")
+    implementation("io.stoatflow:stoatflow-core:$stoatflowVersion")
     ...
-    testImplementation("org.apache.kafka:kafka-streams-test-utils:$kafkaVersion")
+    testImplementation("io.stoatflow:stoatflow-test-utils:$stoatflowVersion")
```

Keep the rest: the Java 25 toolchain, the `kafka-clients` version pin (Confluent's serde still pulls its own
`-ccs` build), `--enable-native-access=ALL-UNNAMED` for RocksDB, and the Avro plugin.

## 8. Build

```bash
./gradlew build
```

The build is green, including the 4 `TopologyTestDriver` tests.

This application sets its processing guarantee with the string `"exactly_once_v2"` on purpose. StoatFlow's
`StreamsConfig` accepts that value but has no `EXACTLY_ONCE_V2` constant, and the recipe does not flag it, so an
application written with Kafka Streams' constant gets one compile error here:

```text
error: cannot find symbol
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
  symbol:   variable EXACTLY_ONCE_V2
```

Replace the constant with the string, or delete the line: exactly-once is StoatFlow's default.

## 9. Integration tests

The integration tests start the real engine against a Testcontainers broker, so they need the licence from step 1.
Declare them as class `other`, which a trial (like any licence that does not list `other`) neither counts nor asks a
label for:

```bash
STOATFLOW_LICENCE_ENVIRONMENT_CLASS=other ./gradlew integrationTest
```

All 4 tests pass, against the same broker as before. Without a licence the start is refused with
`LicenceValidationException: StoatFlow licence not found`, which lists every place it looked.

Nothing else needs to change. StoatFlow checks at start that every operator is named
(`ensure.explicit.internal.resource.naming`, on by default; Kafka Streams has it off), and this topology names them
all: the global table takes its node names from `Consumed.as("airport-info-source")`, as in Kafka Streams.

## 10. Run it

```bash
STOATFLOW_LICENCE_ENVIRONMENT_CLASS=development \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 ./gradlew run
```

Before the first start:

- **Create the output topic** `user_flight_booking_notification_v1`. StoatFlow refuses to start while a sink topic
  is missing; Kafka Streams lets the first send create it.
- **Declare the environment.** Locally, class `development` is free under a trial. In production, keep the default
  class `production` and set a stable label, for example `STOATFLOW_LICENCE_ENVIRONMENT=prd-eu`: a trial or production
  licence refuses a production start without one.
- **Allow the licence registry.** Every instance registers in `__stoatflow_licence` and `__stoatflow_licence_history`
  in your Kafka cluster. Grant the application DESCRIBE, READ and WRITE on both, and CREATE, or pre-create them; a
  trial refuses to start without the registry.
- **Revisit `NUM_STREAM_THREADS`.** StoatFlow maps `num.stream.threads` to its lane count, so the default of 2
  here means 2 lanes. Unset, StoatFlow sizes the lanes from the CPU cores.
- **One instance only.** Run a single replica. Several Kafka Streams instances become one StoatFlow instance.
- **State.** The new application reprocesses from the input topics by default. To carry the Kafka Streams state
  stores across instead, see [With data migration](https://stoatflow.io/docs/migration/with-data-migration).

## Summary of the port

| | Lines |
|---|---|
| Rewritten by the recipe | imports in 8 files, the entry point, 2 `state()` calls |
| Changed by hand | `build.gradle.kts` (dependencies, repository) |
| Flags reviewed, no change needed | serdes in the test driver ×2, the processing-guarantee default ×2 |
| Topology, processors, serdes, tests | unchanged |

## Troubleshooting

| Symptom | Cause |
|---|---|
| `Could not resolve io.stoatflow:stoatflow-openrewrite-recipe` | Usually credentials: a 401 from the repository reads as "not found". Check `stoatflowRepoUser` / `stoatflowRepoToken` first |
| `Plugin with id 'org.openrewrite.rewrite' not found` | The init script applies the plugin by id; apply it by class (step 2) |
| `Unable to construct Java25Parser` | The build runs on JDK 26 or newer; run the migration on 17–25 |
| `rewriteDryRun` succeeds but changes nothing | The project did not compile on Kafka Streams; the recipe skips sources it cannot type-check |
| No `PortingResiduals` CSV | `setExportDatatables(true)` is missing from the init script |
| `StoatFlow licence not found` | No licence configured. Use the British spelling: `STOATFLOW_LICENCE_KEY`, `~/.stoatflow/licence.key` |
| `MALFORMED` — "this is a Keygen licence key" | A licence from before offline licensing (`key/…`); ask for it to be re-issued as an `sfl1` licence |
| `ENVIRONMENT_REQUIRED` | A trial or production licence in class `production` needs `STOATFLOW_LICENCE_ENVIRONMENT`, or declare a non-production class |
| `licence file has insecure permissions` | `chmod 600 ~/.stoatflow/licence.key` |

Further reading: [Automated port](https://stoatflow.io/docs/migration/automated-port) ·
[Without data migration](https://stoatflow.io/docs/migration/without-data-migration) ·
[Licence configuration](https://stoatflow.io/docs/getting-started/licence-configuration) ·
[Kafka Streams compatibility matrix](https://stoatflow.io/docs/reference/ks-compatibility-matrix)
