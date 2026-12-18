plugins {
    java
    application
    id("com.github.davidmc24.gradle.plugin.avro") version "1.9.1"
}

group = "io.stoatflow.example"
version = "0.1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

application {
    mainClass = "io.stoatflow.example.flightbooking.FlightBookingNotificationProcessorApp"
    // RocksDB loads a native library
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
    maven {
        url = uri("https://maven.stoatflow.io/releases")
        credentials {
            username = providers.gradleProperty("stoatflowRepoUser").get()
            password = providers.gradleProperty("stoatflowRepoToken").get()
        }
    }
}

val kafkaVersion = "4.4.0"
val stoatflowVersion = "1.0.0-rc.10"
val confluentVersion = "8.2.0"

// Confluent's serde depends on its own kafka-clients build (x.y.z-ccs); keep Apache Kafka's.
configurations.all {
    resolutionStrategy.eachDependency {
        if (requested.group == "org.apache.kafka" && requested.name == "kafka-clients") {
            useVersion(kafkaVersion)
        }
    }
}

dependencies {
    implementation("io.stoatflow:stoatflow-core:$stoatflowVersion")
    implementation("io.confluent:kafka-streams-avro-serde:$confluentVersion")
    implementation("org.apache.avro:avro:1.12.1")
    implementation("org.slf4j:slf4j-api:2.0.18")
    runtimeOnly("ch.qos.logback:logback-classic:1.6.2")

    testImplementation("io.stoatflow:stoatflow-test-utils:$stoatflowVersion")
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.testcontainers:kafka:1.21.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("ch.qos.logback:logback-classic:1.6.2")
}

avro {
    isCreateSetters.set(false)
    fieldVisibility.set("PRIVATE")
    stringType.set("String")
}

tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    testLogging { events("passed", "skipped", "failed") }
}

// Unit tests (TopologyTestDriver, no Docker)
tasks.test {
    useJUnitPlatform { excludeTags("IntegrationTest") }
}

// Integration tests (Testcontainers Kafka, needs Docker)
val integrationTest by tasks.registering(Test::class) {
    description = "Runs the Testcontainers integration tests."
    group = LifecycleBasePlugin.VERIFICATION_GROUP
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("IntegrationTest") }
    shouldRunAfter(tasks.test)
}
