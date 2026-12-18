package io.stoatflow.example.flightbooking;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.Stores;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.stoatflow.example.flightbooking.avro.*;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class FlightBookingNotificationProcessorApp {

    private static final Logger log = LoggerFactory.getLogger(FlightBookingNotificationProcessorApp.class);

    static final String SOURCE_TOPIC_FLIGHT = "flight_v2";
    static final String SOURCE_TOPIC_AIRPORT_INFO_I18N = "airport_info_i18n_v5";
    static final String SOURCE_TOPIC_USER_FLIGHT_BOOKING = "user_flight_booking_v3";
    static final String SOURCE_TOPIC_FLIGHT_STATUS_UPDATE = "flight_status_update_v1";
    static final String SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION = "user_flight_booking_notification_v1";

    static final String STATE_STORE_AIRPORT_INFO = "airport-info";
    static final String STATE_STORE_FLIGHT_BOOKINGS = "flight-bookings";

    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String schemaRegistryUrl = env("SCHEMA_REGISTRY_URL", "http://localhost:8081");
        Map<String, String> serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);

        StreamsBuilder builder = new StreamsBuilder();
        buildTopology(builder, serdeConfig);

        KafkaStreams streams = new KafkaStreams(builder.build(), streamsConfig(bootstrapServers, schemaRegistryUrl));
        streams.setUncaughtExceptionHandler(e -> {
            log.error("Stream thread failed, replacing it", e);
            return StreamThreadExceptionResponse.REPLACE_THREAD;
        });

        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down");
            streams.close();
            shutdown.countDown();
        }, "shutdown-hook"));

        log.info("Starting user-flight-booking-notification-processor...");
        streams.start();
        shutdown.await();
    }

    static Properties streamsConfig(String bootstrapServers, String schemaRegistryUrl) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, env("APPLICATION_ID", "user-flight-booking-notification-processor"));
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, Integer.parseInt(env("NUM_STREAM_THREADS", "2")));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        return props;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    static void buildTopology(StreamsBuilder builder, Map<String, String> serdeConfig) {
        // Serdes
        Serde<String> stringSerde = Serdes.String();

        // Create Avro serdes with the provided schema registry config
        SpecificAvroSerde<UserFlightBookingEnriched> userFlightBookingEnrichedSerde = new SpecificAvroSerde<>();
        userFlightBookingEnrichedSerde.configure(serdeConfig, false);

        // custom state stores
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(STATE_STORE_FLIGHT_BOOKINGS),
                stringSerde,
                userFlightBookingEnrichedSerde
        ));

        // sources
        KStream<String, UserFlightBooking> bookings = builder.stream(
                SOURCE_TOPIC_USER_FLIGHT_BOOKING,
                Consumed.as("flight-booking-source"));

        KStream<String, Flight> flights = builder.stream(
                SOURCE_TOPIC_FLIGHT,
                Consumed.as("flight-source"));

        // materialised for AirportEnrichmentProcessor, which reads it by store name
        builder.globalTable(
                SOURCE_TOPIC_AIRPORT_INFO_I18N,
                Consumed.as("airport-info-source"),
                Materialized.as(Stores.inMemoryKeyValueStore(STATE_STORE_AIRPORT_INFO)));

        KStream<String, FlightStatusUpdate> flightStatusUpdates = builder.stream(
                SOURCE_TOPIC_FLIGHT_STATUS_UPDATE,
                Consumed.as("status-update-source"));

        // topology
        KStream<String, Flight> passengerFlights = flights
                .filter(new PassengerFlightFilter(), Named.as("passenger-flight-filter"));

        KTable<String, FlightEnriched> flightsEnriched = passengerFlights
                .process(AirportEnrichmentProcessor::new, Named.as("airport-enrichment-processor"))
                .toTable(Named.as("flights-enriched-table"), Materialized.as("flights-enriched"));

        KStream<String, UserFlightBookingEnriched> bookingsEnriched = bookings
                .selectKey((k, v) -> v.getDepartureDate() + "_" + v.getFlightNumber(), Named.as("booking-key-selector"))
                .join(flightsEnriched, new BookingToFlightKVJoiner(), Joined.as("bookings-to-flights-join"));

        KStream<String, UserFlightBookingNotification> notifications = bookingsEnriched
                .process(() -> new FlightBookingProcessor(STATE_STORE_FLIGHT_BOOKINGS),
                        Named.as("flight-booking-processor"), STATE_STORE_FLIGHT_BOOKINGS)
                .merge(flightStatusUpdates.process(BookingNotificationProcessor::new,
                                Named.as("booking-notification-processor"), STATE_STORE_FLIGHT_BOOKINGS),
                        Named.as("flight-status-update-merge"));

        // sink
        notifications.to(SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION, Produced.as("user-notification-sink"));
    }
}
