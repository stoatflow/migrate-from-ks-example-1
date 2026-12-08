package io.stoatflow.example.flightbooking;
import io.stoatflow.core.KafkaStreamsState;
import io.stoatflow.core.StoatFlow;
import io.stoatflow.core.config.StreamsConfig;
import io.stoatflow.core.topology.StreamsBuilder;
import io.stoatflow.example.flightbooking.avro.*;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroDeserializer;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerializer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.testcontainers.kafka.ConfluentKafkaContainer;

import java.nio.file.Files;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static io.stoatflow.example.flightbooking.FlightBookingNotificationProcessorApp.*;

@Tag("IntegrationTest")
class FlightBookingNotificationProcessorIntegrationTest {

    private static final String MOCK_SCHEMA_REGISTRY_URL = "mock://schema-registry";

    private static final ConfluentKafkaContainer KAFKA = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.6.0");

    private static String bootstrapServers;

    private static final String[] ALL_TOPICS = {
            SOURCE_TOPIC_FLIGHT,
            SOURCE_TOPIC_AIRPORT_INFO_I18N,
            SOURCE_TOPIC_USER_FLIGHT_BOOKING,
            SOURCE_TOPIC_FLIGHT_STATUS_UPDATE,
            SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION,
    };

    @BeforeAll
    static void startKafka() {
        KAFKA.start();
        bootstrapServers = KAFKA.getBootstrapServers();
    }

    @AfterAll
    static void cleanup() {
        try (Admin admin = Admin.create(adminProps())) {
            admin.deleteTopics(Arrays.asList(ALL_TOPICS)).all().get(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception ignored) {}
        KAFKA.stop();
    }

    @BeforeEach
    void recreateTopics() throws Exception {
        try (Admin admin = Admin.create(adminProps())) {
            try {
                admin.deleteTopics(Arrays.asList(ALL_TOPICS)).all().get(10, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception ignored) {}
            for (int i = 0; i < 30; i++) {
                Thread.sleep(500);
                Set<String> remaining = admin.listTopics().names().get(10, java.util.concurrent.TimeUnit.SECONDS);
                if (Arrays.stream(ALL_TOPICS).noneMatch(remaining::contains)) break;
            }
            List<NewTopic> topics = Arrays.stream(ALL_TOPICS)
                    .map(t -> new NewTopic(t, 1, (short) 1))
                    .toList();
            admin.createTopics(topics).all().get(30, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    private static Properties adminProps() {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        return props;
    }

    private <T extends org.apache.avro.specific.SpecificRecord> KafkaProducer<String, T> createAvroProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, SpecificAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL);
        return new KafkaProducer<>(props);
    }

    private KafkaConsumer<String, UserFlightBookingNotification> createNotificationConsumer(String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, SpecificAvroDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL);
        return new KafkaConsumer<>(props);
    }

    private List<ConsumerRecord<String, UserFlightBookingNotification>> consumeRecords(
            KafkaConsumer<String, UserFlightBookingNotification> consumer, int expectedCount, long timeoutMs) {
        List<ConsumerRecord<String, UserFlightBookingNotification>> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (records.size() < expectedCount && System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, UserFlightBookingNotification> polled = consumer.poll(Duration.ofMillis(500));
            polled.forEach(records::add);
        }
        return records;
    }

    private List<ConsumerRecord<String, UserFlightBookingNotification>> consumeNoRecords(
            KafkaConsumer<String, UserFlightBookingNotification> consumer, long timeoutMs) {
        List<ConsumerRecord<String, UserFlightBookingNotification>> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, UserFlightBookingNotification> polled = consumer.poll(Duration.ofMillis(500));
            polled.forEach(records::add);
        }
        return records;
    }

    private StoatFlow buildAndStartApp(String testId) throws Exception {
        StreamsBuilder builder = new StreamsBuilder();
        Map<String, String> serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL
        );
        FlightBookingNotificationProcessorApp.buildTopology(builder, serdeConfig);

        Properties props = FlightBookingNotificationProcessorApp.streamsConfig(bootstrapServers, MOCK_SCHEMA_REGISTRY_URL);
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "flight-booking-" + testId);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        props.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("kafka-streams-test-").toString());
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

        StoatFlow app = StoatFlow.fromBuilder(new StreamsConfig(props), builder);
        app.start();
        long deadline = System.currentTimeMillis() + 60_000;
        while (app.kafkaStreamsState() != KafkaStreamsState.RUNNING) {
            if (System.currentTimeMillis() > deadline) {
                app.close();
                fail("Kafka Streams did not reach RUNNING, state " + app.kafkaStreamsState());
            }
            Thread.sleep(200);
        }
        return app;
    }

    private static UserFlightBooking.Builder aUserFlightBooking() {
        return UserFlightBooking.newBuilder()
                .setUserId("user1")
                .setFlightNumber("BA123")
                .setDepartureDate("2025-10-13")
                .setFlightClass(FlightClass.ECONOMY)
                .setSeatNumber("1A")
                .setReservationCode("reservation123")
                .setBookingId("booking1")
                .setEmail("user@test.com")
                .setPhoneNumber("+441234567890")
                .setDeviceID("device123")
                .setPreferredLanguage("fr")
                .setContactPreference(ContactPreference.EMAIL)
                .setStatus(BookingStatus.BOOKED);
    }

    private static AirportInfoI18n.Builder anAirportInfoI18n() {
        return AirportInfoI18n.newBuilder()
                .setAirportCode("LHR")
                .setNameEnglish("London Heathrow")
                .setCityEnglish("London")
                .setCountryEnglish("Great Britain")
                .setTranslations(Arrays.asList(
                        AirportTranslation.newBuilder()
                                .setLanguageCode("fr")
                                .setName("Londres Heathrow")
                                .setCity("Londres")
                                .setCountry("Royaume-Uni")
                                .build()
                ));
    }

    private static Flight.Builder aFlight() {
        return Flight.newBuilder()
                .setFlightNumber("BA123")
                .setFlightCategory(FlightCategory.PASSENGER)
                .setAirline("British Airways")
                .setDepartureAirport("LHR")
                .setDepartureDate("2025-10-13")
                .setDepartureTime("2025-10-13T07:30:00Z")
                .setArrivalAirport("LHR")
                .setArrivalTime("2025-10-13T09:30:00Z");
    }

    private static FlightStatusUpdate.Builder aStatusUpdate(Flight flight) {
        return FlightStatusUpdate.newBuilder()
                .setEventId("update1")
                .setFlightNumber(flight.getFlightNumber())
                .setDepartureDate(flight.getDepartureDate())
                .setStatus(FlightStatusEnum.DELAYED)
                .setNewDepartureTime("2025-10-13T08:00:00Z")
                .setNewArrivalTime("2025-10-13T11:00:00Z");
    }

    @Test
    void shouldFilterNonPassengerFlights() throws Exception {
        String testId = UUID.randomUUID().toString().substring(0, 8);
        Flight flight = aFlight()
                .setFlightNumber("CG123")
                .setFlightCategory(FlightCategory.FREIGHT)
                .build();

        StoatFlow app = buildAndStartApp(testId);
        try {
            try (KafkaProducer<String, Flight> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT,
                        flight.getDepartureDate() + "_" + flight.getFlightNumber(), flight)).get();
            }
            // Wait for the record to be processed and committed
            Thread.sleep(1500);
        } finally {
            app.close();
        }

        try (var consumer = createNotificationConsumer("consumer-" + testId)) {
            consumer.subscribe(List.of(SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION));
            var records = consumeNoRecords(consumer, 5000);
            assertTrue(records.isEmpty(), "Freight flights should not produce notifications");
        }
    }

    @Test
    void shouldGenerateBookingNotificationWithAirportInfo() throws Exception {
        String testId = UUID.randomUUID().toString().substring(0, 8);
        AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
        Flight flight = aFlight().build();
        UserFlightBooking booking = aUserFlightBooking().build();

        StoatFlow app = buildAndStartApp(testId);
        try {
            // Send airport info first (GlobalKTable) — needs to be loaded before joins work
            try (KafkaProducer<String, AirportInfoI18n> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_AIRPORT_INFO_I18N,
                        lhrInfo.getAirportCode(), lhrInfo)).get();
            }
            Thread.sleep(3000);

            // Send flight — needs to be in table state before booking arrives
            try (KafkaProducer<String, Flight> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT,
                        flight.getDepartureDate() + "_" + flight.getFlightNumber(), flight)).get();
            }
            Thread.sleep(3000);

            // Send booking — triggers notification via join
            try (KafkaProducer<String, UserFlightBooking> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_USER_FLIGHT_BOOKING,
                        booking.getBookingId(), booking)).get();
            }
            Thread.sleep(1500);
        } finally {
            app.close();
        }

        try (var consumer = createNotificationConsumer("consumer-" + testId)) {
            consumer.subscribe(List.of(SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION));
            var records = consumeRecords(consumer, 1, 30000);

            assertFalse(records.isEmpty(), "Should have at least one notification");
            UserFlightBookingNotification notification = records.get(0).value();
            assertEquals("user1", notification.getUserDetails().getUserId());
            assertEquals("BA123", notification.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.BOOKED, notification.getFlightDetails().getFlightStatus());
        }
    }

    @Test
    void shouldGenerateBookingNotificationWithAirportInfoAfterFlightStatusUpdate() throws Exception {
        String testId = UUID.randomUUID().toString().substring(0, 8);
        AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
        Flight flight = aFlight().build();
        UserFlightBooking booking = aUserFlightBooking().build();

        StoatFlow app = buildAndStartApp(testId);
        try {
            // Airport info (GlobalKTable)
            try (KafkaProducer<String, AirportInfoI18n> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_AIRPORT_INFO_I18N,
                        lhrInfo.getAirportCode(), lhrInfo)).get();
            }
            Thread.sleep(3000);

            // Flight — needs to be in table state before booking arrives
            try (KafkaProducer<String, Flight> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT,
                        flight.getDepartureDate() + "_" + flight.getFlightNumber(), flight)).get();
            }
            Thread.sleep(3000);

            // Booking — triggers first notification
            try (KafkaProducer<String, UserFlightBooking> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_USER_FLIGHT_BOOKING,
                        booking.getBookingId(), booking)).get();
            }
            Thread.sleep(3000);

            // Status update — triggers second notification
            FlightStatusUpdate statusUpdate = aStatusUpdate(flight).build();
            try (KafkaProducer<String, FlightStatusUpdate> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT_STATUS_UPDATE,
                        statusUpdate.getDepartureDate() + "_" + statusUpdate.getFlightNumber(), statusUpdate)).get();
            }
            Thread.sleep(1500);
        } finally {
            app.close();
        }

        try (var consumer = createNotificationConsumer("consumer-" + testId)) {
            consumer.subscribe(List.of(SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION));
            var records = consumeRecords(consumer, 2, 30000);

            assertTrue(records.size() >= 2, "Should have at least 2 notifications (booking + status update)");

            UserFlightBookingNotification notification1 = records.get(0).value();
            assertEquals("user1", notification1.getUserDetails().getUserId());
            assertEquals("BA123", notification1.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.BOOKED, notification1.getFlightDetails().getFlightStatus());

            UserFlightBookingNotification notification2 = records.get(1).value();
            assertEquals("user1", notification2.getUserDetails().getUserId());
            assertEquals("BA123", notification2.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.DELAYED, notification2.getFlightDetails().getFlightStatus());
        }
    }

    @Test
    void shouldGenerateBookingNotificationsAfterFlightStatusUpdateForAllFlightBookings() throws Exception {
        String testId = UUID.randomUUID().toString().substring(0, 8);
        AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
        Flight flight = aFlight().build();

        StoatFlow app = buildAndStartApp(testId);
        try {
            // Airport info (GlobalKTable)
            try (KafkaProducer<String, AirportInfoI18n> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_AIRPORT_INFO_I18N,
                        lhrInfo.getAirportCode(), lhrInfo)).get();
            }
            Thread.sleep(3000);

            // Flight — needs to be in table state before bookings arrive
            try (KafkaProducer<String, Flight> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT,
                        flight.getDepartureDate() + "_" + flight.getFlightNumber(), flight)).get();
            }
            Thread.sleep(3000);

            // 5 bookings — all need to be committed before status update triggers fan-out
            try (KafkaProducer<String, UserFlightBooking> producer = createAvroProducer()) {
                for (int i = 0; i < 5; i++) {
                    UserFlightBooking booking = aUserFlightBooking()
                            .setBookingId(String.format("booking%d", i))
                            .setReservationCode(String.format("reservationCode%d", i))
                            .setSeatNumber(String.format("seat%d", i))
                            .setUserId(String.format("user%d", i))
                            .build();
                    producer.send(new ProducerRecord<>(SOURCE_TOPIC_USER_FLIGHT_BOOKING,
                            booking.getBookingId(), booking)).get();
                }
            }
            Thread.sleep(3000);

            // Status update — triggers 5 notifications (one per booking)
            FlightStatusUpdate statusUpdate = aStatusUpdate(flight).build();
            try (KafkaProducer<String, FlightStatusUpdate> producer = createAvroProducer()) {
                producer.send(new ProducerRecord<>(SOURCE_TOPIC_FLIGHT_STATUS_UPDATE,
                        statusUpdate.getDepartureDate() + "_" + statusUpdate.getFlightNumber(), statusUpdate)).get();
            }
            Thread.sleep(1500);
        } finally {
            app.close();
        }

        try (var consumer = createNotificationConsumer("consumer-" + testId)) {
            consumer.subscribe(List.of(SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION));
            var records = consumeRecords(consumer, 10, 30000);

            assertEquals(10, records.size(), "Should have 10 notifications (5 bookings + 5 status updates)");

            // Split by status: order between different keys is not guaranteed
            var bookedNotifications = records.stream()
                    .map(ConsumerRecord::value)
                    .filter(n -> n.getFlightDetails().getFlightStatus() == FlightStatusEnum.BOOKED)
                    .toList();
            var delayedNotifications = records.stream()
                    .map(ConsumerRecord::value)
                    .filter(n -> n.getFlightDetails().getFlightStatus() == FlightStatusEnum.DELAYED)
                    .toList();

            assertEquals(5, bookedNotifications.size(), "Should have 5 booking notifications");
            assertEquals(5, delayedNotifications.size(), "Should have 5 status update notifications");

            // Verify all booking notifications have correct flight and unique user/booking data
            var bookedUserIds = bookedNotifications.stream()
                    .map(n -> n.getUserDetails().getUserId())
                    .sorted()
                    .toList();
            assertEquals(List.of("user0", "user1", "user2", "user3", "user4"), bookedUserIds);
            for (var notification : bookedNotifications) {
                assertEquals("BA123", notification.getFlightDetails().getFlightNumber());
            }

            // Verify all status update notifications
            for (var notification : delayedNotifications) {
                assertEquals("BA123", notification.getFlightDetails().getFlightNumber());
            }
        }
    }
}
