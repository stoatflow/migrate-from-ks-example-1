package io.stoatflow.example.flightbooking;

import io.stoatflow.example.flightbooking.avro.*;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.Properties;

import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG;
import static org.junit.jupiter.api.Assertions.*;
import static io.stoatflow.example.flightbooking.FlightBookingNotificationProcessorApp.*;

public class FlightBookingNotificationProcessorAppTest {

    private static final String MOCK_SCHEMA_REGISTRY_URL = "mock://schema-registry";

    TopologyTestDriver driver;
    TestInputTopic<String, Flight> flightIn;
    TestInputTopic<String, UserFlightBooking> userFlightBookingIn;
    TestInputTopic<String, AirportInfoI18n> airportInfoI18nIn;
    TestInputTopic<String, FlightStatusUpdate> flightStatusUpdateIn;
    TestOutputTopic<String, UserFlightBookingNotification> userFlightBookingNotificationOut;

    private SpecificAvroSerde<Flight> flightSerde() {
        SpecificAvroSerde<Flight> s = new SpecificAvroSerde<>();
        s.configure(Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL), false);
        return s;
    }

    private SpecificAvroSerde<UserFlightBooking> userFlightBookingSerde() {
        SpecificAvroSerde<UserFlightBooking> s = new SpecificAvroSerde<>();
        s.configure(Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL), false);
        return s;
    }

    private SpecificAvroSerde<AirportInfoI18n> airportInfoSerde() {
        SpecificAvroSerde<AirportInfoI18n> s = new SpecificAvroSerde<>();
        s.configure(Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL), false);
        return s;
    }

    private SpecificAvroSerde<FlightStatusUpdate> flightStatusUpdateSerde() {
        SpecificAvroSerde<FlightStatusUpdate> s = new SpecificAvroSerde<>();
        s.configure(Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL), false);
        return s;
    }

    private SpecificAvroSerde<UserFlightBookingNotification> userFlightBookingNotificationSerde() {
        SpecificAvroSerde<UserFlightBookingNotification> s = new SpecificAvroSerde<>();
        s.configure(Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL), false);
        return s;
    }

    @BeforeEach
    public void setup() {
        StreamsBuilder builder = new StreamsBuilder();
        FlightBookingNotificationProcessorApp.buildTopology(builder,
                Map.of(SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL));

        Properties props = FlightBookingNotificationProcessorApp.streamsConfig("dummy:9092", MOCK_SCHEMA_REGISTRY_URL);
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        this.driver = new TopologyTestDriver(builder.build(), props);

        this.flightIn = driver.createInputTopic(
                SOURCE_TOPIC_FLIGHT, Serdes.String().serializer(), flightSerde().serializer());
        this.userFlightBookingIn = driver.createInputTopic(
                SOURCE_TOPIC_USER_FLIGHT_BOOKING, Serdes.String().serializer(), userFlightBookingSerde().serializer());
        this.airportInfoI18nIn = driver.createInputTopic(
                SOURCE_TOPIC_AIRPORT_INFO_I18N, Serdes.String().serializer(), airportInfoSerde().serializer());
        this.flightStatusUpdateIn = driver.createInputTopic(
                SOURCE_TOPIC_FLIGHT_STATUS_UPDATE, Serdes.String().serializer(), flightStatusUpdateSerde().serializer());
        this.userFlightBookingNotificationOut = driver.createOutputTopic(
                SINK_TOPIC_USER_FLIGHT_BOOKING_NOTIFICATION, Serdes.String().deserializer(), userFlightBookingNotificationSerde().deserializer());
    }

    @AfterEach
    public void teardown() {
        driver.close();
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
    void shouldFilterNonPassengerFlights() {
            Flight flight = aFlight()
                    .setFlightNumber("CG123")
                    .setFlightCategory(FlightCategory.FREIGHT)
                    .build();

            flightIn.pipeInput(String.format("%s_%s", flight.getDepartureDate(), flight.getFlightNumber()), flight);
            assertTrue(userFlightBookingNotificationOut.isEmpty());
    }

    @Test
    void shouldGenerateBookingNotificationWithAirportInfo() {
            AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
            Flight flight = aFlight().build();
            UserFlightBooking booking = aUserFlightBooking().build();

            airportInfoI18nIn.pipeInput(lhrInfo.getAirportCode(), lhrInfo);
            flightIn.pipeInput(String.format("%s_%s", flight.getDepartureDate(), flight.getFlightNumber()), flight);
            userFlightBookingIn.pipeInput(booking.getBookingId(), booking);

            assertFalse(userFlightBookingNotificationOut.isEmpty());
            UserFlightBookingNotification notification1 = userFlightBookingNotificationOut.readValue();
            assertEquals("user1", notification1.getUserDetails().getUserId());
            assertEquals("BA123", notification1.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.BOOKED, notification1.getFlightDetails().getFlightStatus());
    }

    @Test
    void shouldGenerateBookingNotificationWithAirportInfoAfterFlightStatusUpdate() {
            AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
            Flight flight = aFlight().build();
            UserFlightBooking booking = aUserFlightBooking().build();

            // Set up the initial state
            airportInfoI18nIn.pipeInput(lhrInfo.getAirportCode(), lhrInfo);
            flightIn.pipeInput(String.format("%s_%s", flight.getDepartureDate(), flight.getFlightNumber()), flight);
            userFlightBookingIn.pipeInput(booking.getBookingId(), booking);

            FlightStatusUpdate statusUpdate = aStatusUpdate(flight).build();

            // Trigger status update
            flightStatusUpdateIn.pipeInput(String.format("%s_%s", statusUpdate.getDepartureDate(), statusUpdate.getFlightNumber()), statusUpdate);

            // Verify notifications
            assertEquals(2, userFlightBookingNotificationOut.getQueueSize());

            UserFlightBookingNotification notification1 = userFlightBookingNotificationOut.readValue();
            assertEquals("user1", notification1.getUserDetails().getUserId());
            assertEquals("BA123", notification1.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.BOOKED, notification1.getFlightDetails().getFlightStatus());

            UserFlightBookingNotification notification2 = userFlightBookingNotificationOut.readValue();
            assertEquals("user1", notification2.getUserDetails().getUserId());
            assertEquals("BA123", notification2.getFlightDetails().getFlightNumber());
            assertEquals(FlightStatusEnum.DELAYED, notification2.getFlightDetails().getFlightStatus());
            assertEquals("2025-10-13T09:30:00Z", notification2.getFlightDetails().getScheduledArrivalTime());
            assertEquals("2025-10-13T11:00:00Z", notification2.getFlightDetails().getNewArrivalTime());
    }

    @Test
    void shouldGenerateBookingNotificationsAfterFlightStatusUpdateForAllFlightBookings() {
            AirportInfoI18n lhrInfo = anAirportInfoI18n().build();
            Flight flight = aFlight().build();

            airportInfoI18nIn.pipeInput(lhrInfo.getAirportCode(), lhrInfo);
            flightIn.pipeInput(String.format("%s_%s", flight.getDepartureDate(), flight.getFlightNumber()), flight);

            for (int i = 0; i < 5; i++) {
                UserFlightBooking booking = aUserFlightBooking()
                        .setBookingId(String.format("booking%d", i))
                        .setReservationCode(String.format("reservationCode%d", i))
                        .setSeatNumber(String.format("seat%d", i))
                        .setUserId(String.format("user%d", i))
                        .build();
                userFlightBookingIn.pipeInput(booking.getBookingId(), booking);
            }

            FlightStatusUpdate statusUpdate = aStatusUpdate(flight).build();

            // Trigger status update
            flightStatusUpdateIn.pipeInput(String.format("%s_%s", statusUpdate.getDepartureDate(), statusUpdate.getFlightNumber()), statusUpdate);

            // Verify notifications
            assertEquals(10, userFlightBookingNotificationOut.getQueueSize());

            // Verify booking notifications in order
            for (int i = 0; i < 5; i++) {
                UserFlightBookingNotification notification = userFlightBookingNotificationOut.readValue();
                assertEquals("BA123", notification.getFlightDetails().getFlightNumber());
                assertEquals(String.format("reservationCode%d", i), notification.getReservationCode());
                assertEquals(String.format("seat%d", i), notification.getSeatNumber());
                assertEquals(String.format("user%d", i), notification.getUserDetails().getUserId());
                assertEquals(FlightStatusEnum.BOOKED, notification.getFlightDetails().getFlightStatus());
            }

            // Verify delayed status update notifications
            for (int i = 0; i < 5; i++) {
                UserFlightBookingNotification notification = userFlightBookingNotificationOut.readValue();
                assertEquals("BA123", notification.getFlightDetails().getFlightNumber());
                assertEquals(String.format("reservationCode%d", i), notification.getReservationCode());
                assertEquals(String.format("seat%d", i), notification.getSeatNumber());
                assertEquals(String.format("user%d", i), notification.getUserDetails().getUserId());
                assertEquals(FlightStatusEnum.DELAYED, notification.getFlightDetails().getFlightStatus());
            }

            assertTrue(userFlightBookingNotificationOut.isEmpty());
    }

}
