package io.stoatflow.example.flightbooking;

import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import io.stoatflow.example.flightbooking.avro.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class FlightBookingProcessor extends ContextualProcessor<String, UserFlightBookingEnriched, String, UserFlightBookingNotification> {

    private static final Logger log = LoggerFactory.getLogger(FlightBookingProcessor.class);

    private final String storeName;
    private KeyValueStore<String, UserFlightBookingEnriched> flightBookingsStore;

    public FlightBookingProcessor(final String storeName) {
        this.storeName = storeName;
    }

    @Override
    public void init(ProcessorContext<String, UserFlightBookingNotification> context) {
        super.init(context);
        this.flightBookingsStore = context.getStateStore(storeName);

        context.schedule(Duration.ofHours(1), PunctuationType.WALL_CLOCK_TIME, timestamp -> {
            try (KeyValueIterator<String, UserFlightBookingEnriched> it = flightBookingsStore.all()) {
                List<String> toDelete = new ArrayList<>();
                Instant streamtime = Instant.ofEpochMilli(timestamp);

                while (it.hasNext()) {
                    KeyValue<String, UserFlightBookingEnriched> kv = it.next();

                    String depDate = kv.value.getDepartureDate(); // ISO yyyy-MM-dd
                    if (depDate == null) continue;

                    ZonedDateTime dep = ZonedDateTime.parse(depDate + "T00:00:00Z");
                    if (dep.toInstant().isBefore(streamtime.minus(Duration.ofDays(3)))) {
                        toDelete.add(kv.key);
                    }
                }
                for (String key : toDelete) {
                    flightBookingsStore.delete(key);
                }
                if (!toDelete.isEmpty()) {
                    log.info("Evicted {} flight booking entries older than 3d", toDelete.size());
                }
            }
        });

        // schedule hourly cleanup punctuator
        context.schedule(
                Duration.ofHours(1),
                PunctuationType.WALL_CLOCK_TIME,
                timestamp -> cleanupOldBookings()
        );
    }

    @Override
    public void process(Record<String, UserFlightBookingEnriched> record) {
        final UserFlightBookingEnriched booking = record.value();
        if (booking == null) {
            return;
        }

        final String flightKey = booking.getDepartureDate() + "_" + booking.getFlightNumber();
        final String compositeKey = flightKey + "_" + booking.getBookingId();

        // update the booking store
        flightBookingsStore.put(compositeKey, booking);

        // send a notification
        final String notificationId = UUID.randomUUID().toString();

        UserFlightBookingNotification notification = UserFlightBookingNotification.newBuilder()
                .setNotificationId(notificationId)
                .setUserDetails(NotificationUserDetails.newBuilder()
                        .setUserId(booking.getUserId())
                        .setNotificationId(notificationId)     // keep same id at both levels, like in your example
                        .setEmail(booking.getEmail())
                        .setPhoneNumber(booking.getPhoneNumber())
                        .setDeviceID(booking.getDeviceID())
                        .setPreferredLanguage(booking.getPreferredLanguage())
                        .setContactPreference(booking.getContactPreference())
                        .build())
                .setFlightDetails(NotificationFlightDetails.newBuilder()
                        .setFlightNumber(booking.getFlightNumber())
                        .setDepartureDate(booking.getDepartureDate())
                        .setFlightClass(booking.getFlightClass())
                        // At booking time we may not have a status update yet—emit a sane default.
                        .setFlightStatus(FlightStatusEnum.BOOKED)
                        .setNewDepartureTime(null)
                        .setNewArrivalTime(null)
                        .setDepartureAirportInfo(booking.getDepartureAirportInfo())
                        .setArrivalAirportInfo(booking.getArrivalAirportInfo())
                        .build())
                .setSeatNumber(booking.getSeatNumber())
                .setReservationCode(booking.getReservationCode())
                .setRemarks(null)
                .build();

        context().forward(record
                .withKey(booking.getBookingId())
                .withValue(notification));
    }

    private void cleanupOldBookings() {
        final LocalDate cutoff = LocalDate.now().minusDays(3);

        try (KeyValueIterator<String, UserFlightBookingEnriched> iter = flightBookingsStore.all()) {
            while (iter.hasNext()) {
                final var entry = iter.next();
                final UserFlightBookingEnriched booking = entry.value;
                if (booking == null) continue;

                try {
                    LocalDate depDate = LocalDate.parse(booking.getDepartureDate(), DateTimeFormatter.ISO_DATE);
                    if (depDate.isBefore(cutoff)) {
                        flightBookingsStore.delete(entry.key);
                    }
                } catch (Exception e) {
                    // log & skip invalid date formats
                    System.err.printf("Could not parse departureDate '%s' for booking %s%n",
                            booking.getDepartureDate(), booking.getBookingId());
                }
            }
        }
    }
}
