package io.stoatflow.example.flightbooking;

import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

import java.util.UUID;

import io.stoatflow.example.flightbooking.avro.*;

public class BookingNotificationProcessor
        extends ContextualProcessor<String, FlightStatusUpdate, String, UserFlightBookingNotification> {

    private KeyValueStore<String, UserFlightBookingEnriched> flightBookingsStore;

    @SuppressWarnings("unchecked")
    @Override
    public void init(ProcessorContext<String, UserFlightBookingNotification> context) {
        super.init(context);
        this.flightBookingsStore = (KeyValueStore<String, UserFlightBookingEnriched>)
                context.getStateStore(FlightBookingNotificationProcessorApp.STATE_STORE_FLIGHT_BOOKINGS);
    }

    @Override
    public void process(Record<String, FlightStatusUpdate> record) {
        final FlightStatusUpdate statusUpdate = record.value();
        if (statusUpdate == null) {
            return;
        }

        // key format: departureDate_flightNumber
        final String flightKey = statusUpdate.getDepartureDate() + "_" + statusUpdate.getFlightNumber();

        // iterate over all bookings for this flight
        try (KeyValueIterator<String, UserFlightBookingEnriched> iter = flightBookingsStore.prefixScan(
                flightKey + "_", Serdes.String().serializer())) {

            while (iter.hasNext()) {
                final var entry = iter.next();
                final UserFlightBookingEnriched booking = entry.value;
                if (booking == null) continue;

                // --- build notification ---
                final String notificationId = UUID.randomUUID().toString();

                final UserFlightBookingNotification notification = UserFlightBookingNotification.newBuilder()
                        .setNotificationId(notificationId)
                        .setUserDetails(NotificationUserDetails.newBuilder()
                                .setUserId(booking.getUserId())
                                .setNotificationId(notificationId)
                                .setEmail(booking.getEmail())
                                .setPhoneNumber(booking.getPhoneNumber())
                                .setDeviceID(booking.getDeviceID())
                                .setPreferredLanguage(booking.getPreferredLanguage())
                                .setContactPreference(booking.getContactPreference())
                                .build())
                        .setFlightDetails(NotificationFlightDetails.newBuilder()
                                .setFlightNumber(statusUpdate.getFlightNumber())
                                .setDepartureDate(statusUpdate.getDepartureDate())
                                .setFlightClass(booking.getFlightClass())
                                .setFlightStatus(statusUpdate.getStatus())
                                .setScheduledDepartureTime(booking.getDepartureTime())
                                .setNewDepartureTime(statusUpdate.getNewDepartureTime())
                                .setScheduledArrivalTime(booking.getArrivalTime())
                                .setNewArrivalTime(statusUpdate.getNewArrivalTime())
                                .setDepartureAirportInfo(booking.getDepartureAirportInfo())
                                .setArrivalAirportInfo(booking.getArrivalAirportInfo())
                                .build())
                        .setSeatNumber(booking.getSeatNumber())
                        .setReservationCode(booking.getReservationCode())
                        .setRemarks(statusUpdate.getRemarks())
                        .build();

                // emit with bookingId as the key (matches output topic contract)
                context().forward(new Record<>(booking.getBookingId(), notification, record.timestamp()));
            }
        }
    }
}
