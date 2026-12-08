package io.stoatflow.example.flightbooking;

import org.apache.kafka.streams.kstream.ValueJoinerWithKey;
import io.stoatflow.example.flightbooking.avro.FlightEnriched;
import io.stoatflow.example.flightbooking.avro.UserFlightBooking;
import io.stoatflow.example.flightbooking.avro.UserFlightBookingEnriched;

public class BookingToFlightKVJoiner implements ValueJoinerWithKey<String, UserFlightBooking, FlightEnriched, UserFlightBookingEnriched> {
    @Override
    public UserFlightBookingEnriched apply(String s, UserFlightBooking userFlightBooking, FlightEnriched flightEnriched) {
        if (userFlightBooking == null || flightEnriched == null) return null;

        return UserFlightBookingEnriched.newBuilder()
                .setBookingId(userFlightBooking.getBookingId())
                .setUserId(userFlightBooking.getUserId())
                .setFlightNumber(flightEnriched.getFlightNumber())
                .setDepartureDate(flightEnriched.getDepartureDate())
                .setDepartureTime(flightEnriched.getDepartureTime())
                .setArrivalTime(flightEnriched.getArrivalTime())
                .setSeatNumber(userFlightBooking.getSeatNumber())
                .setReservationCode(userFlightBooking.getReservationCode())
                .setFlightClass(userFlightBooking.getFlightClass())
                .setStatus(userFlightBooking.getStatus())
                .setEmail(userFlightBooking.getEmail())
                .setPhoneNumber(userFlightBooking.getPhoneNumber())
                .setDeviceID(userFlightBooking.getDeviceID())
                .setPreferredLanguage(userFlightBooking.getPreferredLanguage())
                .setContactPreference(userFlightBooking.getContactPreference())
                .setDepartureAirportInfo(flightEnriched.getDepartureAirportInfo())
                .setArrivalAirportInfo(flightEnriched.getArrivalAirportInfo())
                .build();
    }
}
