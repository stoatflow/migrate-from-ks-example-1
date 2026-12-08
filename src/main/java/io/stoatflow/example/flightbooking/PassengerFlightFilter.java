package io.stoatflow.example.flightbooking;

import org.apache.kafka.streams.kstream.Predicate;
import io.stoatflow.example.flightbooking.avro.Flight;
import io.stoatflow.example.flightbooking.avro.FlightCategory;

public class PassengerFlightFilter implements Predicate<String, Flight> {
    @Override
    public boolean test(String s, Flight flight) {
        if (flight == null) {
            return false;
        }
        return FlightCategory.PASSENGER.equals(flight.getFlightCategory());
    }
}
