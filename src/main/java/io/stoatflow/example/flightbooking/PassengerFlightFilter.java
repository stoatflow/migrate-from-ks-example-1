package io.stoatflow.example.flightbooking;

import io.stoatflow.core.topology.Predicate;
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
