package io.stoatflow.example.flightbooking;

import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ValueAndTimestamp;
import io.stoatflow.example.flightbooking.avro.AirportInfoI18n;
import io.stoatflow.example.flightbooking.avro.Flight;
import io.stoatflow.example.flightbooking.avro.FlightEnriched;

public class AirportEnrichmentProcessor extends ContextualProcessor<String, Flight, String, FlightEnriched> {

    // We keep it read-only; underlying store is populated by a GlobalKTable. A GlobalKTable's store is timestamped,
    // so values come back as ValueAndTimestamp.
    private ReadOnlyKeyValueStore<String, ValueAndTimestamp<AirportInfoI18n>> airportInfoStore;

    @Override
    public void init(ProcessorContext<String, FlightEnriched> context) {
        super.init(context);
        this.airportInfoStore = context.getStateStore(FlightBookingNotificationProcessorApp.STATE_STORE_AIRPORT_INFO);
    }

    @Override
    public void process(Record<String, Flight> record) {
        final Flight flight = record.value();
        if (flight == null) {
            return;
        }

        final String dep = flight.getDepartureAirport();
        final String arr = flight.getArrivalAirport();

        final AirportInfoI18n depInfo = dep != null ? ValueAndTimestamp.getValueOrNull(airportInfoStore.get(dep)) : null;
        final AirportInfoI18n arrInfo = arr != null ? ValueAndTimestamp.getValueOrNull(airportInfoStore.get(arr)) : null;

        FlightEnriched enriched = toFlightEnriched(flight, depInfo, arrInfo);
        context().forward(record.withValue(enriched));
    }

    private static FlightEnriched toFlightEnriched(Flight flight, AirportInfoI18n depInfo, AirportInfoI18n arrInfo) {
        return FlightEnriched.newBuilder()
                .setFlightNumber(flight.getFlightNumber())
                .setDepartureDate(flight.getDepartureDate())
                .setDepartureTime(flight.getDepartureTime())
                .setArrivalTime(flight.getArrivalTime())
                .setAirline(flight.getAirline())
                .setDepartureAirport(flight.getDepartureAirport())
                .setArrivalAirport(flight.getArrivalAirport())
                .setDepartureTime(flight.getDepartureTime())
                .setArrivalTime(flight.getArrivalTime())
                .setFlightCategory(flight.getFlightCategory())
                .setDepartureAirportInfo(depInfo)
                .setArrivalAirportInfo(arrInfo)
                .build();
    }
}
