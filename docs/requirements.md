# Requirements: flight booking notifications

The specification the application in this repository implements.

## Summary

Implement a Kafka Streams application that consumes flight, booking, airport, and flight status update data from Kafka topics, enriches and aggregates them, and emits real-time user flight booking notifications to an output topic. Notifications must include airport information in English and in the user’s preferred language.

---

## Description

A travel company requires a real-time notification service to inform users about updates to their booked flights.
The stream processing application should:

* Consume and aggregate information from **four source topics**:

    * `flight_v2`
    * `airport_info_i18n_v5`
    * `user_flight_booking_v3`
    * `flight_status_update_v1`
* Enrich flight status updates with **user booking details** and **airport metadata in multiple languages**.
* Generate enriched notification events and publish them to:

    * `user_flight_booking_notification_v1`

This service will ensure travelers are updated in their preferred communication channel (email, SMS, push notification) with context-rich and localised information.

---

## Scope

1. **Joins & State Management**
    * Join `user_flight_booking_v3` with `flight_v2` by `(flightNumber, departureDate)`.
    * Join with `flight_status_update_v1` by `(flightNumber, departureDate)`.
    * Enrich airports (departure + arrival) with `airport_info_i18n_v5`, resolving both English and user’s preferred language.
2. **Event Aggregation**
    * For every `FlightStatusUpdate`, generate a new notification event per user booking.
    * Support changes in departure/arrival times and delays.
3. **Language Handling**
    * Always include English metadata.
    * If available, include translated airport/city/country names in the user’s preferred language.
    * Fallback to English if translation is missing.
4. **Output**
    * Produce enriched `UserFlightBookingNotification` Avro records to `user_flight_booking_notification_v1` (p=36).
    * Ensure partitioning by `bookingId`.

---

## Inputs & Outputs

### Input Topics

* `flight_v2` (p=6, compacted)
* `airport_info_i18n_v5` (p=3, compacted)
* `user_flight_booking_v3` (p=12)
* `flight_status_update_v1` (p=12)

### Output Topic

* `user_flight_booking_notification_v1` (p=36)

---

## Avro Schemas

* **Input**: `Flight`, `AirportInfoI18n`, `UserFlightBooking`, `FlightStatusUpdate`
* **Output**: `UserFlightBookingNotification` (with embedded `NotificationUserDetails` and `NotificationFlightDetails`)

### Schema

```avsc
[
  {
    "type": "record",
    "name": "AirportInfoI18n",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "airportCode",
        "type": "string",
        "doc": "The IATA code of the airport."
      },
      {
        "name": "nameEnglish",
        "type": "string",
        "doc": "The name of the airport in English."
      },
      {
        "name": "cityEnglish",
        "type": "string",
        "doc": "The name of the city where the airport is located in English."
      },
      {
        "name": "countryEnglish",
        "type": "string",
        "doc": "The name of the country where the airport is located in English."
      },
      {
        "name": "translations",
        "type": {
          "type": "array",
          "items": {
            "type": "record",
            "name": "AirportTranslation",
            "fields": [
              {
                "name": "languageCode",
                "type": "string",
                "doc": "The ISO 639-1 language code (e.g., 'es' for Spanish, 'fr' for French)."
              },
              {
                "name": "name",
                "type": "string",
                "doc": "The name of the airport in the specified language."
              },
              {
                "name": "city",
                "type": "string",
                "doc": "The name of the city where the airport is located in the specified language."
              },
              {
                "name": "country",
                "type": "string",
                "doc": "The name of the country where the airport is located in the specified language."
              }
            ]
          }
        },
        "doc": "An array of translations for the airport's name, city, and country in various languages."
      }
    ]
  },
  {
    "type": "record",
    "name": "DepartureStatusUpdate",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "status",
        "type": {
          "type": "enum",
          "name": "FlightDepartureStatus",
          "symbols": ["ON_TIME", "DELAYED", "CANCELLED", "BOARDING", "DEPARTED"],
          "doc": "The current status of the flight."
        }
      },
      {
        "name": "baggageDropDesk",
        "type": ["null", "string"],
        "default": null,
        "doc": "The baggage drop or check-in desk number(s) (optional)."
      },
      {
        "name": "newGate",
        "type": ["null", "string"],
        "default": null,
        "doc": "The updated gate number if the gate has changed (optional)."
      },
      {
        "name": "newDepartureTime",
        "type": ["null", "string"],
        "default": null,
        "doc": "The updated departure date and time in ISO 8601 format if the departure date and time has changed (optional)."
      }
    ]
  },
  {
    "type": "enum",
    "name": "FlightCategory",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "symbols": [
      "PASSENGER",
      "FREIGHT",
      "GOVERNMENT",
      "PRIVATE_JET",
      "MILITARY",
      "EMERGENCY",
      "OTHER"
    ],
    "doc": "The category or type of flight."
  },
  {
    "type": "record",
    "name": "Flight",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "airline",
        "type": "string",
        "doc": "The airline operating the flight."
      },
      {
        "name": "departureAirport",
        "type": "string",
        "doc": "The IATA code of the departure airport."
      },
      {
        "name": "arrivalAirport",
        "type": "string",
        "doc": "The IATA code of the arrival airport."
      },
      {
        "name": "departureTime",
        "type": "string",
        "doc": "The scheduled departure date and time in ISO 8601 format."
      },
      {
        "name": "arrivalTime",
        "type": "string",
        "doc": "The scheduled arrival date and time in ISO 8601 format."
      },
      {
        "name": "flightCategory",
        "type": "io.stoatflow.example.flightbooking.avro.FlightCategory"
      }
    ]
  },
  {
    "type": "record",
    "name": "FlightEnriched",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "airline",
        "type": "string",
        "doc": "The airline operating the flight."
      },
      {
        "name": "departureAirport",
        "type": "string",
        "doc": "The IATA code of the departure airport."
      },
      {
        "name": "arrivalAirport",
        "type": "string",
        "doc": "The IATA code of the arrival airport."
      },
      {
        "name": "departureTime",
        "type": "string",
        "doc": "The scheduled departure date and time in ISO 8601 format."
      },
      {
        "name": "arrivalTime",
        "type": "string",
        "doc": "The scheduled arrival date and time in ISO 8601 format."
      },
      {
        "name": "flightCategory",
        "type": "io.stoatflow.example.flightbooking.avro.FlightCategory"
      },
      {
        "name": "departureAirportInfo",
        "type": ["null", "AirportInfoI18n"],
        "default": null,
        "doc": "Information on the departure airport (i18n)."
      },
      {
        "name": "arrivalAirportInfo",
        "type": ["null", "AirportInfoI18n"],
        "default": null,
        "doc": "Information on the arrival airport (i18n)."
      }
    ]
  },
  {
    "type": "record",
    "name": "FlightKey",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      }
    ]
  },
  {
    "type": "enum",
    "name": "FlightStatusEnum",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "symbols": [
      "BOOKED",
      "PLANNED",
      "ON_TIME",
      "DELAYED",
      "CANCELLED",
      "IN_AIR",
      "LANDED",
      "DIVERTED"
    ],
    "doc": "The current status of the flight."
  },
  {
    "type": "enum",
    "name": "FlightClass",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "symbols": ["ECONOMY", "BUSINESS", "FIRST"],
    "doc": "The flight class."
  },
  {
    "type": "enum",
    "name": "BookingStatus",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "symbols": ["BOOKED", "CHECKED_IN", "CANCELLED_BY_USER", "CANCELLED_BY_AIRLINE"],
    "doc": "The user flight booking status."
  },
  {
    "type": "enum",
    "name": "ContactPreference",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "symbols": ["EMAIL", "SMS", "PUSH_NOTIFICATION"],
    "doc": "The user's preferred method of contact."
  },
  {
    "type": "record",
    "name": "FlightStatusUpdate",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "eventId",
        "type": "string",
        "doc": "A unique identifier for the flight status update event."
      },
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "status",
        "type": "io.stoatflow.example.flightbooking.avro.FlightStatusEnum",
        "doc": "The current status of the flight, referencing the FlightStatus enum."
      },
      {
        "name": "newDepartureTime",
        "type": ["null", "string"],
        "default": null,
        "doc": "The updated departure date and time in ISO 8601 format if the departure date and time has changed (optional)."
      },
      {
        "name": "newArrivalTime",
        "type": ["null", "string"],
        "default": null,
        "doc": "The updated arrival date and time in ISO 8601 format if the arrival date and time has changed (optional)."
      },
      {
        "name": "remarks",
        "type": ["null", "string"],
        "default": null,
        "doc": "Any additional remarks or information about the flight status (optional)."
      }
    ]
  },
  {
    "type": "record",
    "name": "UserFlightBooking",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "bookingId",
        "type": "string",
        "doc": "A unique identifier for the booking (UUID v7)."
      },
      {
        "name": "userId",
        "type": "string",
        "doc": "A unique identifier for the user."
      },
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number of the booked flight."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "seatNumber",
        "type": "string",
        "doc": "The seat number assigned to the traveler."
      },
      {
        "name": "reservationCode",
        "type": "string",
        "doc": "The reservation code (PNR) associated with the booking."
      },
      {
        "name": "flightClass",
        "type": "io.stoatflow.example.flightbooking.avro.FlightClass"
      },
      {
        "name": "status",
        "type": "io.stoatflow.example.flightbooking.avro.BookingStatus"
      },
      {
        "name": "email",
        "type": ["null", "string"],
        "default": null,
        "doc": "The traveler's email address (optional)."
      },
      {
        "name": "phoneNumber",
        "type": ["null", "string"],
        "default": null,
        "doc": "The traveler's phone number (optional)."
      },
      {
        "name": "deviceID",
        "type": ["null", "string"],
        "default": null,
        "doc": "The device ID for the flight tracker app (optional)."
      },
      {
        "name": "preferredLanguage",
        "type": ["null", "string"],
        "default": null,
        "doc": "The user's preferred language for notifications, using ISO 639-1 codes (optional)."
      },
      {
        "name": "contactPreference",
        "type": "io.stoatflow.example.flightbooking.avro.ContactPreference"
      }
    ]
  },
  {
    "type": "record",
    "name": "UserFlightBookingEnriched",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "bookingId",
        "type": "string",
        "doc": "A unique identifier for the booking (UUID v7)."
      },
      {
        "name": "userId",
        "type": "string",
        "doc": "A unique identifier for the user."
      },
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number of the booked flight."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "departureTime",
        "type": "string",
        "doc": "The scheduled departure date and time in ISO 8601 format."
      },
      {
        "name": "arrivalTime",
        "type": "string",
        "doc": "The scheduled arrival date and time in ISO 8601 format."
      },
      {
        "name": "seatNumber",
        "type": "string",
        "doc": "The seat number assigned to the traveler."
      },
      {
        "name": "reservationCode",
        "type": "string",
        "doc": "The reservation code (PNR) associated with the booking."
      },
      {
        "name": "flightClass",
        "type": "io.stoatflow.example.flightbooking.avro.FlightClass"
      },
      {
        "name": "status",
        "type": "io.stoatflow.example.flightbooking.avro.BookingStatus"
      },
      {
        "name": "email",
        "type": ["null", "string"],
        "default": null,
        "doc": "The traveler's email address (optional)."
      },
      {
        "name": "phoneNumber",
        "type": ["null", "string"],
        "default": null,
        "doc": "The traveler's phone number (optional)."
      },
      {
        "name": "deviceID",
        "type": ["null", "string"],
        "default": null,
        "doc": "The device ID for the flight tracker app (optional)."
      },
      {
        "name": "preferredLanguage",
        "type": ["null", "string"],
        "default": null,
        "doc": "The user's preferred language for notifications, using ISO 639-1 codes (optional)."
      },
      {
        "name": "contactPreference",
        "type": "io.stoatflow.example.flightbooking.avro.ContactPreference"
      },
      {
        "name": "departureAirportInfo",
        "type": ["null", "AirportInfoI18n"],
        "default": null,
        "doc": "Information on the departure airport (i18n)."
      },
      {
        "name": "arrivalAirportInfo",
        "type": ["null", "AirportInfoI18n"],
        "default": null,
        "doc": "Information on the arrival airport (i18n)."
      }
    ]
  },
  {
    "type": "record",
    "name": "NotificationUserDetails",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "userId",
        "type": "string",
        "doc": "A unique identifier for the user."
      },
      {
        "name": "notificationId",
        "type": "string",
        "doc": "A unique identifier for the notification (UUID v7)."
      },
      {
        "name": "email",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The traveler's email address (optional)."
      },
      {
        "name": "phoneNumber",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The traveler's phone number (optional)."
      },
      {
        "name": "deviceID",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The device ID for the flight tracker app (optional)."
      },
      {
        "name": "preferredLanguage",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The user's preferred language for notifications, using ISO 639-1 codes (optional)."
      },
      {
        "name": "contactPreference",
        "type": "io.stoatflow.example.flightbooking.avro.ContactPreference"
      }
    ]
  },
  {
    "type": "record",
    "name": "NotificationFlightDetails",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "flightNumber",
        "type": "string",
        "doc": "The flight number of the booked flight."
      },
      {
        "name": "departureDate",
        "type": "string",
        "doc": "The date of departure in ISO 8601 format (YYYY-MM-DD)."
      },
      {
        "name": "flightClass",
        "type": "io.stoatflow.example.flightbooking.avro.FlightClass"
      },
      {
        "name": "flightStatus",
        "type": "io.stoatflow.example.flightbooking.avro.FlightStatusEnum",
        "doc": "The current status of the flight, referencing the FlightStatus enum."
      },
      {
        "name": "scheduledDepartureTime",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The scheduled departure date and time in ISO 8601 format."
      },
      {
        "name": "newDepartureTime",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The updated departure date and time in ISO 8601 format if the departure date and time has changed (optional)."
      },
      {
        "name": "scheduledArrivalTime",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The original arrival date and time in ISO 8601 format."
      },
      {
        "name": "newArrivalTime",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "The updated arrival date and time in ISO 8601 format if the arrival date and time has changed (optional)."
      },
      {
        "name": "departureAirportInfo",
        "type": "AirportInfoI18n",
        "doc": "Details of the departure airport in English and the user's preferred language."
      },
      {
        "name": "arrivalAirportInfo",
        "type": "AirportInfoI18n",
        "doc": "Details of the arrival airport in English and the user's preferred language."
      }
    ]
  },
  {
    "type": "record",
    "name": "UserFlightBookingNotification",
    "namespace": "io.stoatflow.example.flightbooking.avro",
    "fields": [
      {
        "name": "notificationId",
        "type": "string",
        "doc": "A unique identifier for the notification (UUID v7)."
      },
      {
        "name": "userDetails",
        "type": "NotificationUserDetails",
        "doc": "The user information for the flight booking."
      },
      {
        "name": "flightDetails",
        "type": "NotificationFlightDetails",
        "doc": "The flight details for the flight booking."
      },
      {
        "name": "seatNumber",
        "type": "string",
        "doc": "The seat number assigned to the traveler."
      },
      {
        "name": "reservationCode",
        "type": "string",
        "doc": "The reservation code (PNR) associated with the booking."
      },
      {
        "name": "remarks",
        "type": [
          "null",
          "string"
        ],
        "default": null,
        "doc": "Any additional remarks or information about the flight status (optional)."
      }
    ]
  }
]

```

---

## Example Output Record

```
k: 01936e3c-211a-732e-95f4-7237342abc65
v: {
  "notificationId": "550e8400-e29b-41d4-a716-446655440000",
  "userDetails": {
    "userId": "48f8c97a-5d5f-4a7e-901f-3a248c64b76d",
    "notificationId": "a1b2c3d4-e5f6-7890-a123-456789abcdef",
    "email": "user42@example.com",
    "phoneNumber": "+12345678942",
    "deviceID": "a9f3c64b-5d5f-4a7e-a4ef-4f5375d2fc3e",
    "preferredLanguage": "es",
    "contactPreference": "EMAIL"
  },
  "flightDetails": {
    "flightNumber": "FL2835",
    "departureDate": "2024-12-20",
    "flightClass": "ECONOMY",
    "flightStatus": "DELAYED",
    "newDepartureTime": "2024-12-20T16:45:00Z",
    "newArrivalTime": "2024-12-20T20:00:00Z",
    "departureAirport": {
      "airportCode": "ALC",
      "nameEnglish": "Alicante Airport",
      "cityEnglish": "Alicante",
      "countryEnglish": "Spain",
      "translations": [
        {
          "languageCode": "en",
          "name": "Alicante Airport",
          "city": "Alicante",
          "country": "Spain"
        },
        {
          "languageCode": "es",
          "name": "Aeropuerto de Alicante",
          "city": "Alicante",
          "country": "España"
        }
      ]
    },
    "arrivalAirport": {
      "airportCode": "JFK",
      "nameEnglish": "John F. Kennedy International Airport",
      "cityEnglish": "New York",
      "countryEnglish": "United States",
      "translations": [
        {
          "languageCode": "en",
          "name": "John F. Kennedy International Airport",
          "city": "New York",
          "country": "United States"
        }
      ]
    }
  },
  "seatNumber": "14B",
  "reservationCode": "ABC123",
  "remarks": "Technical issue causing delay."
}
```

---

## Acceptance Criteria

* [ ] Consumes events from all four input topics.
* [ ] Emits one enriched `UserFlightBookingNotification` per flight status update per user booking.
* [ ] A booking notification is sent for each incoming user flight booking event.
* [ ] Entries of the flight-bookings state store are evicted 3d after the flight departure date.  
* [ ] Notifications include:
    * Flight number, category, and class.
    * Flight status (with new departure/arrival times if present).
    * Departure and arrival airports (English + preferred language).
* [ ] Correct fallback to English when translation is missing.
* [ ] Output partitioned by `bookingId`.
* [ ] Valid Avro schema compatibility verified via Schema Registry.
* [ ] Tested with:
    * Multiple users booked on the same flight.
    * Multiple languages (English, French, Spanish).
    * Cancelled flights.
    * Delayed flights with updated times.

---

## Topology Design

![user-flight-booking-notification-processor_v0.3.9.excalidraw.png](user-flight-booking-notification-processor_v0.3.9.excalidraw.png)
