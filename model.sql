CREATE TABLE IF NOT EXISTS bronze (
    event_key TEXT PRIMARY KEY, source TEXT NOT NULL, filename TEXT NOT NULL,
    raw_json TEXT NOT NULL, rejection TEXT
);
CREATE TABLE IF NOT EXISTS dim_location (
    pickup_city_id INTEGER, pickup_city TEXT, state TEXT, region TEXT,
    city_updated_at TEXT, __START_AT TEXT, __END_AT TEXT,
    PRIMARY KEY (pickup_city_id, __START_AT)
);
CREATE UNIQUE INDEX IF NOT EXISTS city_current ON dim_location(pickup_city_id) WHERE __END_AT IS NULL;
CREATE TABLE IF NOT EXISTS batches (
    batch_id INTEGER PRIMARY KEY, processed_at TEXT, input_count INTEGER, rejected INTEGER
);
CREATE VIEW IF NOT EXISTS rides_raw AS SELECT *, raw_json AS rides FROM bronze WHERE source='live';
CREATE VIEW IF NOT EXISTS bulk_rides AS SELECT * FROM bronze WHERE source='bulk';
CREATE VIEW IF NOT EXISTS quarantine AS SELECT * FROM bronze WHERE rejection IS NOT NULL;

-- One row per ride. The winning event is selected in the transactional sink.
CREATE VIEW IF NOT EXISTS dim_booking AS
SELECT ride_id, confirmation_number, dropoff_location_id, ride_status_id, ride_status,
       dropoff_city_id, cancellation_reason_id, cancellation_reason, dropoff_address,
       dropoff_latitude, dropoff_longitude, booking_timestamp, pickup_timestamp,
       dropoff_timestamp, pickup_address, pickup_latitude, pickup_longitude, pickup_location_id
FROM silver_obt;

CREATE VIEW IF NOT EXISTS dim_driver AS
SELECT driver_id, driver_name, driver_rating, driver_phone, driver_license
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY driver_id ORDER BY booking_timestamp DESC, ride_id DESC) rn
      FROM silver_obt) WHERE rn=1;
CREATE VIEW IF NOT EXISTS dim_passenger AS
SELECT passenger_id, passenger_name, passenger_email, passenger_phone
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY passenger_id ORDER BY booking_timestamp DESC, ride_id DESC) rn
      FROM silver_obt) WHERE rn=1;
CREATE VIEW IF NOT EXISTS dim_vehicle AS
SELECT vehicle_id, vehicle_make_id, vehicle_type_id, vehicle_model, vehicle_color, license_plate, vehicle_make, vehicle_type
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY booking_timestamp DESC, ride_id DESC) rn
      FROM silver_obt) WHERE rn=1;
CREATE VIEW IF NOT EXISTS dim_payment AS
SELECT payment_method_id, payment_method, is_card, requires_auth
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY payment_method_id ORDER BY booking_timestamp DESC, ride_id DESC) rn
      FROM silver_obt) WHERE rn=1;
CREATE VIEW IF NOT EXISTS fact AS
SELECT ride_id, pickup_city_id, city_updated_at, payment_method_id, driver_id, passenger_id, vehicle_id,
       distance_miles, duration_minutes, base_fare, distance_fare, time_fare, surge_multiplier,
       subtotal, total_fare, tip_amount, rating, base_rate, per_mile, per_minute
FROM silver_obt;

CREATE VIEW IF NOT EXISTS analytics AS
SELECT f.ride_id, b.confirmation_number, l.pickup_city, l.region, b.booking_timestamp,
       b.ride_status, v.vehicle_type, p.payment_method, f.distance_miles, f.duration_minutes,
       CASE WHEN b.ride_status_id=1 THEN ROUND(f.total_fare*100) ELSE 0 END AS fare_cents,
       s.source, s.quality_note
FROM fact f JOIN dim_booking b USING(ride_id)
JOIN dim_location l ON f.pickup_city_id=l.pickup_city_id AND f.city_updated_at=l.__START_AT
JOIN dim_vehicle v USING(vehicle_id)
JOIN dim_payment p USING(payment_method_id)
JOIN silver_obt s USING(ride_id);
