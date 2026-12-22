"""Synthetic ride generator. No addresses, payments or trips leave this machine."""
import random
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

from faker import Faker
from warehouse import read

fake = Faker("en_US")
RATES = {v["vehicle_type_id"]: v for v in read("map_vehicle_types")}


def price(vehicle, miles, minutes):
    rate = RATES[vehicle]
    def money(x):
        return Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    base = money(rate["base_rate"])
    distance = money(Decimal(str(miles)) * Decimal(str(rate["per_mile"])))
    time = money(minutes * Decimal(str(rate["per_minute"])))
    total = float(base+distance+time)
    return dict(base_fare=float(base), distance_fare=float(distance), time_fare=float(time),
                subtotal=total, surge_multiplier=1.0, tip_amount=0.0, total_fare=total)


def generate_uber_ride_confirmation(city=1, vehicle=1, payment=1, miles=8.5, minutes=24, cancelled=False):
    booking = datetime.now(timezone.utc).replace(tzinfo=None)
    pickup = booking + timedelta(minutes=4)
    ids = {key+"_id":str(uuid.uuid4()) for key in ("ride","driver","passenger","vehicle","pickup_location","dropoff_location")}
    return dict(**ids, confirmation_number="RV-"+ids["ride_id"][:8].upper(),
                vehicle_type_id=vehicle, vehicle_make_id=random.randint(1,7), payment_method_id=payment,
                ride_status_id=2 if cancelled else 1, pickup_city_id=city, dropoff_city_id=city,
                cancellation_reason_id=2 if cancelled else 4,
                passenger_name=fake.name(), passenger_email=fake.ascii_safe_email(), passenger_phone=fake.phone_number(),
                driver_name=fake.name(), driver_rating=round(random.uniform(4,5),2), driver_phone=fake.phone_number(),
                driver_license=fake.bothify("??-#######"), vehicle_model="Demo",
                vehicle_color=random.choice(["Black","Blue","Silver","White"]), license_plate=fake.bothify("???-####"),
                pickup_address=fake.street_address(), dropoff_address=fake.street_address(),
                pickup_latitude=float(fake.latitude()), pickup_longitude=float(fake.longitude()),
                dropoff_latitude=float(fake.latitude()), dropoff_longitude=float(fake.longitude()),
                distance_miles=miles, duration_minutes=minutes, booking_timestamp=booking.isoformat(),
                pickup_timestamp=pickup.isoformat(), dropoff_timestamp=(pickup+timedelta(minutes=minutes)).isoformat(),
                **price(vehicle,miles,minutes), rating=None if cancelled else random.randint(3,5))
