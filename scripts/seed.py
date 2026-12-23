from __future__ import annotations
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
import psycopg
from dotenv import load_dotenv

load_dotenv()

STATIONS: list[tuple[str, str, str, str]] = [
    ("TNG", "Tanger Ville", "Tanger", "Tanger-Tétouan-Al Hoceïma"),
    ("KEN", "Kénitra", "Kénitra", "Rabat-Salé-Kénitra"),
    ("RBV", "Rabat Ville", "Rabat", "Rabat-Salé-Kénitra"),
    ("RBR", "Rabat RIAD", "Rabat", "Rabat-Salé-Kénitra"),
    ("RBA", "Rabat Agdal", "Rabat", "Rabat-Salé-Kénitra"),
    ("CAS", "Casa Voyageurs", "Casablanca", "Casablanca-Settat"),
    ("CSP", "Casa Port", "Casablanca", "Casablanca-Settat"),
    ("SET", "Settat", "Settat", "Casablanca-Settat"),
    ("BGU", "Benguerir", "Benguerir", "Marrakech-Safi"),
    ("MRK", "Marrakech", "Marrakech", "Marrakech-Safi"),
    ("MKN", "Meknès", "Meknès", "Fès-Meknès"),
    ("FES", "Fès", "Fès", "Fès-Meknès"),
    ("TAZ", "Taza", "Taza", "Fès-Meknès"),
    ("OUJ", "Oujda", "Oujda", "Oriental")

]

TRAINS: list[dict[str, Any]] = [
    {
        "code": "AB-2001",
        "name": "Al Boraq / Correspondance Nord-Sud",
        "service_type": "AL_BORAQ",
        "hour_offset": 6,
        "stops": [("TNG", 0, 0), ("KEN", 50, 53), ("RBA", 80, 84), ("CAS", 130, 138), ("MRK", 295, 295)],
        "base_second": Decimal("65.00"),
    },
    {
        "code": "AB-2003",
        "name": "Al Boraq Express Matin",
        "service_type": "AL_BORAQ",
        "hour_offset": 8,
        "stops": [("TNG", 0, 0), ("KEN", 50, 52), ("RBA", 78, 81), ("CAS", 125, 125)],
        "base_second": Decimal("59.00"),
    },
    {
        "code": "AB-2005",
        "name": "Al Boraq Midi",
        "service_type": "AL_BORAQ",
        "hour_offset": 12,
        "stops": [("TNG", 0, 0), ("KEN", 50, 52), ("RBA", 78, 81), ("CAS", 125, 125)],
        "base_second": Decimal("62.00"),
    },
    {
        "code": "AB-2007",
        "name": "Al Boraq Soir",
        "service_type": "AL_BORAQ",
        "hour_offset": 18,
        "stops": [("TNG", 0, 0), ("KEN", 50, 52), ("RBA", 78, 81), ("CAS", 125, 125)],
        "base_second": Decimal("69.00"),
    },
    {
        "code": "AB-2002",
        "name": "Al Boraq Retour Sud-Nord",
        "service_type": "AL_BORAQ",
        "hour_offset": 9,
        "stops": [("CAS", 0, 0), ("RBA", 45, 48), ("KEN", 75, 78), ("TNG", 128, 128)],
        "base_second": Decimal("59.00"),
    },
    {
        "code": "AT-301",
        "name": "Atlas Casablanca - Marrakech",
        "service_type": "ATLAS",
        "hour_offset": 7,
        "stops": [("CAS", 0, 0), ("SET", 48, 50), ("BGU", 110, 113), ("MRK", 160, 160)],
        "base_second": Decimal("38.00"),
    },
    {
        "code": "AT-303",
        "name": "Atlas Rabat - Marrakech",
        "service_type": "ATLAS",
        "hour_offset": 10,
        "stops": [("RBA", 0, 0), ("CAS", 55, 62), ("SET", 110, 113), ("BGU", 172, 175), ("MRK", 225, 225)],
        "base_second": Decimal("40.00"),
    },
    {
        "code": "AT-305",
        "name": "Atlas Marrakech - Rabat",
        "service_type": "ATLAS",
        "hour_offset": 14,
        "stops": [("MRK", 0, 0), ("BGU", 50, 53), ("SET", 112, 115), ("CAS", 165, 172), ("RBA", 228, 228)],
        "base_second": Decimal("40.00"),
    },
    {
        "code": "AT-401",
        "name": "Atlas Casa Voyageurs - Fès",
        "service_type": "ATLAS",
        "hour_offset": 7,
        "stops": [("CAS", 0, 0), ("RBA", 55, 58), ("KEN", 85, 88), ("MKN", 175, 179), ("FES", 225, 225)],
        "base_second": Decimal("36.00"),
    },
    {
        "code": "AT-403",
        "name": "Atlas Fès - Casa Voyageurs",
        "service_type": "ATLAS",
        "hour_offset": 11,
        "stops": [("FES", 0, 0), ("MKN", 46, 50), ("KEN", 137, 140), ("RBA", 168, 172), ("CAS", 227, 227)],
        "base_second": Decimal("36.00"),
    },
    {
        "code": "AT-501",
        "name": "Atlas Fès - Oujda",
        "service_type": "ATLAS",
        "hour_offset": 8,
        "stops": [("FES", 0, 0), ("TAZ", 105, 110), ("OUJ", 295, 295)],
        "base_second": Decimal("58.00"),
    },
    {
        "code": "AT-503",
        "name": "Atlas Oujda - Fès",
        "service_type": "ATLAS",
        "hour_offset": 13,
        "stops": [("OUJ", 0, 0), ("TAZ", 185, 190), ("FES", 295, 295)],
        "base_second": Decimal("58.00"),
    },
    {
        "code": "AT-601",
        "name": "Atlas Tanger - Fès",
        "service_type": "ATLAS",
        "hour_offset": 15,
        "stops": [("TNG", 0, 0), ("KEN", 135, 140), ("MKN", 225, 229), ("FES", 275, 275)],
        "base_second": Decimal("48.00"),
    },
  {
        "code": "TNR-101",
        "name": "TNR Navette Kénitra - Casa Port",
        "service_type": "TNR",
        "hour_offset": 6,
        "stops": [
            ("KEN", 0, 0),
            ("RBA", 30, 32),
            ("RBR", 36, 37),
            ("CSP", 88, 88),
        ],
        "base_second": Decimal("28.00"),
    },
    {
        "code": "TNR-105",
        "name": "TNR Navette Casa Port - Kénitra",
        "service_type": "TNR",
        "hour_offset": 17,
        "stops": [
            ("CSP", 0, 0),
            ("RBR", 50, 51),
            ("RBA", 55, 57),
            ("KEN", 89, 89),
        ],
        "base_second": Decimal("28.00"),
    },
]

FIRST_CLASS_MULTIPLIER = Decimal("1.65")
SEATS_PER_CAR = 40
CARS_FIRST_CLASS = 1  
CARS_SECOND_CLASS = 4 


def get_dsn() -> str:
    """Construit la chaîne de connexion PostgreSQL à partir de l'environnement."""
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "railmaroc_ticketing")
    user = os.getenv("POSTGRES_USER", "railmaroc_user")
    password = os.getenv("POSTGRES_PASSWORD", "railmaroc_secret_password")
    return f"host={host} port={port} dbname={db} user={user} password={password}"


def build_seat_rows(train_id: int) -> list[tuple[int, int, str, str, str]]:
    """Génère exactement 200 sièges réalistes pour un train donné."""
    rows: list[tuple[int, int, str, str, str]] = []
    total_cars = CARS_FIRST_CLASS + CARS_SECOND_CLASS
    positions = ("WINDOW", "AISLE", "AISLE", "WINDOW")

    for car_number in range(1, total_cars + 1):
        seat_class = "FIRST" if car_number <= CARS_FIRST_CLASS else "SECOND"
        letters = ("A", "B", "C", "D")
        for row_num in range(1, (SEATS_PER_CAR // 4) + 1):
            for idx, letter in enumerate(letters):
                seat_number = f"{row_num}{letter}"
                position = positions[idx]
                rows.append((train_id, car_number, seat_number, seat_class, position))
    return rows


def seed_database() -> None:
    """Exécute le peuplement idempotent dans une transaction PostgreSQL unique."""
    dsn = get_dsn()
    base_date = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)

    with psycopg.connect(dsn) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                # 1. Insertion des gares
                for code, name, city, region in STATIONS:
                    cur.execute(
                        """
                        INSERT INTO stations (code, name, city, region)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (code) DO NOTHING;
                        """,
                        (code, name, city, region),
                    )

                cur.execute("SELECT code, station_id FROM stations;")
                station_ids = {code: sid for code, sid in cur.fetchall()}

                # 2. Insertion des trains, arrêts, tarifs et sièges
                total_seats_created = 0
                total_fares_created = 0

                for train in TRAINS:
                    departure = base_date + timedelta(hours=train["hour_offset"])
                    cur.execute(
                        """
                        INSERT INTO trains (code, name, service_type, departure_time, total_seats)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (code) DO UPDATE
                            SET name = EXCLUDED.name
                        RETURNING train_id;
                        """,
                        (
                            train["code"],
                            train["name"],
                            train["service_type"],
                            departure,
                            (CARS_FIRST_CLASS + CARS_SECOND_CLASS) * SEATS_PER_CAR,
                        ),
                    )
                    train_id = cur.fetchone()[0]

                    # Arrêts ordonnés (stop_order : 1..N)
                    for order, (st_code, arr_min, dep_min) in enumerate(train["stops"], start=1):
                        cur.execute(
                            """
                            INSERT INTO train_stops (
                                train_id, station_id, stop_order,
                                arrival_offset_min, departure_offset_min
                            )
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT (train_id, stop_order) DO NOTHING;
                            """,
                            (train_id, station_ids[st_code], order, arr_min, dep_min),
                        )

                    # Tarifs par tronçon unitaire [k, k+1)
                    num_stops = len(train["stops"])
                    base_second: Decimal = train["base_second"]
                    for seg_start in range(1, num_stops):
                        second_price = (base_second + Decimal(seg_start - 1) * Decimal("5.00")).quantize(
                            Decimal("0.01")
                        )
                        first_price = (second_price * FIRST_CLASS_MULTIPLIER).quantize(Decimal("0.01"))
                        for seat_class, price in (("SECOND", second_price), ("FIRST", first_price)):
                            cur.execute(
                                """
                                INSERT INTO segment_fares (
                                    train_id, from_order, to_order, seat_class, price_mad
                                )
                                VALUES (%s, %s, %s, %s, %s)
                                ON CONFLICT (train_id, from_order, to_order, seat_class) DO NOTHING;
                                """,
                                (train_id, seg_start, seg_start + 1, seat_class, price),
                            )
                            total_fares_created += cur.rowcount

                    # 200 sièges par train
                    seat_rows = build_seat_rows(train_id)
                    cur.executemany(
                        """
                        INSERT INTO seats (train_id, car_number, seat_number, seat_class, position)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (train_id, car_number, seat_number) DO NOTHING;
                        """,
                        seat_rows,
                    )
                    total_seats_created += len(seat_rows)

                # 3. Quelques voyageurs de démonstration
                sample_customers = [
                    ("Amina El Idrissi", "amina.idrissi@exemple.ma", "+212600112233"),
                    ("Youssef Benali", "youssef.benali@exemple.ma", "+212600445566"),
                    ("Salma Chraibi", "salma.chraibi@exemple.ma", "+212600778899"),
                ]
                cur.executemany(
                    """
                    INSERT INTO customers (full_name, email, phone)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (email) DO NOTHING;
                    """,
                    sample_customers,
                )

                cur.execute("SELECT COUNT(*) FROM stations;")
                st_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM trains;")
                tr_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM seats;")
                se_count = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM segment_fares;")
                fa_count = cur.fetchone()[0]

    print("=" * 68)
    print("Seed RailMaroc Polyglotte terminé avec succès (idempotent)")
    print("=" * 68)
    print(f"Gares           : {st_count}")
    print(f"Trains          : {tr_count}")
    print(f"Sièges en base  : {se_count} ({total_seats_created} traités)")
    print(f"Tarifs tronçons : {fa_count} ({total_fares_created} nouvellement créés)")
    print("=" * 68)


if __name__ == "__main__":
    seed_database()
