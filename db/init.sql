CREATE EXTENSION IF NOT EXISTS btree_gist;


CREATE TABLE IF NOT EXISTS stations (
    station_id   SERIAL PRIMARY KEY,
    code         VARCHAR(10)  NOT NULL UNIQUE,
    name         VARCHAR(100) NOT NULL UNIQUE,
    city         VARCHAR(80)  NOT NULL,
    region       VARCHAR(80)  NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS trains (
    train_id       SERIAL PRIMARY KEY,
    code           VARCHAR(20)  NOT NULL UNIQUE,
    name           VARCHAR(100) NOT NULL,
    service_type   VARCHAR(20)  NOT NULL CHECK (service_type IN ('AL_BORAQ', 'ATLAS', 'TNR')),
    departure_time TIMESTAMPTZ  NOT NULL,
    total_seats    INTEGER      NOT NULL CHECK (total_seats > 0),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS train_stops (
    stop_id           SERIAL PRIMARY KEY,
    train_id          INTEGER     NOT NULL REFERENCES trains(train_id) ON DELETE CASCADE,
    station_id        INTEGER     NOT NULL REFERENCES stations(station_id),
    stop_order        INTEGER     NOT NULL CHECK (stop_order >= 1),
    arrival_offset_min   INTEGER  NOT NULL CHECK (arrival_offset_min >= 0),
    departure_offset_min INTEGER  NOT NULL CHECK (departure_offset_min >= arrival_offset_min),
    CONSTRAINT uq_train_stop_order   UNIQUE (train_id, stop_order),
    CONSTRAINT uq_train_stop_station UNIQUE (train_id, station_id)
);

CREATE INDEX IF NOT EXISTS idx_train_stops_train_order
    ON train_stops (train_id, stop_order);


CREATE TABLE IF NOT EXISTS segment_fares (
    fare_id       SERIAL PRIMARY KEY,
    train_id      INTEGER        NOT NULL REFERENCES trains(train_id) ON DELETE CASCADE,
    from_order    INTEGER        NOT NULL CHECK (from_order >= 1),
    to_order      INTEGER        NOT NULL,
    seat_class    VARCHAR(10)    NOT NULL CHECK (seat_class IN ('FIRST', 'SECOND')),
    price_mad     NUMERIC(10, 2) NOT NULL CHECK (price_mad > 0),
    CONSTRAINT chk_fare_order CHECK (from_order < to_order),
    CONSTRAINT uq_segment_fare UNIQUE (train_id, from_order, to_order, seat_class)
);



CREATE TABLE IF NOT EXISTS seats (
    seat_id      SERIAL PRIMARY KEY,
    train_id     INTEGER     NOT NULL REFERENCES trains(train_id) ON DELETE CASCADE,
    car_number   INTEGER     NOT NULL CHECK (car_number >= 1),
    seat_number  VARCHAR(10) NOT NULL,
    seat_class   VARCHAR(10) NOT NULL CHECK (seat_class IN ('FIRST', 'SECOND')),
    position     VARCHAR(10) NOT NULL CHECK (position IN ('WINDOW', 'AISLE', 'CENTER')),
    CONSTRAINT uq_train_car_seat UNIQUE (train_id, car_number, seat_number)
);

CREATE INDEX IF NOT EXISTS idx_seats_train_class
    ON seats (train_id, seat_class, car_number, seat_id);



CREATE TABLE IF NOT EXISTS customers (
    customer_id  SERIAL PRIMARY KEY,
    full_name    VARCHAR(120) NOT NULL,
    email        VARCHAR(160) NOT NULL UNIQUE,
    phone        VARCHAR(30),
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);



CREATE TABLE IF NOT EXISTS bookings (
    booking_id     BIGSERIAL PRIMARY KEY,
    booking_ref    VARCHAR(24)    NOT NULL UNIQUE,
    train_id       INTEGER        NOT NULL REFERENCES trains(train_id),
    seat_id        INTEGER        NOT NULL REFERENCES seats(seat_id),
    customer_id    INTEGER        NOT NULL REFERENCES customers(customer_id),
    from_order     INTEGER        NOT NULL CHECK (from_order >= 1),
    to_order       INTEGER        NOT NULL,
    segment_range  int4range      GENERATED ALWAYS AS (int4range(from_order, to_order, '[)')) STORED,
    seat_class     VARCHAR(10)    NOT NULL CHECK (seat_class IN ('FIRST', 'SECOND')),
    total_price_mad NUMERIC(10, 2) NOT NULL CHECK (total_price_mad > 0),
    status         VARCHAR(15)    NOT NULL DEFAULT 'CONFIRMED'
                   CHECK (status IN ('CONFIRMED', 'CANCELLED')),
    lock_token     VARCHAR(64)    NOT NULL,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_booking_orders CHECK (from_order < to_order),
    CONSTRAINT fk_booking_from_stop FOREIGN KEY (train_id, from_order)
        REFERENCES train_stops (train_id, stop_order),
    CONSTRAINT fk_booking_to_stop FOREIGN KEY (train_id, to_order)
        REFERENCES train_stops (train_id, stop_order),
    -- Contrainte d'exclusion GiST : filet de sécurité ULTIME côté moteur SQL.
    -- Même si un verrou Redis expire prématurément pendant le paiement, deux
    -- transactions concurrentes visant des tronçons qui se chevauchent ne
    -- peuvent JAMAIS commiter toutes les deux.
    CONSTRAINT excl_no_overlapping_seat_booking
        EXCLUDE USING gist (
            train_id WITH =,
            seat_id WITH =,
            segment_range WITH &&
        )
        WHERE (status = 'CONFIRMED')
);

CREATE INDEX IF NOT EXISTS idx_bookings_train_range
    ON bookings USING gist (train_id, segment_range)
    WHERE (status = 'CONFIRMED');

CREATE INDEX IF NOT EXISTS idx_bookings_customer
    ON bookings (customer_id, created_at DESC);


CREATE TABLE IF NOT EXISTS payments (
    payment_id    BIGSERIAL PRIMARY KEY,
    booking_id    BIGINT         NOT NULL UNIQUE REFERENCES bookings(booking_id) ON DELETE CASCADE,
    amount_mad    NUMERIC(10, 2) NOT NULL CHECK (amount_mad > 0),
    method        VARCHAR(20)    NOT NULL CHECK (method IN ('CARD', 'WALLET', 'RAIL_PASS')),
    payment_ref   VARCHAR(40)    NOT NULL UNIQUE,
    status        VARCHAR(15)    NOT NULL CHECK (status IN ('CAPTURED', 'FAILED', 'REFUNDED')),
    processed_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);
