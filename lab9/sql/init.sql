CREATE DATABASE mart;
\connect mart

CREATE TABLE mart_zone_daily (
    trip_date   date           NOT NULL,
    zone_id     integer        NOT NULL,
    trips       integer        NOT NULL,
    revenue     numeric(14, 2) NOT NULL,
    avg_fare    numeric(10, 2) NOT NULL,
    PRIMARY KEY (trip_date, zone_id)
);

CREATE TABLE mart_hourly (
    trip_date        date           NOT NULL,
    hour             smallint       NOT NULL,
    trips            integer        NOT NULL,
    revenue          numeric(14, 2) NOT NULL,
    avg_duration_min numeric(10, 2) NOT NULL,
    PRIMARY KEY (trip_date, hour)
);
