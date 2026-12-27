-- Cassandra : une table par question du tableau de bord
CREATE KEYSPACE IF NOT EXISTS energie
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Vue BATCH (remplie par serve.py depuis Gold)
CREATE TABLE IF NOT EXISTS energie.daily_city (
    city text, day date, total_kwh double, nb_meters bigint, nb_slots bigint, nb_anomalies bigint,
    PRIMARY KEY (city, day)
) WITH CLUSTERING ORDER BY (day DESC);

CREATE TABLE IF NOT EXISTS energie.city_hour (
    city text, hour int, usual_kwh double,
    PRIMARY KEY (city, hour)
);

-- Vue TEMPS RÉEL (remplie en continu par stream.py)
CREATE TABLE IF NOT EXISTS energie.live_city (
    city text, reading_ts timestamp, total_kwh double, nb_readings bigint,
    PRIMARY KEY (city, reading_ts)
) WITH CLUSTERING ORDER BY (reading_ts DESC);

CREATE TABLE IF NOT EXISTS energie.alerts (
    day date, reading_ts timestamp, meter_id text, city text, customer_type text,
    kwh double, avg_kwh double,
    PRIMARY KEY (day, reading_ts, meter_id)
) WITH CLUSTERING ORDER BY (reading_ts DESC, meter_id ASC);
