CREATE DATABASE metastore;

CREATE TABLE meters (
    meter_id      TEXT PRIMARY KEY,
    city          TEXT NOT NULL,
    customer_type TEXT NOT NULL
);
COPY meters FROM '/data/meters.csv' CSV HEADER;
