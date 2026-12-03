CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

USE warehouse;

CREATE TABLE IF NOT EXISTS zones (
    zone_id text PRIMARY KEY,
    capacity bigint
);

CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint,
    last_event_ms bigint
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id text PRIMARY KEY,
    status text,
    items text,
    last_event_ms bigint
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id uuid PRIMARY KEY,
    event_type text,
    event_at timestamp,
    product_id text,
    schema_version int,
    kafka_offset bigint,
    status text,
    plan text
);

INSERT INTO zones (zone_id, capacity) VALUES ('ZONE-A', 100000) IF NOT EXISTS;
INSERT INTO zones (zone_id, capacity) VALUES ('ZONE-B', 100000) IF NOT EXISTS;
INSERT INTO zones (zone_id, capacity) VALUES ('ZONE-C', 100000) IF NOT EXISTS;
