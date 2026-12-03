CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class':'NetworkTopologyStrategy','dc1':3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text, zone_id text, available bigint, reserved bigint, order_reserved bigint,
    last_event_us bigint, PRIMARY KEY ((product_id, zone_id))
);
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY, total_available bigint, total_reserved bigint
);
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text, product_id text, available bigint, reserved bigint, PRIMARY KEY (zone_id, product_id)
);
CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY, status text, items text, last_event_us bigint
);
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY, plan text, kafka_offset bigint, outcome text, schema_version int
);
