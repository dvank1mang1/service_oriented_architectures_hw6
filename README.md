# smart warehouse

a python producer accepts stock and order events over http. kafka keeps them in publication order. the consumer applies each operation to cassandra and commits the offset. prometheus and grafana show how quickly the warehouse catches up.

## run locally

start docker desktop, then run this in the repository directory. allow several minutes for the three database nodes to join on first startup.

```sh
docker compose up --build -d --wait
docker compose ps
docker compose exec cassandra-1 nodetool status
```

open the [producer api](http://localhost:8087/docs), [consumer health](http://localhost:8088/health), [metrics](http://localhost:8088/metrics) or [grafana dashboard](http://localhost:3000/d/warehouse). grafana login is `admin` with password `warehouse-local`. migrations, topics, schema registration and dashboard provisioning run automatically. stop with `docker compose down`. named volumes keep the kafka log and the three database replicas.

## try a receipt

```sh
curl -i -X POST 'http://localhost:8087/events/PRODUCT_RECEIVED?version=2' \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"receipt-001","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100,"supplier_id":"SUP-001"}'
docker compose logs --tail 10 consumer
docker compose exec cassandra-1 cqlsh -k warehouse
```

http 202 returns the event id and kafka offset. once the consumer logs that offset, run these queries in cqlsh. repeating the same request leaves the balance at 100.

```sql
CONSISTENCY QUORUM;
SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';
SELECT * FROM inventory_by_product WHERE product_id='SKU-001';
SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A';
SELECT outcome, schema_version, supplier_id FROM processed_events WHERE event_id='receipt-001';
```

## operations

send a json body to `POST /events/{kind}`. every record carries an immutable event id and an iso timestamp with timezone. the producer supplies both when omitted. keep both values on retries. avro checks the shape before publication. the consumer checks business rules against current balances.

| kind | fields after the common header | effect |
|---|---|---|
| `PRODUCT_RECEIVED` | product_id, zone_id, quantity | add available stock. v2 also accepts supplier_id |
| `PRODUCT_SHIPPED` | product_id, zone_id, quantity | ship available units |
| `PRODUCT_MOVED` | product_id, from_zone, to_zone, quantity | transfer available units between zones |
| `PRODUCT_RESERVED` | product_id, zone_id, quantity | move available units into a manual reservation |
| `PRODUCT_RELEASED` | product_id, zone_id, quantity | return manually reserved units to available stock |
| `INVENTORY_COUNTED` | product_id, zone_id, counted_quantity | replace the available count, including zero |
| `ORDER_CREATED` | order_id, items | reserve every line and store the open order |
| `ORDER_COMPLETED` | order_id | ship the reserved lines and close the order |

an order line has product_id, zone_id and quantity. an order accepts up to 16 lines to keep the logged batch small. units held for an order stay assigned until completion. an invalid line rejects the whole operation.

## reads and writes

the [cql migrations](migrations) build a query-specific model. the compound partition key `(product_id, zone_id)` addresses one balance directly. `inventory_by_product` keeps a single row of totals per sku. `inventory_by_zone` partitions by zone and clusters by sku so listing a shelf uses one partition. orders and event receipts each use their own id as partition key. a very large zone would need buckets before its listing partition grew too large.

a single input partition gives one warehouse a total order, including multi-product orders. this limits throughput to one active writer. an independent warehouse could own another stream and its own inventory keys. kafka uses one local broker for this exercise. the three cassandra nodes keep three copies with network topology strategy in dc1.

reads and writes use quorum. two out of three replicas acknowledge each operation, so a read overlaps a completed write even during a single-node outage. reading at one saves a replica round trip and can return an older value. all needs all three nodes. this trade-off matters when the consumer reads a balance to build the next update.

## delivery and recovery

1. the `warehouse-state-consumer` group reads one record and checks its event id. a completed receipt skips repeat delivery.
2. the consumer compares the event time with the last accepted time for each touched stock row and the order, when present. an older or equal timestamp on any of them skips the whole operation. separate zones can have independent histories.
3. the consumer saves an immutable plan of the absolute balances under the event id with a conditional insert. one logged batch writes the new zone balances, product totals, zone listings and order. the batch uses a deterministic write timestamp increasing with the original kafka offset.
4. after quorum acknowledges the batch, the consumer marks the receipt complete and commits the offset synchronously. a crash after the plan or batch leaves a replayable operation. replaying a pending plan writes the same absolute values. kafka offsets and cassandra volumes belong to the same deployment and must be restored together.

a logged batch provides durable completion across partitions. separate live queries can briefly see different stages of an in-flight batch. check the views after the successful consumer log entry. [cassandra batch semantics](https://cassandra.apache.org/doc/latest/cassandra/developing/cql/dml.html)

invalid business data goes to `warehouse-events-dlq` with the original fields, original wire bytes, error code and reason, failure time, source partition and offset. the consumer waits for the broker acknowledgement before committing. during an infrastructure outage it rejoins the group and retries from the committed offset. a crash after a dlq acknowledgement can repeat a dlq entry with the same source coordinates.

```sh
curl -X POST http://localhost:8087/events/PRODUCT_SHIPPED -H 'Content-Type: application/json' \
  -d '{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":-5}'
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --max-messages 1
```

## schema changes

all eight types share the topic. each has its own registry subject. the wire header carries the registry id of the actual avro writer. the consumer maps that id to the record and version. v1 receipts acquire a null supplier. v2 receipts retain the supplier on the event receipt, so successive deliveries from different suppliers keep their own history.

1. add the next numbered avro file under `schemas`. preserve the record name and namespace and give a new optional field a default.
2. add a numbered idempotent cql migration for the new stored field. extend decoding, storage and the mixed-version check in `tests/scenarios.py`.
3. rebuild with `docker compose up --build -d --wait`. setup sets backward compatibility on each subject, tests the new writer against the previous version and registers it. deploy the reader before sending the new version.
4. query [receipt versions](http://localhost:8089/subjects/warehouse-events-PRODUCT_RECEIVED/versions). send a v1 receipt, a v2 receipt and another v1 receipt, then look up each event id in cqlsh. [schema compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)

## monitoring and failover

consumer health returns 200 after kafka assigns the partition and a quorum read succeeds. it returns 503 when either check fails. the consumer exposes processing duration, successful events by type, cassandra write errors and lag. lag is the difference between the kafka end offset and the group's committed offset. a separate observer reads the same offsets while the consumer is stopped. grafana uses that observer for lag and the consumer for throughput and errors.

stop the consumer with `docker compose stop consumer`, submit at least six events, and open [prometheus alerts](http://localhost:9090/alerts). the rule fires after lag stays above five for ten seconds. `docker compose start consumer` drains the queue.

to try a database failure, receive 200 units, run `docker compose stop cassandra-2` and ship 50. read the remaining 150 in cqlsh using `CONSISTENCY ONE;`, then `CONSISTENCY QUORUM;` and `CONSISTENCY ALL;`. the last read fails while one replica is down. run `docker compose start cassandra-2` and check for three `UN` rows with nodetool.

## integration test

```sh
python3 scripts/test.py
```

this command starts a separate compose project with fresh volumes and internal ports. it runs the eight assignment scenarios through the real producer, kafka, cassandra, registry and monitoring. it checks warehouse balances after every operation, submits a duplicate and a late event, reads the dlq, mixes schema versions, stops a database replica and tests all three consistency levels. it also stops the consumer, waits for a firing alert and checks the counters, dashboard and final backlog after restart. it removes the test project's containers and volumes at the end. use docker compose 2.24.4 or newer for the test port override.
