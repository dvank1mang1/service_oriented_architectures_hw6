import json

from cassandra import ConsistencyLevel
from cassandra.query import BatchStatement, BatchType

from warehouse.inventory import identifier, plan_event


class Store:
    def __init__(self, session, write_errors):
        self.write_errors = write_errors
        self.session = session
        self.statements = {}

    def prepared(self, query):
        if query not in self.statements:
            self.statements[query] = self.session.prepare(query)
        return self.statements[query]

    def write(self, query, args=()):
        try:
            self.session.execute(query, args or None)
        except Exception:
            self.write_errors.inc()
            raise

    def read(self, query, *args):
        return self.session.execute(self.prepared(query), args).one()

    def stock(self, product, zone):
        return self.read("SELECT * FROM inventory_by_product_zone WHERE product_id=? AND zone_id=?", product, zone)

    def order(self, order_id):
        return self.read("SELECT * FROM orders WHERE order_id=?", order_id)

    def total(self, product):
        return self.read("SELECT * FROM inventory_by_product WHERE product_id=?", product)

    def apply(self, kind, version, event, offset):
        event_id = identifier(event["event_id"])
        row = self.read("SELECT * FROM processed_events WHERE event_id=?", event_id)
        if row is None:
            plan = plan_event(self, kind, event)
            claim = self.prepared("INSERT INTO processed_events "
                                  "(event_id, plan, kafka_offset, outcome, schema_version, supplier_id) "
                                  "VALUES (?, ?, ?, 'pending', ?, ?) IF NOT EXISTS")
            self.write(claim, (event_id, json.dumps(plan), offset, version, event.get("supplier_id")))
            row = self.read("SELECT * FROM processed_events WHERE event_id=?", event_id)
        if row.outcome != "pending":
            return "duplicate"
        plan = json.loads(row.plan)
        if plan["outcome"] == "applied":
            self.write_batch(plan, row.kafka_offset)
        self.write(self.prepared("UPDATE processed_events SET outcome=? WHERE event_id=? IF outcome='pending'"),
                             (plan["outcome"], event_id))
        return plan["outcome"]

    def write_batch(self, plan, offset):
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        stamp = 1704067200000000 + offset

        def insert(table, columns, values):
            markers = ", ".join("?" for _ in values)
            stmt = f"INSERT INTO {table} ({columns}) VALUES ({markers}) USING TIMESTAMP ?"
            batch.add(self.prepared(stmt), [*values, stamp])

        for stock in plan["stocks"]:
            product, zone, available, reserved, _, _ = stock
            insert("inventory_by_product_zone", "product_id, zone_id, available, reserved, order_reserved, last_event_us", stock)
            insert("inventory_by_zone", "zone_id, product_id, available, reserved", [zone, product, available, reserved])
        for total in plan["totals"]:
            insert("inventory_by_product", "product_id, total_available, total_reserved", total)
        if plan["order"]:
            insert("orders", "order_id, status, items, last_event_us", plan["order"])
        self.write(batch)
