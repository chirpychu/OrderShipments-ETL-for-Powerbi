"""Raw -> analytical layer.

Each stream is processed in raw_id order from a watermark. A chunk's inserts, data-quality
issues, state rebuilds AND the new watermark commit in one transaction, so a crash anywhere
in the chunk rolls the whole chunk back and it is simply redone on restart.

Current state (core_orders, core_shipments) is never updated incrementally. For every order
or shipment touched by a chunk, it is rebuilt from ALL of its stored events. That makes the
result independent of arrival order: a late or out-of-order event gives the same answer as if
it had arrived on time, and replaying the same events always gives the same tables.
"""
import json
import logging
from collections import Counter

from . import config, db
from .validate import (SHIPMENT_MILESTONES, SHIPMENT_RANK, record_hash, validate_customer,
                       validate_historical_order, validate_order_event, validate_product,
                       validate_shipment_event)

log = logging.getLogger("transform")


def _issue(conn, source, raw_id, key, rule, severity, detail=None):
    conn.execute("INSERT OR IGNORE INTO dq_issues(source, raw_id, record_key, rule, severity, detail, detected_at) "
                 "VALUES (?,?,?,?,?,?,?)", (source, raw_id, key, rule, severity, detail, db.utcnow_iso()))


def _record_issues(conn, source, raw_id, key, issues):
    for rule, sev, detail in issues:
        _issue(conn, source, raw_id, key, rule, sev, detail)


def _load(rec_json):
    rec = json.loads(rec_json)
    if isinstance(rec, dict) and "__unparseable__" in rec:
        return None, rec
    return rec, rec


# ------------------------------------------------------------------ handlers (one per stream)
def _handle_reference(conn, rows, source, table, key, validator, columns):
    for r in rows:
        rec, raw = _load(r["record_json"])
        if rec is None:
            _issue(conn, source, r["raw_id"], None, "unparseable_record", "rejected", raw["__unparseable__"][:200])
            continue
        clean, issues = validator(rec)
        k = clean[key] if clean else None
        _record_issues(conn, source, r["raw_id"], k, issues)
        if clean is None:
            continue
        existing = conn.execute(f"SELECT t.raw_id, rb.batch_id FROM {table} t JOIN raw_{source} rb "
                                f"ON rb.raw_id = t.raw_id WHERE t.{key} = ?", (k,)).fetchone()
        if existing and existing["batch_id"] == r["batch_id"]:
            # same id twice in one file: first row wins
            _issue(conn, source, r["raw_id"], k, f"duplicate_{key}", "duplicate")
            continue
        # new id, or a newer file version of the reference data -> upsert
        cols = ", ".join(columns)
        conn.execute(f"INSERT INTO {table}({cols}, raw_id, updated_at) VALUES ({','.join('?' * (len(columns) + 2))}) "
                     f"ON CONFLICT({key}) DO UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in columns[1:]) +
                     ", raw_id=excluded.raw_id, updated_at=excluded.updated_at",
                     [clean[c] for c in columns] + [r["raw_id"], db.utcnow_iso()])
    return set(), set()


def handle_customers(conn, rows):
    return _handle_reference(conn, rows, "customers", "core_customers", "customer_id", validate_customer,
                             ["customer_id", "name", "country"])


def handle_products(conn, rows):
    return _handle_reference(conn, rows, "products", "core_products", "product_id", validate_product,
                             ["product_id", "description", "category"])


def handle_historical_orders(conn, rows):
    orders = set()
    for r in rows:
        rec, raw = _load(r["record_json"])
        if rec is None:
            _issue(conn, "historical_orders", r["raw_id"], None, "unparseable_record", "rejected",
                   raw["__unparseable__"][:200])
            continue
        clean, issues = validate_historical_order(rec)
        k = clean["order_id"] if clean else None
        _record_issues(conn, "historical_orders", r["raw_id"], k, issues)
        if clean is None:
            continue
        h = record_hash(rec)
        existing = conn.execute("SELECT record_hash FROM core_historical_orders WHERE order_id = ?", (k,)).fetchone()
        if existing:
            rule = "duplicate_order_id" if existing["record_hash"] == h else "conflicting_duplicate_order_id"
            _issue(conn, "historical_orders", r["raw_id"], k, rule, "duplicate")
            continue
        conn.execute("INSERT INTO core_historical_orders(order_id, customer_id, product_id, quantity, unit_price, "
                     "created_at, record_hash, raw_id, loaded_at) VALUES (?,?,?,?,?,?,?,?,?)",
                     (k, clean["customer_id"], clean["product_id"], clean["quantity"], clean["unit_price"],
                      clean["created_at"], h, r["raw_id"], db.utcnow_iso()))
        orders.add(k)
    return orders, set()


def _dedup_or_none(conn, table, source, raw_id, event_id, h):
    existing = conn.execute(f"SELECT record_hash FROM {table} WHERE event_id = ?", (event_id,)).fetchone()
    if not existing:
        return False
    # Same event_id again. If the content differs (seen in the data: redelivery with a shifted
    # event_time), the first accepted version stays canonical and the conflict is counted.
    rule = "duplicate_event" if existing["record_hash"] == h else "conflicting_duplicate_event"
    _issue(conn, source, raw_id, event_id, rule, "duplicate")
    return True


def handle_order_events(conn, rows):
    orders = set()
    for r in rows:
        rec, raw = _load(r["record_json"])
        if rec is None:
            _issue(conn, "order_events", r["raw_id"], None, "unparseable_record", "rejected",
                   raw["__unparseable__"][:200])
            continue
        clean, issues = validate_order_event(rec)
        key = clean["event_id"] if clean else (rec.get("event_id") if isinstance(rec, dict) else None)
        if clean is None:
            _record_issues(conn, "order_events", r["raw_id"], key, issues)
            continue
        h = record_hash(rec)
        if _dedup_or_none(conn, "core_order_events", "order_events", r["raw_id"], clean["event_id"], h):
            continue  # warnings of a duplicate were already counted on its first copy
        _record_issues(conn, "order_events", r["raw_id"], key, issues)
        conn.execute("INSERT INTO core_order_events(event_id, order_id, event_type, event_time, order_version, status, "
                     "customer_id, product_id, quantity, unit_price, record_hash, raw_id, loaded_at) "
                     "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                     (clean["event_id"], clean["order_id"], clean["event_type"], clean["event_time"],
                      clean["order_version"], clean["status"], clean["customer_id"], clean["product_id"],
                      clean["quantity"], clean["unit_price"], h, r["raw_id"], db.utcnow_iso()))
        orders.add(clean["order_id"])
    return orders, set()


def handle_shipment_events(conn, rows):
    shipments = set()
    for r in rows:
        rec, raw = _load(r["record_json"])
        if rec is None:
            _issue(conn, "shipment_events", r["raw_id"], None, "unparseable_record", "rejected",
                   raw["__unparseable__"][:200])
            continue
        clean, issues = validate_shipment_event(rec)
        key = clean["event_id"] if clean else (rec.get("event_id") if isinstance(rec, dict) else None)
        if clean is None:
            _record_issues(conn, "shipment_events", r["raw_id"], key, issues)
            continue
        h = record_hash(rec)
        if _dedup_or_none(conn, "core_shipment_events", "shipment_events", r["raw_id"], clean["event_id"], h):
            continue
        _record_issues(conn, "shipment_events", r["raw_id"], key, issues)
        conn.execute("INSERT INTO core_shipment_events(event_id, shipment_id, order_id, event_type, milestone_rank, "
                     "event_time, record_hash, raw_id, loaded_at) VALUES (?,?,?,?,?,?,?,?,?)",
                     (clean["event_id"], clean["shipment_id"], clean["order_id"], clean["event_type"],
                      SHIPMENT_RANK[clean["event_type"]], clean["event_time"], h, r["raw_id"], db.utcnow_iso()))
        shipments.add(clean["shipment_id"])
    return set(), shipments


# ------------------------------------------------------------------ deterministic state rebuilds
ATTRS = ("customer_id", "product_id", "quantity", "unit_price")


def rebuild_order(conn, order_id):
    h = conn.execute("SELECT * FROM core_historical_orders WHERE order_id = ?", (order_id,)).fetchone()
    events = conn.execute("SELECT * FROM core_order_events WHERE order_id = ? "
                          "ORDER BY order_version, event_time, event_id", (order_id,)).fetchall()
    if not h and not events:
        conn.execute("DELETE FROM core_orders WHERE order_id = ?", (order_id,))
        return
    state = {a: (h[a] if h else None) for a in ATTRS}
    status, version, status_time = "NEW", 0, None   # assumption: a historical order with no events is NEW
    for e in events:  # ascending version; the highest version (latest event_time on a tie) wins
        status, version, status_time = e["status"], e["order_version"], e["event_time"]
        for a in ATTRS:
            if e[a] is not None:  # an invalid/missing field in a snapshot never erases a known value
                state[a] = e[a]
    created_at = (h["created_at"] if h else None) or (min(e["event_time"] for e in events) if events else None)
    last_event = max((e["event_time"] for e in events), default=None)
    conn.execute(
        "INSERT INTO core_orders(order_id, customer_id, product_id, quantity, unit_price, created_at, status, "
        "current_version, status_event_time, last_event_time, event_count, in_history, updated_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET "
        "customer_id=excluded.customer_id, product_id=excluded.product_id, quantity=excluded.quantity, "
        "unit_price=excluded.unit_price, created_at=excluded.created_at, status=excluded.status, "
        "current_version=excluded.current_version, status_event_time=excluded.status_event_time, "
        "last_event_time=excluded.last_event_time, event_count=excluded.event_count, "
        "in_history=excluded.in_history, updated_at=excluded.updated_at",
        (order_id, state["customer_id"], state["product_id"], state["quantity"], state["unit_price"], created_at,
         status, version, status_time, last_event, len(events), 1 if h else 0, db.utcnow_iso()))


def rebuild_shipment(conn, shipment_id):
    events = conn.execute("SELECT * FROM core_shipment_events WHERE shipment_id = ? ORDER BY event_time, event_id",
                          (shipment_id,)).fetchall()
    if not events:
        conn.execute("DELETE FROM core_shipments WHERE shipment_id = ?", (shipment_id,))
        return
    # order_id: filled from sibling events when an event lacks it; most frequent wins on conflict
    counts = Counter(e["order_id"] for e in events if e["order_id"])
    order_id = None
    if counts:
        top = max(counts.values())
        order_id = next(e["order_id"] for e in events if e["order_id"] and counts[e["order_id"]] == top)
    rank = max(e["milestone_rank"] for e in events)
    first_at = {}
    for e in events:
        first_at.setdefault(e["event_type"], e["event_time"])
    conn.execute(
        "INSERT OR REPLACE INTO core_shipments(shipment_id, order_id, status, milestone_rank, label_created_at, "
        "picked_up_at, in_transit_at, out_for_delivery_at, delivered_at, first_event_time, last_event_time, "
        "event_count, order_id_conflict, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (shipment_id, order_id, SHIPMENT_MILESTONES[rank], rank,
         *(first_at.get(m) for m in SHIPMENT_MILESTONES),
         events[0]["event_time"], events[-1]["event_time"], len(events),
         1 if len(counts) > 1 else 0, db.utcnow_iso()))


# ------------------------------------------------------------------ driver
STREAMS = [
    ("customers", "raw_customers", handle_customers),
    ("products", "raw_products", handle_products),
    ("historical_orders", "raw_historical_orders", handle_historical_orders),
    ("order_events", "raw_order_events", handle_order_events),
    ("shipment_events", "raw_shipment_events", handle_shipment_events),
]


def process_stream(conn, name, raw_table, handler, chunk=None, fault=None):
    chunk = chunk or config.TRANSFORM_CHUNK
    wm_name = f"transform.{name}"
    done = 0
    while True:
        with db.tx(conn):
            wm = int(db.get_checkpoint(conn, wm_name, 0))
            rows = conn.execute(f"SELECT * FROM {raw_table} WHERE raw_id > ? ORDER BY raw_id LIMIT ?",
                                (wm, chunk)).fetchall()
            if not rows:
                break
            orders, shipments = handler(conn, rows)
            if fault:
                fault(f"mid_chunk:{name}")
            for oid in orders:
                rebuild_order(conn, oid)
            for sid in shipments:
                rebuild_shipment(conn, sid)
            db.set_checkpoint(conn, wm_name, rows[-1]["raw_id"])
        done += len(rows)
    if done:
        log.info("transform %s: %d raw records processed", name, done)
    return done


def transform_all(conn, fault=None, chunk=None):
    return {name: process_stream(conn, name, table, handler, chunk=chunk, fault=fault)
            for name, table, handler in STREAMS}


def rebuild_all(conn):
    """Full deterministic rebuild of current-state tables from stored events (repair tool)."""
    with db.tx(conn):
        for (oid,) in conn.execute("SELECT order_id FROM core_historical_orders UNION "
                                   "SELECT order_id FROM core_order_events").fetchall():
            rebuild_order(conn, oid)
        for (sid,) in conn.execute("SELECT DISTINCT shipment_id FROM core_shipment_events").fetchall():
            rebuild_shipment(conn, sid)
