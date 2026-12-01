"""SQLite storage: raw layer (raw_*), analytical layer (core_*), serving views (v_*).

One database file keeps every write transaction atomic: a page of events and the source
cursor that points past it commit together; a transformed chunk and the watermark that
marks it done commit together. That is what makes restarts safe.
"""
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from . import config

SCHEMA = """
-- ============================================================ control
CREATE TABLE IF NOT EXISTS checkpoints (
    name TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS ingest_batches (
    batch_id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL,
    cursor_before TEXT, cursor_after TEXT, record_count INTEGER NOT NULL, ingested_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS file_loads (
    source_file TEXT NOT NULL, sha256 TEXT NOT NULL, batch_id INTEGER NOT NULL, loaded_at TEXT NOT NULL,
    PRIMARY KEY (source_file, sha256));
CREATE TABLE IF NOT EXISTS cfg_settings (key TEXT PRIMARY KEY, value TEXT);

-- ============================================================ raw layer: append-only, exactly as received
CREATE TABLE IF NOT EXISTS raw_customers (
    raw_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL, source_file TEXT NOT NULL,
    line_no INTEGER NOT NULL, record_json TEXT NOT NULL, ingested_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raw_products (
    raw_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL, source_file TEXT NOT NULL,
    line_no INTEGER NOT NULL, record_json TEXT NOT NULL, ingested_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raw_historical_orders (
    raw_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL, source_file TEXT NOT NULL,
    line_no INTEGER NOT NULL, record_json TEXT NOT NULL, ingested_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raw_order_events (
    raw_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
    event_id TEXT, record_json TEXT NOT NULL, ingested_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS raw_shipment_events (
    raw_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
    event_id TEXT, record_json TEXT NOT NULL, ingested_at TEXT NOT NULL);

-- ============================================================ analytical layer: validated, deduplicated
CREATE TABLE IF NOT EXISTS core_customers (
    customer_id TEXT PRIMARY KEY, name TEXT, country TEXT, raw_id INTEGER NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS core_products (
    product_id TEXT PRIMARY KEY, description TEXT, category TEXT, raw_id INTEGER NOT NULL, updated_at TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS core_historical_orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT, product_id TEXT, quantity INTEGER, unit_price REAL,
    created_at TEXT, record_hash TEXT NOT NULL, raw_id INTEGER NOT NULL, loaded_at TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS core_order_events (
    event_id TEXT PRIMARY KEY,                    -- dedup key
    order_id TEXT NOT NULL, event_type TEXT, event_time TEXT NOT NULL, order_version INTEGER NOT NULL,
    status TEXT NOT NULL, customer_id TEXT, product_id TEXT, quantity INTEGER, unit_price REAL,
    record_hash TEXT NOT NULL, raw_id INTEGER NOT NULL, loaded_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_coe_order ON core_order_events(order_id);

CREATE TABLE IF NOT EXISTS core_orders (          -- current state, rebuilt per order from history + events
    order_id TEXT PRIMARY KEY,
    customer_id TEXT, product_id TEXT, quantity INTEGER, unit_price REAL,
    created_at TEXT,
    status TEXT NOT NULL,                         -- NEW | PAID | CANCELLED (from winning snapshot)
    current_version INTEGER NOT NULL,
    status_event_time TEXT,                       -- event_time of the winning snapshot
    last_event_time TEXT,
    event_count INTEGER NOT NULL,
    in_history INTEGER NOT NULL,
    updated_at TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS core_shipment_events (
    event_id TEXT PRIMARY KEY, shipment_id TEXT NOT NULL, order_id TEXT, event_type TEXT NOT NULL,
    milestone_rank INTEGER NOT NULL, event_time TEXT NOT NULL,
    record_hash TEXT NOT NULL, raw_id INTEGER NOT NULL, loaded_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_cse_shipment ON core_shipment_events(shipment_id);

CREATE TABLE IF NOT EXISTS core_shipments (       -- current state, rebuilt per shipment
    shipment_id TEXT PRIMARY KEY, order_id TEXT,
    status TEXT NOT NULL,                         -- furthest milestone reached
    milestone_rank INTEGER NOT NULL,
    label_created_at TEXT, picked_up_at TEXT, in_transit_at TEXT, out_for_delivery_at TEXT, delivered_at TEXT,
    first_event_time TEXT NOT NULL, last_event_time TEXT NOT NULL,
    event_count INTEGER NOT NULL, order_id_conflict INTEGER NOT NULL, updated_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_cs_order ON core_shipments(order_id);

CREATE TABLE IF NOT EXISTS dq_issues (
    issue_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL, raw_id INTEGER NOT NULL, record_key TEXT,
    rule TEXT NOT NULL, severity TEXT NOT NULL,   -- rejected | warning | duplicate
    detail TEXT, detected_at TEXT NOT NULL,
    UNIQUE (source, raw_id, rule));

-- ============================================================ serving views (what Power BI reads)
-- Reference time for delays: latest event time seen (stream time), so an outage of the
-- pipeline or a replay of old data does not make every order look late.
-- Override with cfg_settings.as_of = '<timestamp>' or 'wall_clock'.
CREATE VIEW IF NOT EXISTS v_as_of AS
SELECT CASE
         WHEN (SELECT value FROM cfg_settings WHERE key='as_of') = 'wall_clock'
              THEN strftime('%Y-%m-%dT%H:%M:%fZ','now')
         WHEN (SELECT value FROM cfg_settings WHERE key='as_of') IS NOT NULL
              THEN (SELECT value FROM cfg_settings WHERE key='as_of')
         ELSE COALESCE(MAX((SELECT MAX(event_time) FROM core_order_events),
                           (SELECT MAX(event_time) FROM core_shipment_events)),
                       strftime('%Y-%m-%dT%H:%M:%fZ','now'))
       END AS as_of;

CREATE VIEW IF NOT EXISTS v_order_fulfilment AS
SELECT o.order_id,
       COUNT(s.shipment_id)                                   AS shipment_count,
       MAX(COALESCE(s.milestone_rank, -1))                    AS best_rank,
       MIN(s.label_created_at)                                AS first_label_at,
       MIN(s.picked_up_at)                                    AS first_picked_up_at,
       MIN(s.delivered_at)                                    AS delivered_at,
       MAX(s.last_event_time)                                 AS last_shipment_event
FROM core_orders o LEFT JOIN core_shipments s ON s.order_id = o.order_id
GROUP BY o.order_id;

CREATE VIEW IF NOT EXISTS v_order_status AS
SELECT o.order_id, o.customer_id, c.name AS customer_name, COALESCE(c.country, 'UNKNOWN') AS country,
       o.product_id, p.description AS product_description, p.category AS product_category,
       o.quantity, o.unit_price, ROUND(o.quantity * o.unit_price, 2) AS order_value,
       o.created_at, o.status AS order_status, o.current_version, o.status_event_time, o.last_event_time,
       o.in_history, f.shipment_count, f.last_shipment_event, f.delivered_at,
       CASE WHEN o.status = 'CANCELLED' THEN 'CANCELLED'
            WHEN f.best_rank >= 4 THEN 'DELIVERED'
            WHEN f.best_rank >= 1 THEN 'IN_TRANSIT'
            WHEN f.best_rank =  0 THEN 'AWAITING_PICKUP'
            ELSE o.status END                                        AS fulfilment_status,
       CASE WHEN o.status = 'CANCELLED' OR f.best_rank >= 1 THEN 0 ELSE o.quantity END AS outstanding_to_ship,
       CASE WHEN o.status = 'CANCELLED' OR f.best_rank >= 4 THEN 0 ELSE o.quantity END AS outstanding_to_deliver
FROM core_orders o
JOIN v_order_fulfilment f ON f.order_id = o.order_id
LEFT JOIN core_customers c ON c.customer_id = o.customer_id
LEFT JOIN core_products  p ON p.product_id  = o.product_id;

CREATE VIEW IF NOT EXISTS v_outstanding_quantities AS
SELECT order_id, customer_id, country, product_id, product_category, quantity,
       outstanding_to_ship, outstanding_to_deliver, fulfilment_status, created_at, last_event_time
FROM v_order_status
WHERE outstanding_to_deliver > 0;

CREATE VIEW IF NOT EXISTS v_order_value_by_country AS
SELECT country,
       COUNT(*)                                                   AS order_count,
       SUM(quantity)                                              AS total_quantity,
       ROUND(SUM(order_value), 2)                                 AS total_order_value,
       SUM(CASE WHEN order_value IS NULL THEN 1 ELSE 0 END)       AS orders_without_value,
       SUM(outstanding_to_deliver)                                AS outstanding_to_deliver
FROM v_order_status
WHERE order_status <> 'CANCELLED'
GROUP BY country;

CREATE VIEW IF NOT EXISTS v_recent_shipments AS
SELECT s.shipment_id, s.order_id, s.status, s.label_created_at, s.picked_up_at, s.in_transit_at,
       s.out_for_delivery_at, s.delivered_at, s.last_event_time, s.event_count,
       o.customer_id, COALESCE(c.country, 'UNKNOWN') AS country, o.quantity,
       CASE WHEN o.order_id IS NULL THEN 0 ELSE 1 END AS order_known
FROM core_shipments s
LEFT JOIN core_orders o    ON o.order_id = s.order_id
LEFT JOIN core_customers c ON c.customer_id = o.customer_id;

CREATE VIEW IF NOT EXISTS v_delayed_orders AS
WITH a AS (SELECT as_of FROM v_as_of),
     cfg AS (SELECT CAST((SELECT value FROM cfg_settings WHERE key='ship_sla_hours') AS REAL)     AS ship_sla,
                    CAST((SELECT value FROM cfg_settings WHERE key='delivery_sla_hours') AS REAL) AS delivery_sla)
SELECT o.order_id, o.fulfilment_status, o.country, o.quantity, o.order_value,
       'PAID_NOT_SHIPPED'                                                  AS delay_reason,
       o.status_event_time                                                 AS clock_started_at,
       ROUND((julianday(a.as_of) - julianday(o.status_event_time)) * 24, 1) AS hours_waiting,
       cfg.ship_sla                                                        AS sla_hours,
       NULL                                                                AS shipment_id
FROM v_order_status o, a, cfg
WHERE o.fulfilment_status = 'PAID' AND o.shipment_count = 0
  AND (julianday(a.as_of) - julianday(o.status_event_time)) * 24 > cfg.ship_sla
UNION ALL
SELECT o.order_id, o.fulfilment_status, o.country, o.quantity, o.order_value,
       'SHIPMENT_NOT_DELIVERED',
       s.label_created_at,
       ROUND((julianday(a.as_of) - julianday(COALESCE(s.label_created_at, s.first_event_time))) * 24, 1),
       cfg.delivery_sla,
       s.shipment_id
FROM core_shipments s
JOIN v_order_status o ON o.order_id = s.order_id, a, cfg
WHERE s.status <> 'DELIVERED' AND o.order_status <> 'CANCELLED'
  AND (julianday(a.as_of) - julianday(COALESCE(s.label_created_at, s.first_event_time))) * 24 > cfg.delivery_sla;

-- Data quality = issues persisted while validating + live referential checks (these
-- resolve themselves when the late record finally arrives).
CREATE VIEW IF NOT EXISTS v_data_quality AS
SELECT source, rule, severity, COUNT(*) AS issue_count FROM dq_issues GROUP BY source, rule, severity
UNION ALL SELECT 'orders', 'unknown_customer', 'open_reference', COUNT(*) FROM core_orders o
    WHERE o.customer_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM core_customers c WHERE c.customer_id = o.customer_id)
UNION ALL SELECT 'orders', 'unknown_product', 'open_reference', COUNT(*) FROM core_orders o
    WHERE o.product_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM core_products p WHERE p.product_id = o.product_id)
UNION ALL SELECT 'orders', 'missing_quantity_or_price', 'open_reference', COUNT(*) FROM core_orders
    WHERE quantity IS NULL OR unit_price IS NULL
UNION ALL SELECT 'orders', 'events_without_history', 'open_reference', COUNT(*) FROM core_orders WHERE in_history = 0
UNION ALL SELECT 'orders', 'cancelled_after_shipping', 'open_reference', COUNT(*) FROM v_order_status o
    JOIN v_order_fulfilment f USING (order_id) WHERE o.order_status = 'CANCELLED' AND f.best_rank >= 1
UNION ALL SELECT 'shipments', 'unknown_order', 'open_reference', COUNT(*) FROM core_shipments s
    WHERE s.order_id IS NULL OR NOT EXISTS (SELECT 1 FROM core_orders o WHERE o.order_id = s.order_id)
UNION ALL SELECT 'shipments', 'conflicting_order_id', 'open_reference', COUNT(*) FROM core_shipments
    WHERE order_id_conflict = 1;

CREATE VIEW IF NOT EXISTS v_pipeline_counts AS
SELECT 'order_events' AS stream,
       (SELECT COUNT(*) FROM raw_order_events) AS raw_records,
       (SELECT COUNT(*) FROM core_order_events) AS accepted_unique,
       (SELECT COUNT(*) FROM dq_issues WHERE source='order_events' AND severity='duplicate') AS duplicates,
       (SELECT COUNT(DISTINCT raw_id) FROM dq_issues WHERE source='order_events' AND severity='rejected') AS rejected
UNION ALL SELECT 'shipment_events',
       (SELECT COUNT(*) FROM raw_shipment_events), (SELECT COUNT(*) FROM core_shipment_events),
       (SELECT COUNT(*) FROM dq_issues WHERE source='shipment_events' AND severity='duplicate'),
       (SELECT COUNT(DISTINCT raw_id) FROM dq_issues WHERE source='shipment_events' AND severity='rejected')
UNION ALL SELECT 'historical_orders',
       (SELECT COUNT(*) FROM raw_historical_orders), (SELECT COUNT(*) FROM core_historical_orders),
       (SELECT COUNT(*) FROM dq_issues WHERE source='historical_orders' AND severity='duplicate'),
       (SELECT COUNT(DISTINCT raw_id) FROM dq_issues WHERE source='historical_orders' AND severity='rejected')
UNION ALL SELECT 'customers',
       (SELECT COUNT(*) FROM raw_customers), (SELECT COUNT(*) FROM core_customers),
       (SELECT COUNT(*) FROM dq_issues WHERE source='customers' AND severity='duplicate'),
       (SELECT COUNT(DISTINCT raw_id) FROM dq_issues WHERE source='customers' AND severity='rejected')
UNION ALL SELECT 'products',
       (SELECT COUNT(*) FROM raw_products), (SELECT COUNT(*) FROM core_products),
       (SELECT COUNT(*) FROM dq_issues WHERE source='products' AND severity='duplicate'),
       (SELECT COUNT(DISTINCT raw_id) FROM dq_issues WHERE source='products' AND severity='rejected');
"""


def utcnow_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def connect(db_path=None):
    path = Path(db_path or config.DB_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, isolation_level=None, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")   # a committed transaction survives a crash / power loss
    return conn


def init_db(conn):
    conn.executescript(SCHEMA)
    with tx(conn):
        for k, v in (("ship_sla_hours", config.SHIP_SLA_HOURS),
                     ("delivery_sla_hours", config.DELIVERY_SLA_HOURS)):
            conn.execute("INSERT OR IGNORE INTO cfg_settings(key, value) VALUES (?, ?)", (k, str(v)))


@contextmanager
def tx(conn):
    """Write transaction; rolls back on any exception, including an injected crash."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def get_checkpoint(conn, name, default=None):
    row = conn.execute("SELECT value FROM checkpoints WHERE name = ?", (name,)).fetchone()
    return row["value"] if row else default


def set_checkpoint(conn, name, value):
    conn.execute(
        "INSERT INTO checkpoints(name, value, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        (name, str(value), utcnow_iso()))


def new_batch(conn, source, record_count, cursor_before=None, cursor_after=None):
    return conn.execute(
        "INSERT INTO ingest_batches(source, cursor_before, cursor_after, record_count, ingested_at) "
        "VALUES (?, ?, ?, ?, ?)", (source, cursor_before, cursor_after, record_count, utcnow_iso())).lastrowid
