"""Tests for the guarantees the case asks for. Run:  python -m unittest -v"""
import json
import random
import shutil
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

from pipeline import config, db, ingest_events, ingest_files, serving, transform
from pipeline.runner import run_cycle
from pipeline.sources import HttpCursorSource, JsonlFileSource

INPUT = Path(__file__).resolve().parent.parent / "data" / "input"


class Crash(Exception):
    pass


def snapshot(conn):
    """Business content of the analytical layer (ignores load timestamps / raw ids)."""
    return {
        "orders": conn.execute("SELECT order_id, customer_id, product_id, quantity, unit_price, created_at, status, "
                               "current_version, event_count FROM core_orders ORDER BY order_id").fetchall(),
        "shipments": conn.execute("SELECT shipment_id, order_id, status, event_count FROM core_shipments "
                                  "ORDER BY shipment_id").fetchall(),
        "dq": conn.execute("SELECT source, rule, severity, issue_count FROM v_data_quality "
                           "ORDER BY 1, 2, 3").fetchall(),
        "by_country": conn.execute("SELECT * FROM v_order_value_by_country ORDER BY country").fetchall(),
    }


def as_tuples(snap):
    return {k: [tuple(r) for r in v] for k, v in snap.items()}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self._saved = {k: getattr(config, k) for k in
                       ("CUSTOMERS_FILE", "PRODUCTS_FILE", "HISTORICAL_ORDERS_FILE", "EXPORT_DIR")}
        config.CUSTOMERS_FILE = INPUT / "customers.csv"
        config.PRODUCTS_FILE = INPUT / "products.csv"
        config.HISTORICAL_ORDERS_FILE = INPUT / "historical_orders.json"
        config.EXPORT_DIR = self.tmp / "exports"

    def tearDown(self):
        for k, v in self._saved.items():
            setattr(config, k, v)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def new_conn(self, name="w.db"):
        conn = db.connect(self.tmp / name)
        db.init_db(conn)
        self.addCleanup(conn.close)
        return conn

    def file_source(self, path=None):
        return JsonlFileSource("events", path or INPUT / "sample_events.jsonl", max_lines=100)


class TestRestartAndRecovery(Base):
    def test_rerun_does_not_reload_or_double_count(self):
        conn = self.new_conn()
        src = self.file_source()
        run_cycle(conn, [src])
        first = as_tuples(snapshot(conn))
        raw = conn.execute("SELECT COUNT(*) FROM raw_order_events").fetchone()[0]
        stats = run_cycle(conn, [src])
        self.assertEqual(stats["files"], {"customers": 0, "products": 0, "historical_orders": 0})
        self.assertEqual(stats["events"]["events"], 0)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM raw_order_events").fetchone()[0], raw)
        self.assertEqual(as_tuples(snapshot(conn)), first)

    def test_crash_mid_transform_then_restart_matches_clean_run(self):
        clean = self.new_conn("clean.db")
        run_cycle(clean, [self.file_source()], export=False)
        expected = as_tuples(snapshot(clean))

        conn = self.new_conn("crashy.db")
        ingest_files.load_all(conn)
        ingest_events.poll_source(conn, self.file_source())
        calls = {"n": 0}

        def fault(stage):
            calls["n"] += 1
            if calls["n"] in (3, 7, 12):  # die in the middle of several chunks
                raise Crash(stage)

        for _ in range(10):
            try:
                transform.transform_all(conn, fault=fault, chunk=200)
                break
            except Crash:
                pass  # "process restarts"
        self.assertEqual(as_tuples(snapshot(conn)), expected)

    def test_crash_during_ingest_never_loses_or_duplicates_a_page(self):
        lines = (INPUT / "sample_events.jsonl").read_text().count("\n")
        conn = self.new_conn()
        n = {"i": 0}

        def fault(stage):
            n["i"] += 1
            if stage == "before_commit" and n["i"] % 5 == 0:
                raise Crash(stage)
            if stage == "after_fetch" and n["i"] % 7 == 0:
                raise Crash(stage)

        src = self.file_source()
        for _ in range(100):
            try:
                ingest_events.poll_source(conn, src, max_pages=1000, fault=fault)
                break
            except Crash:
                pass
        raw = conn.execute("SELECT (SELECT COUNT(*) FROM raw_order_events) + "
                           "(SELECT COUNT(*) FROM raw_shipment_events)").fetchone()[0]
        self.assertEqual(raw, lines)


class TestCorrectness(Base):
    def test_result_does_not_depend_on_arrival_order(self):
        lines = [l for l in (INPUT / "sample_events.jsonl").read_text().splitlines() if l.strip()]
        # drop redeliveries whose content conflicts (first-seen wins by design, so order matters for them)
        seen, conflicting = {}, set()
        for l in lines:
            e = json.loads(l)
            if e["event_id"] in seen and seen[e["event_id"]] != l:
                conflicting.add(e["event_id"])
            seen.setdefault(e["event_id"], l)
        lines = [l for l in lines if json.loads(l)["event_id"] not in conflicting]
        results = []
        for seed in (1, 2):
            random.Random(seed).shuffle(lines)
            p = self.tmp / f"shuffled{seed}.jsonl"
            p.write_text("\n".join(lines) + "\n")
            conn = self.new_conn(f"s{seed}.db")
            run_cycle(conn, [self.file_source(p)], export=False)
            results.append(as_tuples(snapshot(conn)))
        self.assertEqual(results[0], results[1])

    def _events(self, conn, events):
        p = self.tmp / f"e{time.monotonic_ns()}.jsonl"
        p.write_text("".join(json.dumps(e) + "\n" for e in events))
        ingest_events.poll_source(conn, JsonlFileSource(p.name, p))
        transform.transform_all(conn)

    @staticmethod
    def order_ev(eid, ver, status, t, qty=5, oid="O9"):
        return {"event_id": eid, "order_id": oid, "event_type": status.lower(), "event_time": t, "order_version": ver,
                "payload": {"status": status, "customer_id": "C0001", "product_id": "P0001",
                            "quantity": qty, "unit_price": 10.0}}

    def test_late_older_version_does_not_overwrite_newer(self):
        conn = self.new_conn()
        self._events(conn, [self.order_ev("e3", 3, "CANCELLED", "2026-11-01T03:00:00Z")])
        self._events(conn, [self.order_ev("e1", 1, "NEW", "2026-11-01T01:00:00Z"),
                            self.order_ev("e2", 2, "PAID", "2026-11-01T02:00:00Z", qty=7)])
        o = conn.execute("SELECT * FROM core_orders WHERE order_id='O9'").fetchone()
        self.assertEqual((o["status"], o["current_version"], o["quantity"]), ("CANCELLED", 3, 5))

    def test_invalid_field_in_snapshot_does_not_erase_known_value(self):
        conn = self.new_conn()
        self._events(conn, [self.order_ev("e1", 1, "NEW", "2026-11-01T01:00:00Z", qty=4),
                            self.order_ev("e2", 2, "PAID", "2026-11-01T02:00:00Z", qty=-1)])
        o = conn.execute("SELECT * FROM core_orders WHERE order_id='O9'").fetchone()
        self.assertEqual((o["status"], o["quantity"]), ("PAID", 4))

    def test_duplicates_counted_once_and_invalid_quarantined(self):
        conn = self.new_conn()
        e = self.order_ev("e1", 1, "PAID", "2026-11-01T01:00:00Z")
        bad = dict(self.order_ev("e2", 2, "PAID", "garbage"))
        self._events(conn, [e, e, e, bad, {"no": "event_id"}])
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM core_order_events").fetchone()[0], 1)
        dq = dict((r["rule"], r["issue_count"]) for r in conn.execute(
            "SELECT rule, issue_count FROM v_data_quality WHERE source='order_events'"))
        self.assertEqual(dq["duplicate_event"], 2)
        self.assertEqual(dq["invalid_timestamp"], 1)
        self.assertEqual(dq["missing_event_id"], 1)

    def test_shipment_before_its_order_resolves_when_order_arrives(self):
        conn = self.new_conn()
        ship = {"event_id": "s1", "shipment_id": "S1", "order_id": "O9", "event_type": "picked_up",
                "event_time": "2026-11-01T05:00:00Z"}
        self._events(conn, [ship])
        q = "SELECT issue_count FROM v_data_quality WHERE source='shipments' AND rule='unknown_order'"
        self.assertEqual(conn.execute(q).fetchone()[0], 1)
        self._events(conn, [self.order_ev("e1", 1, "PAID", "2026-11-01T01:00:00Z")])
        self.assertEqual(conn.execute(q).fetchone()[0], 0)
        st = conn.execute("SELECT fulfilment_status, outstanding_to_ship FROM v_order_status "
                          "WHERE order_id='O9'").fetchone()
        self.assertEqual(tuple(st), ("IN_TRANSIT", 0))

    def test_shipment_status_is_furthest_milestone_even_if_timestamps_disagree(self):
        conn = self.new_conn()
        self._events(conn, [
            {"event_id": "a", "shipment_id": "S1", "order_id": "O9", "event_type": "delivered",
             "event_time": "2026-10-29T00:00:00Z"},  # shifted-time redelivery style
            {"event_id": "b", "shipment_id": "S1", "order_id": None, "event_type": "in_transit",
             "event_time": "2026-11-01T12:00:00Z"}])
        s = conn.execute("SELECT status, order_id FROM core_shipments WHERE shipment_id='S1'").fetchone()
        self.assertEqual(tuple(s), ("DELIVERED", "O9"))  # order_id filled from the sibling event


class TestHttpEndToEnd(Base):
    def test_against_mock_api_with_outages_and_restarts(self):
        from mock_api.server import start
        server, stop, gen = start(port=0, state_dir=self.tmp / "mock", error_rate=0.3, generate=False, seed=7)
        port = server.server_address[1]
        for _ in range(30):
            gen.tick(10)
        base = f"http://127.0.0.1:{port}"
        saved = config.API_MAX_RETRIES
        config.API_MAX_RETRIES = 12
        try:
            conn = self.new_conn()
            srcs = lambda: [HttpCursorSource("o", base + "/order-events", page_size=50, kind="order"),
                            HttpCursorSource("s", base + "/shipment-events", page_size=50, kind="shipment")]
            run_cycle(conn, srcs(), export=False)
            for _ in range(10):
                gen.tick(10)
            conn.close()                       # "restart" the pipeline
            conn = self.new_conn()
            run_cycle(conn, srcs(), export=False)
            n_raw = conn.execute("SELECT COUNT(*) FROM raw_order_events").fetchone()[0]
            self.assertEqual(n_raw, len(gen.s.logs["order"]))  # every event exactly once in raw
            n_raw_s = conn.execute("SELECT COUNT(*) FROM raw_shipment_events").fetchone()[0]
            self.assertEqual(n_raw_s, len(gen.s.logs["shipment"]))
            unique = len({e.get("event_id") for e in gen.s.logs["all"] if e.get("event_id")})
            accepted = conn.execute("SELECT (SELECT COUNT(*) FROM core_order_events) + "
                                    "(SELECT COUNT(*) FROM core_shipment_events)").fetchone()[0]
            self.assertLessEqual(accepted, unique)
        finally:
            config.API_MAX_RETRIES = saved
            stop.set()
            server.shutdown()


class TestServing(Base):
    def test_results_api_and_exports(self):
        conn = self.new_conn()
        run_cycle(conn, [self.file_source()])
        for name in serving.EXPORTED:
            self.assertTrue((config.EXPORT_DIR / f"{name}.csv").exists(), name)
        import threading
        server = serving.serve(db_path=self.tmp / "w.db", port=0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}"
            rows = json.loads(urllib.request.urlopen(base + "/api/order_value_by_country.json").read())
            self.assertTrue(any(r["country"] == "DE" for r in rows))
            csv_text = urllib.request.urlopen(base + "/api/delayed_orders.csv").read().decode()
            self.assertTrue(csv_text.startswith("order_id,"))
            one = json.loads(urllib.request.urlopen(base + "/api/orders.json?fulfilment_status=PAID&limit=3").read())
            self.assertTrue(all(r["fulfilment_status"] == "PAID" for r in one))
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
