"""Stand-in for the provided event generator, so the pipeline can run end to end today.

* Replays data/input/sample_events.jsonl first (a backlog with all its defects), then
  generates new events continuously in the same shape, from the historical orders.
* Injects the defects seen in the sample: duplicate event_ids, redeliveries with a shifted
  event_time, out-of-order arrival, missing order_id, null event_type, garbage timestamps,
  quantity -1 / null price, plus random HTTP 503s so the client's retries are exercised.
* Endpoints (cursor = position in the stream):
    GET /order-events?after=<n>&limit=<m>
    GET /shipment-events?after=<n>&limit=<m>
    GET /events?after=<n>&limit=<m>          (both kinds, interleaved)
  -> {"events": [...], "next_after": <n>, "has_more": bool}
* The stream is persisted to data/mock_api/*.jsonl, so restarting the mock keeps positions valid.

Run:  python run.py mock-api      (or: python -m mock_api.server)
"""
import argparse
import json
import random
import threading
import time
import urllib.parse
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MILESTONES = ["label_created", "picked_up", "in_transit", "out_for_delivery", "delivered"]


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class Stream:
    def __init__(self, state_dir):
        self.dir = Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.logs = {"order": [], "shipment": [], "all": []}
        for k in self.logs:
            p = self.dir / f"{k}.jsonl"
            if p.exists():
                self.logs[k] = [json.loads(l) for l in p.read_text().splitlines() if l.strip()]

    def append(self, ev):
        kind = "shipment" if "shipment_id" in ev else "order"
        with self.lock:
            for k in (kind, "all"):
                self.logs[k].append(ev)
                with open(self.dir / f"{k}.jsonl", "a", encoding="utf-8") as f:
                    f.write(json.dumps(ev) + "\n")

    def page(self, kind, after, limit):
        with self.lock:
            items = self.logs[kind][after:after + limit]
            total = len(self.logs[kind])
        nxt = after + len(items)
        return {"events": items, "next_after": nxt, "has_more": nxt < total}


class Generator:
    def __init__(self, stream, historical_path, seed=None, defect_rate=1.0):
        self.s, self.rng, self.k = stream, random.Random(seed), defect_rate
        hist = json.loads(Path(historical_path).read_text())
        self.orders = {o["order_id"]: o for o in hist
                       if isinstance(o.get("quantity"), int) and o["quantity"] > 0 and o.get("unit_price") is not None}
        self.ids = sorted(self.orders)
        # rebuild generator state from whatever is already in the stream
        self.version, self.status, self.ship = {}, {}, {}  # ship: shipment_id -> [order_id, next milestone idx]
        for ev in stream.logs["order"]:
            oid = ev.get("order_id")
            if oid and isinstance(ev.get("order_version"), int) and ev["order_version"] >= self.version.get(oid, 0):
                self.version[oid] = ev["order_version"]
                self.status[oid] = (ev.get("payload") or {}).get("status")
        for ev in stream.logs["shipment"]:
            if ev.get("event_type") in MILESTONES:
                cur = self.ship.get(ev["shipment_id"], [ev.get("order_id"), 0])
                cur[1] = max(cur[1], MILESTONES.index(ev["event_type"]) + 1)
                cur[0] = cur[0] or ev.get("order_id")
                self.ship[ev["shipment_id"]] = cur
        self.shipped_orders = {v[0] for v in self.ship.values()}
        self.held = []  # (release_tick, event) -> out-of-order arrival
        self.tick_no = 0

    def _p(self, p):
        return self.rng.random() < p * self.k

    def _order_event(self):
        oid = self.rng.choice(self.ids)
        o = self.orders[oid]
        cur = self.status.get(oid)
        status = "NEW" if cur is None else ("PAID" if cur == "NEW" else ("CANCELLED" if self._p(0.15) else "PAID"))
        if cur == "CANCELLED":
            return None
        ver = self.version.get(oid, 0) + 1
        self.version[oid], self.status[oid] = ver, status
        etype = {"NEW": "created" if ver == 1 else "updated", "PAID": "paid", "CANCELLED": "cancelled"}[status]
        if self._p(0.3):  # the sample's labels are often inconsistent with payload.status
            etype = self.rng.choice(["created", "updated", "paid", "cancelled"])
        qty, price = o["quantity"], o["unit_price"]
        payload = {"status": status, "customer_id": o["customer_id"], "product_id": o["product_id"],
                   "quantity": qty, "unit_price": price, "value": f"{round(qty * price, 2)} $"}
        return {"event_id": str(uuid.uuid4()), "order_id": oid, "event_type": etype,
                "event_time": now_iso(), "order_version": ver, "payload": payload}

    def _shipment_event(self):
        active = [sid for sid, (_, nxt) in self.ship.items() if nxt < len(MILESTONES)]
        if active and self.rng.random() < 0.7:
            sid = self.rng.choice(active)
        else:
            paid = [o for o, st in self.status.items() if st == "PAID" and o not in self.shipped_orders]
            if not paid:
                return None
            oid = self.rng.choice(paid)
            sid = f"S{self.rng.randint(100000, 999999)}"
            self.ship[sid] = [oid, 0]
            self.shipped_orders.add(oid)
        oid, nxt = self.ship[sid]
        self.ship[sid][1] = nxt + 1
        return {"event_id": str(uuid.uuid4()), "shipment_id": sid, "order_id": oid,
                "event_type": MILESTONES[nxt], "event_time": now_iso()}

    def _corrupt(self, ev):
        if self._p(0.015):
            ev.pop("order_id", None)
        if self._p(0.005):
            ev["event_type"] = None
        if self._p(0.003):
            ev["event_time"] = "garbage"
        if "payload" in ev and self._p(0.008):
            ev["payload"]["quantity"], ev["payload"]["value"] = -1, None
        if "payload" in ev and self._p(0.01):
            ev["payload"]["unit_price"], ev["payload"]["value"] = None, None
        return ev

    def tick(self, n_events=4):
        self.tick_no += 1
        out = [e for t, e in self.held if t <= self.tick_no]
        self.held = [(t, e) for t, e in self.held if t > self.tick_no]
        for _ in range(n_events):
            ev = self._order_event() if self.rng.random() < 0.5 else self._shipment_event()
            if not ev:
                continue
            ev = self._corrupt(ev)
            if self._p(0.06):
                self.held.append((self.tick_no + self.rng.randint(2, 6), ev))  # arrives late / out of order
                continue
            out.append(ev)
        recent = self.s.logs["all"][-200:]
        if recent and self._p(0.08):
            out.append(dict(self.rng.choice(recent)))  # exact duplicate redelivery
        if recent and self._p(0.02):
            dup = json.loads(json.dumps(self.rng.choice(recent)))  # redelivery with a shifted time
            try:
                t = datetime.fromisoformat(dup["event_time"].replace("Z", "+00:00")) - timedelta(days=3)
                dup["event_time"] = t.strftime("%Y-%m-%dT%H:%M:%SZ")
                out.append(dup)
            except (ValueError, KeyError, AttributeError):
                pass
        for ev in out:
            self.s.append(ev)
        return len(out)


def make_handler(stream, error_rate):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            kind = {"/order-events": "order", "/shipment-events": "shipment", "/events": "all"}.get(u.path.rstrip("/"))
            if kind is None:
                return self._json(404, {"error": "not found"})
            if random.random() < error_rate:
                return self._json(503, {"error": "simulated outage"})
            q = urllib.parse.parse_qs(u.query)
            try:
                after = int(q.get("after", ["0"])[0])
                limit = max(1, min(1000, int(q.get("limit", ["100"])[0])))
            except ValueError:
                return self._json(400, {"error": "after/limit must be integers"})
            return self._json(200, stream.page(kind, after, limit))

        def _json(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    return H


def start(port=8000, state_dir=None, sample=None, historical=None, tick_s=2.0, events_per_tick=4,
          error_rate=0.05, seed=None, generate=True):
    state_dir = state_dir or ROOT / "data" / "mock_api"
    sample = Path(sample or ROOT / "data" / "input" / "sample_events.jsonl")
    historical = historical or ROOT / "data" / "input" / "historical_orders.json"
    stream = Stream(state_dir)
    if not stream.logs["all"] and sample.exists():  # first start: backlog = the provided sample, verbatim
        for line in sample.read_text(encoding="utf-8").splitlines():
            if line.strip():
                stream.append(json.loads(line))
    gen = Generator(stream, historical, seed=seed)
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(stream, error_rate))
    stop = threading.Event()

    def loop():
        while not stop.wait(tick_s):
            gen.tick(events_per_tick)

    if generate:
        threading.Thread(target=loop, daemon=True).start()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, stop, gen


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--tick", type=float, default=2.0, help="seconds between generated batches")
    ap.add_argument("--events-per-tick", type=int, default=4)
    ap.add_argument("--error-rate", type=float, default=0.05, help="share of requests answered with 503")
    ap.add_argument("--seed", type=int)
    a = ap.parse_args()
    server, stop, _ = start(a.port, tick_s=a.tick, events_per_tick=a.events_per_tick,
                            error_rate=a.error_rate, seed=a.seed)
    print(f"mock API on http://127.0.0.1:{a.port}  (/order-events, /shipment-events, /events) - Ctrl+C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        stop.set()
        server.shutdown()


if __name__ == "__main__":
    main()
