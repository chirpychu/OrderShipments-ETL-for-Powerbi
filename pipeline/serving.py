"""Serving layer: CSV exports + a read-only HTTP API (JSON and CSV), both made for Power BI.

Power BI options (see README / powerbi/):
  * Web connector  -> http://localhost:8080/api/<dataset>.csv   (or .json)
  * Folder/Text    -> data/exports/<dataset>.csv  (rewritten after every pipeline cycle)
"""
import csv
import io
import json
import logging
import os
import re
import tempfile
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from . import config, db

log = logging.getLogger("serving")

# dataset name -> (SQL, default ORDER BY)
DATASETS = {
    "orders":                 ("SELECT * FROM v_order_status", "order_id"),
    "outstanding_quantities": ("SELECT * FROM v_outstanding_quantities", "outstanding_to_deliver DESC, order_id"),
    "order_value_by_country": ("SELECT * FROM v_order_value_by_country", "total_order_value DESC"),
    "recent_shipments":       ("SELECT * FROM v_recent_shipments", "last_event_time DESC"),
    "delayed_orders":         ("SELECT * FROM v_delayed_orders", "hours_waiting DESC"),
    "data_quality":           ("SELECT * FROM v_data_quality", "source, rule"),
    "pipeline_counts":        ("SELECT * FROM v_pipeline_counts", "stream"),
    "shipments":              ("SELECT * FROM core_shipments", "shipment_id"),
    "customers":              ("SELECT * FROM core_customers", "customer_id"),
    "products":               ("SELECT * FROM core_products", "product_id"),
    "dq_issue_details":       ("SELECT * FROM dq_issues", "issue_id"),
    "checkpoints":            ("SELECT * FROM checkpoints", "name"),
}
EXPORTED = ["orders", "outstanding_quantities", "order_value_by_country", "recent_shipments",
            "delayed_orders", "data_quality", "pipeline_counts", "shipments", "customers", "products"]
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def query_dataset(conn, name, filters=None, limit=None, offset=0, hours=None):
    sql, order_by = DATASETS[name]
    cols = [d[0] for d in conn.execute(f"SELECT * FROM ({sql}) LIMIT 0").description]
    where, args = [], []
    for k, v in (filters or {}).items():
        if k in cols and _IDENT.match(k):  # only real column names reach the SQL text
            where.append(f"{k} = ?")
            args.append(v)
    if hours is not None and name == "recent_shipments":
        where.append("julianday((SELECT as_of FROM v_as_of)) - julianday(last_event_time) <= ? / 24.0")
        args.append(float(hours))
    q = f"SELECT * FROM ({sql})" + (" WHERE " + " AND ".join(where) if where else "") + f" ORDER BY {order_by}"
    if limit is not None:
        q += " LIMIT ? OFFSET ?"
        args += [int(limit), int(offset or 0)]
    cur = conn.execute(q, args)
    return [d[0] for d in cur.description], [tuple(r) for r in cur.fetchall()]


def to_csv(columns, rows):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(columns)
    w.writerows(rows)
    return buf.getvalue()


def export_csvs(conn, out_dir=None):
    out = Path(out_dir or config.EXPORT_DIR)
    out.mkdir(parents=True, exist_ok=True)
    for name in EXPORTED:
        cols, rows = query_dataset(conn, name)
        fd, tmp = tempfile.mkstemp(dir=out, suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            f.write(to_csv(cols, rows))
        try:
            os.replace(tmp, out / f"{name}.csv")  # atomic: readers never see a half-written file
        except PermissionError:  # Windows: file open in another program; try again next cycle
            os.unlink(tmp)
            log.warning("could not replace %s.csv (file locked?) - kept previous version", name)


DASHBOARD = """<!doctype html><html><head><meta charset="utf-8"><title>Orders pipeline</title>
<style>body{font:14px system-ui,sans-serif;margin:24px;color:#222}h2{margin-top:28px}
table{border-collapse:collapse;font-size:13px}td,th{border:1px solid #ddd;padding:4px 8px;text-align:left}
th{background:#f4f4f4}.muted{color:#777}</style></head><body>
<h1>Orders &amp; shipments</h1><p class="muted" id="ts"></p><div id="root"></div>
<script>
const sections=[["Pipeline counts","pipeline_counts",null],["Data quality","data_quality",null],
["Order value by country","order_value_by_country",null],["Delayed orders","delayed_orders",20],
["Recent shipments","recent_shipments",20],["Outstanding quantities","outstanding_quantities",20]];
async function load(){let html="";for(const [t,n,l] of sections){
 const r=await fetch(`/api/${n}.json`+(l?`?limit=${l}`:""));const rows=await r.json();
 html+=`<h2>${t} <span class="muted">(${rows.length}${l?" shown":""})</span></h2>`;
 if(!rows.length){html+="<p class=muted>none</p>";continue}
 const c=Object.keys(rows[0]);html+="<table><tr>"+c.map(x=>`<th>${x}</th>`).join("")+"</tr>"+
 rows.map(r=>"<tr>"+c.map(x=>`<td>${r[x]??""}</td>`).join("")+"</tr>").join("")+"</table>"}
 document.getElementById("root").innerHTML=html;
 document.getElementById("ts").textContent="refreshed "+new Date().toLocaleTimeString()+" - auto every 10s"}
load();setInterval(load,10000);
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    db_path = None

    def log_message(self, fmt, *args):
        log.debug(fmt, *args)

    def _send(self, code, body, ctype):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        qs = {k: v[-1] for k, v in urllib.parse.parse_qs(url.query).items()}
        path = url.path.rstrip("/") or "/"
        if path == "/":
            return self._send(200, DASHBOARD, "text/html; charset=utf-8")
        if path in ("/api", "/health"):
            return self._send(200, json.dumps({"status": "ok", "datasets": sorted(DATASETS),
                                               "formats": [".json", ".csv"],
                                               "params": "limit, offset, hours (recent_shipments), "
                                                         "any column=value as filter"}), "application/json")
        m = re.match(r"^/api/orders/([^/]+)$", path)
        if m:
            return self._order_detail(urllib.parse.unquote(m.group(1)))
        m = re.match(r"^/api/([a-z_]+?)(\.json|\.csv)?$", path)
        if not m or m.group(1) not in DATASETS:
            return self._send(404, json.dumps({"error": "unknown dataset", "datasets": sorted(DATASETS)}),
                              "application/json")
        name, fmt = m.group(1), (m.group(2) or ".json")
        limit, offset, hours = qs.pop("limit", None), qs.pop("offset", 0), qs.pop("hours", None)
        try:
            conn = db.connect(self.db_path)
            try:
                cols, rows = query_dataset(conn, name, qs, limit, offset, hours)
            finally:
                conn.close()
        except Exception as e:  # noqa: BLE001 - report, don't crash the server
            log.exception("query failed")
            return self._send(500, json.dumps({"error": str(e)}), "application/json")
        if fmt == ".csv":
            return self._send(200, to_csv(cols, rows), "text/csv; charset=utf-8")
        return self._send(200, json.dumps([dict(zip(cols, r)) for r in rows]), "application/json")

    def _order_detail(self, order_id):
        conn = db.connect(self.db_path)
        try:
            order = conn.execute("SELECT * FROM v_order_status WHERE order_id = ?", (order_id,)).fetchone()
            if not order:
                return self._send(404, json.dumps({"error": "order not found"}), "application/json")
            body = {"order": dict(order),
                    "events": [dict(r) for r in conn.execute(
                        "SELECT * FROM core_order_events WHERE order_id = ? ORDER BY order_version, event_time",
                        (order_id,))],
                    "shipments": [dict(r) for r in conn.execute(
                        "SELECT * FROM core_shipments WHERE order_id = ?", (order_id,))]}
        finally:
            conn.close()
        return self._send(200, json.dumps(body), "application/json")


def serve(db_path=None, host=None, port=None):
    Handler.db_path = db_path or config.DB_PATH
    server = ThreadingHTTPServer((host or config.RESULTS_API_HOST,
                                  config.RESULTS_API_PORT if port is None else port), Handler)
    log.info("results API on http://%s:%d  (dashboard at /, datasets at /api)", *server.server_address)
    return server
