"""Load the initial files into the raw layer.

A file is identified by (name, sha256). Re-running never reloads an unchanged file; a
changed file (new content) is loaded as a new batch and the transform step upserts it.
Raw insert + file_loads marker commit in one transaction, so a crash mid-load leaves nothing.
"""
import csv
import hashlib
import io
import json
import logging
from pathlib import Path

from . import config, db

log = logging.getLogger("ingest.files")


def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_csv(path):
    text = Path(path).read_text(encoding="utf-8-sig")
    for i, row in enumerate(csv.DictReader(io.StringIO(text)), start=2):  # line 1 = header
        yield i, {(k or "").strip(): v for k, v in row.items()}


def _read_json_records(path):
    text = Path(path).read_text(encoding="utf-8-sig")
    try:
        data = json.loads(text)
        if isinstance(data, dict):  # {"orders": [...]} style
            data = next((v for v in data.values() if isinstance(v, list)), [data])
        for i, rec in enumerate(data, start=1):
            yield i, rec
    except json.JSONDecodeError:  # fall back to JSON Lines; keep unparseable lines as raw text
        for i, line in enumerate(text.splitlines(), start=1):
            if line.strip():
                try:
                    yield i, json.loads(line)
                except json.JSONDecodeError:
                    yield i, {"__unparseable__": line}


FILES = [
    ("customers", lambda: config.CUSTOMERS_FILE, _read_csv, "raw_customers"),
    ("products", lambda: config.PRODUCTS_FILE, _read_csv, "raw_products"),
    ("historical_orders", lambda: config.HISTORICAL_ORDERS_FILE, _read_json_records, "raw_historical_orders"),
]


def load_file(conn, source, path, reader, table):
    path = Path(path)
    if not path.exists():
        log.warning("%s: file not found at %s - skipped", source, path)
        return 0
    digest = _sha256(path)
    if conn.execute("SELECT 1 FROM file_loads WHERE source_file = ? AND sha256 = ?",
                    (path.name, digest)).fetchone():
        log.info("%s: %s already loaded (sha256 %s...) - skipped", source, path.name, digest[:10])
        return 0
    rows = list(reader(path))
    now = db.utcnow_iso()
    with db.tx(conn):
        batch = db.new_batch(conn, f"file:{source}", len(rows), cursor_after=digest)
        conn.executemany(
            f"INSERT INTO {table}(batch_id, source_file, line_no, record_json, ingested_at) VALUES (?,?,?,?,?)",
            [(batch, path.name, ln, json.dumps(rec, ensure_ascii=False), now) for ln, rec in rows])
        conn.execute("INSERT INTO file_loads(source_file, sha256, batch_id, loaded_at) VALUES (?,?,?,?)",
                     (path.name, digest, batch, now))
    log.info("%s: loaded %d raw records from %s", source, len(rows), path.name)
    return len(rows)


def load_all(conn):
    return {name: load_file(conn, name, p(), reader, table) for name, p, reader, table in FILES}
