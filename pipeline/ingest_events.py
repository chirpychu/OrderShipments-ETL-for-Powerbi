"""Incremental event ingestion into the raw layer (no reloading).

For each page: insert raw records + advance the source cursor + write a batch row, all in ONE
transaction. If the process dies before commit, the cursor still points at the old position
and the same page is fetched again; if it dies after commit, the page is not fetched again.
Either way each page lands in raw exactly once. Should a source itself redeliver an event,
the transform step drops it by event_id.
"""
import json
import logging

from . import db

log = logging.getLogger("ingest.events")


def _route(record, kind):
    if kind in ("order", "shipment"):
        return kind
    return "shipment" if isinstance(record, dict) and "shipment_id" in record else "order"


def poll_source(conn, source, max_pages=50, fault=None):
    """Pull pages until the source is drained (or max_pages). Returns number of raw records stored.

    `fault(stage)` is a test hook used to simulate a crash at a given point.
    """
    ckpt = f"cursor.{source.name}"
    total = 0
    for _ in range(max_pages):
        cursor = db.get_checkpoint(conn, ckpt)
        records, next_cursor, has_more = source.fetch(cursor)
        if fault:
            fault("after_fetch")
        if records or next_cursor != cursor:
            now = db.utcnow_iso()
            with db.tx(conn):
                if db.get_checkpoint(conn, ckpt) != cursor:
                    # another pipeline process advanced this cursor meanwhile: drop our copy
                    log.warning("%s: cursor moved concurrently, discarding fetched page", source.name)
                    continue
                batch = db.new_batch(conn, source.name, len(records), cursor, next_cursor)
                rows = {"order": [], "shipment": []}
                for rec in records:
                    eid = rec.get("event_id") if isinstance(rec, dict) else None
                    rows[_route(rec, source.kind)].append(
                        (batch, None if eid is None else str(eid), json.dumps(rec, ensure_ascii=False), now))
                conn.executemany("INSERT INTO raw_order_events(batch_id, event_id, record_json, ingested_at) "
                                 "VALUES (?,?,?,?)", rows["order"])
                conn.executemany("INSERT INTO raw_shipment_events(batch_id, event_id, record_json, ingested_at) "
                                 "VALUES (?,?,?,?)", rows["shipment"])
                if fault:
                    fault("before_commit")
                db.set_checkpoint(conn, ckpt, next_cursor)
            total += len(records)
        if not has_more:
            break
    if total:
        log.info("%s: stored %d raw events (cursor=%s)", source.name, total, db.get_checkpoint(conn, ckpt))
    return total
