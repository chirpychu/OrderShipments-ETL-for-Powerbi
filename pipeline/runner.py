"""One pipeline cycle = load new files -> poll event sources -> transform -> export for Power BI."""
import logging
import time

from . import config, db, ingest_events, ingest_files, serving, transform
from .sources import SourceError, build_sources

log = logging.getLogger("runner")


def run_cycle(conn, sources=None, export=True):
    stats = {"files": ingest_files.load_all(conn), "events": {}}
    for src in sources or build_sources():
        try:
            stats["events"][src.name] = ingest_events.poll_source(conn, src)
        except SourceError as e:
            # source down: keep what we have, transform it, try again next cycle
            log.error("%s unavailable: %s", src.name, e)
            stats["events"][src.name] = "unavailable"
    stats["transform"] = transform.transform_all(conn)
    if export:
        serving.export_csvs(conn)
    return stats


def run_forever(conn, interval=None, sources=None, stop_event=None):
    interval = config.POLL_INTERVAL_S if interval is None else interval
    sources = sources or build_sources()
    log.info("pipeline started; polling every %.1fs (Ctrl+C to stop - safe at any moment)", interval)
    while not (stop_event and stop_event.is_set()):
        t0 = time.monotonic()
        try:
            run_cycle(conn, sources)
        except Exception:  # noqa: BLE001 - a failed cycle is rolled back; log and retry
            log.exception("cycle failed; state is unchanged, retrying next cycle")
        wait = max(0.0, interval - (time.monotonic() - t0))
        if stop_event:
            stop_event.wait(wait)
        else:
            time.sleep(wait)
