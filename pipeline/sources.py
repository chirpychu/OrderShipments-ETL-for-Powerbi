"""Event source adapters. This is the only file to change if the provided generator's API differs.

Every source implements fetch(cursor) -> (records, next_cursor, has_more). The cursor is an
opaque string that the pipeline stores in `checkpoints` in the same transaction as the raw
records, so a page is either fully ingested with its cursor, or not at all.
"""
import json
import logging
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from . import config

log = logging.getLogger("sources")


class SourceError(RuntimeError):
    pass


def http_get_json(url, timeout=None, max_retries=None):
    """GET with exponential backoff + jitter on network errors, timeouts, 429 and 5xx."""
    timeout = timeout or config.API_TIMEOUT_S
    max_retries = config.API_MAX_RETRIES if max_retries is None else max_retries
    for attempt in range(max_retries + 1):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json"}),
                                        timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500:
                raise SourceError(f"HTTP {e.code} from {url}") from e
            err = f"HTTP {e.code}"
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as e:
            err = repr(e)
        if attempt == max_retries:
            raise SourceError(f"giving up on {url} after {attempt + 1} attempts: {err}")
        delay = min(30.0, 0.5 * 2 ** attempt) * (0.5 + random.random())
        log.warning("fetch failed (%s), retry %d/%d in %.1fs", err, attempt + 1, max_retries, delay)
        time.sleep(delay)


class HttpCursorSource:
    """Paged HTTP source.

    Accepted response shapes:
      [ {...}, ... ]                                              -> offset paging (cursor = count so far)
      {"events"|"data"|"items"|"results": [...],
       "next_cursor"|"next_after"|"cursor"|"next": "...", "has_more": bool}
    """

    def __init__(self, name, url, page_size=None, cursor_param="after", kind=None):
        self.name, self.url, self.kind = name, url, kind  # kind: 'order'|'shipment'|None (route by content)
        self.page_size = page_size or config.API_PAGE_SIZE
        self.cursor_param = cursor_param

    def fetch(self, cursor):
        params = {"limit": self.page_size}
        if cursor not in (None, ""):
            params[self.cursor_param] = cursor
        body = http_get_json(f"{self.url}?{urllib.parse.urlencode(params)}")
        if isinstance(body, list):
            records, nxt, has_more = body, None, None
        elif isinstance(body, dict):
            records = next((body[k] for k in ("events", "data", "items", "results") if isinstance(body.get(k), list)), [])
            nxt = next((body[k] for k in ("next_cursor", "next_after", "cursor", "next") if body.get(k) is not None), None)
            has_more = body.get("has_more")
        else:
            raise SourceError(f"unexpected response type {type(body).__name__}")
        if nxt is None:  # offset paging
            nxt = int(cursor or 0) + len(records)
        if has_more is None:
            has_more = len(records) >= self.page_size
        return records, str(nxt), bool(has_more) and len(records) > 0


class JsonlFileSource:
    """Tails a JSON Lines file. Cursor = byte offset of the first unread complete line."""

    def __init__(self, name, path, max_lines=None, kind=None):
        self.name, self.path, self.kind = name, Path(path), kind
        self.max_lines = max_lines or config.API_PAGE_SIZE

    def fetch(self, cursor):
        offset = int(cursor or 0)
        if not self.path.exists():
            return [], str(offset), False
        size = self.path.stat().st_size
        if size < offset:
            log.warning("%s shrank (rotated?) - restarting from 0; duplicates will be dropped downstream", self.path)
            offset = 0
        records = []
        with open(self.path, "rb") as f:
            f.seek(offset)
            while len(records) < self.max_lines:
                line = f.readline()
                if not line or not line.endswith(b"\n"):
                    break  # EOF or a line still being written: leave it for next time
                offset += len(line)
                text = line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    records.append(json.loads(text))
                except json.JSONDecodeError:
                    records.append({"__unparseable__": text})
        return records, str(offset), offset < size


def build_sources():
    mode = config.EVENT_SOURCE_MODE
    base = config.API_BASE_URL.rstrip("/")
    if mode == "split":
        return [HttpCursorSource("api.order_events", base + config.ORDER_EVENTS_PATH, kind="order"),
                HttpCursorSource("api.shipment_events", base + config.SHIPMENT_EVENTS_PATH, kind="shipment")]
    if mode == "mixed":
        return [HttpCursorSource("api.events", base + config.EVENTS_PATH)]
    if mode == "file":
        return [JsonlFileSource(f"file.{config.EVENTS_FILE.name}", config.EVENTS_FILE)]
    raise ValueError(f"unknown EVENT_SOURCE_MODE {mode!r}")
