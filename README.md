# Order & Shipment Pipeline

A Python pipeline that turns the historical order files and the continuous order/shipment event
stream into a reliable, queryable view of orders, shipments and data quality. Power BI connects
to it directly.

* **Python standard library only** (3.9+). No `pip install`, nothing to configure.
* **Storage:** one SQLite file (`data/warehouse.db`) with a raw layer, an analytical layer and serving views.
* **Serving:** HTTP API (JSON + CSV) for Power BI's Web connector, CSV exports for the Folder connector, SQL.

---

## 1. Run it

```bash
python run.py demo          # Windows: py run.py demo
```

That one command starts three things:

| What | Where |
|---|---|
| Stand-in event API (replays `sample_events.jsonl`, then generates live events + random 503s) | http://127.0.0.1:8000/order-events |
| Pipeline (loads files once, polls events every 5 s, transforms, exports) | console log |
| Results API + basic dashboard | http://localhost:8080/ |

Stop it with Ctrl+C at any moment, or kill the process outright, and run it again: it carries on where it
stopped, without losing or double-counting anything (see §5).

Using the separate pieces instead (e.g. against **the generator you provide**):

```bash
python run.py run                 # continuous pipeline   (--once for a single cycle)
python run.py serve               # results API for Power BI on :8080
python run.py status              # counts, data quality, checkpoints in the terminal
python run.py sql "SELECT * FROM v_delayed_orders LIMIT 10"
python run.py rebuild             # recompute current state from stored events (repair tool)
python run.py reset --yes         # start from scratch
python -m unittest -v             # 11 tests (~15 s)
```

Input files go in `data/input/` (`customers.csv`, `products.csv`, `historical_orders.json`, `sample_events.jsonl`).

### Pointing at the provided generator

All source settings are environment variables (`pipeline/config.py`):

| Generator shape | Settings |
|---|---|
| Two endpoints (as in the brief) | `API_BASE_URL=http://host:port ORDER_EVENTS_PATH=/order-events SHIPMENT_EVENTS_PATH=/shipment-events` (default mode) |
| One endpoint returning both kinds | `EVENT_SOURCE_MODE=mixed EVENTS_PATH=/events` |
| Writes a JSON Lines file | `EVENT_SOURCE_MODE=file EVENTS_FILE=path/to/events.jsonl` |

The HTTP client accepts a bare JSON array (offset paging) or an object with `events`/`data`/`items` plus
`next_cursor`/`next_after`/`cursor`. If the real API differs further, `pipeline/sources.py` is the only file to change.

---

## 2. Connect Power BI

**Option A: Web connector (recommended, live).** With `run.py demo` or `run.py serve` running:
Get Data → **Web** → `http://localhost:8080/api/orders.csv`. One URL per dataset:

| Dataset | URL (`.csv` or `.json`) | Requirement it answers |
|---|---|---|
| `orders` | `/api/orders.csv` | order status (one row per order, with fulfilment status) |
| `outstanding_quantities` | `/api/outstanding_quantities.csv` | outstanding quantities |
| `order_value_by_country` | `/api/order_value_by_country.csv` | order value by country |
| `recent_shipments` | `/api/recent_shipments.csv?hours=24` | recent shipments |
| `delayed_orders` | `/api/delayed_orders.csv` | delayed orders (with reason + hours waiting) |
| `data_quality` | `/api/data_quality.csv` | data-quality counts |
| `pipeline_counts` | `/api/pipeline_counts.csv` | raw vs accepted vs duplicate vs rejected, per stream |
| `shipments`, `customers`, `products` | `/api/<name>.csv` | dimension/fact tables for your own model |

Any column can be used as a filter (`/api/orders.csv?country=DE&fulfilment_status=PAID`), plus `limit`/`offset`.
`/api/orders/<order_id>` returns one order with its full event history and shipments.

**`powerbi/PowerQuery_queries.pq`** has a ready-made, fully typed Power Query for every dataset. Paste
each one into a Blank Query; it uses an `ApiBase` parameter and `RelativePath`, so refresh also works
through a gateway.

**Option B: CSV folder.** After every cycle the pipeline rewrites `data/exports/*.csv`, atomically,
so Power BI never reads a half-written file. Use Get Data → Text/CSV (or Folder), or the commented
`File.Contents` line in the `.pq` file. Works with no server running.

**Option C: SQL.** Install the SQLite ODBC driver and point an ODBC DSN at `data/warehouse.db`. All `v_*` views are queryable.

Suggested model: `customers[customer_id]` 1→* `orders[customer_id]`, `products[product_id]` 1→* `orders[product_id]`,
`orders[order_id]` 1→* `shipments[order_id]`. Set Power BI's refresh to match the poll interval (5 s pipeline; a 1–5 min refresh is plenty).

---

## 3. Architecture

```
customers.csv ─┐                        ┌─ core_customers / core_products
products.csv ──┼─► raw_* (append-only, ─┼─ core_historical_orders            ┌─ v_order_status
historical.json┘   exactly as received) │                                    ├─ v_outstanding_quantities
                         │              ├─ core_order_events  ─► core_orders ├─ v_order_value_by_country
order events  ─┐  cursor in same tx     ├─ core_shipment_events► core_shipments ├─ v_recent_shipments ─► API / CSV / SQL ─► Power BI
shipment events┘  (exactly-once raw)    └─ dq_issues (every rejected/duplicate/warning record)  ├─ v_delayed_orders
                                                                                     └─ v_data_quality
         RAW LAYER                         ANALYTICAL LAYER (validated, deduplicated)     SERVING VIEWS
```

| Module | Role |
|---|---|
| `pipeline/ingest_files.py` | Loads files into raw; a file is identified by name + SHA-256, so an unchanged file is never reloaded |
| `pipeline/sources.py` | HTTP (cursor/offset) and JSONL-tail adapters, with retry and exponential backoff |
| `pipeline/ingest_events.py` | Incremental polling: one page + its cursor per transaction |
| `pipeline/validate.py` | Validation rules (written from profiling the real data, §4) |
| `pipeline/transform.py` | Raw → core per watermark; dedup; deterministic state rebuild |
| `pipeline/db.py` | Schema and all SQL views |
| `pipeline/serving.py` | CSV exports, results API, dashboard |
| `mock_api/server.py` | Stand-in generator so everything runs before the real one is available |

---

## 4. What the data actually contains (profiled before designing)

| Source | Findings | Handling |
|---|---|---|
| customers (200), products (50) | clean | upsert by id; duplicate ids within a file counted |
| historical_orders (5 030) | 30 exact duplicate `order_id`s; 50 `quantity = -1`; 51 null `unit_price`; 40 `created_at = "not-a-date"`; 39 rows for customers not in `customers.csv`; 10 legacy columns (`fax_number`, `region_old`, ...); `value` text like `"1436 $"` | duplicates dropped and counted; bad field → NULL + warning (order still exists, so its shipments link up, but the bad value never reaches a total); unknown customer → country `UNKNOWN`, counted; legacy columns and `value` kept in raw only. `value` always equals qty × price, so it's recomputed rather than parsed |
| order events (849) | 84 event_ids delivered more than once (4 of them three times; a few redeliveries have the time shifted 3 days back); `event_type` contradicts `payload.status` in ~half the events; 21 order+version pairs carry two different events; 15 missing `order_id`; 1 `event_time = "garbage"`; 3 null `event_type`; `quantity -1` / null price in some payloads; heavy out-of-order arrival | see decisions below |
| shipment events (826) | 80 event_ids redelivered, same pattern; 12 missing `order_id`; 2 null `event_type`; no quantities; one shipment id used for two orders | see decisions below |

After a full run on the provided files: order events are 849 raw → 746 accepted, 87 duplicates and 16 rejected;
shipment events are 826 → 742, 82 and 2; historical orders are 5 030 → 5 000 and 30 duplicates. Every
raw record is accounted for, and `v_pipeline_counts` shows this reconciliation live.

---

## 5. Key decisions

**Exactly-once without "exactly-once" infrastructure.** Two transaction boundaries do all the work:
1. *Ingest:* a fetched page, the batch row and the advanced source cursor commit together. A crash before
   commit means the cursor didn't move, so the page is fetched again. A crash after commit means it isn't. Each page lands in raw once.
2. *Transform:* a chunk's inserts, DQ issues, state rebuilds and the new raw-id watermark commit together.
   A crash rolls back the whole chunk, which is redone on restart.

On top of that, `event_id` is the primary key of the core event tables, so any redelivery from the
source is dropped and counted as a duplicate. This was tested with injected crashes and with real
`kill -9`s of the running process: raw stays an exact prefix of the source stream.

**Current state is rebuilt, never patched.** For each order or shipment touched by a chunk, its state is recomputed from all
of its stored events. A late or out-of-order event therefore gives the same answer as if it had arrived on time. A test shuffles the
sample stream and checks the results are identical.

**Order state = highest `order_version` wins.** Payloads are full snapshots, so the event with the highest
version is the current state. Ties on version are broken by `event_time`, then `event_id`. `payload.status` (NEW/PAID/CANCELLED)
is authoritative because `event_type` is inconsistent with it in about half the events. The mismatch is counted as a warning, not trusted.
An invalid field in a snapshot (e.g. `quantity -1`) never overwrites a known good value.

**Shipment status = furthest milestone reached** (label_created → picked_up → in_transit → out_for_delivery → delivered),
not "latest timestamp". Redeliveries with shifted timestamps would otherwise move shipments backwards. A missing
`order_id` is filled in from the shipment's other events.

**Reject only what can't be identified or placed in time.** No event_id/order_id/shipment_id, or an unparseable
timestamp, means rejected. A bad value in an otherwise identifiable record is set to NULL and counted. Rejected records stay in raw
and are listed individually in `dq_issues`. Referential problems (shipment for an unknown order, unknown customer)
are *live* checks in `v_data_quality`, so they clear themselves when the late record arrives.

**Delays are measured against stream time, not wall-clock time.** `as_of` = latest event time seen. If the pipeline is down for a day,
or old data is replayed, orders don't all turn "delayed". You can override it with `cfg_settings.as_of` (a timestamp or `wall_clock`).

---

## 6. Assumptions

* **Outstanding quantity.** Shipment events carry no quantities, so a shipment is assumed to carry the whole order.
  `outstanding_to_ship` = quantity until a shipment is picked up. `outstanding_to_deliver` = quantity until delivered.
  Both are 0 for cancelled orders.
* **Fulfilment status** = CANCELLED > DELIVERED > IN_TRANSIT (picked up or later) > AWAITING_PICKUP (label only) > PAID / NEW.
* A historical order with no events is `NEW`. An order seen only in events gets `created_at` = its first event time.
* **Delayed:** a PAID order with no shipment for longer than `SHIP_SLA_HOURS` (24) after it became PAID, or a shipment not delivered
  `DELIVERY_SLA_HOURS` (48) after its label was created. In the sample, a shipment takes about 24 h. Both thresholds are configurable.
* Order value excludes cancelled orders and orders whose quantity or price is unknown (`orders_without_value` shows how many).
* For a duplicate `event_id` with different content, the first copy received is kept and the conflict is counted.
* All timestamps are normalised to UTC. A timestamp more than 24 h in the future is treated as invalid.

## 7. Limitations / next steps

* SQLite suits a single node and this volume. For production I'd move the same layers to Azure SQL / Postgres or Delta
  tables, and keep the same transaction pattern (cursor + rows in one commit, rebuild-by-key).
* Rebuilding per key is O(events per order), which is fine here. Very long-lived entities would need snapshots.
* "First copy wins" for conflicting duplicates depends on arrival order. In the sample, a few redeliveries
  shifted 3 days back arrived first, which inflates `hours_waiting` for those few shipments. A source-side sequence number would settle it.
* Order-level rows inherit the same snapshot semantics. If the real generator sends *partial* updates, `rebuild_order`
  already merges non-null fields, but a field that must be cleared to NULL can't be expressed.
* The results API has no authentication (it binds to 127.0.0.1 only by default).
* The stand-in mock is not the provided generator. Its stream is persisted, so it survives restarts, but events it
  was holding back in memory are lost if it is killed.
