#!/usr/bin/env python3
"""Order & shipment pipeline - command line.

  python run.py demo                 mock API + pipeline + results API/dashboard, one command
  python run.py mock-api             start the stand-in event API on :8000
  python run.py run [--once]         run the pipeline (continuous by default)
  python run.py serve                results API for Power BI on :8080 (dashboard at /)
  python run.py status               row counts, data quality, checkpoints
  python run.py sql "SELECT ..."     ad-hoc SQL against the warehouse
  python run.py rebuild              recompute current-state tables from stored events
  python run.py reset --yes          delete the warehouse (and mock stream) to start over

Only the Python standard library is used (3.9+). No install step.
"""
import argparse
import logging
import shutil
import signal
import sys
import threading
import time

from pipeline import config, db, runner, serving, transform


def _conn():
    conn = db.connect()
    db.init_db(conn)
    return conn


def _print_rows(conn, sql):
    cur = conn.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    widths = [max(len(str(c)), *(len(str(r[i])) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    print("  ".join(str(c).ljust(w) for c, w in zip(cols, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))
    print(f"({len(rows)} rows)\n")


def cmd_status(_):
    conn = _conn()
    for title, sql in [("Pipeline counts", "SELECT * FROM v_pipeline_counts"),
                       ("Data quality", "SELECT * FROM v_data_quality ORDER BY source, rule"),
                       ("Order value by country", "SELECT * FROM v_order_value_by_country ORDER BY total_order_value DESC"),
                       ("Fulfilment status", "SELECT fulfilment_status, COUNT(*) n FROM v_order_status GROUP BY 1 ORDER BY 2 DESC"),
                       ("Delayed orders", "SELECT delay_reason, COUNT(*) n FROM v_delayed_orders "
                                          "GROUP BY CASE WHEN delay_reason LIKE 'SHIPMENT%' THEN 'SHIPMENT_NOT_DELIVERED' ELSE delay_reason END"),
                       ("Checkpoints", "SELECT * FROM checkpoints ORDER BY name"),
                       ("Reference time (as_of)", "SELECT * FROM v_as_of")]:
        print(f"== {title}")
        _print_rows(conn, sql)


def cmd_run(a):
    conn = _conn()
    if a.once:
        print(runner.run_cycle(conn))
        return
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    runner.run_forever(conn, a.interval, stop_event=stop)


def cmd_serve(a):
    _conn().close()
    server = serving.serve(port=a.port)
    print(f"Results API: http://localhost:{server.server_address[1]}/api   dashboard: http://localhost:{server.server_address[1]}/")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


def cmd_mock_api(a):
    from mock_api.server import start
    server, stop, _ = start(a.port, error_rate=a.error_rate, tick_s=a.tick)
    print(f"Mock API: http://127.0.0.1:{a.port}/order-events  /shipment-events  /events   (Ctrl+C to stop)")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        stop.set()
        server.shutdown()


def cmd_demo(a):
    from mock_api.server import start
    mock, mock_stop, _ = start(config.MOCK_API_PORT, tick_s=a.tick)
    conn = _conn()
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    results = serving.serve()
    threading.Thread(target=results.serve_forever, daemon=True).start()
    print(f"\n  mock API     http://127.0.0.1:{config.MOCK_API_PORT}/order-events\n"
          f"  dashboard    http://localhost:{config.RESULTS_API_PORT}/\n"
          f"  Power BI     http://localhost:{config.RESULTS_API_PORT}/api/orders.csv  (see powerbi/)\n"
          f"  CSV exports  {config.EXPORT_DIR}\n  Ctrl+C to stop (safe at any moment)\n")
    runner.run_forever(conn, a.interval, stop_event=stop)
    results.shutdown()
    mock_stop.set()
    mock.shutdown()


def cmd_sql(a):
    _print_rows(_conn(), a.query)


def cmd_rebuild(_):
    conn = _conn()
    transform.rebuild_all(conn)
    serving.export_csvs(conn)
    print("rebuilt core_orders and core_shipments from stored events")


def cmd_reset(a):
    if not a.yes:
        sys.exit("refusing without --yes (this deletes the warehouse, exports and mock stream)")
    for p in (config.DB_PATH, config.DB_PATH.with_name(config.DB_PATH.name + "-wal"),
              config.DB_PATH.with_name(config.DB_PATH.name + "-shm")):
        p.unlink(missing_ok=True)
    for d in (config.EXPORT_DIR, config.MOCK_STATE_DIR):
        shutil.rmtree(d, ignore_errors=True)
    print("reset done")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run"); p.add_argument("--once", action="store_true"); p.add_argument("--interval", type=float)
    p.set_defaults(f=cmd_run)
    p = sub.add_parser("serve"); p.add_argument("--port", type=int); p.set_defaults(f=cmd_serve)
    p = sub.add_parser("mock-api"); p.add_argument("--port", type=int, default=config.MOCK_API_PORT)
    p.add_argument("--error-rate", type=float, default=0.05); p.add_argument("--tick", type=float, default=2.0)
    p.set_defaults(f=cmd_mock_api)
    p = sub.add_parser("demo"); p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--tick", type=float, default=2.0); p.set_defaults(f=cmd_demo)
    p = sub.add_parser("status"); p.set_defaults(f=cmd_status)
    p = sub.add_parser("sql"); p.add_argument("query"); p.set_defaults(f=cmd_sql)
    p = sub.add_parser("rebuild"); p.set_defaults(f=cmd_rebuild)
    p = sub.add_parser("reset"); p.add_argument("--yes", action="store_true"); p.set_defaults(f=cmd_reset)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
