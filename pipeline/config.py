"""Central configuration. Every value can be overridden with an environment variable."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _env(name, default):
    return os.environ.get(name, default)


DB_PATH = Path(_env("PIPELINE_DB", ROOT / "data" / "warehouse.db"))
INPUT_DIR = Path(_env("PIPELINE_INPUT_DIR", ROOT / "data" / "input"))

CUSTOMERS_FILE = INPUT_DIR / _env("CUSTOMERS_FILE", "customers.csv")
PRODUCTS_FILE = INPUT_DIR / _env("PRODUCTS_FILE", "products.csv")
HISTORICAL_ORDERS_FILE = INPUT_DIR / _env("HISTORICAL_ORDERS_FILE", "historical_orders.json")

# Event source (the mock API). See pipeline/api_client.py to adapt to another API shape.
API_BASE_URL = _env("API_BASE_URL", "http://127.0.0.1:8000")
ORDER_EVENTS_PATH = _env("ORDER_EVENTS_PATH", "/order-events")
SHIPMENT_EVENTS_PATH = _env("SHIPMENT_EVENTS_PATH", "/shipment-events")
API_PAGE_SIZE = int(_env("API_PAGE_SIZE", "200"))
API_TIMEOUT_S = float(_env("API_TIMEOUT_S", "10"))
API_MAX_RETRIES = int(_env("API_MAX_RETRIES", "5"))

POLL_INTERVAL_S = float(_env("POLL_INTERVAL_S", "5"))
TRANSFORM_CHUNK = int(_env("TRANSFORM_CHUNK", "500"))

# Event source mode:
#   "split" - two endpoints, ORDER_EVENTS_PATH and SHIPMENT_EVENTS_PATH (matches the case brief)
#   "mixed" - one endpoint, EVENTS_PATH, returning both kinds (routed by presence of shipment_id)
#   "file"  - tail a JSONL file, EVENTS_FILE (e.g. the generator writes to disk)
EVENT_SOURCE_MODE = _env("EVENT_SOURCE_MODE", "split")
EVENTS_PATH = _env("EVENTS_PATH", "/events")
EVENTS_FILE = Path(_env("EVENTS_FILE", INPUT_DIR / "sample_events.jsonl"))

# Business rules for the delayed-orders view (copied into cfg_settings so SQL can read them).
SHIP_SLA_HOURS = float(_env("SHIP_SLA_HOURS", "24"))          # PAID order with no shipment after this
DELIVERY_SLA_HOURS = float(_env("DELIVERY_SLA_HOURS", "48"))  # shipment not delivered this long after label
FUTURE_TOLERANCE_HOURS = float(_env("FUTURE_TOLERANCE_HOURS", "24"))  # timestamps further ahead are invalid

EXPORT_DIR = Path(_env("EXPORT_DIR", ROOT / "data" / "exports"))  # CSVs for Power BI (Folder/Text connector)
RESULTS_API_HOST = _env("RESULTS_API_HOST", "127.0.0.1")
RESULTS_API_PORT = int(_env("RESULTS_API_PORT", "8080"))
MOCK_API_PORT = int(_env("MOCK_API_PORT", "8000"))
MOCK_STATE_DIR = Path(_env("MOCK_STATE_DIR", ROOT / "data" / "mock_api"))
