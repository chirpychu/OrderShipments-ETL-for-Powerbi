"""Validation rules, written against the profiled source data.

Each validator returns (clean_record | None, issues). An issue is (rule, severity, detail):
  rejected - record cannot be used and is kept only in the raw layer
  warning  - record is used, but a field was unusable (set to NULL) or inconsistent

Guiding rule: reject only what cannot be identified or placed in time. A bad field value
is nulled and counted, so the order still exists (and its shipments still link to it),
but the bad value never reaches a metric.
"""
import hashlib
import json
from datetime import datetime, timedelta, timezone

from . import config

ORDER_STATUSES = {"NEW", "PAID", "CANCELLED"}
ORDER_EVENT_TYPES = {"CREATED", "UPDATED", "PAID", "CANCELLED"}
# Shipment milestones in lifecycle order. Status = furthest milestone reached.
SHIPMENT_MILESTONES = ["LABEL_CREATED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"]
SHIPMENT_RANK = {m: i for i, m in enumerate(SHIPMENT_MILESTONES)}


def record_hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def parse_time(value):
    """ISO-8601 with Z / offset / no zone (assumed UTC) -> normalised 'YYYY-MM-DDTHH:MM:SS.mmmZ'."""
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float)):
            dt = datetime.fromtimestamp(float(value), tz=timezone.utc)
        else:
            s = str(value).strip()
            if not s:
                return None
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            dt = dt.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError, OSError):
        return None
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _future(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")) > \
        datetime.now(timezone.utc) + timedelta(hours=config.FUTURE_TOLERANCE_HOURS)


def _str(v):
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _pos_int(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return int(f) if f == int(f) and f > 0 else None


def _price(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return round(f, 4) if f == f and f >= 0 else None


def _time_or_issue(raw, key, issues, rejected_if_bad):
    ts = parse_time(raw)
    sev = "rejected" if rejected_if_bad else "warning"
    if ts is None:
        issues.append(("invalid_timestamp", sev, f"{key}: {raw!r}"))
    elif _future(ts):
        issues.append(("future_timestamp", sev, f"{key}: {ts}"))
        ts = None
    return ts


def _rejected(issues):
    return any(sev == "rejected" for _, sev, _ in issues)


# ------------------------------------------------------------------ reference data
def validate_customer(rec):
    cid = _str(rec.get("customer_id"))
    if cid is None:
        return None, [("missing_customer_id", "rejected", None)]
    country = _str(rec.get("country"))
    issues = [] if country else [("missing_country", "warning", cid)]
    return {"customer_id": cid, "name": _str(rec.get("name")),
            "country": country.upper() if country else None}, issues


def validate_product(rec):
    pid = _str(rec.get("product_id"))
    if pid is None:
        return None, [("missing_product_id", "rejected", None)]
    category = _str(rec.get("category"))
    issues = [] if category else [("missing_category", "warning", pid)]
    return {"product_id": pid, "description": _str(rec.get("description")), "category": category}, issues


# ------------------------------------------------------------------ order attributes (shared)
def _order_attributes(src, key, issues):
    """customer/product/quantity/unit_price; invalid values become None + warning."""
    out = {"customer_id": _str(src.get("customer_id")), "product_id": _str(src.get("product_id"))}
    for f in ("customer_id", "product_id"):
        if out[f] is None:
            issues.append((f"missing_{f}", "warning", key))
    out["quantity"] = _pos_int(src.get("quantity"))
    if out["quantity"] is None:
        issues.append(("invalid_quantity", "warning", f"{key}: {src.get('quantity')!r}"))
    out["unit_price"] = _price(src.get("unit_price"))
    if out["unit_price"] is None:
        issues.append(("invalid_unit_price", "warning", f"{key}: {src.get('unit_price')!r}"))
    return out


def validate_historical_order(rec):
    if not isinstance(rec, dict):
        return None, [("not_an_object", "rejected", repr(rec)[:200])]
    oid = _str(rec.get("order_id"))
    if oid is None:
        return None, [("missing_order_id", "rejected", None)]
    issues = []
    out = {"order_id": oid, **_order_attributes(rec, oid, issues)}
    out["created_at"] = _time_or_issue(rec.get("created_at"), oid, issues, rejected_if_bad=False)
    # legacy columns (fax_number, region_old, ...) and the derived 'value' text are dropped here
    # and stay available in raw_historical_orders.
    return out, issues


def validate_order_event(rec):
    if not isinstance(rec, dict):
        return None, [("not_an_object", "rejected", repr(rec)[:200])]
    eid = _str(rec.get("event_id"))
    if eid is None:
        return None, [("missing_event_id", "rejected", None)]
    issues = []
    oid = _str(rec.get("order_id"))
    if oid is None:
        issues.append(("missing_order_id", "rejected", eid))
    ts = _time_or_issue(rec.get("event_time"), eid, issues, rejected_if_bad=True)
    ver = rec.get("order_version")
    ver_i = _pos_int(ver) if ver != 0 else 0
    if ver_i is None:
        issues.append(("invalid_order_version", "rejected", f"{eid}: {ver!r}"))
    payload = rec.get("payload")
    if not isinstance(payload, dict):
        issues.append(("invalid_payload", "rejected", eid))
        payload = {}
    status = (_str(payload.get("status")) or "").upper() or None
    if status not in ORDER_STATUSES:
        issues.append(("invalid_status", "rejected", f"{eid}: {payload.get('status')!r}"))
    if _rejected(issues):
        return None, issues

    etype = (_str(rec.get("event_type")) or "").upper() or None
    if etype is None:
        issues.append(("missing_event_type", "warning", eid))
    elif etype not in ORDER_EVENT_TYPES:
        issues.append(("unknown_event_type", "warning", f"{eid}: {etype}"))
    elif (etype == "CANCELLED") != (status == "CANCELLED") or (etype == "PAID" and status != "PAID"):
        issues.append(("event_type_status_mismatch", "warning", f"{eid}: {etype} vs {status}"))

    attrs = _order_attributes(payload, eid, issues)
    return {"event_id": eid, "order_id": oid, "event_type": etype, "event_time": ts,
            "order_version": ver_i, "status": status, **attrs}, issues


def validate_shipment_event(rec):
    if not isinstance(rec, dict):
        return None, [("not_an_object", "rejected", repr(rec)[:200])]
    eid = _str(rec.get("event_id"))
    if eid is None:
        return None, [("missing_event_id", "rejected", None)]
    issues = []
    sid = _str(rec.get("shipment_id"))
    if sid is None:
        issues.append(("missing_shipment_id", "rejected", eid))
    etype = (_str(rec.get("event_type")) or "").upper() or None
    if etype not in SHIPMENT_RANK:
        issues.append(("unknown_event_type", "rejected", f"{eid}: {rec.get('event_type')!r}"))
    ts = _time_or_issue(rec.get("event_time"), eid, issues, rejected_if_bad=True)
    if _rejected(issues):
        return None, issues
    oid = _str(rec.get("order_id"))
    if oid is None:  # recoverable: filled from sibling events of the same shipment
        issues.append(("missing_order_id", "warning", eid))
    return {"event_id": eid, "shipment_id": sid, "order_id": oid, "event_type": etype, "event_time": ts}, issues
