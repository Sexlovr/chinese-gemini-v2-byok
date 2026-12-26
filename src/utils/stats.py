"""Per-model request statistics (requests / success / errors / latency).

Recorded once per request from the ASGI finalizer; persisted to STATS_FILE
(throttled writes) so counters survive restarts.
"""
import json
import os
import threading
import time
from typing import Any

from src.core.constants import STATS_FILE
from src.utils.logger import get_logger

logger = get_logger(__name__)

_LOCK = threading.Lock()
_STATS: dict[str, dict[str, Any]] = {}
_META: dict[str, Any] = {"started_at": int(time.time()), "last_write": 0.0}
_WRITE_INTERVAL = 3.0  # seconds; throttle disk writes


def _load() -> None:
    global _STATS
    try:
        with open(STATS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            models = data.get("models")
            _STATS = models if isinstance(models, dict) else {}
            meta = data.get("meta")
            if isinstance(meta, dict) and meta.get("started_at"):
                _META["started_at"] = int(meta["started_at"])
    except Exception:
        _STATS = {}


def _flush(force: bool = False) -> None:
    now = time.time()
    if not force and (now - float(_META.get("last_write") or 0)) < _WRITE_INTERVAL:
        return
    _META["last_write"] = now
    try:
        tmp = STATS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"meta": {"started_at": _META["started_at"]}, "models": _STATS}, f, ensure_ascii=False)
        os.replace(tmp, STATS_FILE)
    except Exception as e:
        logger.debug(f"stats flush failed: {e}")


def record_request(model: str, status_code: int, latency_s: float = 0.0) -> None:
    """Record one finished request. status 499 = client-canceled, >=400 = error."""
    name = (model or "unknown").strip() or "unknown"
    try:
        code = int(status_code)
    except (TypeError, ValueError):
        code = 0
    with _LOCK:
        s = _STATS.setdefault(name, {
            "requests": 0, "success": 0, "errors": 0, "canceled": 0,
            "latency_ms_total": 0.0, "last_status": 0, "last_used": 0,
        })
        s["requests"] += 1
        if code == 499:
            s["canceled"] += 1
        elif code >= 400:
            s["errors"] += 1
        else:
            s["success"] += 1
        s["latency_ms_total"] += max(0.0, latency_s) * 1000.0
        s["last_status"] = code
        s["last_used"] = int(time.time())
        _flush()


def load_stats() -> dict[str, Any]:
    """Return per-model rows (sorted by requests desc) + overall totals."""
    with _LOCK:
        rows: list[dict[str, Any]] = []
        totals = {"requests": 0, "success": 0, "errors": 0, "canceled": 0}
        for name, s in _STATS.items():
            reqs = int(s.get("requests") or 0)
            avg = (float(s.get("latency_ms_total") or 0.0) / reqs) if reqs else 0.0
            rows.append({
                "model": name,
                "requests": reqs,
                "success": int(s.get("success") or 0),
                "errors": int(s.get("errors") or 0),
                "canceled": int(s.get("canceled") or 0),
                "avg_latency_ms": round(avg),
                "last_status": int(s.get("last_status") or 0),
                "last_used": int(s.get("last_used") or 0),
            })
            for k in totals:
                totals[k] += int(s.get(k) or 0)
        rows.sort(key=lambda r: r["requests"], reverse=True)
        return {"models": rows, "totals": totals, "started_at": int(_META["started_at"])}


def reset_stats() -> None:
    with _LOCK:
        _STATS.clear()
        _META["started_at"] = int(time.time())
        _flush(force=True)


_load()
