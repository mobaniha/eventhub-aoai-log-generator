"""
Azure Monitor EventHub Synthetic Log Generator
Emits realistic `chatcompletions_create` records to an Azure Event Hub at a
configurable rate.  A Flask web UI (same process) lets you tune all settings
live and trigger outage simulations while the generator is running.

Usage
-----
    # Copy .env.example → .env and fill in credentials, then:
    pip install -r requirements.txt
    python synth_generator.py --rate 1 --duration-center 1000 --duration-jitter 200

    Open http://localhost:5000 to access the control dashboard.

CLI arguments
-------------
    --rate              Events per second (default 1.0; e.g. 0.5 = 1 every 2 s)
    --duration-center   Base durationMs value (default 1000)
    --duration-jitter   ±random jitter in ms (default 200)
    --port              Flask web UI port (default 5000)
    --host              Flask host (default 127.0.0.1)

If EVENT_HUB_CONNECTION_STRING / EVENT_HUB_NAME are not set the generator
prints records to the console (dry-run mode) so you can validate output.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

try:
    from azure.eventhub import EventData, EventHubProducerClient
    _HAS_EVENTHUB = True
except ImportError:
    _HAS_EVENTHUB = False

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_CALLER_IPS = [
    "172.176.101.**",
    "20.62.61.*",
    "51.116.155.***",
    "57.162.12.**",
    "20.7.176.*",
    "20.55.228.***",
    "68.154.36.***",
]


# ---------------------------------------------------------------------------
# Application state (thread-safe)
# ---------------------------------------------------------------------------

class AppState:
    """Mutable runtime configuration, protected by a single re-entrant lock."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        # ── Generator knobs ──────────────────────────────────────────────
        self.rate: float = 1.0           # events per second
        self.duration_center: int = 1000  # base durationMs
        self.duration_jitter: int = 200   # ±ms added/subtracted randomly
        # ── Outage state ─────────────────────────────────────────────────
        self.outage_mode: Optional[str] = None   # None | "latency" | "errors"
        self.outage_end_time: Optional[float] = None  # Unix ts; None = manual
        self.latency_multiplier: float = 5.0     # × center during latency spike
        self.error_ratio: float = 0.8            # fraction → 500 during error storm
        # ── Stats ────────────────────────────────────────────────────────
        self.events_sent: int = 0
        self.running: bool = True


# Module-level singletons populated in main()
state = AppState()
env: dict = {}


# ---------------------------------------------------------------------------
# Record builder
# ---------------------------------------------------------------------------

def _format_time(dt: datetime) -> str:
    """Return timestamp with 7 fractional-second digits, e.g. 2026-06-07T11:43:20.3120000Z"""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + dt.strftime("%f") + "0Z"


def _format_enqueue_time(dt: datetime) -> str:
    """EnqueueTime field: same format but without trailing Z."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + dt.strftime("%f") + "0"


def _approximate_request_time(dt: datetime) -> int:
    """
    Produce a large integer in the style of the requestTime field seen in
    AIServices records (scaled 100-ns ticks relative to Unix epoch).
    """
    return int(dt.timestamp() * 10_000_000)


def build_record(s: AppState, ev: dict) -> str:
    """Build and return an EventHub body JSON string for one chatcompletions_create record."""
    now = datetime.now(timezone.utc)

    # --- Read volatile state atomically ----------------------------------
    with s.lock:
        mode = s.outage_mode
        end_time = s.outage_end_time
        center = s.duration_center
        jitter = s.duration_jitter
        multiplier = s.latency_multiplier
        error_ratio = s.error_ratio

    # --- Auto-expire timed outages ---------------------------------------
    if mode and end_time is not None and time.monotonic() > end_time:
        with s.lock:
            # Double-check under lock to avoid race with manual stop
            if s.outage_end_time == end_time:
                s.outage_mode = None
                s.outage_end_time = None
        mode = None

    # --- Compute durationMs ---------------------------------------------
    delta = random.uniform(-jitter, jitter)
    if mode == "latency":
        duration_ms = int(center * multiplier + delta)
    else:
        duration_ms = int(center + delta)
    duration_ms = max(1, duration_ms)

    # --- Compute resultSignature ----------------------------------------
    result_sig = "500" if (mode == "errors" and random.random() < error_ratio) else "200"

    # --- Build nested properties JSON string ----------------------------
    request_time = _approximate_request_time(now)
    request_length = random.randint(8_000, 12_000)
    response_length = random.randint(500, 3_000) if result_sig == "200" else 0

    properties = {
        "apiName": "AIServices",
        "requestTime": request_time,
        "requestLength": request_length,
        "responseLength": response_length,
        "objectId": ev["object_id"],
        "nwperimid": "",
        "callerObjectId": ev["object_id"],
        "streamType": "Non-Streaming",
        "modelDeploymentName": ev["model_deployment"],
        "modelName": ev["model_name"],
        "modelVersion": ev["model_version"],
    }

    record = {
        "EnqueueTime": _format_enqueue_time(now),
        "callerIpAddress": random.choice(_CALLER_IPS),
        "category": "RequestResponse",
        "correlationId": str(uuid.uuid4()),
        "durationMs": duration_ms,
        "event": "ShoeboxCallResult",
        "location": "East US 2",
        "operationName": "chatcompletions_create",
        "properties": json.dumps(properties, separators=(",", ":")),
        "resourceId": ev["resource_id"],
        "resultSignature": result_sig,
        "time": _format_time(now),
        "Tenant": "eastus2",
    }

    return json.dumps({"records": [record]}, separators=(",", ":"))


# ---------------------------------------------------------------------------
# Generator loop (background daemon thread)
# ---------------------------------------------------------------------------

def generator_loop(s: AppState, ev: dict) -> None:
    """Continuously emit records to EventHub or stdout until s.running is False."""
    conn_str = ev.get("connection_string", "")
    hub_name = ev.get("hub_name", "")

    producer = None
    if _HAS_EVENTHUB and conn_str and hub_name:
        try:
            producer = EventHubProducerClient.from_connection_string(
                conn_str, eventhub_name=hub_name
            )
            print(f"[generator] Connected to EventHub '{hub_name}'")
        except Exception as exc:
            print(f"[generator] EventHub connection failed: {exc}")
            producer = None
    else:
        print(
            "[generator] No EventHub credentials configured "
            "— running in dry-run mode (console output only)"
        )

    try:
        while s.running:
            with s.lock:
                rate = s.rate

            sleep_sec = max(0.01, 1.0 / rate)
            time.sleep(sleep_sec)

            body = build_record(s, ev)

            if producer:
                try:
                    batch = producer.create_batch()
                    batch.add(EventData(body))
                    producer.send_batch(batch)
                except Exception as exc:
                    print(f"[generator] Send error: {exc}")
            else:
                with s.lock:
                    seq = s.events_sent + 1
                print(f"[seq={seq}] {body[:160]}...")

            with s.lock:
                s.events_sent += 1
    finally:
        if producer:
            producer.close()


# ---------------------------------------------------------------------------
# Flask application
# ---------------------------------------------------------------------------

app = Flask(__name__)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    with state.lock:
        mode = state.outage_mode
        end_time = state.outage_end_time
        events = state.events_sent
        rate = state.rate
        center = state.duration_center
        jitter = state.duration_jitter
        multiplier = state.latency_multiplier
        error_ratio = state.error_ratio

    remaining = None
    if mode and end_time is not None:
        remaining = round(max(0.0, end_time - time.monotonic()), 1)

    return jsonify({
        "mode": mode or "normal",
        "events_sent": events,
        "rate": rate,
        "duration_center": center,
        "duration_jitter": jitter,
        "latency_multiplier": multiplier,
        "error_ratio": error_ratio,
        "remaining_sec": remaining,
    })


@app.route("/api/config", methods=["POST"])
def api_config():
    data = request.get_json(silent=True) or {}
    errors = {}

    with state.lock:
        if "rate" in data:
            try:
                v = float(data["rate"])
                if v <= 0:
                    errors["rate"] = "must be > 0"
                else:
                    state.rate = min(v, 100.0)  # hard cap at 100 eps
            except (TypeError, ValueError):
                errors["rate"] = "must be a number"

        if "duration_center" in data:
            try:
                state.duration_center = max(1, int(data["duration_center"]))
            except (TypeError, ValueError):
                errors["duration_center"] = "must be an integer"

        if "duration_jitter" in data:
            try:
                state.duration_jitter = max(0, int(data["duration_jitter"]))
            except (TypeError, ValueError):
                errors["duration_jitter"] = "must be an integer"

        if "latency_multiplier" in data:
            try:
                state.latency_multiplier = max(1.0, float(data["latency_multiplier"]))
            except (TypeError, ValueError):
                errors["latency_multiplier"] = "must be a number"

        if "error_ratio" in data:
            try:
                v = float(data["error_ratio"])
                state.error_ratio = max(0.0, min(1.0, v))
            except (TypeError, ValueError):
                errors["error_ratio"] = "must be a number between 0 and 1"

    if errors:
        return jsonify({"ok": False, "errors": errors}), 400
    return jsonify({"ok": True})


@app.route("/api/outage/latency", methods=["POST"])
def api_outage_latency():
    data = request.get_json(silent=True) or {}
    duration_sec = data.get("duration_sec")

    with state.lock:
        state.outage_mode = "latency"
        state.outage_end_time = (
            time.monotonic() + float(duration_sec) if duration_sec else None
        )
        if "multiplier" in data:
            try:
                state.latency_multiplier = max(1.0, float(data["multiplier"]))
            except (TypeError, ValueError):
                pass

    label = f"{duration_sec}s" if duration_sec else "manual"
    print(f"[outage] Latency spike STARTED ({label}), multiplier={state.latency_multiplier}×")
    return jsonify({"ok": True})


@app.route("/api/outage/errors", methods=["POST"])
def api_outage_errors():
    data = request.get_json(silent=True) or {}
    duration_sec = data.get("duration_sec")

    with state.lock:
        state.outage_mode = "errors"
        state.outage_end_time = (
            time.monotonic() + float(duration_sec) if duration_sec else None
        )
        if "error_ratio" in data:
            try:
                v = float(data["error_ratio"])
                state.error_ratio = max(0.0, min(1.0, v))
            except (TypeError, ValueError):
                pass

    label = f"{duration_sec}s" if duration_sec else "manual"
    print(f"[outage] Error storm STARTED ({label}), error_ratio={state.error_ratio}")
    return jsonify({"ok": True})


@app.route("/api/outage/stop", methods=["POST"])
def api_outage_stop():
    with state.lock:
        prev = state.outage_mode
        state.outage_mode = None
        state.outage_end_time = None
    print(f"[outage] STOPPED (was: {prev or 'none'})")
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    load_dotenv()

    parser = argparse.ArgumentParser(
        description="Azure Monitor EventHub Synthetic Log Generator",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--rate", type=float, default=1.0,
        help="Events per second (e.g. 0.5 = 1 every 2 s, 2 = 2 per second)"
    )
    parser.add_argument(
        "--duration-center", type=int, default=1000,
        help="Base durationMs value for normal traffic"
    )
    parser.add_argument(
        "--duration-jitter", type=int, default=200,
        help="±random jitter in ms applied to every record"
    )
    parser.add_argument(
        "--port", type=int, default=5001,
        help="Flask web UI port"
    )
    parser.add_argument(
        "--host", type=str, default="127.0.0.1",
        help="Flask host (use 0.0.0.0 to expose on LAN)"
    )
    args = parser.parse_args()

    # Apply CLI overrides to shared state
    state.rate = args.rate
    state.duration_center = args.duration_center
    state.duration_jitter = args.duration_jitter

    # Populate env config from .env / environment variables
    env.update({
        "connection_string": os.getenv("EVENT_HUB_CONNECTION_STRING", ""),
        "hub_name": os.getenv("EVENT_HUB_NAME", ""),
        "resource_id": os.getenv(
            "RESOURCE_ID",
            "/SUBSCRIPTIONS/00000000-0000-0000-0000-000000000000"
            "/RESOURCEGROUPS/MY-RG"
            "/PROVIDERS/MICROSOFT.COGNITIVESERVICES/ACCOUNTS/MY-AOAI",
        ),
        "object_id": os.getenv("OBJECT_ID", "00000000-0000-0000-0000-000000000000"),
        "model_deployment": os.getenv("MODEL_DEPLOYMENT_NAME", "gpt-4.1"),
        "model_name": os.getenv("MODEL_NAME", "gpt-4.1"),
        "model_version": os.getenv("MODEL_VERSION", "2025-04-14"),
    })

    # Start generator thread (daemon — exits when main thread exits)
    t = threading.Thread(target=generator_loop, args=(state, env), daemon=True)
    t.start()

    print(f"[main] Generator running at {args.rate} event(s)/sec")
    print(f"[main] Dashboard → http://{args.host}:{args.port}/")

    # use_reloader=False prevents Flask from starting a second generator thread
    app.run(host=args.host, port=args.port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
