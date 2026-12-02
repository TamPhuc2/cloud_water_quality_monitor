"""Replay UK Environment Agency 2025 water-quality CSV rows to AWS IoT Core over MQTT/TLS."""

from __future__ import annotations

import argparse
import json
import os
import signal
import ssl
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import psycopg
from dotenv import load_dotenv

from replay_producer import _iter_filtered_rows, csv_row_to_event, default_csv_path


def _record_pipeline_run(
    database_url: str,
    *,
    run_id: str,
    description: str,
    target_rate_eps: float,
    planned_events: int | None,
    started_at: datetime,
    finished_at: datetime | None = None,
) -> None:
    """Upsert run metadata into pipeline_runs (best-effort, non-fatal if offline)."""
    sql = """
    INSERT INTO pipeline_runs (
        run_id, description, consumer_mode, batch_size, target_rate_eps, planned_events, started_at, finished_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (run_id) DO UPDATE SET
        description     = COALESCE(EXCLUDED.description, pipeline_runs.description),
        target_rate_eps = COALESCE(EXCLUDED.target_rate_eps, pipeline_runs.target_rate_eps),
        planned_events  = COALESCE(EXCLUDED.planned_events, pipeline_runs.planned_events),
        finished_at     = COALESCE(EXCLUDED.finished_at, pipeline_runs.finished_at)
    """
    try:
        with psycopg.connect(database_url, prepare_threshold=None, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        run_id,
                        description,
                        os.getenv("CONSUMER_MODE", "batch"),
                        int(os.getenv("CONSUMER_BATCH_SIZE", "100")),
                        target_rate_eps,
                        planned_events,
                        started_at,
                        finished_at,
                    ),
                )
            conn.commit()
    except Exception as exc:
        print(f"WARNING: Could not upsert pipeline_runs ({exc})", file=sys.stderr)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay 2025 water-quality CSV to AWS IoT Core (MQTT/TLS).")
    parser.add_argument("--csv", default=str(default_csv_path()), help="Path to CSV input file.")
    parser.add_argument(
        "--endpoint",
        default=os.getenv("IOT_ENDPOINT", ""),
        help="AWS IoT Core ATS endpoint hostname (or IOT_ENDPOINT env var).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("IOT_PORT", "8883")),
        help="MQTT over TLS port (default: 8883).",
    )
    parser.add_argument(
        "--ca-cert",
        default=os.getenv("IOT_CA_CERT", "certs/AmazonRootCA1.pem"),
        help="Path to Amazon Root CA certificate.",
    )
    parser.add_argument(
        "--client-cert",
        default=os.getenv("IOT_CLIENT_CERT", "certs/device.cert.pem"),
        help="Path to X.509 device certificate.",
    )
    parser.add_argument(
        "--private-key",
        default=os.getenv("IOT_PRIVATE_KEY", "certs/device.private.key"),
        help="Path to device private key.",
    )
    parser.add_argument(
        "--client-id",
        default=os.getenv("IOT_CLIENT_ID", "wqm-edge-gateway-01"),
        help="MQTT client ID matching IoT Thing policy.",
    )
    parser.add_argument(
        "--topic-prefix",
        default=os.getenv("IOT_TOPIC_PREFIX", "wqm/stations"),
        help="MQTT topic prefix; full topic is <prefix>/<station_id>/telemetry.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Logical run identifier (auto-generated UTC timestamp if omitted).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="Target events per second (0 = unlimited burst).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=100,
        help="Maximum events to publish (default: 100 to protect Free Tier quota).",
    )
    parser.add_argument(
        "--core-only",
        action="store_true",
        default=True,
        help="Filter to core 8 water-quality determinands (default: True).",
    )
    parser.add_argument(
        "--all-determinands",
        action="store_false",
        dest="core_only",
        help="Include all 483 determinands from the CSV.",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        default=False,
        help="Wrap around CSV continuously until --max-events or Ctrl+C.",
    )
    parser.add_argument(
        "--record-run",
        action="store_true",
        default=True,
        help="Upsert run metadata to pipeline_runs if DATABASE_URL is set.",
    )
    parser.add_argument(
        "--no-record-run",
        action="store_false",
        dest="record_run",
        help="Skip writing metadata to pipeline_runs.",
    )
    parser.add_argument(
        "--report-json",
        default=None,
        help="Optional path to write JSON summary report.",
    )
    return parser.parse_args()


def build_mqtt_topic(prefix: str, station_id: str) -> str:
    clean_prefix = prefix.strip("/")
    clean_station = (station_id or "UNKNOWN-STATION").replace("/", "_").replace("+", "_").replace("#", "_")
    return f"{clean_prefix}/{clean_station}/telemetry"


def main() -> int:
    project_root = Path(__file__).resolve().parent.parent
    load_dotenv(project_root / ".env")

    args = parse_args()
    csv_path = Path(args.csv)
    if not csv_path.is_file():
        print(f"ERROR: CSV file not found: {csv_path}", file=sys.stderr)
        return 1

    if not args.endpoint:
        print("ERROR: --endpoint or IOT_ENDPOINT environment variable is required.", file=sys.stderr)
        return 1

    for label, cert_path in (
        ("CA cert", Path(args.ca_cert)),
        ("Client cert", Path(args.client_cert)),
        ("Private key", Path(args.private_key)),
    ):
        if not cert_path.is_file():
            print(f"ERROR: {label} file not found: {cert_path}", file=sys.stderr)
            return 1

    run_id = args.run_id or f"iot-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    database_url = os.getenv("DATABASE_URL", "")

    connected_evt = threading.Event()
    connect_rc: list[int] = []
    ack_lock = threading.Lock()
    published_mids: set[int] = set()
    acked_count = 0

    def _on_connect(_client: Any, _userdata: Any, _flags: Any, reason_code: Any, _properties: Any = None) -> None:
        rc = getattr(reason_code, "value", reason_code)
        connect_rc.append(int(rc) if isinstance(rc, int) else 0)
        connected_evt.set()

    def _on_publish(_client: Any, _userdata: Any, mid: int, _reason_code: Any = None, _properties: Any = None) -> None:
        nonlocal acked_count
        with ack_lock:
            published_mids.discard(mid)
            acked_count += 1

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=args.client_id,
        protocol=mqtt.MQTTv311,
    )
    client.tls_set(
        ca_certs=args.ca_cert,
        certfile=args.client_cert,
        keyfile=args.private_key,
        tls_version=ssl.PROTOCOL_TLS_CLIENT,
    )
    client.on_connect = _on_connect
    client.on_publish = _on_publish

    client.connect(args.endpoint, args.port, keepalive=60)
    client.loop_start()
    if not connected_evt.wait(timeout=15.0):
        client.loop_stop()
        print("ERROR: Timed out connecting to AWS IoT Core MQTT broker.", file=sys.stderr)
        return 1
    if connect_rc and connect_rc[0] != 0:
        client.loop_stop()
        print(f"ERROR: MQTT connection refused with code {connect_rc[0]}.", file=sys.stderr)
        return 1

    stop_requested = False

    def _on_signal(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    start_wall = datetime.now(timezone.utc)
    if args.record_run and database_url:
        _record_pipeline_run(
            database_url,
            run_id=run_id,
            description=f"AWS IoT Core MQTT replay ({csv_path.name})",
            target_rate_eps=args.rate,
            planned_events=args.max_events or None,
            started_at=start_wall,
        )

    print(
        f"Starting AWS IoT MQTT replay: run_id={run_id} endpoint={args.endpoint}:{args.port} "
        f"rate={args.rate} max_events={args.max_events or 'ALL'}",
        flush=True,
    )

    start_mono = time.monotonic()
    last_progress = start_mono
    sent = 0
    coded_noise = 0
    publish_errors = 0

    try:
        for loop_idx, row in _iter_filtered_rows(csv_path, args.core_only, args.loop):
            if stop_requested:
                break
            if args.max_events > 0 and sent >= args.max_events:
                break

            if args.rate > 0:
                target_t = start_mono + (sent / args.rate)
                sleep_s = target_t - time.monotonic()
                if sleep_s > 0:
                    time.sleep(sleep_s)

            station_id, payload = csv_row_to_event(row, run_id=run_id, seq=sent, loop_index=loop_idx)
            if payload["determinand"] == "NO FLOW/SAMP" or payload["unit"].lower() == "coded":
                coded_noise += 1

            topic = build_mqtt_topic(args.topic_prefix, station_id)
            raw_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            info = client.publish(topic, payload=raw_bytes, qos=1)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                publish_errors += 1
            else:
                with ack_lock:
                    published_mids.add(info.mid)

            sent += 1
            now_mono = time.monotonic()
            if now_mono - last_progress >= 5.0:
                elapsed = now_mono - start_mono
                actual_rate = sent / elapsed if elapsed > 0 else 0.0
                print(
                    f"[{run_id}] sent={sent} acked={acked_count} errors={publish_errors} rate={actual_rate:.2f} evt/s",
                    flush=True,
                )
                last_progress = now_mono
    finally:
        # Wait briefly for in-flight QoS 1 PUBACKs.
        wait_deadline = time.monotonic() + 15.0
        while time.monotonic() < wait_deadline:
            with ack_lock:
                if not published_mids:
                    break
            time.sleep(0.1)
        client.disconnect()
        client.loop_stop()

    elapsed_s = max(time.monotonic() - start_mono, 1e-6)
    end_wall = datetime.now(timezone.utc)
    if args.record_run and database_url:
        _record_pipeline_run(
            database_url,
            run_id=run_id,
            description=f"AWS IoT Core MQTT replay ({csv_path.name})",
            target_rate_eps=args.rate,
            planned_events=sent,
            started_at=start_wall,
            finished_at=end_wall,
        )

    report = {
        "run_id": run_id,
        "transport": "aws-iot-mqtt",
        "csv_path": str(csv_path),
        "endpoint": args.endpoint,
        "topic_prefix": args.topic_prefix,
        "target_rate_eps": args.rate,
        "actual_rate_eps": round(sent / elapsed_s, 3),
        "sent_events": sent,
        "delivered_events": acked_count,
        "delivery_errors": publish_errors,
        "coded_noise_events": coded_noise,
        "expected_valid_events": max(0, sent - coded_noise),
        "elapsed_seconds": round(elapsed_s, 3),
        "started_at": start_wall.isoformat(),
        "finished_at": end_wall.isoformat(),
    }
    print(json.dumps(report, indent=2, ensure_ascii=False), flush=True)

    if args.report_json:
        out_path = Path(args.report_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    return 0 if publish_errors == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
