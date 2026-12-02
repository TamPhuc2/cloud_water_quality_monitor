"""Unit tests for BTL cloud-native components: SQL View, SQS consumer, MQTT producer, FastAPI, ALB probe."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

from fastapi.testclient import TestClient


PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "consumer"))
sys.path.insert(0, str(PROJECT_ROOT / "producer"))
sys.path.insert(0, str(PROJECT_ROOT / "benchmarks"))

from app.db import DatabaseWriter, upsert_pipeline_run  # noqa: E402
from app.sqs_main import decode_sqs_message, delete_sqs_batch  # noqa: E402
from app.validator import validate_event  # noqa: E402
from iot_mqtt_producer import build_mqtt_topic  # noqa: E402
from test_alb_load_balance import summarize_probe_results  # noqa: E402


def _load_api_create_app():
    spec = importlib.util.spec_from_file_location("wqm_api_main", PROJECT_ROOT / "api" / "app" / "main.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.create_app


create_app = _load_api_create_app()


class _FakeCursor:
    def __init__(self, rows=None):
        self.rows = rows if rows is not None else []
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchall(self):
        return self.rows


class _FakeConnection:
    def __init__(self, rows=None):
        self.cursor_obj = _FakeCursor(rows)
        self.committed = False
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.committed = True

    def rollback(self):
        pass

    def close(self):
        self.closed = True


def test_schema_contains_station_summary_view():
    schema_sql = (PROJECT_ROOT / "db" / "schema.sql").read_text(encoding="utf-8")
    assert "CREATE OR REPLACE VIEW v_station_water_summary AS" in schema_sql
    assert "GROUP BY station_id" in schema_sql

    sys.path.insert(0, str(PROJECT_ROOT / "db"))
    from init_db import EXPECTED_VIEWS  # noqa: E402

    assert "v_station_water_summary" in EXPECTED_VIEWS


def test_write_batch_with_stats_counts_deduped_rejected():
    r1 = validate_event({"run_id": "r1", "event_id": "rej-1", "determinand": "NO FLOW/SAMP", "unit": "coded"}).rejected
    r2 = validate_event({"run_id": "r1", "event_id": "rej-2", "determinand": "NO FLOW/SAMP", "unit": "coded"}).rejected
    assert r1 is not None and r2 is not None

    # Only rej-2 was newly inserted; rej-1 was deduplicated.
    fake_conn = _FakeConnection(rows=[("rej-2",)])
    writer = DatabaseWriter("postgresql://unused", connect_fn=lambda _url: fake_conn)
    stats = writer.write_batch_with_stats([], [r1, r2])

    assert fake_conn.committed is True
    assert stats.inserted_rejected == 1
    assert stats.deduped_rejected == 1


def test_upsert_pipeline_run_executes_on_conflict():
    fake_conn = _FakeConnection()
    upsert_pipeline_run(
        "postgresql://unused",
        run_id="iot-run-1",
        description="test",
        consumer_mode="batch",
        batch_size=100,
        target_rate_eps=10.0,
        planned_events=50,
        connect_fn=lambda _url: fake_conn,
    )
    assert fake_conn.committed is True
    sql, params = fake_conn.cursor_obj.executed[0]
    assert "INSERT INTO pipeline_runs" in sql
    assert "ON CONFLICT (run_id) DO UPDATE" in sql
    assert params[0] == "iot-run-1"


def test_decode_sqs_message_and_batch_delete_chunking():
    payload = {
        "run_id": "iot-1",
        "event_id": "ev-1",
        "station_id": "ST-01",
        "determinand": "BOD ATU",
        "result_raw": "12.5",
        "event_time": "2025-01-13T12:04:00Z",
        "produced_at": "2026-11-30T08:00:00Z",
    }
    valid, rejected = decode_sqs_message({"MessageId": "m1", "Body": json.dumps(payload)})
    assert valid is not None and rejected is None
    assert valid.event_id == "ev-1"

    # Wrapped SNS/IoT envelope
    valid_env, _ = decode_sqs_message({"MessageId": "m2", "Body": json.dumps({"Message": json.dumps(payload)})})
    assert valid_env is not None and valid_env.event_id == "ev-1"

    # Invalid JSON
    _, bad_rej = decode_sqs_message({"MessageId": "m3", "Body": "{not-json"})
    assert bad_rej is not None and bad_rej.reason == "INVALID_JSON"

    # Chunking 23 messages -> 3 delete_message_batch calls (10, 10, 3)
    calls = []

    class _FakeSQS:
        def delete_message_batch(self, QueueUrl, Entries):
            calls.append((QueueUrl, len(Entries)))
            return {"Successful": Entries, "Failed": []}

    msgs = [{"ReceiptHandle": f"rh-{i}"} for i in range(23)]
    failed = delete_sqs_batch(_FakeSQS(), "https://sqs.example/q", msgs)
    assert failed == []
    assert [c[1] for c in calls] == [10, 10, 3]


def test_build_mqtt_topic_sanitizes_wildcards():
    assert build_mqtt_topic("wqm/stations/", "AN-011624") == "wqm/stations/AN-011624/telemetry"
    assert build_mqtt_topic("wqm/stations", "ST/+/1#") == "wqm/stations/ST___1_/telemetry"


def test_fastapi_endpoints_and_zone_headers(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://unused")
    monkeypatch.setenv("POD_NAME", "wqm-api-xyz")
    monkeypatch.setenv("NODE_NAME", "ip-172-31-10-1")
    monkeypatch.setenv("AVAILABILITY_ZONE", "ap-southeast-1a")

    sample_rows = [
        {
            "station_id": "AN-011624",
            "station_name": "APOLLO OFFICE",
            "total_valid_samples": 42,
            "warning_count": 3,
            "critical_count": 1,
        }
    ]
    app = create_app(connect_fn=lambda _url: _FakeConnection(rows=sample_rows))
    client = TestClient(app)

    r_health = client.get("/api/health")
    assert r_health.status_code == 200
    assert r_health.headers["X-WQM-Zone"] == "ap-southeast-1a"
    assert r_health.headers["X-WQM-Pod"] == "wqm-api-xyz"
    assert r_health.json()["status"] == "ok"

    r_summary = client.get("/api/stations/summary?only_alerts=true&limit=10")
    assert r_summary.status_code == 200
    assert r_summary.json()["count"] == 1
    assert r_summary.json()["items"][0]["station_id"] == "AN-011624"

    r_runs = client.get("/api/runs")
    assert r_runs.status_code == 200

    r_alerts = client.get("/api/alerts/recent")
    assert r_alerts.status_code == 200


def test_summarize_alb_probe_results():
    results = [
        {"ok": True, "status": 200, "latency_ms": 12.0, "pod_name": "pod-a", "zone": "ap-southeast-1a"},
        {"ok": True, "status": 200, "latency_ms": 20.0, "pod_name": "pod-b", "zone": "ap-southeast-1b"},
        {"ok": True, "status": 200, "latency_ms": 30.0, "pod_name": "pod-a", "zone": "ap-southeast-1a"},
        {"ok": False, "status": 502, "latency_ms": 50.0},
    ]
    summary = summarize_probe_results(results, "http://alb.local/api/health")
    assert summary["total_requests"] == 4
    assert summary["success_count"] == 3
    assert summary["error_count"] == 1
    assert summary["zone_distribution"] == {"ap-southeast-1a": 2, "ap-southeast-1b": 1}
    assert summary["latency_max_ms"] == 30.0
