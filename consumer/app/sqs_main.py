"""SQS consumer service: polls AWS SQS (from IoT Core Rule) and writes idempotently to Neon/PostgreSQL."""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import boto3
from dotenv import load_dotenv

from .db import DatabaseWriter
from .validator import RejectedMeasurement, ValidMeasurement, validate_event


def log_json(level: str, event: str, **fields: Any) -> None:
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "event": event,
        **fields,
    }
    print(json.dumps(record, ensure_ascii=False), flush=True)


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def decode_sqs_message(msg: dict[str, Any]) -> tuple[ValidMeasurement | None, RejectedMeasurement | None]:
    """Decode and validate an SQS message dict into ValidMeasurement or RejectedMeasurement."""
    message_id = str(msg.get("MessageId") or "unknown")
    body = msg.get("Body")
    if not body:
        return None, RejectedMeasurement(
            run_id="unknown",
            event_id=f"sqs-empty-{message_id}",
            station_id=None,
            determinand=None,
            reason="EMPTY_MESSAGE_VALUE",
            raw_payload={"sqs_message_id": message_id},
        )

    try:
        payload = json.loads(body) if isinstance(body, str) else body
        # Handle optional SNS/IoT envelope wrapping if present.
        if isinstance(payload, dict) and isinstance(payload.get("Message"), str) and "event_id" not in payload:
            payload = json.loads(payload["Message"])
    except (TypeError, json.JSONDecodeError) as exc:
        return None, RejectedMeasurement(
            run_id="unknown",
            event_id=f"sqs-raw-{message_id}",
            station_id=None,
            determinand=None,
            reason="INVALID_JSON",
            raw_payload={"error": str(exc), "sqs_message_id": message_id, "body_preview": str(body)[:200]},
        )

    result = validate_event(payload)
    return result.valid, result.rejected


def delete_sqs_batch(sqs_client: Any, queue_url: str, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Delete processed messages from SQS in chunks of 10 (AWS SQS batch limit)."""
    failed: list[dict[str, Any]] = []
    for idx in range(0, len(messages), 10):
        chunk = messages[idx : idx + 10]
        entries = [
            {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]}
            for i, m in enumerate(chunk)
            if m.get("ReceiptHandle")
        ]
        if not entries:
            continue
        resp = sqs_client.delete_message_batch(QueueUrl=queue_url, Entries=entries)
        if resp.get("Failed"):
            failed.extend(resp["Failed"])
    return failed


def main() -> int:
    load_dotenv()

    database_url = os.getenv("DATABASE_URL", "")
    queue_url = os.getenv("SQS_QUEUE_URL", "")
    aws_region = os.getenv("AWS_REGION", "ap-southeast-1")

    if not database_url:
        log_json("ERROR", "CONFIG_ERROR", message="DATABASE_URL is required")
        return 1
    if not queue_url:
        log_json("ERROR", "CONFIG_ERROR", message="SQS_QUEUE_URL is required")
        return 1

    consumer_mode = os.getenv("CONSUMER_MODE", "batch").strip().lower()
    if consumer_mode not in {"single", "batch"}:
        log_json("WARNING", "INVALID_CONSUMER_MODE", configured=consumer_mode, fallback="batch")
        consumer_mode = "batch"

    configured_batch_size = max(1, int(os.getenv("CONSUMER_BATCH_SIZE", "100")))
    batch_size = 1 if consumer_mode == "single" else configured_batch_size
    batch_timeout_s = max(0.05, int(os.getenv("CONSUMER_BATCH_TIMEOUT_MS", "500")) / 1000.0)
    wait_time_s = min(20, max(0, int(os.getenv("SQS_WAIT_TIME_SECONDS", "10"))))

    crash_after_db = _env_bool("CONSUMER_CRASH_AFTER_DB_COMMIT", False)
    crash_target_index = max(0, int(os.getenv("CONSUMER_CRASH_TARGET_INDEX", "0")))

    sqs_client = boto3.client("sqs", region_name=aws_region)
    db_writer = DatabaseWriter(database_url=database_url)
    running = True

    def _handle_signal(signum: int, _frame: Any) -> None:
        nonlocal running
        log_json("INFO", "SHUTDOWN_SIGNAL_RECEIVED", signal=signum)
        running = False

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    log_json(
        "INFO",
        "SQS_CONSUMER_STARTED",
        queue_url=queue_url,
        aws_region=aws_region,
        consumer_mode=consumer_mode,
        effective_batch_size=batch_size,
        batch_timeout_ms=int(batch_timeout_s * 1000),
        sqs_wait_time_s=wait_time_s,
        crash_after_db_commit=crash_after_db,
        crash_target_index=crash_target_index,
    )

    buffer: list[dict[str, Any]] = []
    batch_started_at: float | None = None
    total_events_processed = 0

    def flush_buffer() -> None:
        nonlocal buffer, batch_started_at, total_events_processed
        if not buffer:
            return

        valid_records: list[ValidMeasurement] = []
        rejected_records: list[RejectedMeasurement] = []
        for msg in buffer:
            valid, rejected = decode_sqs_message(msg)
            if valid is not None:
                valid_records.append(valid)
            elif rejected is not None:
                rejected_records.append(rejected)

        t0 = time.monotonic()
        stats = db_writer.write_batch_with_stats(valid_records, rejected_records)
        db_ms = round((time.monotonic() - t0) * 1000.0, 2)

        sample_run_id = (
            valid_records[0].run_id
            if valid_records
            else (rejected_records[0].run_id if rejected_records else "unknown")
        )
        first_event_id = (
            valid_records[0].event_id
            if valid_records
            else (rejected_records[0].event_id if rejected_records else "unknown")
        )
        last_event_id = (
            valid_records[-1].event_id
            if valid_records
            else (rejected_records[-1].event_id if rejected_records else "unknown")
        )

        if stats.deduped_valid > 0 or stats.deduped_rejected > 0:
            log_json(
                "WARNING",
                "DEDUP_REPLAY",
                run_id=sample_run_id,
                deduped_valid=stats.deduped_valid,
                deduped_rejected=stats.deduped_rejected,
                inserted_valid=stats.inserted_valid,
                inserted_rejected=stats.inserted_rejected,
                first_event_id=first_event_id,
                last_event_id=last_event_id,
            )

        prev_total = total_events_processed
        total_events_processed += len(buffer)

        if crash_after_db and prev_total <= crash_target_index < total_events_processed:
            log_json(
                "CRITICAL",
                "INJECTED_CRASH_AFTER_DB_COMMIT",
                exit_code=77,
                run_id=sample_run_id,
                first_event_id=first_event_id,
                last_event_id=last_event_id,
                batch_events=len(buffer),
                inserted_valid=stats.inserted_valid,
                inserted_rejected=stats.inserted_rejected,
                sqs_deleted=False,
            )
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(77)

        # Delete from SQS ONLY AFTER DB transaction commit succeeds (At-Least-Once).
        failed_deletes = delete_sqs_batch(sqs_client, queue_url, buffer)
        if failed_deletes:
            log_json("WARNING", "SQS_DELETE_PARTIAL_FAILURE", failed_count=len(failed_deletes), failed=failed_deletes)

        log_json(
            "INFO",
            "BATCH_COMMITTED",
            run_id=sample_run_id,
            batch_events=len(buffer),
            inserted_valid=stats.inserted_valid,
            deduped_valid=stats.deduped_valid,
            inserted_rejected=stats.inserted_rejected,
            deduped_rejected=stats.deduped_rejected,
            db_latency_ms=db_ms,
        )

        buffer = []
        batch_started_at = None

    try:
        while running:
            max_fetch = min(10, max(1, batch_size - len(buffer)))
            # Use short poll if we already have buffered events waiting on batch_timeout_s.
            poll_wait = 0 if buffer else wait_time_s
            try:
                resp = sqs_client.receive_message(
                    QueueUrl=queue_url,
                    MaxNumberOfMessages=max_fetch,
                    WaitTimeSeconds=poll_wait,
                )
                messages = resp.get("Messages", [])
            except Exception as exc:
                log_json("ERROR", "SQS_RECEIVE_ERROR", error=str(exc))
                time.sleep(1.0)
                messages = []

            if messages:
                if not buffer:
                    batch_started_at = time.monotonic()
                buffer.extend(messages)

            if buffer:
                elapsed = time.monotonic() - (batch_started_at or time.monotonic())
                if len(buffer) >= batch_size or elapsed >= batch_timeout_s:
                    flush_buffer()
    finally:
        if buffer:
            try:
                flush_buffer()
            except Exception as exc:
                log_json("ERROR", "FINAL_FLUSH_FAILED", error=str(exc))
        db_writer.close()
        log_json("INFO", "SQS_CONSUMER_STOPPED", total_events_processed=total_events_processed)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
