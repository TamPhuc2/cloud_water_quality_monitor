"""Benchmark AWS ALB Multi-AZ load distribution and failover behavior."""

from __future__ import annotations

import argparse
import json
import math
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, math.ceil((pct / 100.0) * len(sorted_values)) - 1))
    return sorted_values[idx]


def probe_once(url: str, timeout: float = 5.0) -> dict[str, Any]:
    t0 = time.monotonic()
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            latency_ms = round((time.monotonic() - t0) * 1000.0, 2)
            body = json.loads(resp.read().decode("utf-8"))
            return {
                "ok": resp.status == 200,
                "status": resp.status,
                "latency_ms": latency_ms,
                "pod_name": body.get("pod_name") or resp.headers.get("X-WQM-Pod", "unknown"),
                "node_name": body.get("node_name") or resp.headers.get("X-WQM-Node", "unknown"),
                "zone": body.get("availability_zone") or resp.headers.get("X-WQM-Zone", "unknown"),
            }
    except urllib.error.HTTPError as exc:
        return {
            "ok": False,
            "status": exc.code,
            "latency_ms": round((time.monotonic() - t0) * 1000.0, 2),
            "error": str(exc),
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": 0,
            "latency_ms": round((time.monotonic() - t0) * 1000.0, 2),
            "error": str(exc),
        }


def summarize_probe_results(results: list[dict[str, Any]], url: str) -> dict[str, Any]:
    latencies = sorted(r["latency_ms"] for r in results if r.get("ok"))
    by_zone = Counter(r.get("zone", "unknown") for r in results if r.get("ok"))
    by_pod = Counter(r.get("pod_name", "unknown") for r in results if r.get("ok"))
    success_count = sum(1 for r in results if r.get("ok"))
    return {
        "target_url": url,
        "tested_at": datetime.now(timezone.utc).isoformat(),
        "total_requests": len(results),
        "success_count": success_count,
        "error_count": len(results) - success_count,
        "success_rate_pct": round((success_count / len(results)) * 100.0, 2) if results else 0.0,
        "zone_distribution": dict(by_zone),
        "pod_distribution": dict(by_pod),
        "latency_p50_ms": percentile(latencies, 50.0),
        "latency_p95_ms": percentile(latencies, 95.0),
        "latency_max_ms": max(latencies) if latencies else 0.0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Test ALB load balancing across Multi-AZ K3s pods.")
    parser.add_argument("--url", required=True, help="ALB health URL, e.g. http://<ALB_DNS>/api/health")
    parser.add_argument("--requests", type=int, default=100, help="Total requests to send.")
    parser.add_argument("--concurrency", type=int, default=10, help="Concurrent worker threads.")
    parser.add_argument("--output-json", default=None, help="Optional output JSON report path.")
    args = parser.parse_args()

    results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
        futures = [pool.submit(probe_once, args.url) for _ in range(args.requests)]
        for fut in as_completed(futures):
            results.append(fut.result())

    summary = summarize_probe_results(results, args.url)
    print(json.dumps(summary, indent=2, ensure_ascii=False))

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    return 0 if summary["error_count"] == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
