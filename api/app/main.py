"""Stateless FastAPI WQM Web/API service for Multi-AZ ALB + K3s deployment."""

from __future__ import annotations

import os
import socket
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Response
from psycopg.rows import dict_row


load_dotenv()


def _default_connect(database_url: str) -> psycopg.Connection[Any]:
    # prepare_threshold=None is mandatory for Neon PgBouncer pooled endpoints.
    return psycopg.connect(
        database_url,
        prepare_threshold=None,
        connect_timeout=10,
        row_factory=dict_row,
    )


def _pod_metadata() -> dict[str, str]:
    return {
        "pod_name": os.getenv("POD_NAME") or socket.gethostname(),
        "node_name": os.getenv("NODE_NAME", "local-node"),
        "availability_zone": os.getenv("AVAILABILITY_ZONE", "local-az"),
    }


def _attach_pod_headers(response: Response, meta: dict[str, str]) -> None:
    response.headers["X-WQM-Pod"] = meta["pod_name"]
    response.headers["X-WQM-Node"] = meta["node_name"]
    response.headers["X-WQM-Zone"] = meta["availability_zone"]


def create_app(connect_fn: Callable[[str], Any] | None = None) -> FastAPI:
    """Create the FastAPI application with an optional injectable DB connector."""
    app = FastAPI(
        title="Water Quality Cloud Monitoring API",
        version="2.0.0",
        description="Stateless query API backed by Neon PostgreSQL & deployed behind AWS ALB on K3s Multi-AZ.",
    )
    db_connect = connect_fn or _default_connect

    def _get_conn() -> Any:
        database_url = os.getenv("DATABASE_URL", "")
        if not database_url:
            raise HTTPException(status_code=503, detail="DATABASE_URL is not configured")
        return db_connect(database_url)

    @app.get("/api/health")
    def health(response: Response) -> dict[str, Any]:
        meta = _pod_metadata()
        _attach_pod_headers(response, meta)
        return {
            "status": "ok",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            **meta,
        }

    @app.get("/api/stations/summary")
    def stations_summary(
        response: Response,
        only_alerts: bool = Query(default=False, description="Only return stations with WARNING or CRITICAL alerts."),
        limit: int = Query(default=50, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        meta = _pod_metadata()
        _attach_pod_headers(response, meta)
        where_clause = "WHERE (warning_count > 0 OR critical_count > 0)" if only_alerts else ""
        sql = f"""
        SELECT
            station_id,
            station_name,
            total_valid_samples,
            warning_count,
            critical_count,
            avg_bod_atu,
            max_bod_atu,
            avg_ammonia_n,
            max_ammonia_n,
            avg_suspended_solids,
            max_suspended_solids,
            avg_cod,
            avg_phosphorus_p,
            avg_ph,
            avg_temp_water,
            latest_event_time,
            latest_ingested_at
        FROM v_station_water_summary
        {where_clause}
        ORDER BY critical_count DESC, warning_count DESC, total_valid_samples DESC
        LIMIT %s OFFSET %s
        """
        with _get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (limit, offset))
                items = cur.fetchall()
        return {"items": items, "count": len(items), **meta}

    @app.get("/api/runs")
    def list_runs(
        response: Response,
        limit: int = Query(default=20, ge=1, le=200),
    ) -> dict[str, Any]:
        meta = _pod_metadata()
        _attach_pod_headers(response, meta)
        sql = """
        SELECT
            run_id,
            description,
            consumer_mode,
            batch_size,
            target_rate_eps,
            planned_events,
            started_at,
            finished_at
        FROM pipeline_runs
        ORDER BY started_at DESC
        LIMIT %s
        """
        with _get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (limit,))
                items = cur.fetchall()
        return {"items": items, "count": len(items), **meta}

    @app.get("/api/alerts/recent")
    def recent_alerts(
        response: Response,
        limit: int = Query(default=20, ge=1, le=200),
    ) -> dict[str, Any]:
        meta = _pod_metadata()
        _attach_pod_headers(response, meta)
        sql = """
        SELECT
            run_id,
            event_id,
            station_id,
            station_name,
            determinand,
            result_value,
            unit,
            alert_level,
            event_time,
            ingested_at
        FROM water_measurements
        WHERE alert_level IN ('WARNING', 'CRITICAL')
        ORDER BY ingested_at DESC
        LIMIT %s
        """
        with _get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (limit,))
                items = cur.fetchall()
        return {"items": items, "count": len(items), **meta}

    return app


app = create_app()
