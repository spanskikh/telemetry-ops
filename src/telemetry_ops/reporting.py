"""Read-only bitemporal graph reporting exporter (ClusterDomainReport v1.0.0)."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
from pydantic import BaseModel, ConfigDict, Field


class ClusterDomainReport(BaseModel):
    """Standardized v1.0.0 cross-cluster domain health and metrics report."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["1.0.0"] = "1.0.0"
    repo: str = Field(min_length=1)
    domain: str = Field(min_length=1)
    generated_at_utc: str = Field(min_length=1)
    status: Literal["OK", "WARN", "ERROR"]
    metrics: dict[str, Any]
    alerts: list[str] = Field(default_factory=list)


def _utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 Z format."""
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _resolve_db_path(db_path: Path | str | None) -> Path:
    """Resolve bitemporal DuckDB file path without creating directories."""
    if db_path is not None and str(db_path).strip():
        return Path(db_path).expanduser()
    env_val = os.environ.get("TELEMETRY_DB_PATH", "").strip()
    if env_val:
        return Path(env_val).expanduser()
    return Path("data/bitemporal.duckdb")


def export_telemetry_report(
    db_path: Path | str | None = None,
) -> ClusterDomainReport:
    """Export read-only bitemporal batch and edge statistics from DuckDB.

    Args:
        db_path: Optional path to a BitemporalGraphStore DuckDB file.

    Returns:
        Schema-validated ClusterDomainReport (v1.0.0) without mutating or
        creating any DuckDB file on disk.
    """
    ts = _utc_now_iso()
    target = _resolve_db_path(db_path)
    empty_metrics: dict[str, Any] = {
        "total_batches": 0,
        "total_edges": 0,
        "active_edges": 0,
        "edges_by_attribute": {},
        "patches_by_op": {},
    }

    if not target.is_file():
        return ClusterDomainReport(
            repo="telemetry-ops",
            domain="telemetry_bitemporal",
            generated_at_utc=ts,
            status="WARN",
            metrics=empty_metrics,
            alerts=["TELEMETRY_DB_MISSING"],
        )

    # INVARIANT: Open strictly read_only=True to avoid write locks/mutations.
    conn = duckdb.connect(str(target), read_only=True)
    try:
        table_rows = conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main'"
        ).fetchall()
        tables = {str(row[0]) for row in table_rows}

        total_batches = 0
        total_edges = 0
        active_edges = 0
        edges_by_attribute: dict[str, int] = {}
        patches_by_op: dict[str, int] = {}

        if "applied_batches" in tables:
            b_row = conn.execute(
                "SELECT COUNT(*) FROM applied_batches"
            ).fetchone()
            if b_row is not None:
                total_batches = int(b_row[0])

        if "bitemporal_edges" in tables:
            e_row = conn.execute(
                "SELECT COUNT(*), "
                "COALESCE(SUM(CASE WHEN tx_to_ms IS NULL THEN 1 ELSE 0 END), 0) "
                "FROM bitemporal_edges"
            ).fetchone()
            if e_row is not None:
                total_edges = int(e_row[0])
                active_edges = int(e_row[1])
            attr_rows = conn.execute(
                "SELECT attribute, COUNT(*) FROM bitemporal_edges "
                "GROUP BY attribute ORDER BY attribute ASC"
            ).fetchall()
            edges_by_attribute = {
                str(row[0]): int(row[1]) for row in attr_rows
            }

        if "batch_patches" in tables:
            op_rows = conn.execute(
                "SELECT op, COUNT(*) FROM batch_patches "
                "GROUP BY op ORDER BY op ASC"
            ).fetchall()
            patches_by_op = {str(row[0]): int(row[1]) for row in op_rows}
    finally:
        conn.close()

    metrics: dict[str, Any] = {
        "total_batches": total_batches,
        "total_edges": total_edges,
        "active_edges": active_edges,
        "edges_by_attribute": edges_by_attribute,
        "patches_by_op": patches_by_op,
    }

    if total_batches == 0 and total_edges == 0:
        return ClusterDomainReport(
            repo="telemetry-ops",
            domain="telemetry_bitemporal",
            generated_at_utc=ts,
            status="WARN",
            metrics=metrics,
            alerts=["TELEMETRY_EMPTY_DB"],
        )

    return ClusterDomainReport(
        repo="telemetry-ops",
        domain="telemetry_bitemporal",
        generated_at_utc=ts,
        status="OK",
        metrics=metrics,
        alerts=[],
    )


def _resolve_fin_stream_db_path(db_path: Path | str | None) -> Path:
    """Resolve fin_stream DuckDB file path without creating directories."""
    if db_path is not None and str(db_path).strip():
        return Path(db_path).expanduser()
    env_val = os.environ.get("TELEMETRY_FIN_STREAM_DB_PATH", "").strip()
    if env_val:
        return Path(env_val).expanduser()
    return Path("data/fin_stream.duckdb")


def export_fin_stream_report(
    db_path: Path | str | None = None,
) -> ClusterDomainReport:
    """Export read-only fin_stream tick statistics from DuckDB.

    Args:
        db_path: Optional path to a FinStreamStore DuckDB file.

    Returns:
        Schema-validated ClusterDomainReport (v1.0.0) without mutating or
        creating any DuckDB file on disk.
    """
    ts = _utc_now_iso()
    target = _resolve_fin_stream_db_path(db_path)
    empty_metrics: dict[str, Any] = {
        "tick_count": 0,
        "symbol_count": 0,
        "min_event_ts_ms": None,
        "max_event_ts_ms": None,
        "ticks_by_symbol": {},
    }

    if not target.is_file():
        return ClusterDomainReport(
            repo="telemetry-ops",
            domain="telemetry_fin_stream",
            generated_at_utc=ts,
            status="WARN",
            metrics=empty_metrics,
            alerts=["FIN_STREAM_DB_MISSING"],
        )

    # INVARIANT: Open strictly read_only=True to avoid write locks/mutations.
    conn = duckdb.connect(str(target), read_only=True)
    try:
        table_rows = conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main'"
        ).fetchall()
        tables = {str(row[0]) for row in table_rows}

        tick_count = 0
        symbol_count = 0
        min_event_ts_ms: int | None = None
        max_event_ts_ms: int | None = None
        ticks_by_symbol: dict[str, int] = {}

        if "fin_stream_ticks" in tables:
            agg_sql = " ".join(
                (
                    "SELECT COUNT(*), COUNT(DISTINCT symbol),",
                    "MIN(event_ts_ms), MAX(event_ts_ms)",
                    "FROM fin_stream_ticks",
                )
            )
            agg_row = conn.execute(agg_sql).fetchone()
            if agg_row is not None:
                tick_count = int(agg_row[0])
                symbol_count = int(agg_row[1])
                min_event_ts_ms = (
                    int(agg_row[2]) if agg_row[2] is not None else None
                )
                max_event_ts_ms = (
                    int(agg_row[3]) if agg_row[3] is not None else None
                )

            sym_sql = " ".join(
                (
                    "SELECT symbol, COUNT(*) FROM fin_stream_ticks",
                    "GROUP BY symbol ORDER BY symbol ASC",
                )
            )
            sym_rows = conn.execute(sym_sql).fetchall()
            ticks_by_symbol = {str(row[0]): int(row[1]) for row in sym_rows}
    finally:
        conn.close()

    metrics: dict[str, Any] = {
        "tick_count": tick_count,
        "symbol_count": symbol_count,
        "min_event_ts_ms": min_event_ts_ms,
        "max_event_ts_ms": max_event_ts_ms,
        "ticks_by_symbol": ticks_by_symbol,
    }

    if tick_count == 0:
        return ClusterDomainReport(
            repo="telemetry-ops",
            domain="telemetry_fin_stream",
            generated_at_utc=ts,
            status="WARN",
            metrics=metrics,
            alerts=["FIN_STREAM_EMPTY_DB"],
        )

    return ClusterDomainReport(
        repo="telemetry-ops",
        domain="telemetry_fin_stream",
        generated_at_utc=ts,
        status="OK",
        metrics=metrics,
        alerts=[],
    )
