"""Red-phase tests for telemetry_ops.reporting (CR-052 / AC-04)."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from pydantic import ValidationError

from telemetry_ops.bitemporal_graph import BitemporalGraphStore
from telemetry_ops.models import BitemporalPatch
from telemetry_ops.reporting import ClusterDomainReport, export_telemetry_report


@pytest.mark.ac("AC-04")
def test_telemetry_report_schema_forbids_extra_fields() -> None:
    """Verify ClusterDomainReport enforces schema_version 1.0.0 and extra=forbid."""
    report = ClusterDomainReport(
        repo="telemetry-ops",
        domain="telemetry_bitemporal",
        generated_at_utc="2026-12-15T18:00:00Z",
        status="OK",
        metrics={"total_edges": 0},
        alerts=[],
    )
    assert report.schema_version == "1.0.0"

    with pytest.raises(ValidationError):
        ClusterDomainReport.model_validate(
            {
                "schema_version": "1.0.0",
                "repo": "telemetry-ops",
                "domain": "telemetry_bitemporal",
                "generated_at_utc": "2026-12-15T18:00:00Z",
                "status": "OK",
                "metrics": {},
                "alerts": [],
                "unexpected": 1,
            }
        )


@pytest.mark.ac("AC-04")
def test_export_telemetry_report_missing_db_safe_fallback(
    tmp_path: Path,
) -> None:
    """Verify missing DuckDB returns WARN fallback without creating a file."""
    missing_db = tmp_path / "missing_bitemporal.duckdb"
    report = export_telemetry_report(missing_db)
    assert isinstance(report, ClusterDomainReport)
    assert report.schema_version == "1.0.0"
    assert report.repo == "telemetry-ops"
    assert report.domain == "telemetry_bitemporal"
    assert report.status == "WARN"
    assert report.metrics["total_batches"] == 0
    assert report.metrics["total_edges"] == 0
    assert len(report.alerts) >= 1
    assert not missing_db.exists()


@pytest.mark.ac("AC-04")
def test_export_telemetry_report_stats_by_attribute_read_only(
    tmp_path: Path,
) -> None:
    """Verify message/edge stats by attribute and read-only DuckDB parity."""
    db_path = tmp_path / "bitemporal.duckdb"
    with BitemporalGraphStore(str(db_path)) as store:
        store.apply_batch(
            batch_id="batch-001",
            ingest_ts_ms=1000,
            patches=(
                BitemporalPatch(
                    entity_id="sensor-1",
                    attribute="temperature_c",
                    value_json="2.5",
                    valid_from_ms=1000,
                ),
                BitemporalPatch(
                    entity_id="tote-1",
                    attribute="stage",
                    value_json='"INDUCTED"',
                    valid_from_ms=1000,
                ),
            ),
        )
        store.apply_batch(
            batch_id="batch-002",
            ingest_ts_ms=2000,
            patches=(
                BitemporalPatch(
                    entity_id="sensor-2",
                    attribute="temperature_c",
                    value_json="-18.0",
                    valid_from_ms=2000,
                ),
            ),
        )

    before_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
    report = export_telemetry_report(db_path)
    after_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()

    assert before_sha == after_sha
    assert report.repo == "telemetry-ops"
    assert report.domain == "telemetry_bitemporal"
    assert report.status == "OK"
    assert report.metrics["total_batches"] == 2
    assert report.metrics["total_edges"] == 3
    assert report.metrics["active_edges"] == 3
    edges_by_attr = report.metrics["edges_by_attribute"]
    assert edges_by_attr["temperature_c"] == 2
    assert edges_by_attr["stage"] == 1
    patches_by_op = report.metrics["patches_by_op"]
    assert patches_by_op["UPSERT"] == 3
    assert report.alerts == []
