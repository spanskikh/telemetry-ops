"""Offline, read-only FastMCP stdio server for Cold-Chain Sorter Cell."""

from __future__ import annotations

from collections import Counter
from typing import Any

from fastmcp import FastMCP

from telemetry_ops.bitemporal_graph import BitemporalGraphStore
from telemetry_ops.chaos import simulate_cell_run
from telemetry_ops.models import (
    BitemporalPatch,
    CellTopology,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
)
from telemetry_ops.verifier import CellInvariantVerifier

EXPECTED_CLUSTER_TOOLS: frozenset[str] = frozenset(
    {
        "cluster_list_nodes",
        "cluster_get_node",
        "cluster_list_pods",
        "cluster_get_pod",
        "cluster_get_pod_logs",
        "cluster_list_deployments",
        "cluster_get_deployment",
        "cluster_list_services",
        "cluster_get_service",
        "cluster_list_namespaces",
        "cluster_get_events",
        "cluster_get_metrics",
        "cluster_describe_ingress",
        "cluster_list_configmaps",
        "cluster_list_secrets",
        "cluster_list_jobs",
        "cluster_get_hpa",
        "cluster_get_pvcs",
        "cluster_get_network_policies",
    }
)

mcp = FastMCP("telemetry-ops")

_DEFAULT_TOPOLOGY = CellTopology()
_SYNTHETIC_EVENT_TS_MS = 1_700_000_000_000


def _open_seeded_store() -> BitemporalGraphStore:
    """Create a deterministic in-memory bitemporal store for read-only queries."""
    store = BitemporalGraphStore(":memory:")
    store.apply_batch(
        batch_id="seed-batch-001",
        ingest_ts_ms=100,
        patches=[
            BitemporalPatch(
                entity_id="tote-001",
                attribute="zone",
                value_json='"CHILLED"',
                valid_from_ms=1_000,
                valid_to_ms=5_000,
                op="UPSERT",
            ),
            BitemporalPatch(
                entity_id="tote-001",
                attribute="stage",
                value_json='"DIVERT_APPROACH"',
                valid_from_ms=1_000,
                valid_to_ms=3_000,
                op="UPSERT",
            ),
        ],
    )
    return store


@mcp.tool()
def telemetry_get_cell_topology() -> dict[str, Any]:
    """Return the immutable Cold-Chain Sorter Cell topology specification."""
    return _DEFAULT_TOPOLOGY.model_dump(mode="json")


@mcp.tool()
def telemetry_verify_cell_state(
    zone: str,
    temperature_c: float,
    belt_speed_mps: float,
    sensor_healthy: bool = True,
    excursion_duration_s: float = 0.0,
    elapsed_since_last_gate_ms: int = 250,
    heartbeat_age_ms: int = 50,
    clock_skew_ms: int = 0,
    diverter_jammed: bool = False,
) -> dict[str, Any]:
    """Verify a Cold-Chain Cell snapshot offline using the Z3 SMT verifier."""
    zone_kind = ZoneKind(zone.upper())
    gate_id = 1 if zone_kind == ZoneKind.CHILLED else 2
    position_m = 1.5 if zone_kind == ZoneKind.CHILLED else 3.5

    reading = TelemetryReading(
        sensor_id=f"sens-{zone_kind.value.lower()}-01",
        zone=zone_kind,
        seq_no=1,
        event_ts_ms=_SYNTHETIC_EVENT_TS_MS,
        temperature_c=temperature_c,
        humidity_pct=60.0,
        belt_speed_mps=belt_speed_mps,
        sensor_healthy=sensor_healthy,
    )
    tote = ToteLifecycleEvent(
        tote_id="tote-verify-001",
        required_zone=zone_kind,
        stage=StageKind.DIVERT_APPROACH,
        gate_id=gate_id,
        position_m=position_m,
        event_ts_ms=_SYNTHETIC_EVENT_TS_MS,
        diverter_jammed=diverter_jammed,
    )
    verifier = CellInvariantVerifier(_DEFAULT_TOPOLOGY)
    verdict = verifier.verify(
        reading=reading,
        tote=tote,
        excursion_duration_s=excursion_duration_s,
        elapsed_since_last_gate_ms=elapsed_since_last_gate_ms,
        heartbeat_age_ms=heartbeat_age_ms,
        controller_ts_ms=_SYNTHETIC_EVENT_TS_MS + clock_skew_ms,
    )
    return verdict.model_dump(mode="json")


@mcp.tool()
def telemetry_query_bitemporal_state(
    entity_id: str,
    attribute: str,
    valid_ts_ms: int,
    tx_ts_ms: int,
) -> dict[str, Any]:
    """Query the read-only bitemporal cell ledger at (valid_ts_ms, tx_ts_ms)."""
    with _open_seeded_store() as store:
        value_json = store.query_as_of(
            entity_id=entity_id,
            attribute=attribute,
            valid_ts_ms=valid_ts_ms,
            tx_ts_ms=tx_ts_ms,
        )
        intervals = store.get_intervals(
            entity_id=entity_id,
            attribute=attribute,
            tx_ts_ms=tx_ts_ms,
        )
    return {
        "entity_id": entity_id,
        "attribute": attribute,
        "valid_ts_ms": valid_ts_ms,
        "tx_ts_ms": tx_ts_ms,
        "found": value_json is not None,
        "value_json": value_json,
        "intervals": [
            {
                "valid_from_ms": vf,
                "valid_to_ms": vt,
                "value_json": val,
            }
            for vf, vt, val in intervals
        ],
    }


@mcp.tool()
def telemetry_run_chaos_simulation(
    seed: int = 42,
    steps: int = 10,
    fault_rate: float = 0.5,
) -> dict[str, Any]:
    """Run an offline deterministic chaos simulation and return a summary."""
    results = simulate_cell_run(
        seed=seed,
        steps=steps,
        fault_rate=fault_rate,
        topology=_DEFAULT_TOPOLOGY,
    )
    action_counts = Counter(
        str(step.verdict.recommended_action) for step in results
    )
    fault_counts = Counter(str(step.injected_fault) for step in results)
    trace = [
        {
            "step_index": step.step_index,
            "injected_fault": str(step.injected_fault),
            "sat": step.verdict.sat,
            "recommended_action": str(step.verdict.recommended_action),
            "violated_invariants": list(step.verdict.violated_invariants),
            "unsat_core": list(step.verdict.unsat_core),
            "target_gate_id": step.target_gate_id,
        }
        for step in results
    ]
    return {
        "seed": seed,
        "steps": steps,
        "fault_rate": fault_rate,
        "action_counts": dict(sorted(action_counts.items())),
        "fault_counts": dict(sorted(fault_counts.items())),
        "trace": trace,
    }


def main() -> None:
    """Run the telemetry-ops FastMCP server over stdio."""
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
