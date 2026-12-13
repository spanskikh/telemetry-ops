"""Red-phase CR-043 tests for gate occupancy INV-05, ActuatorFsm, and W3C traces."""

from __future__ import annotations

import hashlib
import json
import socket
from pathlib import Path
from typing import Any

import duckdb
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from telemetry_ops.models import (
    ActionKind,
    BitemporalPatch,
    CellTopology,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2

_SAMPLE_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_SAMPLE_SPAN_ID = "00f067aa0ba902b7"
_SAMPLE_TRACEPARENT = f"00-{_SAMPLE_TRACE_ID}-{_SAMPLE_SPAN_ID}-01"


def _nominal_reading(event_ts_ms: int = 10_000) -> TelemetryReading:
    return TelemetryReading(
        sensor_id="sens-chilled-01",
        zone=ZoneKind.CHILLED,
        seq_no=1,
        event_ts_ms=event_ts_ms,
        temperature_c=2.0,
        humidity_pct=60.0,
        belt_speed_mps=1.0,
        sensor_healthy=True,
    )


def _nominal_tote(gate_id: int = 1, event_ts_ms: int = 10_000) -> ToteLifecycleEvent:
    return ToteLifecycleEvent(
        tote_id="tote-inv05-01",
        required_zone=ZoneKind.CHILLED,
        stage=StageKind.DIVERT_APPROACH,
        gate_id=gate_id,
        position_m=1.5,
        event_ts_ms=event_ts_ms,
        diverter_jammed=False,
    )


def _extract_mcp_payload(result: Any) -> dict[str, Any]:
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    content = getattr(result, "content", [])
    assert content, "ToolResult returned empty content"
    text = getattr(content[0], "text", "")
    parsed = json.loads(text)
    assert isinstance(parsed, dict)
    return parsed


def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def _forbid(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Offline MCP tool attempted network I/O")

    monkeypatch.setattr(socket.socket, "connect", _forbid)
    monkeypatch.setattr(socket, "create_connection", _forbid)


def _assert_non_overlapping(
    intervals: list[tuple[int, int | None, str]],
) -> None:
    for idx in range(len(intervals) - 1):
        curr_from, curr_to, _ = intervals[idx]
        next_from, _, _ = intervals[idx + 1]
        assert curr_to is not None
        assert curr_from < curr_to
        assert curr_to <= next_from


@st.composite
def _patch_batch_permutation_case(
    draw: st.DrawFn,
) -> tuple[list[tuple[str, int, int, int, str]], list[int]]:
    count = draw(st.integers(min_value=2, max_value=5))
    specs: list[tuple[str, int, int, int, str]] = []
    for idx in range(count):
        ingest_ts = 1_000 + idx * 100
        v_from = draw(st.integers(min_value=100, max_value=600))
        v_dur = draw(st.integers(min_value=50, max_value=300))
        val = json.dumps(f"GATE_{(idx % 3) + 1}")
        specs.append((f"batch-{idx:03d}", ingest_ts, v_from, v_from + v_dur, val))
    perm = draw(st.permutations(list(range(count))))
    return specs, list(perm)


@settings(derandomize=True, max_examples=25, deadline=None)
@given(case=_patch_batch_permutation_case())
def test_hypothesis_out_of_order_patch_batch_permutations_and_idempotency(
    case: tuple[list[tuple[str, int, int, int, str]], list[int]],
) -> None:
    """Any arrival permutation of GraphPatchBatch yields identical intervals."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    specs, perm = case
    batches = [
        cell_pb2.GraphPatchBatch(
            batch_id=bid,
            ingest_ts_ms=ingest_ts,
            patches=[
                cell_pb2.GraphEdgePatch(
                    entity_id="tote-perm-01",
                    attribute="route",
                    value_json=val,
                    valid_from_ms=v_from,
                    valid_to_ms=v_to,
                    op=cell_pb2.PATCH_OPERATION_UPSERT,
                )
            ],
            traceparent=_SAMPLE_TRACEPARENT,
        )
        for bid, ingest_ts, v_from, v_to, val in specs
    ]
    max_ts = max(item[1] for item in specs) + 100

    with (
        BitemporalGraphStore(":memory:") as store_canon,
        BitemporalGraphStore(":memory:") as store_perm,
    ):
        for batch in batches:
            assert store_canon.apply_patch_batch(batch) is True

        for idx in perm:
            batch = batches[idx]
            assert store_perm.apply_patch_batch(batch) is True
            # Duplicate batch_id replay must be idempotent no-op
            assert store_perm.apply_patch_batch(batch) is False

        canon_iv = store_canon.get_intervals("tote-perm-01", "route", max_ts)
        perm_iv = store_perm.get_intervals("tote-perm-01", "route", max_ts)
        _assert_non_overlapping(canon_iv)
        _assert_non_overlapping(perm_iv)
        assert perm_iv == canon_iv


@settings(derandomize=True, max_examples=30, deadline=None)
@given(
    gate_id=st.integers(min_value=1, max_value=3),
    t0=st.integers(min_value=1_000, max_value=50_000),
    dur_a=st.integers(min_value=50, max_value=1_000),
    dur_b=st.integers(min_value=50, max_value=1_000),
    overlap_shift=st.integers(min_value=0, max_value=49),
)
def test_hypothesis_gate_occupancy_inv05_overlap_unsat_and_touching_sat(
    gate_id: int,
    t0: int,
    dur_a: int,
    dur_b: int,
    overlap_shift: int,
) -> None:
    """INV-05 rejects overlapping gate intervals and accepts touching windows."""
    from telemetry_ops.models import GateOccupancyInterval
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    t1 = t0 + dur_a
    t2 = t1 + dur_b

    # 1. Overlapping windows on the same gate_id -> Z3 UNSAT EMERGENCY_HALT
    overlapping = [
        GateOccupancyInterval(
            gate_id=gate_id,
            tote_id="tote-a",
            valid_from_ms=t0,
            valid_to_ms=t1,
        ),
        GateOccupancyInterval(
            gate_id=gate_id,
            tote_id="tote-b",
            valid_from_ms=t0 + overlap_shift,
            valid_to_ms=t0 + overlap_shift + dur_b,
        ),
    ]
    bad = verifier.verify(
        reading=_nominal_reading(),
        tote=_nominal_tote(gate_id=1),
        gate_occupancies=overlapping,
    )
    assert bad.sat is False
    assert bad.recommended_action == ActionKind.EMERGENCY_HALT
    assert "inv_gate_occupancy_exclusivity" in bad.violated_invariants
    assert "inv_gate_occupancy_exclusivity" in bad.unsat_core

    # 2. Adjacent touching half-open windows [t0, t1) and [t1, t2) -> Z3 SAT
    touching = [
        GateOccupancyInterval(
            gate_id=gate_id,
            tote_id="tote-a",
            valid_from_ms=t0,
            valid_to_ms=t1,
        ),
        GateOccupancyInterval(
            gate_id=gate_id,
            tote_id="tote-b",
            valid_from_ms=t1,
            valid_to_ms=t2,
        ),
    ]
    ok = verifier.verify(
        reading=_nominal_reading(),
        tote=_nominal_tote(gate_id=1),
        gate_occupancies=touching,
    )
    assert ok.sat is True
    assert ok.recommended_action == ActionKind.ROUTE_NORMAL
    assert ok.unsat_core == []

    # 3. Overlapping windows on distinct gate_ids -> Z3 SAT
    other_gate = 2 if gate_id != 2 else 1
    disjoint_gates = [
        GateOccupancyInterval(
            gate_id=gate_id,
            tote_id="tote-a",
            valid_from_ms=t0,
            valid_to_ms=t1,
        ),
        GateOccupancyInterval(
            gate_id=other_gate,
            tote_id="tote-b",
            valid_from_ms=t0,
            valid_to_ms=t1,
        ),
    ]
    ok_other = verifier.verify(
        reading=_nominal_reading(),
        tote=_nominal_tote(gate_id=1),
        gate_occupancies=disjoint_gates,
    )
    assert ok_other.sat is True
    assert ok_other.recommended_action == ActionKind.ROUTE_NORMAL


@settings(derandomize=True, max_examples=30, deadline=None)
@given(
    t0=st.integers(min_value=1_000, max_value=100_000),
    ack_delta=st.integers(min_value=0, max_value=400),
    deadtime_wait=st.integers(min_value=150, max_value=1_000),
    gate_id=st.integers(min_value=1, max_value=3),
)
def test_hypothesis_actuator_fsm_nominal_transitions(
    t0: int,
    ack_delta: int,
    deadtime_wait: int,
    gate_id: int,
) -> None:
    """ActuatorFsm transitions IDLE -> PENDING -> ACKED -> IDLE cleanly."""
    from telemetry_ops.actuator_fsm import ActuatorFsm, ActuatorFsmState
    from telemetry_ops.models import ActuatorAck

    def _state(machine: ActuatorFsm) -> ActuatorFsmState:
        return machine.state

    fsm = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    assert _state(fsm) == ActuatorFsmState.IDLE

    res_disp = fsm.dispatch_command(
        command_id="cmd-001",
        gate_id=gate_id,
        issued_ts_ms=t0,
    )
    assert _state(fsm) == ActuatorFsmState.PENDING
    assert res_disp.state == ActuatorFsmState.PENDING
    assert res_disp.recommended_action == ActionKind.ROUTE_NORMAL

    ack_ts = t0 + ack_delta
    res_ack = fsm.receive_ack(
        ActuatorAck(
            command_id="cmd-001",
            cell_id="cell-munich-cold-01",
            gate_id=gate_id,
            accepted=True,
            ack_ts_ms=ack_ts,
        )
    )
    assert _state(fsm) == ActuatorFsmState.ACKED
    assert res_ack.state == ActuatorFsmState.ACKED
    assert res_ack.recommended_action == ActionKind.HEARTBEAT_OK

    ready_ts = ack_ts + deadtime_wait
    res_idle = fsm.tick(ready_ts)
    assert _state(fsm) == ActuatorFsmState.IDLE
    assert res_idle.state == ActuatorFsmState.IDLE
    assert res_idle.recommended_action == ActionKind.HEARTBEAT_OK

    res_next = fsm.dispatch_command(
        command_id="cmd-002",
        gate_id=gate_id,
        issued_ts_ms=ready_ts,
    )
    assert _state(fsm) == ActuatorFsmState.PENDING
    assert res_next.recommended_action == ActionKind.ROUTE_NORMAL


@settings(derandomize=True, max_examples=30, deadline=None)
@given(
    t0=st.integers(min_value=1_000, max_value=100_000),
    late_delta=st.integers(min_value=401, max_value=5_000),
    short_deadtime=st.integers(min_value=0, max_value=149),
    extra_delay=st.integers(min_value=1, max_value=1_000),
)
def test_hypothesis_actuator_fsm_faults_latch_timeout_halt(
    t0: int,
    late_delta: int,
    short_deadtime: int,
    extra_delay: int,
) -> None:
    """Timeout, mismatch, NACK, or deadtime breach latches TIMEOUT_HALT."""
    from telemetry_ops.actuator_fsm import ActuatorFsm, ActuatorFsmState
    from telemetry_ops.models import ActuatorAck

    # 1. ACK delta > 400 ms -> TIMEOUT_HALT; late ACK strictly rejected
    fsm_late = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    fsm_late.dispatch_command("cmd-late", gate_id=1, issued_ts_ms=t0)
    r_late = fsm_late.receive_ack(
        ActuatorAck(
            command_id="cmd-late",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=t0 + late_delta,
        )
    )
    assert fsm_late.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_late.recommended_action == ActionKind.EMERGENCY_HALT
    r_after = fsm_late.receive_ack(
        ActuatorAck(
            command_id="cmd-late",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=t0 + late_delta + extra_delay,
        )
    )
    assert fsm_late.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_after.recommended_action == ActionKind.EMERGENCY_HALT

    # 2. Mismatched command_id -> TIMEOUT_HALT; subsequent valid ACK rejected
    fsm_mis = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    fsm_mis.dispatch_command("cmd-real", gate_id=1, issued_ts_ms=t0)
    r_mis = fsm_mis.receive_ack(
        ActuatorAck(
            command_id="cmd-wrong",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=t0 + 50,
        )
    )
    assert fsm_mis.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_mis.recommended_action == ActionKind.EMERGENCY_HALT
    r_late_real = fsm_mis.receive_ack(
        ActuatorAck(
            command_id="cmd-real",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=t0 + 60,
        )
    )
    assert fsm_mis.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_late_real.recommended_action == ActionKind.EMERGENCY_HALT

    # 3. NACK (accepted=False) -> TIMEOUT_HALT; late ACK rejected
    fsm_nack = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    fsm_nack.dispatch_command("cmd-nack", gate_id=2, issued_ts_ms=t0)
    r_nack = fsm_nack.receive_ack(
        ActuatorAck(
            command_id="cmd-nack",
            cell_id="cell-munich-cold-01",
            gate_id=2,
            accepted=False,
            ack_ts_ms=t0 + 40,
            reason="solenoid_fault",
        )
    )
    assert fsm_nack.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_nack.recommended_action == ActionKind.EMERGENCY_HALT
    r_nack_retry = fsm_nack.receive_ack(
        ActuatorAck(
            command_id="cmd-nack",
            cell_id="cell-munich-cold-01",
            gate_id=2,
            accepted=True,
            ack_ts_ms=t0 + 80,
        )
    )
    assert fsm_nack.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_nack_retry.recommended_action == ActionKind.EMERGENCY_HALT

    # 4. < 150 ms deadtime breach -> TIMEOUT_HALT
    fsm_dead = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    fsm_dead.dispatch_command("cmd-d1", gate_id=1, issued_ts_ms=t0)
    fsm_dead.receive_ack(
        ActuatorAck(
            command_id="cmd-d1",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=t0 + 50,
        )
    )
    r_breach = fsm_dead.dispatch_command(
        "cmd-d2",
        gate_id=1,
        issued_ts_ms=t0 + 50 + short_deadtime,
    )
    assert fsm_dead.state == ActuatorFsmState.TIMEOUT_HALT
    assert r_breach.recommended_action == ActionKind.EMERGENCY_HALT


def test_duckdb_v010_migration_trace_context_and_audit_export(
    tmp_path: Path,
) -> None:
    """v0.1.0 DB migrates idempotently, stores W3C trace, and exports logs."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore
    from telemetry_ops.models import AuditExportReceipt

    db_path = tmp_path / "legacy_v010.duckdb"
    conn = duckdb.connect(database=str(db_path))
    try:
        conn.execute(
            " ".join(
                (
                    "CREATE TABLE applied_batches (",
                    "batch_id VARCHAR PRIMARY KEY,",
                    "ingest_ts_ms BIGINT NOT NULL)",
                )
            )
        )
        conn.execute(
            " ".join(
                (
                    "CREATE TABLE bitemporal_edges (",
                    "edge_id BIGINT PRIMARY KEY,",
                    "entity_id VARCHAR NOT NULL,",
                    "attribute VARCHAR NOT NULL,",
                    "value_json VARCHAR NOT NULL,",
                    "valid_from_ms BIGINT NOT NULL,",
                    "valid_to_ms BIGINT,",
                    "tx_from_ms BIGINT NOT NULL,",
                    "tx_to_ms BIGINT,",
                    "batch_id VARCHAR NOT NULL)",
                )
            )
        )
        conn.execute(
            "INSERT INTO applied_batches VALUES ('legacy-001', 100)"
        )
        conn.execute(
            " ".join(
                (
                    "INSERT INTO bitemporal_edges VALUES (",
                    "1, 'tote-legacy', 'zone', '\"CHILLED\"',",
                    "1000, 5000, 100, NULL, 'legacy-001')",
                )
            )
        )
    finally:
        conn.close()

    # Open twice to confirm idempotent schema migration
    with BitemporalGraphStore(str(db_path)):
        pass

    with BitemporalGraphStore(str(db_path)) as store:
        assert store.query_as_of("tote-legacy", "zone", 2_000, 200) == '"CHILLED"'

        proto_batch = cell_pb2.GraphPatchBatch(
            batch_id="batch-trace-001",
            ingest_ts_ms=250,
            patches=[
                cell_pb2.GraphEdgePatch(
                    entity_id="tote-traced",
                    attribute="zone",
                    value_json='"FROZEN"',
                    valid_from_ms=1_000,
                    valid_to_ms=4_000,
                    op=cell_pb2.PATCH_OPERATION_UPSERT,
                ),
                cell_pb2.GraphEdgePatch(
                    entity_id="tote-traced",
                    attribute="gate",
                    value_json="2",
                    valid_from_ms=1_000,
                    valid_to_ms=4_000,
                    op=cell_pb2.PATCH_OPERATION_UPSERT,
                ),
            ],
            traceparent=_SAMPLE_TRACEPARENT,
        )
        assert store.apply_patch_batch(proto_batch) is True

        export_a = tmp_path / "export_a"
        export_b = tmp_path / "export_b"
        export_a.mkdir()
        export_b.mkdir()

        pq_receipt = store.export_audit_log(output_dir=export_a, fmt="parquet")
        jsonl_a = store.export_audit_log(output_dir=export_a, fmt="jsonl")
        jsonl_b = store.export_audit_log(output_dir=export_b, fmt="jsonl")

    # Verify PRAGMA table_info and persisted W3C trace metadata
    verify_conn = duckdb.connect(database=str(db_path), read_only=True)
    try:
        cols = {
            str(row[1])
            for row in verify_conn.execute(
                "PRAGMA table_info('applied_batches')"
            ).fetchall()
        }
        assert {"trace_id", "span_id", "patch_count"}.issubset(cols)
        trace_row = verify_conn.execute(
            " ".join(
                (
                    "SELECT trace_id, span_id, patch_count",
                    "FROM applied_batches WHERE batch_id = ?",
                )
            ),
            ["batch-trace-001"],
        ).fetchone()
        assert trace_row == (_SAMPLE_TRACE_ID, _SAMPLE_SPAN_ID, 2)
    finally:
        verify_conn.close()

    # Verify AuditExportReceipt basename-only contract and SHA-256 integrity
    home_dir = Path.home().as_posix()
    for receipt, out_dir in (
        (pq_receipt, export_a),
        (jsonl_a, export_a),
        (jsonl_b, export_b),
    ):
        assert isinstance(receipt, AuditExportReceipt)
        assert "/" not in receipt.filename
        assert "\\" not in receipt.filename
        assert Path(receipt.filename).name == receipt.filename
        assert home_dir not in receipt.model_dump_json()
        exported = out_dir / receipt.filename
        assert exported.is_file()
        digest = hashlib.sha256(exported.read_bytes()).hexdigest()
        assert receipt.sha256 == digest
        assert receipt.row_count >= 2

    # Deterministic canonical JSONL round-trip
    assert jsonl_a.sha256 == jsonl_b.sha256
    lines = (export_a / jsonl_a.filename).read_text(encoding="utf-8").splitlines()
    assert len(lines) == jsonl_a.row_count
    parsed_rows = [json.loads(line) for line in lines]
    assert any(r.get("trace_id") == _SAMPLE_TRACE_ID for r in parsed_rows)

    # Parquet (zstd) round-trip via DuckDB
    pq_file = export_a / pq_receipt.filename
    pq_conn = duckdb.connect(":memory:")
    try:
        meta = pq_conn.execute(
            "SELECT compression FROM parquet_metadata(?)",
            [str(pq_file)],
        ).fetchall()
        assert meta and all("ZSTD" in str(m[0]).upper() for m in meta)
        pq_rows = pq_conn.execute(
            "SELECT * FROM read_parquet(?)",
            [str(pq_file)],
        ).fetchall()
        assert len(pq_rows) == pq_receipt.row_count
    finally:
        pq_conn.close()


async def test_mcp_verify_gate_occupancy_tool_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FastMCP registers 5 telemetry_* tools including gate occupancy checks."""
    from telemetry_ops.mcp_server import EXPECTED_CLUSTER_TOOLS, mcp

    _block_network(monkeypatch)
    home_dir = Path.home().as_posix()

    tools = await mcp.list_tools()
    tool_names = {tool.name for tool in tools}
    assert len(tool_names) == 5
    assert "telemetry_verify_gate_occupancy" in tool_names
    assert all(name.startswith("telemetry_") for name in tool_names)
    assert tool_names.isdisjoint(EXPECTED_CLUSTER_TOOLS)

    # 1. Adjacent touching intervals + nominal FSM -> SAT + W3C trace echo
    sat_res = _extract_mcp_payload(
        await mcp.call_tool(
            "telemetry_verify_gate_occupancy",
            {
                "gate_occupancies": [
                    {
                        "gate_id": 1,
                        "tote_id": "tote-a",
                        "valid_from_ms": 1_000,
                        "valid_to_ms": 1_200,
                    },
                    {
                        "gate_id": 1,
                        "tote_id": "tote-b",
                        "valid_from_ms": 1_200,
                        "valid_to_ms": 1_400,
                    },
                ],
                "command_dispatches": [
                    {"command_id": "cmd-1", "gate_id": 1, "issued_ts_ms": 1_000},
                    {"command_id": "cmd-2", "gate_id": 1, "issued_ts_ms": 1_260},
                ],
                "actuator_acks": [
                    {
                        "command_id": "cmd-1",
                        "gate_id": 1,
                        "accepted": True,
                        "ack_ts_ms": 1_100,
                    },
                    {
                        "command_id": "cmd-2",
                        "gate_id": 1,
                        "accepted": True,
                        "ack_ts_ms": 1_350,
                    },
                ],
                "traceparent": _SAMPLE_TRACEPARENT,
            },
        )
    )
    assert sat_res.get("sat") is True
    assert sat_res.get("recommended_action") == "ROUTE_NORMAL"
    assert sat_res.get("traceparent") == _SAMPLE_TRACEPARENT
    assert sat_res.get("trace_id") == _SAMPLE_TRACE_ID
    assert home_dir not in json.dumps(sat_res)

    # 2. Overlapping gate intervals -> INV-05 UNSAT EMERGENCY_HALT
    overlap_res = _extract_mcp_payload(
        await mcp.call_tool(
            "telemetry_verify_gate_occupancy",
            {
                "gate_occupancies": [
                    {
                        "gate_id": 1,
                        "tote_id": "tote-a",
                        "valid_from_ms": 1_000,
                        "valid_to_ms": 1_500,
                    },
                    {
                        "gate_id": 1,
                        "tote_id": "tote-b",
                        "valid_from_ms": 1_400,
                        "valid_to_ms": 1_800,
                    },
                ],
                "traceparent": _SAMPLE_TRACEPARENT,
            },
        )
    )
    assert overlap_res.get("sat") is False
    assert overlap_res.get("recommended_action") == "EMERGENCY_HALT"
    assert "inv_gate_occupancy_exclusivity" in overlap_res.get("unsat_core", [])
    assert overlap_res.get("trace_id") == _SAMPLE_TRACE_ID
    assert home_dir not in json.dumps(overlap_res)

    # 3. Late ACK (> 400 ms) -> latched TIMEOUT_HALT EMERGENCY_HALT
    late_ack_res = _extract_mcp_payload(
        await mcp.call_tool(
            "telemetry_verify_gate_occupancy",
            {
                "gate_occupancies": [
                    {
                        "gate_id": 1,
                        "tote_id": "tote-a",
                        "valid_from_ms": 1_000,
                        "valid_to_ms": 1_200,
                    }
                ],
                "command_dispatches": [
                    {"command_id": "cmd-1", "gate_id": 1, "issued_ts_ms": 1_000},
                ],
                "actuator_acks": [
                    {
                        "command_id": "cmd-1",
                        "gate_id": 1,
                        "accepted": True,
                        "ack_ts_ms": 1_500,
                    },
                ],
                "traceparent": _SAMPLE_TRACEPARENT,
            },
        )
    )
    assert late_ack_res.get("sat") is False
    assert late_ack_res.get("fsm_state") == "TIMEOUT_HALT"
    assert late_ack_res.get("recommended_action") == "EMERGENCY_HALT"
    assert home_dir not in json.dumps(late_ack_res)

    # 4. Deadtime breach (< 150 ms) -> latched TIMEOUT_HALT EMERGENCY_HALT
    deadtime_res = _extract_mcp_payload(
        await mcp.call_tool(
            "telemetry_verify_gate_occupancy",
            {
                "gate_occupancies": [
                    {
                        "gate_id": 1,
                        "tote_id": "tote-a",
                        "valid_from_ms": 1_000,
                        "valid_to_ms": 1_200,
                    }
                ],
                "command_dispatches": [
                    {"command_id": "cmd-1", "gate_id": 1, "issued_ts_ms": 1_000},
                    {"command_id": "cmd-2", "gate_id": 1, "issued_ts_ms": 1_200},
                ],
                "actuator_acks": [
                    {
                        "command_id": "cmd-1",
                        "gate_id": 1,
                        "accepted": True,
                        "ack_ts_ms": 1_100,
                    },
                ],
                "traceparent": _SAMPLE_TRACEPARENT,
            },
        )
    )
    assert deadtime_res.get("sat") is False
    assert deadtime_res.get("fsm_state") == "TIMEOUT_HALT"
    assert deadtime_res.get("recommended_action") == "EMERGENCY_HALT"
    assert home_dir not in json.dumps(deadtime_res)


def test_proto_codec_actuator_ack_and_traceparent_roundtrip() -> None:
    """Codec round-trips ActuatorAck and traceparent on wire messages."""
    from telemetry_ops import codec
    from telemetry_ops.models import ActuatorAck
    from telemetry_ops.verifier import CellInvariantVerifier

    ack = ActuatorAck(
        command_id="cmd-043",
        cell_id="cell-munich-cold-01",
        gate_id=1,
        accepted=True,
        ack_ts_ms=1_700_000_000_250,
        reason="",
        traceparent=_SAMPLE_TRACEPARENT,
    )
    ack_pb = codec.actuator_ack_to_proto(ack)
    restored_ack_pb = cell_pb2.ActuatorAck.FromString(ack_pb.SerializeToString())
    assert codec.actuator_ack_from_proto(restored_ack_pb) == ack

    env_ack = cell_pb2.CellTelemetryEnvelope(
        cell_id="cell-munich-cold-01",
        actuator_ack=ack_pb,
        traceparent=_SAMPLE_TRACEPARENT,
    )
    env_restored = cell_pb2.CellTelemetryEnvelope.FromString(
        env_ack.SerializeToString()
    )
    decoded_env = codec.decode_envelope(env_restored)
    assert decoded_env.kind == "actuator_ack"
    assert decoded_env.payload == ack
    assert decoded_env.traceparent == _SAMPLE_TRACEPARENT

    batch_domain = codec.DecodedPatchBatch(
        batch_id="batch-tp-01",
        ingest_ts_ms=1_700_000_000_300,
        patches=(
            BitemporalPatch(
                entity_id="tote-043",
                attribute="zone",
                value_json='"CHILLED"',
                valid_from_ms=1_000,
                valid_to_ms=2_000,
                op="UPSERT",
            ),
        ),
        traceparent=_SAMPLE_TRACEPARENT,
    )
    batch_pb = codec.graph_patch_batch_to_proto(batch_domain)
    batch_restored = cell_pb2.GraphPatchBatch.FromString(
        batch_pb.SerializeToString()
    )
    assert batch_restored.traceparent == _SAMPLE_TRACEPARENT
    assert codec.graph_patch_batch_from_proto(batch_restored) == batch_domain

    verifier = CellInvariantVerifier(CellTopology())
    tote = _nominal_tote()
    verdict = verifier.verify(reading=_nominal_reading(), tote=tote)
    cmd = verifier.build_command(
        verdict=verdict,
        tote=tote,
        command_id="cmd-tp-01",
        issued_ts_ms=1_700_000_000_400,
        traceparent=_SAMPLE_TRACEPARENT,
    )
    cmd_restored = cell_pb2.ActuatorCommand.FromString(cmd.SerializeToString())
    assert cmd_restored.traceparent == _SAMPLE_TRACEPARENT


def test_actuator_fsm_causal_inversion_and_operator_reset() -> None:
    """Causal inversion latches TIMEOUT_HALT; RESET requires >= 150 ms."""
    from telemetry_ops.actuator_fsm import ActuatorFsm, ActuatorFsmState
    from telemetry_ops.models import ActuatorAck, TraceContext

    def _state(machine: ActuatorFsm) -> ActuatorFsmState:
        return machine.state

    fsm = ActuatorFsm(deadtime_ms=150, ack_timeout_ms=400)
    fsm.dispatch_command("cmd-causal", gate_id=1, issued_ts_ms=2_000)
    res_inv = fsm.receive_ack(
        ActuatorAck(
            command_id="cmd-causal",
            cell_id="cell-munich-cold-01",
            gate_id=1,
            accepted=True,
            ack_ts_ms=1_900,
        )
    )
    assert _state(fsm) == ActuatorFsmState.TIMEOUT_HALT
    assert res_inv.recommended_action == ActionKind.EMERGENCY_HALT

    early_reset = fsm.reset(2_049, operator_id="op-01")
    assert early_reset.accepted is False
    assert _state(fsm) == ActuatorFsmState.TIMEOUT_HALT

    ok_reset = fsm.reset(2_050, operator_id="op-01")
    assert ok_reset.accepted is True
    assert _state(fsm) == ActuatorFsmState.IDLE
    assert ok_reset.recommended_action == ActionKind.HEARTBEAT_OK

    re_disp = fsm.dispatch_command("cmd-after-reset", gate_id=1, issued_ts_ms=2_100)
    assert re_disp.accepted is True
    assert _state(fsm) == ActuatorFsmState.PENDING

    env_ctx = TraceContext.from_env({"TRACEPARENT": _SAMPLE_TRACEPARENT})
    assert env_ctx.trace_id == _SAMPLE_TRACE_ID
    assert env_ctx.span_id == _SAMPLE_SPAN_ID
    assert env_ctx.traceparent == _SAMPLE_TRACEPARENT


def test_bitemporal_store_rolls_back_on_inv05_gate_occupancy_conflict() -> None:
    """Conflicting gate_occupancy patches across distinct totes roll back."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    with BitemporalGraphStore(":memory:") as store:
        assert store.apply_batch(
            batch_id="gate-ok-1",
            ingest_ts_ms=100,
            patches=[
                BitemporalPatch(
                    entity_id="tote-a",
                    attribute="gate_occupancy",
                    value_json="1",
                    valid_from_ms=1_000,
                    valid_to_ms=2_000,
                    op="UPSERT",
                )
            ],
        )
        with pytest.raises(ValueError, match="INV-05"):
            store.apply_batch(
                batch_id="gate-conflict-2",
                ingest_ts_ms=200,
                patches=[
                    BitemporalPatch(
                        entity_id="tote-b",
                        attribute="gate_occupancy",
                        value_json="1",
                        valid_from_ms=1_500,
                        valid_to_ms=2_500,
                        op="UPSERT",
                    )
                ],
            )
        assert store.query_as_of("tote-b", "gate_occupancy", 1_600, 300) is None
        assert store.query_as_of("tote-a", "gate_occupancy", 1_500, 300) == "1"
