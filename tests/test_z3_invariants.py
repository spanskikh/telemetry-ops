"""Red-phase Z3 safety invariant tests (AC-02..AC-04)."""

from __future__ import annotations

import pytest

from telemetry_ops.models import (
    ActionKind,
    CellTopology,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2


def _make_reading(
    *,
    zone: ZoneKind = ZoneKind.CHILLED,
    temperature_c: float | None = None,
    belt_speed_mps: float = 1.0,
    sensor_healthy: bool = True,
    event_ts_ms: int = 10_000,
) -> TelemetryReading:
    if temperature_c is None:
        temperature_c = 2.0 if zone == ZoneKind.CHILLED else -21.0
    return TelemetryReading(
        sensor_id="sens-01",
        zone=zone,
        seq_no=1,
        event_ts_ms=event_ts_ms,
        temperature_c=temperature_c,
        humidity_pct=60.0,
        belt_speed_mps=belt_speed_mps,
        sensor_healthy=sensor_healthy,
    )


def _make_tote(
    *,
    required_zone: ZoneKind = ZoneKind.CHILLED,
    stage: StageKind = StageKind.DIVERT_APPROACH,
    gate_id: int | None = None,
    position_m: float = 1.5,
    event_ts_ms: int = 10_000,
    diverter_jammed: bool = False,
) -> ToteLifecycleEvent:
    if gate_id is None:
        gate_id = 1 if required_zone == ZoneKind.CHILLED else 2
    return ToteLifecycleEvent(
        tote_id="tote-001",
        required_zone=required_zone,
        stage=stage,
        gate_id=gate_id,
        position_m=position_m,
        event_ts_ms=event_ts_ms,
        diverter_jammed=diverter_jammed,
    )


def test_nominal_chilled_and_frozen_sat_route_normal() -> None:
    """Nominal chilled and frozen states are SAT and emit ROUTE_NORMAL."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())

    chilled_verdict = verifier.verify(
        reading=_make_reading(zone=ZoneKind.CHILLED, temperature_c=2.0),
        tote=_make_tote(required_zone=ZoneKind.CHILLED, gate_id=1),
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert chilled_verdict.sat is True
    assert chilled_verdict.recommended_action == ActionKind.ROUTE_NORMAL
    assert chilled_verdict.violated_invariants == []
    assert chilled_verdict.unsat_core == []
    assert chilled_verdict.solver_ms >= 0.0

    frozen_verdict = verifier.verify(
        reading=_make_reading(zone=ZoneKind.FROZEN, temperature_c=-21.0),
        tote=_make_tote(
            required_zone=ZoneKind.FROZEN,
            gate_id=2,
            position_m=3.5,
        ),
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert frozen_verdict.sat is True
    assert frozen_verdict.recommended_action == ActionKind.ROUTE_NORMAL


def test_nominal_without_tote_emits_heartbeat_ok() -> None:
    """Nominal cell heartbeat with no active tote emits HEARTBEAT_OK."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    verdict = verifier.verify(
        reading=_make_reading(),
        tote=None,
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=300,
        heartbeat_age_ms=100,
        controller_ts_ms=10_000,
    )
    assert verdict.sat is True
    assert verdict.recommended_action == ActionKind.HEARTBEAT_OK


@pytest.mark.parametrize(
    ("zone", "temp_c", "ok_excursion_s", "bad_excursion_s"),
    [
        (ZoneKind.CHILLED, 6.5, 120.0, 121.0),
        (ZoneKind.FROZEN, -14.0, 90.0, 91.0),
    ],
)
def test_thermal_excursion_quarantine_divert_gate_three(
    zone: ZoneKind,
    temp_c: float,
    ok_excursion_s: float,
    bad_excursion_s: float,
) -> None:
    """Excursion >120s (chilled) or >90s (frozen) triggers gate 3 divert."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    tote = _make_tote(required_zone=zone)

    boundary_ok = verifier.verify(
        reading=_make_reading(zone=zone, temperature_c=temp_c),
        tote=tote,
        excursion_duration_s=ok_excursion_s,
        elapsed_since_last_gate_ms=200,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert boundary_ok.sat is True
    assert boundary_ok.recommended_action == ActionKind.ROUTE_NORMAL

    exceeded = verifier.verify(
        reading=_make_reading(zone=zone, temperature_c=temp_c),
        tote=tote,
        excursion_duration_s=bad_excursion_s,
        elapsed_since_last_gate_ms=200,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert exceeded.sat is False
    assert exceeded.recommended_action == ActionKind.QUARANTINE_DIVERT
    assert len(exceeded.unsat_core) >= 1
    assert len(exceeded.violated_invariants) >= 1

    cmd = verifier.build_command(
        verdict=exceeded,
        tote=tote,
        command_id="cmd-quarantine-01",
        issued_ts_ms=10_010,
    )
    assert isinstance(cmd, cell_pb2.ActuatorCommand)
    assert cmd.action == cell_pb2.ACTUATOR_ACTION_QUARANTINE_DIVERT
    assert cmd.target_gate_id == 3


@pytest.mark.parametrize("bad_speed", [0.1, 2.2])
def test_kinematic_belt_speed_violation_triggers_emergency_halt(
    bad_speed: float,
) -> None:
    """Belt speed outside [0.4, 1.8] m/s triggers EMERGENCY_HALT."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    verdict = verifier.verify(
        reading=_make_reading(belt_speed_mps=bad_speed),
        tote=_make_tote(),
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert verdict.sat is False
    assert verdict.recommended_action == ActionKind.EMERGENCY_HALT
    assert len(verdict.unsat_core) >= 1


def test_kinematic_tote_past_gate_triggers_emergency_halt() -> None:
    """Tote already past its target gate at approach triggers halt."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    verdict = verifier.verify(
        reading=_make_reading(belt_speed_mps=1.0),
        tote=_make_tote(
            required_zone=ZoneKind.CHILLED,
            stage=StageKind.DIVERT_APPROACH,
            gate_id=1,
            position_m=3.1,
        ),
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert verdict.sat is False
    assert verdict.recommended_action == ActionKind.EMERGENCY_HALT
    assert len(verdict.unsat_core) >= 1


def test_adjacent_gate_interlock_deadtime_violation() -> None:
    """Adjacent gate firing <150ms triggers EMERGENCY_HALT; 150ms is SAT."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    ok = verifier.verify(
        reading=_make_reading(),
        tote=_make_tote(),
        elapsed_since_last_gate_ms=150,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert ok.sat is True
    assert ok.recommended_action == ActionKind.ROUTE_NORMAL

    violated = verifier.verify(
        reading=_make_reading(),
        tote=_make_tote(),
        elapsed_since_last_gate_ms=149,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert violated.sat is False
    assert violated.recommended_action == ActionKind.EMERGENCY_HALT
    assert len(violated.unsat_core) >= 1


def test_diverter_jam_triggers_bypass_holding_loop() -> None:
    """Jammed diverter with healthy cell triggers BYPASS_HOLDING_LOOP."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    verdict = verifier.verify(
        reading=_make_reading(),
        tote=_make_tote(diverter_jammed=True),
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert verdict.sat is False
    assert verdict.recommended_action == ActionKind.BYPASS_HOLDING_LOOP
    assert len(verdict.unsat_core) >= 1


@pytest.mark.parametrize("controller_ts_ms", [10_501, 9_499])
def test_clock_skew_over_500ms_triggers_emergency_halt(
    controller_ts_ms: int,
) -> None:
    """Clock skew >500ms in either direction triggers EMERGENCY_HALT."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    ok = verifier.verify(
        reading=_make_reading(event_ts_ms=10_000),
        tote=_make_tote(),
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_500,
    )
    assert ok.sat is True
    assert ok.recommended_action == ActionKind.ROUTE_NORMAL

    skewed = verifier.verify(
        reading=_make_reading(event_ts_ms=10_000),
        tote=_make_tote(),
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=controller_ts_ms,
    )
    assert skewed.sat is False
    assert skewed.recommended_action == ActionKind.EMERGENCY_HALT
    assert len(skewed.unsat_core) >= 1


def test_named_unsat_core_and_determinism() -> None:
    """UNSAT cores contain deterministic, human-readable constraint names."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    reading = _make_reading(sensor_healthy=False)
    tote = _make_tote()
    first = verifier.verify(
        reading=reading,
        tote=tote,
        elapsed_since_last_gate_ms=100,
        heartbeat_age_ms=450,
        controller_ts_ms=10_900,
    )
    second = verifier.verify(
        reading=reading,
        tote=tote,
        elapsed_since_last_gate_ms=100,
        heartbeat_age_ms=450,
        controller_ts_ms=10_900,
    )

    assert first.sat is False
    assert first.recommended_action == ActionKind.EMERGENCY_HALT
    assert first.unsat_core == second.unsat_core
    assert first.violated_invariants == second.violated_invariants
    assert len(first.unsat_core) >= 1
    for label in first.unsat_core:
        assert isinstance(label, str)
        assert len(label.strip()) > 0
        assert not label.startswith("k!")


def test_multi_fault_action_precedence() -> None:
    """Precedence: HALT > QUARANTINE > BYPASS > ROUTE_NORMAL > HEARTBEAT."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())

    # EMERGENCY_HALT beats QUARANTINE_DIVERT and BYPASS_HOLDING_LOOP
    halt_vs_all = verifier.verify(
        reading=_make_reading(temperature_c=8.0, belt_speed_mps=2.5),
        tote=_make_tote(diverter_jammed=True),
        excursion_duration_s=180.0,
        elapsed_since_last_gate_ms=80,
        heartbeat_age_ms=50,
        controller_ts_ms=11_000,
    )
    assert halt_vs_all.sat is False
    assert halt_vs_all.recommended_action == ActionKind.EMERGENCY_HALT

    # QUARANTINE_DIVERT beats BYPASS_HOLDING_LOOP
    quarantine_vs_bypass = verifier.verify(
        reading=_make_reading(temperature_c=7.0, belt_speed_mps=1.0),
        tote=_make_tote(diverter_jammed=True),
        excursion_duration_s=130.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert quarantine_vs_bypass.sat is False
    assert (
        quarantine_vs_bypass.recommended_action
        == ActionKind.QUARANTINE_DIVERT
    )

    # BYPASS_HOLDING_LOOP beats ROUTE_NORMAL
    bypass_vs_normal = verifier.verify(
        reading=_make_reading(temperature_c=2.0, belt_speed_mps=1.0),
        tote=_make_tote(diverter_jammed=True),
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert bypass_vs_normal.sat is False
    assert (
        bypass_vs_normal.recommended_action == ActionKind.BYPASS_HOLDING_LOOP
    )

    # ROUTE_NORMAL beats HEARTBEAT_OK when an active tote is present
    normal_vs_hb = verifier.verify(
        reading=_make_reading(temperature_c=2.0, belt_speed_mps=1.0),
        tote=_make_tote(diverter_jammed=False),
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert normal_vs_hb.sat is True
    assert normal_vs_hb.recommended_action == ActionKind.ROUTE_NORMAL

    # HEARTBEAT_OK is the lowest-precedence nominal action (no active tote)
    hb_only = verifier.verify(
        reading=_make_reading(temperature_c=2.0, belt_speed_mps=1.0),
        tote=None,
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=10_000,
    )
    assert hb_only.sat is True
    assert hb_only.recommended_action == ActionKind.HEARTBEAT_OK
