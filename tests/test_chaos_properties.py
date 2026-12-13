"""Red-phase Hypothesis chaos and determinism property tests (AC-06)."""

from __future__ import annotations

import json
import random
from collections.abc import Sequence

from hypothesis import given, settings
from hypothesis import strategies as st

from telemetry_ops.models import (
    ActionKind,
    CellTopology,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
)


def _canonical_trace(steps: Sequence[object]) -> str:
    """Serialize deterministic run fields, excluding wall-clock solver_ms."""
    records = []
    for step in steps:
        records.append(
            {
                "step_index": step.step_index,  # type: ignore[attr-defined]
                "injected_fault": str(
                    step.injected_fault  # type: ignore[attr-defined]
                ),
                "reading": step.reading.model_dump(  # type: ignore[attr-defined]
                    mode="json"
                ),
                "tote": step.tote.model_dump(  # type: ignore[attr-defined]
                    mode="json"
                ),
                "sat": step.verdict.sat,  # type: ignore[attr-defined]
                "action": str(
                    step.verdict.recommended_action  # type: ignore[attr-defined]
                ),
                "violated": list(
                    step.verdict.violated_invariants  # type: ignore[attr-defined]
                ),
                "unsat_core": list(
                    step.verdict.unsat_core  # type: ignore[attr-defined]
                ),
                "target_gate_id": (
                    step.target_gate_id  # type: ignore[attr-defined]
                ),
            }
        )
    return json.dumps(records, sort_keys=True, separators=(",", ":"))


@settings(derandomize=True, max_examples=25, deadline=None)
@given(
    seed=st.integers(min_value=0, max_value=100_000),
    steps=st.integers(min_value=5, max_value=20),
)
def test_seeded_chaos_runs_are_bit_identical(seed: int, steps: int) -> None:
    """Identical seeds produce bit-identical deterministic simulation runs."""
    from telemetry_ops.chaos import simulate_cell_run

    run_a = simulate_cell_run(seed=seed, steps=steps, fault_rate=0.5)
    run_b = simulate_cell_run(seed=seed, steps=steps, fault_rate=0.5)

    assert len(run_a) == steps
    assert len(run_b) == steps
    assert _canonical_trace(run_a) == _canonical_trace(run_b)


def test_fault_injector_is_isolated_from_global_rng() -> None:
    """FaultInjector uses isolated PRNG state unaffected by global random."""
    from telemetry_ops.chaos import FaultInjector, FaultMode

    modes = [
        FaultMode.THERMAL_EXCURSION,
        FaultMode.SENSOR_FAILURE,
        FaultMode.CLOCK_SKEW,
        FaultMode.BELT_OVERSPEED,
        FaultMode.INTERLOCK_VIOLATION,
        FaultMode.DIVERTER_JAM,
    ]
    inj_a = FaultInjector(seed=42, modes=modes, fault_rate=0.6)
    seq_a = [inj_a.next_fault() for _ in range(30)]

    # Perturb global random state heavily before constructing second injector
    random.seed(999_999)
    _ = [random.random() for _ in range(100)]

    inj_b = FaultInjector(seed=42, modes=modes, fault_rate=0.6)
    seq_b = [inj_b.next_fault() for _ in range(30)]

    assert seq_a == seq_b


@settings(derandomize=True, max_examples=30, deadline=None)
@given(
    seed=st.integers(min_value=0, max_value=100_000),
    steps=st.integers(min_value=5, max_value=20),
)
def test_fail_closed_safety_on_all_injected_faults(
    seed: int,
    steps: int,
) -> None:
    """No injected fault may ever emit ROUTE_NORMAL or HEARTBEAT_OK."""
    from telemetry_ops.chaos import FaultMode, simulate_cell_run

    hard_halt_faults = {
        FaultMode.SENSOR_FAILURE,
        FaultMode.CLOCK_SKEW,
        FaultMode.BELT_OVERSPEED,
        FaultMode.INTERLOCK_VIOLATION,
    }

    trace = simulate_cell_run(seed=seed, steps=steps, fault_rate=0.75)
    for step in trace:
        if step.injected_fault == FaultMode.NONE:
            assert step.verdict.sat is True
            assert step.verdict.recommended_action == ActionKind.ROUTE_NORMAL
            continue

        assert step.verdict.sat is False
        assert step.verdict.recommended_action not in {
            ActionKind.ROUTE_NORMAL,
            ActionKind.HEARTBEAT_OK,
        }
        assert len(step.verdict.unsat_core) >= 1

        if step.injected_fault in hard_halt_faults:
            assert (
                step.verdict.recommended_action == ActionKind.EMERGENCY_HALT
            )
        elif step.injected_fault == FaultMode.THERMAL_EXCURSION:
            assert step.verdict.recommended_action in {
                ActionKind.QUARANTINE_DIVERT,
                ActionKind.EMERGENCY_HALT,
            }
            if step.verdict.recommended_action == ActionKind.QUARANTINE_DIVERT:
                assert step.target_gate_id == 3
        elif step.injected_fault == FaultMode.DIVERTER_JAM:
            assert step.verdict.recommended_action in {
                ActionKind.BYPASS_HOLDING_LOOP,
                ActionKind.QUARANTINE_DIVERT,
                ActionKind.EMERGENCY_HALT,
            }


@settings(derandomize=True, max_examples=15, deadline=None)
@given(seed=st.integers(min_value=0, max_value=100_000))
def test_zero_fault_rate_stays_nominal(seed: int) -> None:
    """With fault_rate=0.0 every step is FaultMode.NONE and ROUTE_NORMAL."""
    from telemetry_ops.chaos import FaultMode, simulate_cell_run

    trace = simulate_cell_run(seed=seed, steps=10, fault_rate=0.0)
    assert len(trace) == 10
    for step in trace:
        assert step.injected_fault == FaultMode.NONE
        assert step.verdict.sat is True
        assert step.verdict.recommended_action == ActionKind.ROUTE_NORMAL


@settings(derandomize=True, max_examples=30, deadline=None)
@given(
    belt_speed=st.one_of(
        st.floats(min_value=0.0, max_value=0.39, allow_nan=False),
        st.floats(min_value=1.81, max_value=5.0, allow_nan=False),
    ),
    skew_ms=st.integers(min_value=501, max_value=5_000),
)
def test_verifier_fail_closed_under_extreme_kinematic_and_skew_faults(
    belt_speed: float,
    skew_ms: int,
) -> None:
    """Verifier always fails closed to EMERGENCY_HALT on hard breaches."""
    from telemetry_ops.verifier import CellInvariantVerifier

    verifier = CellInvariantVerifier(CellTopology())
    reading = TelemetryReading(
        sensor_id="sens-chaos-01",
        zone=ZoneKind.CHILLED,
        seq_no=1,
        event_ts_ms=20_000,
        temperature_c=2.0,
        humidity_pct=60.0,
        belt_speed_mps=belt_speed,
        sensor_healthy=True,
    )
    tote = ToteLifecycleEvent(
        tote_id="tote-chaos-01",
        required_zone=ZoneKind.CHILLED,
        stage=StageKind.DIVERT_APPROACH,
        gate_id=1,
        position_m=1.2,
        event_ts_ms=20_000,
        diverter_jammed=False,
    )
    verdict = verifier.verify(
        reading=reading,
        tote=tote,
        excursion_duration_s=0.0,
        elapsed_since_last_gate_ms=250,
        heartbeat_age_ms=50,
        controller_ts_ms=20_000 + skew_ms,
    )
    assert verdict.sat is False
    assert verdict.recommended_action == ActionKind.EMERGENCY_HALT
    assert len(verdict.unsat_core) >= 1
