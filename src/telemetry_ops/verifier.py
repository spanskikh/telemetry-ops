"""Z3 SMT safety invariant verifier for the Cold-Chain Sorter Cell."""

from __future__ import annotations

import math
import time
from collections.abc import Sequence
from fractions import Fraction
from typing import Any

import z3

from telemetry_ops.codec import action_to_proto
from telemetry_ops.models import (
    ActionKind,
    CellTopology,
    GateOccupancyInterval,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    VerificationVerdict,
    validate_traceparent,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2

_ACTION_PRIORITY: dict[ActionKind, int] = {
    ActionKind.EMERGENCY_HALT: 4,
    ActionKind.QUARANTINE_DIVERT: 3,
    ActionKind.BYPASS_HOLDING_LOOP: 2,
    ActionKind.ROUTE_NORMAL: 1,
    ActionKind.HEARTBEAT_OK: 0,
}

_TIMEOUT_LABEL = "solver_timeout_unknown"
_INV_GATE_OCCUPANCY = "inv_gate_occupancy_exclusivity"


def _real_val(value: float) -> Any:
    """Convert a finite Python float to an exact Z3 rational."""
    frac = Fraction(str(value))
    return z3.Q(frac.numerator, frac.denominator)


def _encode_gate_occupancy_qf_lia(
    solver: Any,
    occupancies: Sequence[GateOccupancyInterval],
    topology: CellTopology,
) -> Any:
    """Encode INV-05 half-open gate occupancy exclusivity in Z3 QF_LIA."""
    if not occupancies:
        return z3.BoolVal(True)

    valid_gate_ids = sorted(g.gate_id for g in topology.gates)
    gate_vars: list[Any] = []
    from_vars: list[Any] = []
    to_vars: list[Any] = []
    clauses: list[Any] = []

    for idx, interval in enumerate(occupancies):
        g_var = z3.Int(f"occ_gate_{idx}")
        vf_var = z3.Int(f"occ_from_{idx}")
        vt_var = z3.Int(f"occ_to_{idx}")
        solver.add(
            g_var == interval.gate_id,
            vf_var == interval.valid_from_ms,
            vt_var == interval.valid_to_ms,
        )
        gate_vars.append(g_var)
        from_vars.append(vf_var)
        to_vars.append(vt_var)

        membership = z3.Or(*[g_var == gid for gid in valid_gate_ids])
        clauses.append(membership)
        clauses.append(vf_var < vt_var)

    for i in range(len(occupancies)):
        for j in range(i + 1, len(occupancies)):
            if occupancies[i].tote_id == occupancies[j].tote_id:
                continue
            disjoint = z3.Or(
                to_vars[i] <= from_vars[j],
                to_vars[j] <= from_vars[i],
            )
            clauses.append(
                z3.Implies(gate_vars[i] == gate_vars[j], disjoint)
            )

    return z3.And(*clauses) if clauses else z3.BoolVal(True)


class CellInvariantVerifier:
    """Bounded Z3 SMT verifier with named cores and fail-closed precedence."""

    def __init__(
        self,
        topology: CellTopology | None = None,
        timeout_ms: int = 250,
    ) -> None:
        if timeout_ms <= 0:
            raise ValueError("timeout_ms must be positive")
        self._topology = topology or CellTopology()
        self._timeout_ms = timeout_ms

    @property
    def topology(self) -> CellTopology:
        """Return immutable cell topology configuration."""
        return self._topology

    @property
    def timeout_ms(self) -> int:
        """Return configured Z3 solver timeout in milliseconds."""
        return self._timeout_ms

    def verify_gate_occupancy(
        self,
        gate_occupancies: Sequence[GateOccupancyInterval],
    ) -> VerificationVerdict:
        """Verify INV-05 gate occupancy exclusivity in pure Z3 QF_LIA."""
        started = time.perf_counter()
        if not gate_occupancies:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return VerificationVerdict(
                sat=True,
                recommended_action=ActionKind.ROUTE_NORMAL,
                violated_invariants=[],
                unsat_core=[],
                solver_ms=elapsed_ms,
            )

        solver = z3.SolverFor("QF_LIA")
        solver.set("timeout", self._timeout_ms)
        solver.set("unsat_core", True)
        solver.set("core.minimize", True)

        occ_expr = _encode_gate_occupancy_qf_lia(
            solver, gate_occupancies, self._topology
        )
        solver.assert_and_track(occ_expr, _INV_GATE_OCCUPANCY)
        result = solver.check()
        elapsed_ms = (time.perf_counter() - started) * 1000.0

        if result == z3.sat:
            return VerificationVerdict(
                sat=True,
                recommended_action=ActionKind.ROUTE_NORMAL,
                violated_invariants=[],
                unsat_core=[],
                solver_ms=elapsed_ms,
            )
        if result == z3.unknown:
            return VerificationVerdict(
                sat=False,
                recommended_action=ActionKind.EMERGENCY_HALT,
                violated_invariants=[_TIMEOUT_LABEL],
                unsat_core=[_TIMEOUT_LABEL],
                solver_ms=elapsed_ms,
            )
        core = sorted(str(item) for item in solver.unsat_core()) or [
            _INV_GATE_OCCUPANCY
        ]
        return VerificationVerdict(
            sat=False,
            recommended_action=ActionKind.EMERGENCY_HALT,
            violated_invariants=list(core),
            unsat_core=core,
            solver_ms=elapsed_ms,
        )

    def verify(
        self,
        reading: TelemetryReading,
        tote: ToteLifecycleEvent | None = None,
        excursion_duration_s: float = 0.0,
        elapsed_since_last_gate_ms: int = 250,
        heartbeat_age_ms: int = 50,
        controller_ts_ms: int | None = None,
        gate_occupancies: Sequence[GateOccupancyInterval] | None = None,
    ) -> VerificationVerdict:
        """Verify cell telemetry and tote state against safety invariants."""
        if not math.isfinite(excursion_duration_s):
            raise ValueError("excursion_duration_s must be finite")

        started = time.perf_counter()
        ctrl_ts = (
            reading.event_ts_ms if controller_ts_ms is None else controller_ts_ms
        )

        solver = z3.Solver()
        solver.set("timeout", self._timeout_ms)
        solver.set("unsat_core", True)
        solver.set("core.minimize", True)

        temp_var = z3.Real("temp_c")
        belt_speed_var = z3.Real("belt_speed_mps")
        sensor_healthy_var = z3.Bool("sensor_healthy")
        excursion_var = z3.Real("excursion_duration_s")
        elapsed_gate_var = z3.Int("elapsed_since_last_gate_ms")
        heartbeat_var = z3.Int("heartbeat_age_ms")
        event_ts_var = z3.Int("event_ts_ms")
        ctrl_ts_var = z3.Int("controller_ts_ms")

        solver.add(
            temp_var == _real_val(reading.temperature_c),
            belt_speed_var == _real_val(reading.belt_speed_mps),
            sensor_healthy_var == z3.BoolVal(reading.sensor_healthy),
            excursion_var == _real_val(excursion_duration_s),
            elapsed_gate_var == elapsed_since_last_gate_ms,
            heartbeat_var == heartbeat_age_ms,
            event_ts_var == reading.event_ts_ms,
            ctrl_ts_var == ctrl_ts,
        )

        tote_pos_var = z3.Real("tote_position_m")
        diverter_jammed_var = z3.Bool("diverter_jammed")
        if tote is not None:
            solver.add(
                tote_pos_var == _real_val(tote.position_m),
                diverter_jammed_var == z3.BoolVal(tote.diverter_jammed),
            )

        topo = self._topology
        max_skew = topo.max_clock_skew_ms
        invariants: list[tuple[str, Any, ActionKind]] = [
            (
                "inv_sensor_healthy",
                sensor_healthy_var,
                ActionKind.EMERGENCY_HALT,
            ),
            (
                "inv_heartbeat_fresh",
                z3.And(
                    heartbeat_var >= 0,
                    heartbeat_var <= topo.heartbeat_timeout_ms,
                ),
                ActionKind.EMERGENCY_HALT,
            ),
            (
                "inv_clock_skew_bound",
                z3.And(
                    ctrl_ts_var - event_ts_var <= max_skew,
                    event_ts_var - ctrl_ts_var <= max_skew,
                ),
                ActionKind.EMERGENCY_HALT,
            ),
            (
                "inv_belt_speed_envelope",
                z3.And(
                    belt_speed_var >= _real_val(topo.min_belt_speed_mps),
                    belt_speed_var <= _real_val(topo.max_belt_speed_mps),
                ),
                ActionKind.EMERGENCY_HALT,
            ),
            (
                "inv_gate_interlock_deadtime",
                elapsed_gate_var >= topo.interlock_deadtime_ms,
                ActionKind.EMERGENCY_HALT,
            ),
        ]

        if gate_occupancies:
            occ_expr = _encode_gate_occupancy_qf_lia(
                solver, gate_occupancies, topo
            )
            invariants.append(
                (
                    _INV_GATE_OCCUPANCY,
                    occ_expr,
                    ActionKind.EMERGENCY_HALT,
                )
            )

        if (
            tote is not None
            and tote.stage == StageKind.DIVERT_APPROACH
            and tote.gate_id > 0
        ):
            try:
                gate = topo.gate_by_id(tote.gate_id)
                gate_expr: Any = tote_pos_var <= _real_val(gate.distance_m)
            except KeyError:
                gate_expr = z3.BoolVal(False)
            invariants.append(
                (
                    "inv_kinematic_gate_reachability",
                    gate_expr,
                    ActionKind.EMERGENCY_HALT,
                )
            )

        threshold = topo.zones.get(reading.zone)
        if threshold is None:
            thermal_expr: Any = z3.BoolVal(False)
            thermal_action = ActionKind.EMERGENCY_HALT
        else:
            in_band = z3.And(
                temp_var >= _real_val(threshold.min_temp_c),
                temp_var <= _real_val(threshold.max_temp_c),
            )
            within_budget = z3.And(
                excursion_var >= 0,
                excursion_var <= _real_val(threshold.max_excursion_s),
            )
            thermal_expr = z3.Or(in_band, within_budget)
            thermal_action = ActionKind.QUARANTINE_DIVERT

        invariants.append(
            ("inv_thermal_excursion_budget", thermal_expr, thermal_action)
        )

        if tote is not None:
            invariants.append(
                (
                    "inv_diverter_operational",
                    z3.Not(diverter_jammed_var),
                    ActionKind.BYPASS_HOLDING_LOOP,
                )
            )

        solver.push()
        for name, expr, _action in invariants:
            solver.assert_and_track(expr, name)
        overall = solver.check()

        if overall == z3.sat:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            nominal = (
                ActionKind.ROUTE_NORMAL
                if tote is not None
                else ActionKind.HEARTBEAT_OK
            )
            return VerificationVerdict(
                sat=True,
                recommended_action=nominal,
                violated_invariants=[],
                unsat_core=[],
                solver_ms=elapsed_ms,
            )

        if overall == z3.unknown:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return VerificationVerdict(
                sat=False,
                recommended_action=ActionKind.EMERGENCY_HALT,
                violated_invariants=[_TIMEOUT_LABEL],
                unsat_core=[_TIMEOUT_LABEL],
                solver_ms=elapsed_ms,
            )

        primary_core = sorted(str(item) for item in solver.unsat_core())
        solver.pop()

        violated: list[str] = []
        winning_action = ActionKind.HEARTBEAT_OK
        winning_core: list[str] = []

        for name, expr, severity in invariants:
            solver.push()
            solver.assert_and_track(expr, name)
            sub_res = solver.check()
            if sub_res == z3.unsat:
                violated.append(name)
                sub_core = sorted(str(item) for item in solver.unsat_core())
                if _ACTION_PRIORITY[severity] > _ACTION_PRIORITY[winning_action]:
                    winning_action = severity
                    winning_core = sub_core or [name]
            elif sub_res == z3.unknown:
                violated.append(_TIMEOUT_LABEL)
                if (
                    _ACTION_PRIORITY[ActionKind.EMERGENCY_HALT]
                    > _ACTION_PRIORITY[winning_action]
                ):
                    winning_action = ActionKind.EMERGENCY_HALT
                    winning_core = [_TIMEOUT_LABEL]
            solver.pop()

        if not violated:
            violated = primary_core or ["inv_joint_unsat"]
            winning_action = ActionKind.EMERGENCY_HALT
            winning_core = primary_core or ["inv_joint_unsat"]

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        return VerificationVerdict(
            sat=False,
            recommended_action=winning_action,
            violated_invariants=violated,
            unsat_core=winning_core or primary_core,
            solver_ms=elapsed_ms,
        )

    def build_command(
        self,
        verdict: VerificationVerdict,
        tote: ToteLifecycleEvent | None,
        command_id: str,
        issued_ts_ms: int,
        *,
        traceparent: str = "",
    ) -> cell_pb2.ActuatorCommand:
        """Build a Protobuf ActuatorCommand from a Z3 VerificationVerdict."""
        if issued_ts_ms < 0:
            raise ValueError("issued_ts_ms must be non-negative")
        if verdict.recommended_action == ActionKind.QUARANTINE_DIVERT:
            target_gate_id = self._topology.quarantine_gate().gate_id
        elif (
            verdict.recommended_action == ActionKind.ROUTE_NORMAL
            and tote is not None
        ):
            target_gate_id = tote.gate_id
        else:
            target_gate_id = 0

        cmd = cell_pb2.ActuatorCommand(
            command_id=command_id,
            cell_id=self._topology.cell_id,
            tote_id=tote.tote_id if tote is not None else "",
            target_gate_id=target_gate_id,
            action=action_to_proto(verdict.recommended_action),
            issued_ts_ms=issued_ts_ms,
            z3_verdict="SAT" if verdict.sat else "UNSAT",
            unsat_core_summary=", ".join(verdict.unsat_core),
        )
        if traceparent.strip():
            cmd.traceparent = validate_traceparent(traceparent)
        return cmd
