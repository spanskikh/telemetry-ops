"""Deterministic chaos fault injection and cell simulation harness."""

from __future__ import annotations

import random
from collections.abc import Sequence
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from telemetry_ops.models import (
    CellTopology,
    DiverterGateSpec,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    VerificationVerdict,
    ZoneKind,
)
from telemetry_ops.verifier import CellInvariantVerifier


class FaultMode(StrEnum):
    """Injectable chaos fault modes for the Cold-Chain Sorter Cell."""

    NONE = "NONE"
    THERMAL_EXCURSION = "THERMAL_EXCURSION"
    SENSOR_FAILURE = "SENSOR_FAILURE"
    CLOCK_SKEW = "CLOCK_SKEW"
    BELT_OVERSPEED = "BELT_OVERSPEED"
    INTERLOCK_VIOLATION = "INTERLOCK_VIOLATION"
    DIVERTER_JAM = "DIVERTER_JAM"


_DEFAULT_FAULT_MODES: tuple[FaultMode, ...] = (
    FaultMode.THERMAL_EXCURSION,
    FaultMode.SENSOR_FAILURE,
    FaultMode.CLOCK_SKEW,
    FaultMode.BELT_OVERSPEED,
    FaultMode.INTERLOCK_VIOLATION,
    FaultMode.DIVERTER_JAM,
)

_BASE_TS_MS = 1_700_000_000_000


class FaultInjector:
    """Seeded fault injector isolated from Python's global random state."""

    def __init__(
        self,
        seed: int,
        modes: Sequence[FaultMode] | None = None,
        fault_rate: float = 0.5,
    ) -> None:
        if not 0.0 <= fault_rate <= 1.0:
            raise ValueError("fault_rate must lie within [0.0, 1.0]")
        self._rng = random.Random(seed)
        selected = _DEFAULT_FAULT_MODES if modes is None else tuple(modes)
        self._modes: tuple[FaultMode, ...] = tuple(
            mode for mode in selected if mode != FaultMode.NONE
        )
        self._fault_rate = fault_rate

    def next_fault(self) -> FaultMode:
        """Draw the next FaultMode from the isolated PRNG."""
        if self._fault_rate <= 0.0 or not self._modes:
            return FaultMode.NONE
        if self._rng.random() < self._fault_rate:
            return self._rng.choice(self._modes)
        return FaultMode.NONE


class ChaosStepResult(BaseModel):
    """Deterministic output record for a single simulated cell step."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    step_index: int
    injected_fault: FaultMode
    reading: TelemetryReading
    tote: ToteLifecycleEvent
    verdict: VerificationVerdict
    target_gate_id: int


def _nominal_gate_for_zone(
    topology: CellTopology,
    zone: ZoneKind,
) -> DiverterGateSpec:
    for gate in topology.gates:
        if gate.zone == zone and not gate.is_quarantine_gate:
            return gate
    for gate in topology.gates:
        if gate.zone == zone:
            return gate
    return topology.gates[0]


def simulate_cell_run(
    seed: int,
    steps: int = 10,
    fault_rate: float = 0.5,
    topology: CellTopology | None = None,
) -> list[ChaosStepResult]:
    """Run a deterministic seeded chaos simulation verified by Z3."""
    if steps < 0:
        raise ValueError("steps must be non-negative")
    if not 0.0 <= fault_rate <= 1.0:
        raise ValueError("fault_rate must lie within [0.0, 1.0]")

    topo = topology or CellTopology()
    verifier = CellInvariantVerifier(topo)
    rng = random.Random(seed)
    injector = FaultInjector(
        seed=seed ^ 0x5A5A_5A5A,
        modes=_DEFAULT_FAULT_MODES,
        fault_rate=fault_rate,
    )
    zones = tuple(topo.zones.keys())

    results: list[ChaosStepResult] = []
    for step_index in range(steps):
        fault = injector.next_fault()
        zone = rng.choice(zones)
        threshold = topo.zones[zone]
        gate = _nominal_gate_for_zone(topo, zone)

        event_ts_ms = _BASE_TS_MS + step_index * 1_000
        controller_ts_ms = event_ts_ms
        temp_margin = (threshold.max_temp_c - threshold.min_temp_c) * 0.2
        temperature_c = round(
            rng.uniform(
                threshold.min_temp_c + temp_margin,
                threshold.max_temp_c - temp_margin,
            ),
            2,
        )
        humidity_pct = round(rng.uniform(45.0, 75.0), 2)
        speed_margin = (topo.max_belt_speed_mps - topo.min_belt_speed_mps) * 0.1
        belt_speed_mps = round(
            rng.uniform(
                topo.min_belt_speed_mps + speed_margin,
                topo.max_belt_speed_mps - speed_margin,
            ),
            2,
        )
        position_m = round(
            rng.uniform(gate.distance_m * 0.2, gate.distance_m * 0.8),
            2,
        )
        sensor_healthy = True
        diverter_jammed = False
        excursion_duration_s = 0.0
        elapsed_since_last_gate_ms = topo.interlock_deadtime_ms + 100
        heartbeat_age_ms = min(50, topo.heartbeat_timeout_ms)

        if fault == FaultMode.THERMAL_EXCURSION:
            temperature_c = round(
                threshold.max_temp_c + rng.uniform(2.0, 8.0), 2
            )
            excursion_duration_s = round(
                threshold.max_excursion_s + rng.uniform(5.0, 60.0), 2
            )
        elif fault == FaultMode.SENSOR_FAILURE:
            sensor_healthy = False
        elif fault == FaultMode.CLOCK_SKEW:
            skew = topo.max_clock_skew_ms + rng.randint(50, 1_500)
            sign = rng.choice((-1, 1))
            controller_ts_ms = event_ts_ms + sign * skew
        elif fault == FaultMode.BELT_OVERSPEED:
            belt_speed_mps = round(
                topo.max_belt_speed_mps + rng.uniform(0.2, 1.5), 2
            )
        elif fault == FaultMode.INTERLOCK_VIOLATION:
            elapsed_since_last_gate_ms = rng.randint(
                0, topo.interlock_deadtime_ms - 1
            )
        elif fault == FaultMode.DIVERTER_JAM:
            diverter_jammed = True

        reading = TelemetryReading(
            sensor_id=f"sens-{zone.value.lower()}-01",
            zone=zone,
            seq_no=step_index + 1,
            event_ts_ms=event_ts_ms,
            temperature_c=temperature_c,
            humidity_pct=humidity_pct,
            belt_speed_mps=belt_speed_mps,
            sensor_healthy=sensor_healthy,
        )
        tote = ToteLifecycleEvent(
            tote_id=f"tote-{step_index + 1:04d}",
            required_zone=zone,
            stage=StageKind.DIVERT_APPROACH,
            gate_id=gate.gate_id,
            position_m=position_m,
            event_ts_ms=event_ts_ms,
            diverter_jammed=diverter_jammed,
        )
        verdict = verifier.verify(
            reading=reading,
            tote=tote,
            excursion_duration_s=excursion_duration_s,
            elapsed_since_last_gate_ms=elapsed_since_last_gate_ms,
            heartbeat_age_ms=heartbeat_age_ms,
            controller_ts_ms=controller_ts_ms,
        )
        cmd = verifier.build_command(
            verdict=verdict,
            tote=tote,
            command_id=f"cmd-sim-{step_index + 1:04d}",
            issued_ts_ms=event_ts_ms,
        )
        results.append(
            ChaosStepResult(
                step_index=step_index,
                injected_fault=fault,
                reading=reading,
                tote=tote,
                verdict=verdict,
                target_gate_id=cmd.target_gate_id,
            )
        )

    return results
