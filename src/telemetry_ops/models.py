"""Pydantic v2 domain contracts for the Cold-Chain Sorter Cell."""

from __future__ import annotations

import json
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class ZoneKind(StrEnum):
    """Cold-chain thermal zone classification."""

    CHILLED = "CHILLED"
    FROZEN = "FROZEN"


class StageKind(StrEnum):
    """Tote progression stages across the induction and sorter cell."""

    INDUCTED = "INDUCTED"
    ZONE_TRANSIT = "ZONE_TRANSIT"
    DIVERT_APPROACH = "DIVERT_APPROACH"
    DIVERTED = "DIVERTED"
    HOLDING_LOOP = "HOLDING_LOOP"


class ActionKind(StrEnum):
    """Deterministic actuator commands emitted by the cell verifier."""

    HEARTBEAT_OK = "HEARTBEAT_OK"
    ROUTE_NORMAL = "ROUTE_NORMAL"
    QUARANTINE_DIVERT = "QUARANTINE_DIVERT"
    BYPASS_HOLDING_LOOP = "BYPASS_HOLDING_LOOP"
    EMERGENCY_HALT = "EMERGENCY_HALT"


_NOMINAL_ACTIONS = frozenset({ActionKind.ROUTE_NORMAL, ActionKind.HEARTBEAT_OK})


class ZoneThreshold(BaseModel):
    """Thermal envelope and excursion budget for a single cold zone."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    zone: ZoneKind
    min_temp_c: float = Field(allow_inf_nan=False)
    max_temp_c: float = Field(allow_inf_nan=False)
    max_excursion_s: float = Field(gt=0.0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _validate_bounds(self) -> ZoneThreshold:
        if self.min_temp_c >= self.max_temp_c:
            raise ValueError("min_temp_c must be < max_temp_c")
        return self


class DiverterGateSpec(BaseModel):
    """Physical specification for a pneumatic/motorized diverter gate."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    gate_id: int = Field(ge=1)
    distance_m: float = Field(gt=0.0, allow_inf_nan=False)
    zone: ZoneKind
    is_quarantine_gate: bool = False


class CellTopology(BaseModel):
    """Immutable physical and timing spec for a Cold-Chain Sorter Cell."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    cell_id: str = Field(default="cell-munich-cold-01", min_length=1)
    min_belt_speed_mps: float = Field(default=0.4, gt=0.0, allow_inf_nan=False)
    max_belt_speed_mps: float = Field(default=1.8, gt=0.0, allow_inf_nan=False)
    interlock_deadtime_ms: int = Field(default=150, ge=50)
    heartbeat_timeout_ms: int = Field(default=400, ge=100)
    max_clock_skew_ms: int = Field(default=500, ge=0)
    zones: dict[ZoneKind, ZoneThreshold] = Field(
        default_factory=lambda: {
            ZoneKind.CHILLED: ZoneThreshold(
                zone=ZoneKind.CHILLED,
                min_temp_c=0.0,
                max_temp_c=4.0,
                max_excursion_s=120.0,
            ),
            ZoneKind.FROZEN: ZoneThreshold(
                zone=ZoneKind.FROZEN,
                min_temp_c=-25.0,
                max_temp_c=-18.0,
                max_excursion_s=90.0,
            ),
        }
    )
    gates: list[DiverterGateSpec] = Field(
        default_factory=lambda: [
            DiverterGateSpec(gate_id=1, distance_m=2.0, zone=ZoneKind.CHILLED),
            DiverterGateSpec(gate_id=2, distance_m=4.5, zone=ZoneKind.FROZEN),
            DiverterGateSpec(
                gate_id=3,
                distance_m=7.0,
                zone=ZoneKind.CHILLED,
                is_quarantine_gate=True,
            ),
        ]
    )

    @model_validator(mode="after")
    def _validate_topology(self) -> CellTopology:
        if not self.cell_id.strip():
            raise ValueError("cell_id must not be blank")
        if self.min_belt_speed_mps >= self.max_belt_speed_mps:
            raise ValueError("min_belt_speed_mps must be < max_belt_speed_mps")
        for zone_key, threshold in self.zones.items():
            if threshold.zone != zone_key:
                raise ValueError("Zone key must match ZoneThreshold.zone")
        gate_ids = [g.gate_id for g in self.gates]
        if len(gate_ids) != len(set(gate_ids)):
            raise ValueError("gate_id values must be unique")
        for gate in self.gates:
            if gate.zone not in self.zones:
                raise ValueError(f"Gate zone {gate.zone} missing from zones")
        if not any(gate.is_quarantine_gate for gate in self.gates):
            raise ValueError("Topology must define at least one quarantine gate")
        return self

    def gate_by_id(self, gate_id: int) -> DiverterGateSpec:
        """Resolve a gate specification by integer ID."""
        for gate in self.gates:
            if gate.gate_id == gate_id:
                return gate
        raise KeyError(f"Unknown gate_id: {gate_id}")

    def quarantine_gate(self) -> DiverterGateSpec:
        """Return the designated quarantine diverter gate."""
        for gate in self.gates:
            if gate.is_quarantine_gate:
                return gate
        raise KeyError("No quarantine gate configured in topology")


class TelemetryReading(BaseModel):
    """Normalized edge sensor sample."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    sensor_id: str = Field(min_length=1)
    zone: ZoneKind
    seq_no: int = Field(ge=0)
    event_ts_ms: int = Field(ge=0)
    temperature_c: float = Field(allow_inf_nan=False)
    humidity_pct: float = Field(ge=0.0, le=100.0, allow_inf_nan=False)
    belt_speed_mps: float = Field(ge=0.0, allow_inf_nan=False)
    sensor_healthy: bool = True

    @model_validator(mode="after")
    def _validate_ids(self) -> TelemetryReading:
        if not self.sensor_id.strip():
            raise ValueError("sensor_id must not be blank")
        return self


class ToteLifecycleEvent(BaseModel):
    """Normalized tote tracking and diverter event."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    tote_id: str = Field(min_length=1)
    required_zone: ZoneKind
    stage: StageKind
    gate_id: int = Field(ge=0)
    position_m: float = Field(ge=0.0, allow_inf_nan=False)
    event_ts_ms: int = Field(ge=0)
    diverter_jammed: bool = False

    @model_validator(mode="after")
    def _validate_ids(self) -> ToteLifecycleEvent:
        if not self.tote_id.strip():
            raise ValueError("tote_id must not be blank")
        return self


class BitemporalPatch(BaseModel):
    """Single bitemporal graph state mutation."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    entity_id: str = Field(min_length=1)
    attribute: str = Field(min_length=1)
    value_json: str = Field(min_length=1)
    valid_from_ms: int = Field(ge=0)
    valid_to_ms: int | None = Field(default=None, ge=0)
    op: Literal["UPSERT", "CLOSE_INTERVAL"] = "UPSERT"

    @model_validator(mode="after")
    def _validate_interval(self) -> BitemporalPatch:
        if not self.entity_id.strip():
            raise ValueError("entity_id must not be blank")
        if not self.attribute.strip():
            raise ValueError("attribute must not be blank")
        try:
            json.loads(self.value_json)
        except json.JSONDecodeError as exc:
            raise ValueError("value_json must be valid JSON") from exc
        if self.op == "CLOSE_INTERVAL" and self.valid_to_ms is None:
            raise ValueError("CLOSE_INTERVAL requires valid_to_ms")
        if self.valid_to_ms is not None and self.valid_to_ms <= self.valid_from_ms:
            raise ValueError("valid_to_ms must exceed valid_from_ms")
        return self


class VerificationVerdict(BaseModel):
    """Result returned by the Z3 Cold-Chain Cell invariant verifier."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False)

    sat: bool
    recommended_action: ActionKind
    violated_invariants: list[str] = Field(default_factory=list)
    unsat_core: list[str] = Field(default_factory=list)
    solver_ms: float = Field(ge=0.0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _validate_consistency(self) -> VerificationVerdict:
        if self.sat:
            if self.recommended_action not in _NOMINAL_ACTIONS:
                raise ValueError("SAT verdict requires a nominal action")
            if self.violated_invariants or self.unsat_core:
                raise ValueError("SAT verdict cannot carry violations or core")
        else:
            if self.recommended_action in _NOMINAL_ACTIONS:
                raise ValueError("UNSAT verdict cannot emit a nominal action")
            if not self.violated_invariants or not self.unsat_core:
                raise ValueError("UNSAT verdict requires violations and core")
        return self
