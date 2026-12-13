"""Strict Protobuf Edition 2023 <-> Pydantic v2 wire converters."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from telemetry_ops.models import (
    ActionKind,
    ActuatorAck,
    ActuatorAckStatus,
    BitemporalPatch,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
    validate_traceparent,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2

PatchOp = Literal["UPSERT", "CLOSE_INTERVAL"]
EnvelopeKind = Literal["frame", "tote_event", "patch_batch", "actuator_ack"]

_ZONE_TO_PROTO: dict[ZoneKind, cell_pb2.ColdZone] = {
    ZoneKind.CHILLED: cell_pb2.COLD_ZONE_CHILLED,
    ZoneKind.FROZEN: cell_pb2.COLD_ZONE_FROZEN,
}
_PROTO_TO_ZONE: dict[int, ZoneKind] = {
    int(v): k for k, v in _ZONE_TO_PROTO.items()
}

_STAGE_TO_PROTO: dict[StageKind, cell_pb2.ToteStage] = {
    StageKind.INDUCTED: cell_pb2.TOTE_STAGE_INDUCTED,
    StageKind.ZONE_TRANSIT: cell_pb2.TOTE_STAGE_ZONE_TRANSIT,
    StageKind.DIVERT_APPROACH: cell_pb2.TOTE_STAGE_DIVERT_APPROACH,
    StageKind.DIVERTED: cell_pb2.TOTE_STAGE_DIVERTED,
    StageKind.HOLDING_LOOP: cell_pb2.TOTE_STAGE_HOLDING_LOOP,
}
_PROTO_TO_STAGE: dict[int, StageKind] = {
    int(v): k for k, v in _STAGE_TO_PROTO.items()
}

_PATCH_OP_TO_PROTO: dict[PatchOp, cell_pb2.PatchOperation] = {
    "UPSERT": cell_pb2.PATCH_OPERATION_UPSERT,
    "CLOSE_INTERVAL": cell_pb2.PATCH_OPERATION_CLOSE_INTERVAL,
}
_PROTO_TO_PATCH_OP: dict[int, PatchOp] = {
    int(v): k for k, v in _PATCH_OP_TO_PROTO.items()
}

_ACTION_TO_PROTO: dict[ActionKind, cell_pb2.ActuatorAction] = {
    ActionKind.HEARTBEAT_OK: cell_pb2.ACTUATOR_ACTION_HEARTBEAT_OK,
    ActionKind.ROUTE_NORMAL: cell_pb2.ACTUATOR_ACTION_ROUTE_NORMAL,
    ActionKind.QUARANTINE_DIVERT: cell_pb2.ACTUATOR_ACTION_QUARANTINE_DIVERT,
    ActionKind.BYPASS_HOLDING_LOOP: (
        cell_pb2.ACTUATOR_ACTION_BYPASS_HOLDING_LOOP
    ),
    ActionKind.EMERGENCY_HALT: cell_pb2.ACTUATOR_ACTION_EMERGENCY_HALT,
}
_PROTO_TO_ACTION: dict[int, ActionKind] = {
    int(v): k for k, v in _ACTION_TO_PROTO.items()
}

_ACK_STATUS_TO_PROTO: dict[ActuatorAckStatus, cell_pb2.ActuatorAckStatus] = {
    ActuatorAckStatus.ACCEPTED: cell_pb2.ACTUATOR_ACK_STATUS_ACCEPTED,
    ActuatorAckStatus.REJECTED: cell_pb2.ACTUATOR_ACK_STATUS_REJECTED,
    ActuatorAckStatus.TIMEOUT: cell_pb2.ACTUATOR_ACK_STATUS_TIMEOUT,
    ActuatorAckStatus.RESET: cell_pb2.ACTUATOR_ACK_STATUS_RESET,
}
_PROTO_TO_ACK_STATUS: dict[int, ActuatorAckStatus] = {
    int(v): k for k, v in _ACK_STATUS_TO_PROTO.items()
}


@dataclass(frozen=True, slots=True)
class DecodedPatchBatch:
    """Validated bitemporal graph patch batch decoded from Protobuf."""

    batch_id: str
    ingest_ts_ms: int
    patches: tuple[BitemporalPatch, ...]
    traceparent: str = ""


@dataclass(frozen=True, slots=True)
class DecodedEnvelope:
    """Validated wrapper around a CellTelemetryEnvelope oneof branch."""

    cell_id: str
    kind: EnvelopeKind
    payload: (
        TelemetryReading | ToteLifecycleEvent | DecodedPatchBatch | ActuatorAck
    )
    traceparent: str = ""


def _require_non_negative_ts(name: str, value: int) -> int:
    if value < 0:
        raise ValueError(f"{name} must be non-negative, got {value}")
    return value


def _optional_traceparent(raw: str) -> str:
    clean = raw.strip()
    if not clean:
        return ""
    return validate_traceparent(clean)


def zone_to_proto(zone: ZoneKind) -> cell_pb2.ColdZone:
    """Convert domain ZoneKind to Protobuf ColdZone."""
    return _ZONE_TO_PROTO[zone]


def zone_from_proto(zone: int) -> ZoneKind:
    """Convert Protobuf ColdZone to domain ZoneKind, rejecting UNSPECIFIED."""
    resolved = _PROTO_TO_ZONE.get(int(zone))
    if resolved is None:
        raise ValueError(f"Unsupported or unspecified ColdZone: {zone}")
    return resolved


def stage_to_proto(stage: StageKind) -> cell_pb2.ToteStage:
    """Convert domain StageKind to Protobuf ToteStage."""
    return _STAGE_TO_PROTO[stage]


def stage_from_proto(stage: int) -> StageKind:
    """Convert Protobuf ToteStage to domain StageKind, rejecting UNSPECIFIED."""
    resolved = _PROTO_TO_STAGE.get(int(stage))
    if resolved is None:
        raise ValueError(f"Unsupported or unspecified ToteStage: {stage}")
    return resolved


def patch_op_to_proto(op: PatchOp) -> cell_pb2.PatchOperation:
    """Convert domain patch op literal to Protobuf PatchOperation."""
    return _PATCH_OP_TO_PROTO[op]


def patch_op_from_proto(op: int) -> PatchOp:
    """Convert Protobuf PatchOperation to domain op, rejecting UNSPECIFIED."""
    resolved = _PROTO_TO_PATCH_OP.get(int(op))
    if resolved is None:
        raise ValueError(f"Unsupported or unspecified PatchOperation: {op}")
    return resolved


def action_to_proto(action: ActionKind) -> cell_pb2.ActuatorAction:
    """Convert domain ActionKind to Protobuf ActuatorAction."""
    return _ACTION_TO_PROTO[action]


def action_from_proto(action: int) -> ActionKind:
    """Convert Protobuf ActuatorAction to ActionKind, rejecting UNSPECIFIED."""
    resolved = _PROTO_TO_ACTION.get(int(action))
    if resolved is None:
        raise ValueError(f"Unsupported or unspecified ActuatorAction: {action}")
    return resolved


def actuator_ack_status_to_proto(
    status: ActuatorAckStatus,
) -> cell_pb2.ActuatorAckStatus:
    """Convert domain ActuatorAckStatus to Protobuf ActuatorAckStatus."""
    return _ACK_STATUS_TO_PROTO[status]


def actuator_ack_status_from_proto(status: int) -> ActuatorAckStatus:
    """Convert Protobuf ActuatorAckStatus, rejecting UNSPECIFIED."""
    resolved = _PROTO_TO_ACK_STATUS.get(int(status))
    if resolved is None:
        raise ValueError(
            f"Unsupported or unspecified ActuatorAckStatus: {status}"
        )
    return resolved


def telemetry_frame_to_proto(
    reading: TelemetryReading,
) -> cell_pb2.TelemetryFrame:
    """Serialize TelemetryReading into Protobuf TelemetryFrame."""
    return cell_pb2.TelemetryFrame(
        sensor_id=reading.sensor_id,
        zone=zone_to_proto(reading.zone),
        seq_no=reading.seq_no,
        event_ts_ms=reading.event_ts_ms,
        temperature_c=reading.temperature_c,
        humidity_pct=reading.humidity_pct,
        belt_speed_mps=reading.belt_speed_mps,
        sensor_healthy=reading.sensor_healthy,
    )


def telemetry_frame_from_proto(
    frame: cell_pb2.TelemetryFrame,
) -> TelemetryReading:
    """Deserialize and validate Protobuf TelemetryFrame."""
    event_ts_ms = _require_non_negative_ts("event_ts_ms", frame.event_ts_ms)
    return TelemetryReading(
        sensor_id=frame.sensor_id,
        zone=zone_from_proto(frame.zone),
        seq_no=frame.seq_no,
        event_ts_ms=event_ts_ms,
        temperature_c=frame.temperature_c,
        humidity_pct=frame.humidity_pct,
        belt_speed_mps=frame.belt_speed_mps,
        sensor_healthy=frame.sensor_healthy,
    )


def tote_event_to_proto(event: ToteLifecycleEvent) -> cell_pb2.ToteEvent:
    """Serialize ToteLifecycleEvent into Protobuf ToteEvent."""
    return cell_pb2.ToteEvent(
        tote_id=event.tote_id,
        required_zone=zone_to_proto(event.required_zone),
        stage=stage_to_proto(event.stage),
        gate_id=event.gate_id,
        position_m=event.position_m,
        event_ts_ms=event.event_ts_ms,
        diverter_jammed=event.diverter_jammed,
    )


def tote_event_from_proto(event: cell_pb2.ToteEvent) -> ToteLifecycleEvent:
    """Deserialize and validate Protobuf ToteEvent."""
    event_ts_ms = _require_non_negative_ts("event_ts_ms", event.event_ts_ms)
    return ToteLifecycleEvent(
        tote_id=event.tote_id,
        required_zone=zone_from_proto(event.required_zone),
        stage=stage_from_proto(event.stage),
        gate_id=event.gate_id,
        position_m=event.position_m,
        event_ts_ms=event_ts_ms,
        diverter_jammed=event.diverter_jammed,
    )


def graph_edge_patch_to_proto(
    patch: BitemporalPatch,
) -> cell_pb2.GraphEdgePatch:
    """Serialize BitemporalPatch preserving Edition 2023 explicit presence."""
    proto_patch = cell_pb2.GraphEdgePatch(
        entity_id=patch.entity_id,
        attribute=patch.attribute,
        value_json=patch.value_json,
        valid_from_ms=patch.valid_from_ms,
        op=patch_op_to_proto(patch.op),
    )
    if patch.valid_to_ms is not None:
        proto_patch.valid_to_ms = patch.valid_to_ms
    return proto_patch


def graph_edge_patch_from_proto(
    patch: cell_pb2.GraphEdgePatch,
) -> BitemporalPatch:
    """Deserialize and validate Protobuf GraphEdgePatch."""
    valid_from_ms = _require_non_negative_ts(
        "valid_from_ms", patch.valid_from_ms
    )
    valid_to_ms: int | None = None
    if patch.HasField("valid_to_ms"):
        valid_to_ms = _require_non_negative_ts("valid_to_ms", patch.valid_to_ms)
    return BitemporalPatch(
        entity_id=patch.entity_id,
        attribute=patch.attribute,
        value_json=patch.value_json,
        valid_from_ms=valid_from_ms,
        valid_to_ms=valid_to_ms,
        op=patch_op_from_proto(patch.op),
    )


def graph_patch_batch_to_proto(
    batch: DecodedPatchBatch,
) -> cell_pb2.GraphPatchBatch:
    """Serialize DecodedPatchBatch into Protobuf GraphPatchBatch."""
    _require_non_negative_ts("ingest_ts_ms", batch.ingest_ts_ms)
    proto_batch = cell_pb2.GraphPatchBatch(
        batch_id=batch.batch_id,
        ingest_ts_ms=batch.ingest_ts_ms,
        patches=[graph_edge_patch_to_proto(p) for p in batch.patches],
    )
    if batch.traceparent:
        proto_batch.traceparent = validate_traceparent(batch.traceparent)
    return proto_batch


def graph_patch_batch_from_proto(
    batch: cell_pb2.GraphPatchBatch,
) -> DecodedPatchBatch:
    """Deserialize and validate Protobuf GraphPatchBatch."""
    if not batch.batch_id.strip():
        raise ValueError("batch_id must not be blank")
    ingest_ts_ms = _require_non_negative_ts("ingest_ts_ms", batch.ingest_ts_ms)
    patches = tuple(graph_edge_patch_from_proto(p) for p in batch.patches)
    traceparent = (
        _optional_traceparent(batch.traceparent)
        if batch.HasField("traceparent")
        else ""
    )
    return DecodedPatchBatch(
        batch_id=batch.batch_id,
        ingest_ts_ms=ingest_ts_ms,
        patches=patches,
        traceparent=traceparent,
    )


def actuator_ack_to_proto(ack: ActuatorAck) -> cell_pb2.ActuatorAck:
    """Serialize ActuatorAck into Protobuf ActuatorAck."""
    _require_non_negative_ts("ack_ts_ms", ack.ack_ts_ms)
    resolved_status = ack.status or (
        ActuatorAckStatus.ACCEPTED
        if ack.accepted
        else ActuatorAckStatus.REJECTED
    )
    proto_ack = cell_pb2.ActuatorAck(
        command_id=ack.command_id,
        cell_id=ack.cell_id,
        gate_id=ack.gate_id,
        accepted=ack.accepted,
        ack_ts_ms=ack.ack_ts_ms,
        reason=ack.reason,
        status=actuator_ack_status_to_proto(resolved_status),
    )
    if ack.traceparent:
        proto_ack.traceparent = validate_traceparent(ack.traceparent)
    return proto_ack


def actuator_ack_from_proto(ack: cell_pb2.ActuatorAck) -> ActuatorAck:
    """Deserialize and validate Protobuf ActuatorAck."""
    ack_ts_ms = _require_non_negative_ts("ack_ts_ms", ack.ack_ts_ms)
    traceparent = (
        _optional_traceparent(ack.traceparent)
        if ack.HasField("traceparent")
        else ""
    )
    status = (
        actuator_ack_status_from_proto(ack.status)
        if ack.HasField("status")
        else (
            ActuatorAckStatus.ACCEPTED
            if ack.accepted
            else ActuatorAckStatus.REJECTED
        )
    )
    return ActuatorAck(
        command_id=ack.command_id,
        cell_id=ack.cell_id,
        gate_id=ack.gate_id,
        accepted=ack.accepted,
        ack_ts_ms=ack_ts_ms,
        reason=ack.reason,
        traceparent=traceparent,
        status=status,
    )


def decode_envelope(
    envelope: cell_pb2.CellTelemetryEnvelope,
) -> DecodedEnvelope:
    """Decode CellTelemetryEnvelope, rejecting blank cell_id or empty oneof."""
    if not envelope.cell_id.strip():
        raise ValueError("Envelope cell_id must not be blank")
    branch = envelope.WhichOneof("payload")
    if branch is None:
        raise ValueError("Envelope payload oneof must be populated")
    traceparent = (
        _optional_traceparent(envelope.traceparent)
        if envelope.HasField("traceparent")
        else ""
    )
    if branch == "frame":
        return DecodedEnvelope(
            cell_id=envelope.cell_id,
            kind="frame",
            payload=telemetry_frame_from_proto(envelope.frame),
            traceparent=traceparent,
        )
    if branch == "tote_event":
        return DecodedEnvelope(
            cell_id=envelope.cell_id,
            kind="tote_event",
            payload=tote_event_from_proto(envelope.tote_event),
            traceparent=traceparent,
        )
    if branch == "patch_batch":
        return DecodedEnvelope(
            cell_id=envelope.cell_id,
            kind="patch_batch",
            payload=graph_patch_batch_from_proto(envelope.patch_batch),
            traceparent=traceparent,
        )
    if branch == "actuator_ack":
        return DecodedEnvelope(
            cell_id=envelope.cell_id,
            kind="actuator_ack",
            payload=actuator_ack_from_proto(envelope.actuator_ack),
            traceparent=traceparent,
        )
    raise ValueError(f"Unknown envelope payload branch: {branch}")
