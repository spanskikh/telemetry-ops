"""Red-phase contract tests for Protobuf Edition 2023 and codec (AC-01)."""

from __future__ import annotations

import pytest

from telemetry_ops.models import (
    ActionKind,
    BitemporalPatch,
    StageKind,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2


def _build_nominal_frame() -> cell_pb2.TelemetryFrame:
    return cell_pb2.TelemetryFrame(
        sensor_id="sens-chilled-01",
        zone=cell_pb2.COLD_ZONE_CHILLED,
        seq_no=42,
        event_ts_ms=1_700_000_000_000,
        temperature_c=2.5,
        humidity_pct=65.0,
        belt_speed_mps=1.1,
        sensor_healthy=True,
    )


def _build_nominal_tote_event() -> cell_pb2.ToteEvent:
    return cell_pb2.ToteEvent(
        tote_id="tote-001",
        required_zone=cell_pb2.COLD_ZONE_CHILLED,
        stage=cell_pb2.TOTE_STAGE_DIVERT_APPROACH,
        gate_id=1,
        position_m=1.75,
        event_ts_ms=1_700_000_000_050,
        diverter_jammed=False,
    )


def _build_nominal_patch() -> cell_pb2.GraphEdgePatch:
    return cell_pb2.GraphEdgePatch(
        entity_id="tote-001",
        attribute="zone",
        value_json='"CHILLED"',
        valid_from_ms=1_000,
        valid_to_ms=2_000,
        op=cell_pb2.PATCH_OPERATION_UPSERT,
    )


def test_edition_2023_explicit_field_presence() -> None:
    """Edition 2023 tracks HasField for unset vs zero-valued scalar fields."""
    empty_frame = cell_pb2.TelemetryFrame()
    assert not empty_frame.HasField("temperature_c")
    assert not empty_frame.HasField("sensor_healthy")
    assert not empty_frame.HasField("seq_no")

    zero_frame = cell_pb2.TelemetryFrame(
        temperature_c=0.0,
        sensor_healthy=False,
        seq_no=0,
    )
    assert zero_frame.HasField("temperature_c")
    assert zero_frame.HasField("sensor_healthy")
    assert zero_frame.HasField("seq_no")

    parsed_zero = cell_pb2.TelemetryFrame.FromString(
        zero_frame.SerializeToString()
    )
    assert parsed_zero.HasField("temperature_c")
    assert parsed_zero.HasField("sensor_healthy")
    assert parsed_zero.HasField("seq_no")
    assert parsed_zero.temperature_c == 0.0
    assert parsed_zero.sensor_healthy is False

    open_patch = cell_pb2.GraphEdgePatch(
        entity_id="tote-001",
        attribute="stage",
        value_json='"INDUCTED"',
        valid_from_ms=1_000,
        op=cell_pb2.PATCH_OPERATION_UPSERT,
    )
    assert not open_patch.HasField("valid_to_ms")
    parsed_open = cell_pb2.GraphEdgePatch.FromString(
        open_patch.SerializeToString()
    )
    assert not parsed_open.HasField("valid_to_ms")

    closed_patch = cell_pb2.GraphEdgePatch(
        entity_id="tote-001",
        attribute="stage",
        value_json='"INDUCTED"',
        valid_from_ms=1_000,
        valid_to_ms=0,
        op=cell_pb2.PATCH_OPERATION_CLOSE_INTERVAL,
    )
    assert closed_patch.HasField("valid_to_ms")
    parsed_closed = cell_pb2.GraphEdgePatch.FromString(
        closed_patch.SerializeToString()
    )
    assert parsed_closed.HasField("valid_to_ms")
    assert parsed_closed.valid_to_ms == 0


def test_roundtrip_all_six_messages() -> None:
    """All six proto messages survive binary SerializeToString/FromString."""
    frame = _build_nominal_frame()
    tote_event = _build_nominal_tote_event()
    patch = _build_nominal_patch()
    batch = cell_pb2.GraphPatchBatch(
        batch_id="batch-001",
        ingest_ts_ms=1_700_000_000_100,
        patches=[patch],
    )
    envelope = cell_pb2.CellTelemetryEnvelope(
        cell_id="cell-munich-cold-01",
        frame=frame,
    )
    command = cell_pb2.ActuatorCommand(
        command_id="cmd-001",
        cell_id="cell-munich-cold-01",
        tote_id="tote-001",
        target_gate_id=1,
        action=cell_pb2.ACTUATOR_ACTION_ROUTE_NORMAL,
        issued_ts_ms=1_700_000_000_120,
        z3_verdict="SAT",
        unsat_core_summary="",
    )

    messages = (frame, tote_event, patch, batch, envelope, command)
    for msg in messages:
        raw = msg.SerializeToString()
        restored = type(msg).FromString(raw)
        assert restored == msg


def test_envelope_oneof_payload_exclusivity() -> None:
    """CellTelemetryEnvelope oneof payload allows at most one active branch."""
    env = cell_pb2.CellTelemetryEnvelope(cell_id="cell-munich-cold-01")
    assert env.WhichOneof("payload") is None

    env.frame.CopyFrom(_build_nominal_frame())
    assert env.WhichOneof("payload") == "frame"
    assert env.HasField("frame")
    assert not env.HasField("tote_event")
    assert not env.HasField("patch_batch")

    env.tote_event.CopyFrom(_build_nominal_tote_event())
    assert env.WhichOneof("payload") == "tote_event"
    assert not env.HasField("frame")
    assert env.HasField("tote_event")
    assert not env.HasField("patch_batch")

    env.patch_batch.CopyFrom(
        cell_pb2.GraphPatchBatch(
            batch_id="batch-002",
            ingest_ts_ms=1_700_000_000_200,
            patches=[_build_nominal_patch()],
        )
    )
    assert env.WhichOneof("payload") == "patch_batch"
    assert not env.HasField("frame")
    assert not env.HasField("tote_event")
    assert env.HasField("patch_batch")


def test_proto_and_domain_enum_bijection() -> None:
    """Proto non-unspecified enums align 1:1 with Pydantic domain StrEnums."""
    proto_zones = {
        name.removeprefix("COLD_ZONE_")
        for name in cell_pb2.ColdZone.DESCRIPTOR.values_by_name
        if not name.endswith("_UNSPECIFIED")
    }
    assert proto_zones == {z.value for z in ZoneKind}

    proto_stages = {
        name.removeprefix("TOTE_STAGE_")
        for name in cell_pb2.ToteStage.DESCRIPTOR.values_by_name
        if not name.endswith("_UNSPECIFIED")
    }
    assert proto_stages == {s.value for s in StageKind}

    proto_actions = {
        name.removeprefix("ACTUATOR_ACTION_")
        for name in cell_pb2.ActuatorAction.DESCRIPTOR.values_by_name
        if not name.endswith("_UNSPECIFIED")
    }
    assert proto_actions == {a.value for a in ActionKind}


def test_codec_roundtrip_domain_models() -> None:
    """telemetry_ops.codec converts domain models to and from proto cleanly."""
    from telemetry_ops import codec

    reading = TelemetryReading(
        sensor_id="sens-frozen-01",
        zone=ZoneKind.FROZEN,
        seq_no=7,
        event_ts_ms=1_700_000_001_000,
        temperature_c=-21.0,
        humidity_pct=55.0,
        belt_speed_mps=1.0,
        sensor_healthy=True,
    )
    frame_pb = codec.telemetry_frame_to_proto(reading)
    assert codec.telemetry_frame_from_proto(frame_pb) == reading

    tote = ToteLifecycleEvent(
        tote_id="tote-007",
        required_zone=ZoneKind.FROZEN,
        stage=StageKind.ZONE_TRANSIT,
        gate_id=2,
        position_m=3.2,
        event_ts_ms=1_700_000_001_010,
        diverter_jammed=False,
    )
    tote_pb = codec.tote_event_to_proto(tote)
    assert codec.tote_event_from_proto(tote_pb) == tote

    open_patch = BitemporalPatch(
        entity_id="tote-007",
        attribute="zone",
        value_json='"FROZEN"',
        valid_from_ms=1_000,
        valid_to_ms=None,
        op="UPSERT",
    )
    open_pb = codec.graph_edge_patch_to_proto(open_patch)
    assert not open_pb.HasField("valid_to_ms")
    assert codec.graph_edge_patch_from_proto(open_pb) == open_patch

    closed_patch = BitemporalPatch(
        entity_id="tote-007",
        attribute="zone",
        value_json='"FROZEN"',
        valid_from_ms=1_000,
        valid_to_ms=2_500,
        op="CLOSE_INTERVAL",
    )
    closed_pb = codec.graph_edge_patch_to_proto(closed_patch)
    assert closed_pb.HasField("valid_to_ms")
    assert codec.graph_edge_patch_from_proto(closed_pb) == closed_patch

    action_pb = codec.action_to_proto(ActionKind.QUARANTINE_DIVERT)
    assert action_pb == cell_pb2.ACTUATOR_ACTION_QUARANTINE_DIVERT
    assert codec.action_from_proto(action_pb) == ActionKind.QUARANTINE_DIVERT


def test_codec_rejects_unspecified_cold_zone() -> None:
    """Codec rejects COLD_ZONE_UNSPECIFIED in TelemetryFrame and ToteEvent."""
    from telemetry_ops import codec

    bad_frame = _build_nominal_frame()
    bad_frame.zone = cell_pb2.COLD_ZONE_UNSPECIFIED
    with pytest.raises(ValueError):
        codec.telemetry_frame_from_proto(bad_frame)

    bad_tote = _build_nominal_tote_event()
    bad_tote.required_zone = cell_pb2.COLD_ZONE_UNSPECIFIED
    with pytest.raises(ValueError):
        codec.tote_event_from_proto(bad_tote)


def test_codec_rejects_unspecified_stage_patch_and_action() -> None:
    """Codec rejects *_UNSPECIFIED values across all remaining proto enums."""
    from telemetry_ops import codec

    bad_tote = _build_nominal_tote_event()
    bad_tote.stage = cell_pb2.TOTE_STAGE_UNSPECIFIED
    with pytest.raises(ValueError):
        codec.tote_event_from_proto(bad_tote)

    bad_patch = _build_nominal_patch()
    bad_patch.op = cell_pb2.PATCH_OPERATION_UNSPECIFIED
    with pytest.raises(ValueError):
        codec.graph_edge_patch_from_proto(bad_patch)

    with pytest.raises(ValueError):
        codec.action_from_proto(cell_pb2.ACTUATOR_ACTION_UNSPECIFIED)


def test_codec_rejects_empty_envelope_oneof() -> None:
    """Codec rejects CellTelemetryEnvelope when no oneof payload is set."""
    from telemetry_ops import codec

    empty_env = cell_pb2.CellTelemetryEnvelope(cell_id="cell-munich-cold-01")
    with pytest.raises(ValueError):
        codec.decode_envelope(empty_env)

    valid_env = cell_pb2.CellTelemetryEnvelope(
        cell_id="cell-munich-cold-01",
        frame=_build_nominal_frame(),
    )
    decoded = codec.decode_envelope(valid_env)
    assert decoded is not None


def test_codec_rejects_negative_timestamps() -> None:
    """Codec rejects negative int64 timestamps at the wire boundary."""
    from telemetry_ops import codec

    bad_frame = _build_nominal_frame()
    bad_frame.event_ts_ms = -1
    with pytest.raises(ValueError):
        codec.telemetry_frame_from_proto(bad_frame)

    bad_patch = _build_nominal_patch()
    bad_patch.valid_from_ms = -10
    with pytest.raises(ValueError):
        codec.graph_edge_patch_from_proto(bad_patch)
