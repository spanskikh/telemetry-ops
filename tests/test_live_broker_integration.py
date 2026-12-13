"""Live integration tests against local Mosquitto (127.0.0.1:18883) and gRPC."""

from __future__ import annotations

import asyncio
import contextlib
import time

import aiomqtt
import pytest

from telemetry_ops.bitemporal_graph import BitemporalGraphStore
from telemetry_ops.models import CellTopology
from telemetry_ops.proto.telemetry.v1 import cell_pb2
from telemetry_ops.transport import (
    CellControlServiceServicer,
    MqttGrpcBridge,
    create_grpc_server,
)
from telemetry_ops.verifier import CellInvariantVerifier


async def _wait_for_command(
    client: aiomqtt.Client,
    expected_tote_id: str,
    timeout_s: float = 5.0,
) -> cell_pb2.ActuatorCommand:
    """Read MQTT command messages until expected_tote_id arrives."""

    async def _poll() -> cell_pb2.ActuatorCommand:
        async for msg in client.messages:
            raw = bytes(msg.payload) if isinstance(msg.payload, bytes) else b""
            cmd = cell_pb2.ActuatorCommand()
            cmd.ParseFromString(raw)
            if cmd.tote_id == expected_tote_id:
                return cmd
        raise AssertionError("MQTT stream closed before receiving command")

    return await asyncio.wait_for(_poll(), timeout=timeout_s)


@pytest.mark.integration
async def test_live_mqtt_grpc_nominal_and_quarantine_roundtrip() -> None:
    """Verify end-to-end MQTT -> gRPC -> Z3 -> MQTT command roundtrip."""
    cell_id = "cell-munich-cold-01"
    topo = CellTopology(cell_id=cell_id)
    servicer = CellControlServiceServicer(
        topology=topo,
        verifier=CellInvariantVerifier(topology=topo),
        store=BitemporalGraphStore(":memory:"),
    )
    server, port = await create_grpc_server(servicer, listen_addr="127.0.0.1:0")
    bridge = MqttGrpcBridge(
        cell_id=cell_id,
        mqtt_host="127.0.0.1",
        mqtt_port=18883,
        grpc_target=f"127.0.0.1:{port}",
    )
    bridge_task = asyncio.create_task(bridge.run())

    try:
        async with aiomqtt.Client(hostname="127.0.0.1", port=18883) as probe:
            await probe.subscribe(bridge.command_topic)
            await asyncio.sleep(0.25)

            # 1. Nominal chilled frame + tote diversion -> ROUTE_NORMAL
            t0_ms = int(time.time() * 1000)
            ok_frame = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                frame=cell_pb2.TelemetryFrame(
                    sensor_id="sens-chilled-live",
                    zone=cell_pb2.COLD_ZONE_CHILLED,
                    seq_no=1,
                    event_ts_ms=t0_ms,
                    temperature_c=2.2,
                    humidity_pct=64.0,
                    belt_speed_mps=1.0,
                    sensor_healthy=True,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/frames",
                ok_frame.SerializeToString(),
            )
            ok_tote = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                tote_event=cell_pb2.ToteEvent(
                    tote_id="tote-live-ok",
                    required_zone=cell_pb2.COLD_ZONE_CHILLED,
                    stage=cell_pb2.TOTE_STAGE_DIVERT_APPROACH,
                    gate_id=1,
                    position_m=1.9,
                    event_ts_ms=int(time.time() * 1000),
                    diverter_jammed=False,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/totes",
                ok_tote.SerializeToString(),
            )
            cmd_ok = await _wait_for_command(probe, "tote-live-ok")
            assert cmd_ok.action == cell_pb2.ACTUATOR_ACTION_ROUTE_NORMAL
            assert cmd_ok.z3_verdict == "SAT"

            # 2. Thermal excursion at 8.5C -> UNSAT fail-closed command
            hot_frame = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                frame=cell_pb2.TelemetryFrame(
                    sensor_id="sens-chilled-live",
                    zone=cell_pb2.COLD_ZONE_CHILLED,
                    seq_no=2,
                    event_ts_ms=int(time.time() * 1000),
                    temperature_c=8.5,
                    humidity_pct=72.0,
                    belt_speed_mps=1.0,
                    sensor_healthy=True,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/frames",
                hot_frame.SerializeToString(),
            )
            hot_tote = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                tote_event=cell_pb2.ToteEvent(
                    tote_id="tote-live-hot",
                    required_zone=cell_pb2.COLD_ZONE_CHILLED,
                    stage=cell_pb2.TOTE_STAGE_DIVERT_APPROACH,
                    gate_id=1,
                    position_m=1.9,
                    event_ts_ms=int(time.time() * 1000),
                    diverter_jammed=False,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/totes",
                hot_tote.SerializeToString(),
            )
            cmd_hot = await _wait_for_command(probe, "tote-live-hot")
            assert cmd_hot.action in {
                cell_pb2.ACTUATOR_ACTION_QUARANTINE_DIVERT,
                cell_pb2.ACTUATOR_ACTION_EMERGENCY_HALT,
            }
            assert cmd_hot.z3_verdict == "UNSAT"
    finally:
        bridge_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await bridge_task
        await server.stop(grace=0.5)


async def _wait_for_action(
    client: aiomqtt.Client,
    expected_actions: set[int],
    timeout_s: float = 5.0,
) -> cell_pb2.ActuatorCommand:
    """Read MQTT command messages until one of expected_actions arrives."""

    async def _poll() -> cell_pb2.ActuatorCommand:
        async for msg in client.messages:
            raw = bytes(msg.payload) if isinstance(msg.payload, bytes) else b""
            cmd = cell_pb2.ActuatorCommand()
            cmd.ParseFromString(raw)
            if int(cmd.action) in expected_actions:
                return cmd
        raise AssertionError("MQTT stream closed before expected action")

    return await asyncio.wait_for(_poll(), timeout=timeout_s)


@pytest.mark.integration
async def test_live_mqtt_grpc_actuator_ack_roundtrip() -> None:
    """Verify ActuatorAck round-trip over live Mosquitto 2.0 -> gRPC -> Z3."""
    cell_id = "cell-munich-cold-01"
    traceparent = (
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    )
    topo = CellTopology(cell_id=cell_id)
    servicer = CellControlServiceServicer(
        topology=topo,
        verifier=CellInvariantVerifier(topology=topo),
        store=BitemporalGraphStore(":memory:"),
    )
    server, port = await create_grpc_server(servicer, listen_addr="127.0.0.1:0")
    bridge = MqttGrpcBridge(
        cell_id=cell_id,
        mqtt_host="127.0.0.1",
        mqtt_port=18883,
        grpc_target=f"127.0.0.1:{port}",
    )
    bridge_task = asyncio.create_task(bridge.run())

    try:
        async with aiomqtt.Client(hostname="127.0.0.1", port=18883) as probe:
            await probe.subscribe(bridge.command_topic)
            await asyncio.sleep(0.25)

            t0_ms = int(time.time() * 1000)
            frame_env = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                traceparent=traceparent,
                frame=cell_pb2.TelemetryFrame(
                    sensor_id="sens-chilled-ack",
                    zone=cell_pb2.COLD_ZONE_CHILLED,
                    seq_no=1,
                    event_ts_ms=t0_ms,
                    temperature_c=2.0,
                    humidity_pct=60.0,
                    belt_speed_mps=1.0,
                    sensor_healthy=True,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/frames",
                frame_env.SerializeToString(),
            )
            tote_env = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                traceparent=traceparent,
                tote_event=cell_pb2.ToteEvent(
                    tote_id="tote-live-ack",
                    required_zone=cell_pb2.COLD_ZONE_CHILLED,
                    stage=cell_pb2.TOTE_STAGE_DIVERT_APPROACH,
                    gate_id=1,
                    position_m=1.5,
                    event_ts_ms=int(time.time() * 1000),
                    diverter_jammed=False,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/totes",
                tote_env.SerializeToString(),
            )
            cmd_route = await _wait_for_command(probe, "tote-live-ack")
            assert cmd_route.action == cell_pb2.ACTUATOR_ACTION_ROUTE_NORMAL
            assert cmd_route.z3_verdict == "SAT"
            assert cmd_route.traceparent == traceparent

            # Publish nominal ActuatorAck matching command_id
            ack_env = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                traceparent=traceparent,
                actuator_ack=cell_pb2.ActuatorAck(
                    command_id=cmd_route.command_id,
                    cell_id=cell_id,
                    gate_id=cmd_route.target_gate_id,
                    accepted=True,
                    ack_ts_ms=cmd_route.issued_ts_ms + 50,
                    reason="",
                    traceparent=traceparent,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/acks",
                ack_env.SerializeToString(),
            )
            cmd_ack = await _wait_for_action(
                probe,
                {int(cell_pb2.ACTUATOR_ACTION_HEARTBEAT_OK)},
            )
            assert cmd_ack.z3_verdict == "SAT"
            assert cmd_ack.traceparent == traceparent

            # Publish mismatched/NACK ActuatorAck -> latched EMERGENCY_HALT
            bad_ack_env = cell_pb2.CellTelemetryEnvelope(
                cell_id=cell_id,
                traceparent=traceparent,
                actuator_ack=cell_pb2.ActuatorAck(
                    command_id="cmd-forged-mismatch",
                    cell_id=cell_id,
                    gate_id=1,
                    accepted=False,
                    ack_ts_ms=cmd_route.issued_ts_ms + 600,
                    reason="nack_fault",
                    traceparent=traceparent,
                ),
            )
            await probe.publish(
                f"telemetry/{cell_id}/acks",
                bad_ack_env.SerializeToString(),
            )
            cmd_halt = await _wait_for_action(
                probe,
                {int(cell_pb2.ACTUATOR_ACTION_EMERGENCY_HALT)},
            )
            assert cmd_halt.z3_verdict == "UNSAT"
            assert cmd_halt.traceparent == traceparent
    finally:
        bridge_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await bridge_task
        await server.stop(grace=0.5)
