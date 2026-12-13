"""Async gRPC CellControlService servicer and aiomqtt Mosquitto bridge."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any

import aiomqtt
import grpc
from google.protobuf.message import DecodeError

from telemetry_ops import codec
from telemetry_ops.actuator_fsm import ActuatorFsm, ActuatorFsmState
from telemetry_ops.bitemporal_graph import BitemporalGraphStore
from telemetry_ops.models import (
    ActuatorAck,
    CellTopology,
    TelemetryReading,
    ToteLifecycleEvent,
    ZoneKind,
    validate_traceparent,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2, cell_pb2_grpc
from telemetry_ops.verifier import CellInvariantVerifier


@dataclass
class _CellRuntimeState:
    """Mutable per-cell telemetry state tracked across a control stream."""

    latest_reading: TelemetryReading | None = None
    active_tote: ToteLifecycleEvent | None = None
    last_frame_ts_ms: int | None = None
    last_gate_ts_ms: int | None = None
    excursion_started_ms: dict[ZoneKind, int] = field(default_factory=dict)
    fsm: ActuatorFsm = field(default_factory=ActuatorFsm)


def _default_clock_ms() -> int:
    return int(time.time() * 1000)


def _apply_traceparent(
    cmd: cell_pb2.ActuatorCommand,
    traceparent: str,
) -> cell_pb2.ActuatorCommand:
    if traceparent.strip():
        cmd.traceparent = validate_traceparent(traceparent)
    return cmd


class CellControlServiceServicer(cell_pb2_grpc.CellControlServiceServicer):
    """Fail-closed async gRPC servicer for CellControlService."""

    def __init__(
        self,
        topology: CellTopology | None = None,
        verifier: CellInvariantVerifier | None = None,
        store: BitemporalGraphStore | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self._topology = topology or CellTopology()
        self._verifier = verifier or CellInvariantVerifier(self._topology)
        self._store = store or BitemporalGraphStore(
            ":memory:", topology=self._topology
        )
        self._clock_ms = clock_ms or _default_clock_ms
        self._states: dict[str, _CellRuntimeState] = {}
        self._cmd_seq = 0

    def _next_command_id(self, prefix: str = "cmd") -> str:
        self._cmd_seq += 1
        return f"{prefix}-{self._cmd_seq:06d}"

    def _state_for(self, cell_id: str) -> _CellRuntimeState:
        state = self._states.get(cell_id)
        if state is None:
            state = _CellRuntimeState(
                fsm=ActuatorFsm(
                    deadtime_ms=self._topology.interlock_deadtime_ms,
                    ack_timeout_ms=self._topology.heartbeat_timeout_ms,
                )
            )
            self._states[cell_id] = state
        return state

    def _halt_command(
        self,
        *,
        cell_id: str,
        tote_id: str,
        issued_ts_ms: int,
        reason: str,
        traceparent: str = "",
    ) -> cell_pb2.ActuatorCommand:
        cmd = cell_pb2.ActuatorCommand(
            command_id=self._next_command_id("cmd-halt"),
            cell_id=cell_id or self._topology.cell_id,
            tote_id=tote_id,
            target_gate_id=0,
            action=cell_pb2.ACTUATOR_ACTION_EMERGENCY_HALT,
            issued_ts_ms=max(0, issued_ts_ms),
            z3_verdict="UNSAT",
            unsat_core_summary=reason,
        )
        return _apply_traceparent(cmd, traceparent)

    def _update_excursion_s(
        self,
        state: _CellRuntimeState,
        reading: TelemetryReading,
    ) -> float:
        excursion_map = state.excursion_started_ms
        threshold = self._topology.zones.get(reading.zone)
        if threshold is None:
            return 0.0
        in_band = (
            threshold.min_temp_c <= reading.temperature_c <= threshold.max_temp_c
        )
        if in_band:
            excursion_map.pop(reading.zone, None)
            return 0.0
        started_ms = excursion_map.setdefault(reading.zone, reading.event_ts_ms)
        delta_ms = max(0, reading.event_ts_ms - started_ms)
        return delta_ms / 1000.0

    def _verify_and_build(
        self,
        cell_id: str,
        state: _CellRuntimeState,
        now_ms: int,
        *,
        traceparent: str = "",
    ) -> cell_pb2.ActuatorCommand:
        tote_id = (
            state.active_tote.tote_id if state.active_tote is not None else ""
        )
        if state.fsm.state == ActuatorFsmState.TIMEOUT_HALT:
            return self._halt_command(
                cell_id=cell_id,
                tote_id=tote_id,
                issued_ts_ms=now_ms,
                reason=state.fsm.halt_reason or "actuator_fsm_timeout_halt",
                traceparent=traceparent,
            )

        reading = state.latest_reading
        if reading is None:
            return self._halt_command(
                cell_id=cell_id,
                tote_id=tote_id,
                issued_ts_ms=now_ms,
                reason="missing_telemetry_frame",
                traceparent=traceparent,
            )

        excursion_s = self._update_excursion_s(state, reading)
        heartbeat_age_ms = (
            max(0, now_ms - state.last_frame_ts_ms)
            if state.last_frame_ts_ms is not None
            else 0
        )
        elapsed_gate_ms = (
            max(0, now_ms - state.last_gate_ts_ms)
            if state.last_gate_ts_ms is not None
            else self._topology.interlock_deadtime_ms
        )
        verdict = self._verifier.verify(
            reading=reading,
            tote=state.active_tote,
            excursion_duration_s=excursion_s,
            elapsed_since_last_gate_ms=elapsed_gate_ms,
            heartbeat_age_ms=heartbeat_age_ms,
            controller_ts_ms=now_ms,
        )
        cmd = self._verifier.build_command(
            verdict=verdict,
            tote=state.active_tote,
            command_id=self._next_command_id("cmd"),
            issued_ts_ms=max(0, now_ms),
            traceparent=traceparent,
        )
        if verdict.sat and cmd.target_gate_id > 0:
            fsm_res = state.fsm.dispatch_command(
                command_id=cmd.command_id,
                gate_id=int(cmd.target_gate_id),
                issued_ts_ms=int(cmd.issued_ts_ms),
            )
            if not fsm_res.accepted:
                return self._halt_command(
                    cell_id=cell_id,
                    tote_id=tote_id,
                    issued_ts_ms=now_ms,
                    reason=fsm_res.reason or "actuator_fsm_rejected_dispatch",
                    traceparent=traceparent,
                )
            state.last_gate_ts_ms = now_ms
        return cmd

    async def StreamCellControl(
        self,
        request_iterator: AsyncIterator[cell_pb2.CellTelemetryEnvelope],
        context: grpc.aio.ServicerContext[
            cell_pb2.CellTelemetryEnvelope,
            cell_pb2.ActuatorCommand,
        ],
    ) -> AsyncIterator[cell_pb2.ActuatorCommand]:
        """Process incoming telemetry envelopes and yield ActuatorCommands."""
        _ = context
        async for envelope in request_iterator:
            now_ms = self._clock_ms()
            raw_tp = (
                envelope.traceparent if envelope.HasField("traceparent") else ""
            )
            try:
                decoded = codec.decode_envelope(envelope)
            except ValueError as exc:
                safe_tp = ""
                if raw_tp.strip():
                    try:
                        safe_tp = validate_traceparent(raw_tp)
                    except ValueError:
                        safe_tp = ""
                yield self._halt_command(
                    cell_id=envelope.cell_id,
                    tote_id="",
                    issued_ts_ms=now_ms,
                    reason=f"malformed_envelope: {exc}",
                    traceparent=safe_tp,
                )
                continue

            state = self._state_for(decoded.cell_id)
            if decoded.kind == "frame":
                assert isinstance(decoded.payload, TelemetryReading)
                state.latest_reading = decoded.payload
                state.last_frame_ts_ms = now_ms
                yield self._verify_and_build(
                    decoded.cell_id,
                    state,
                    now_ms,
                    traceparent=decoded.traceparent,
                )
            elif decoded.kind == "tote_event":
                assert isinstance(decoded.payload, ToteLifecycleEvent)
                state.active_tote = decoded.payload
                yield self._verify_and_build(
                    decoded.cell_id,
                    state,
                    now_ms,
                    traceparent=decoded.traceparent,
                )
            elif decoded.kind == "patch_batch":
                assert isinstance(decoded.payload, codec.DecodedPatchBatch)
                batch_tp = decoded.payload.traceparent or decoded.traceparent
                try:
                    self._store.apply_batch(
                        batch_id=decoded.payload.batch_id,
                        ingest_ts_ms=decoded.payload.ingest_ts_ms,
                        patches=decoded.payload.patches,
                        traceparent=batch_tp,
                    )
                except Exception as exc:
                    yield self._halt_command(
                        cell_id=decoded.cell_id,
                        tote_id="",
                        issued_ts_ms=now_ms,
                        reason=f"patch_batch_error: {exc}",
                        traceparent=batch_tp,
                    )
                    continue
                cmd = cell_pb2.ActuatorCommand(
                    command_id=self._next_command_id("cmd-ack"),
                    cell_id=decoded.cell_id,
                    tote_id="",
                    target_gate_id=0,
                    action=cell_pb2.ACTUATOR_ACTION_HEARTBEAT_OK,
                    issued_ts_ms=max(0, now_ms),
                    z3_verdict="SAT",
                    unsat_core_summary="",
                )
                yield _apply_traceparent(cmd, batch_tp)
            elif decoded.kind == "actuator_ack":
                assert isinstance(decoded.payload, ActuatorAck)
                ack = decoded.payload
                ack_tp = ack.traceparent or decoded.traceparent
                res = state.fsm.receive_ack(ack)
                if res.accepted:
                    cmd = cell_pb2.ActuatorCommand(
                        command_id=self._next_command_id("cmd-ack"),
                        cell_id=decoded.cell_id,
                        tote_id="",
                        target_gate_id=0,
                        action=cell_pb2.ACTUATOR_ACTION_HEARTBEAT_OK,
                        issued_ts_ms=max(0, now_ms),
                        z3_verdict="SAT",
                        unsat_core_summary="",
                    )
                    yield _apply_traceparent(cmd, ack_tp)
                else:
                    yield self._halt_command(
                        cell_id=decoded.cell_id,
                        tote_id="",
                        issued_ts_ms=now_ms,
                        reason=res.reason or "actuator_ack_fault",
                        traceparent=ack_tp,
                    )


async def create_grpc_server(
    servicer: CellControlServiceServicer,
    listen_addr: str = "127.0.0.1:50051",
) -> tuple[grpc.aio.Server, int]:
    """Start an async gRPC server bound to listen_addr."""
    server = grpc.aio.server()
    add_servicer: Any = cell_pb2_grpc.add_CellControlServiceServicer_to_server
    add_servicer(servicer, server)
    bound_port = server.add_insecure_port(listen_addr)
    if bound_port == 0:
        raise RuntimeError(f"Failed to bind gRPC server on {listen_addr}")
    await server.start()
    return server, bound_port


class MqttGrpcBridge:
    """Lazy async bridge between Mosquitto MQTT and gRPC CellControlService."""

    def __init__(
        self,
        *,
        cell_id: str = "cell-munich-cold-01",
        mqtt_host: str = "127.0.0.1",
        mqtt_port: int = 18883,
        grpc_target: str = "127.0.0.1:50051",
    ) -> None:
        self._cell_id = cell_id
        self._mqtt_host = mqtt_host
        self._mqtt_port = mqtt_port
        self._grpc_target = grpc_target

    @property
    def subscribe_topic(self) -> str:
        """Return MQTT wildcard subscription topic for edge telemetry."""
        return f"telemetry/{self._cell_id}/+"

    @property
    def command_topic(self) -> str:
        """Return MQTT publication topic for verified ActuatorCommands."""
        return f"telemetry/{self._cell_id}/commands"

    def _decode_mqtt_payload(
        self,
        payload: Any,
    ) -> cell_pb2.CellTelemetryEnvelope:
        raw = bytes(payload) if isinstance(payload, (bytes, bytearray)) else b""
        envelope = cell_pb2.CellTelemetryEnvelope()
        try:
            envelope.ParseFromString(raw)
        except DecodeError:
            return cell_pb2.CellTelemetryEnvelope(cell_id=self._cell_id)
        if not envelope.cell_id:
            envelope.cell_id = self._cell_id
        return envelope

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        """Bridge MQTT telemetry frames to gRPC and publish commands."""
        queue: asyncio.Queue[cell_pb2.CellTelemetryEnvelope | None] = (
            asyncio.Queue()
        )

        async def _request_stream() -> AsyncIterator[
            cell_pb2.CellTelemetryEnvelope
        ]:
            while True:
                item = await queue.get()
                if item is None:
                    return
                yield item

        async with (
            aiomqtt.Client(
                hostname=self._mqtt_host,
                port=self._mqtt_port,
            ) as mqtt_client,
            grpc.aio.insecure_channel(self._grpc_target) as channel,
        ):
            stub_cls: Any = cell_pb2_grpc.CellControlServiceStub
            stub = stub_cls(channel)
            call = stub.StreamCellControl(_request_stream())

            async def _publish_commands() -> None:
                async for command in call:
                    await mqtt_client.publish(
                        self.command_topic,
                        command.SerializeToString(),
                    )

            pub_task = asyncio.create_task(_publish_commands())
            await mqtt_client.subscribe(self.subscribe_topic)
            try:
                async for message in mqtt_client.messages:
                    if stop_event is not None and stop_event.is_set():
                        break
                    if str(message.topic) == self.command_topic:
                        continue
                    envelope = self._decode_mqtt_payload(message.payload)
                    await queue.put(envelope)
            finally:
                await queue.put(None)
                await pub_task
