from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ColdZone(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COLD_ZONE_UNSPECIFIED: _ClassVar[ColdZone]
    COLD_ZONE_CHILLED: _ClassVar[ColdZone]
    COLD_ZONE_FROZEN: _ClassVar[ColdZone]

class ToteStage(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    TOTE_STAGE_UNSPECIFIED: _ClassVar[ToteStage]
    TOTE_STAGE_INDUCTED: _ClassVar[ToteStage]
    TOTE_STAGE_ZONE_TRANSIT: _ClassVar[ToteStage]
    TOTE_STAGE_DIVERT_APPROACH: _ClassVar[ToteStage]
    TOTE_STAGE_DIVERTED: _ClassVar[ToteStage]
    TOTE_STAGE_HOLDING_LOOP: _ClassVar[ToteStage]

class PatchOperation(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PATCH_OPERATION_UNSPECIFIED: _ClassVar[PatchOperation]
    PATCH_OPERATION_UPSERT: _ClassVar[PatchOperation]
    PATCH_OPERATION_CLOSE_INTERVAL: _ClassVar[PatchOperation]

class ActuatorAction(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ACTUATOR_ACTION_UNSPECIFIED: _ClassVar[ActuatorAction]
    ACTUATOR_ACTION_HEARTBEAT_OK: _ClassVar[ActuatorAction]
    ACTUATOR_ACTION_ROUTE_NORMAL: _ClassVar[ActuatorAction]
    ACTUATOR_ACTION_QUARANTINE_DIVERT: _ClassVar[ActuatorAction]
    ACTUATOR_ACTION_BYPASS_HOLDING_LOOP: _ClassVar[ActuatorAction]
    ACTUATOR_ACTION_EMERGENCY_HALT: _ClassVar[ActuatorAction]

class ActuatorAckStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ACTUATOR_ACK_STATUS_UNSPECIFIED: _ClassVar[ActuatorAckStatus]
    ACTUATOR_ACK_STATUS_ACCEPTED: _ClassVar[ActuatorAckStatus]
    ACTUATOR_ACK_STATUS_REJECTED: _ClassVar[ActuatorAckStatus]
    ACTUATOR_ACK_STATUS_TIMEOUT: _ClassVar[ActuatorAckStatus]
    ACTUATOR_ACK_STATUS_RESET: _ClassVar[ActuatorAckStatus]
COLD_ZONE_UNSPECIFIED: ColdZone
COLD_ZONE_CHILLED: ColdZone
COLD_ZONE_FROZEN: ColdZone
TOTE_STAGE_UNSPECIFIED: ToteStage
TOTE_STAGE_INDUCTED: ToteStage
TOTE_STAGE_ZONE_TRANSIT: ToteStage
TOTE_STAGE_DIVERT_APPROACH: ToteStage
TOTE_STAGE_DIVERTED: ToteStage
TOTE_STAGE_HOLDING_LOOP: ToteStage
PATCH_OPERATION_UNSPECIFIED: PatchOperation
PATCH_OPERATION_UPSERT: PatchOperation
PATCH_OPERATION_CLOSE_INTERVAL: PatchOperation
ACTUATOR_ACTION_UNSPECIFIED: ActuatorAction
ACTUATOR_ACTION_HEARTBEAT_OK: ActuatorAction
ACTUATOR_ACTION_ROUTE_NORMAL: ActuatorAction
ACTUATOR_ACTION_QUARANTINE_DIVERT: ActuatorAction
ACTUATOR_ACTION_BYPASS_HOLDING_LOOP: ActuatorAction
ACTUATOR_ACTION_EMERGENCY_HALT: ActuatorAction
ACTUATOR_ACK_STATUS_UNSPECIFIED: ActuatorAckStatus
ACTUATOR_ACK_STATUS_ACCEPTED: ActuatorAckStatus
ACTUATOR_ACK_STATUS_REJECTED: ActuatorAckStatus
ACTUATOR_ACK_STATUS_TIMEOUT: ActuatorAckStatus
ACTUATOR_ACK_STATUS_RESET: ActuatorAckStatus

class TelemetryFrame(_message.Message):
    __slots__ = ("sensor_id", "zone", "seq_no", "event_ts_ms", "temperature_c", "humidity_pct", "belt_speed_mps", "sensor_healthy")
    SENSOR_ID_FIELD_NUMBER: _ClassVar[int]
    ZONE_FIELD_NUMBER: _ClassVar[int]
    SEQ_NO_FIELD_NUMBER: _ClassVar[int]
    EVENT_TS_MS_FIELD_NUMBER: _ClassVar[int]
    TEMPERATURE_C_FIELD_NUMBER: _ClassVar[int]
    HUMIDITY_PCT_FIELD_NUMBER: _ClassVar[int]
    BELT_SPEED_MPS_FIELD_NUMBER: _ClassVar[int]
    SENSOR_HEALTHY_FIELD_NUMBER: _ClassVar[int]
    sensor_id: str
    zone: ColdZone
    seq_no: int
    event_ts_ms: int
    temperature_c: float
    humidity_pct: float
    belt_speed_mps: float
    sensor_healthy: bool
    def __init__(self, sensor_id: _Optional[str] = ..., zone: _Optional[_Union[ColdZone, str]] = ..., seq_no: _Optional[int] = ..., event_ts_ms: _Optional[int] = ..., temperature_c: _Optional[float] = ..., humidity_pct: _Optional[float] = ..., belt_speed_mps: _Optional[float] = ..., sensor_healthy: _Optional[bool] = ...) -> None: ...

class ToteEvent(_message.Message):
    __slots__ = ("tote_id", "required_zone", "stage", "gate_id", "position_m", "event_ts_ms", "diverter_jammed")
    TOTE_ID_FIELD_NUMBER: _ClassVar[int]
    REQUIRED_ZONE_FIELD_NUMBER: _ClassVar[int]
    STAGE_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_M_FIELD_NUMBER: _ClassVar[int]
    EVENT_TS_MS_FIELD_NUMBER: _ClassVar[int]
    DIVERTER_JAMMED_FIELD_NUMBER: _ClassVar[int]
    tote_id: str
    required_zone: ColdZone
    stage: ToteStage
    gate_id: int
    position_m: float
    event_ts_ms: int
    diverter_jammed: bool
    def __init__(self, tote_id: _Optional[str] = ..., required_zone: _Optional[_Union[ColdZone, str]] = ..., stage: _Optional[_Union[ToteStage, str]] = ..., gate_id: _Optional[int] = ..., position_m: _Optional[float] = ..., event_ts_ms: _Optional[int] = ..., diverter_jammed: _Optional[bool] = ...) -> None: ...

class GraphEdgePatch(_message.Message):
    __slots__ = ("entity_id", "attribute", "value_json", "valid_from_ms", "valid_to_ms", "op")
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    ATTRIBUTE_FIELD_NUMBER: _ClassVar[int]
    VALUE_JSON_FIELD_NUMBER: _ClassVar[int]
    VALID_FROM_MS_FIELD_NUMBER: _ClassVar[int]
    VALID_TO_MS_FIELD_NUMBER: _ClassVar[int]
    OP_FIELD_NUMBER: _ClassVar[int]
    entity_id: str
    attribute: str
    value_json: str
    valid_from_ms: int
    valid_to_ms: int
    op: PatchOperation
    def __init__(self, entity_id: _Optional[str] = ..., attribute: _Optional[str] = ..., value_json: _Optional[str] = ..., valid_from_ms: _Optional[int] = ..., valid_to_ms: _Optional[int] = ..., op: _Optional[_Union[PatchOperation, str]] = ...) -> None: ...

class GraphPatchBatch(_message.Message):
    __slots__ = ("batch_id", "ingest_ts_ms", "patches", "traceparent")
    BATCH_ID_FIELD_NUMBER: _ClassVar[int]
    INGEST_TS_MS_FIELD_NUMBER: _ClassVar[int]
    PATCHES_FIELD_NUMBER: _ClassVar[int]
    TRACEPARENT_FIELD_NUMBER: _ClassVar[int]
    batch_id: str
    ingest_ts_ms: int
    patches: _containers.RepeatedCompositeFieldContainer[GraphEdgePatch]
    traceparent: str
    def __init__(self, batch_id: _Optional[str] = ..., ingest_ts_ms: _Optional[int] = ..., patches: _Optional[_Iterable[_Union[GraphEdgePatch, _Mapping]]] = ..., traceparent: _Optional[str] = ...) -> None: ...

class ActuatorAck(_message.Message):
    __slots__ = ("command_id", "cell_id", "gate_id", "accepted", "ack_ts_ms", "reason", "traceparent", "status")
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    CELL_ID_FIELD_NUMBER: _ClassVar[int]
    GATE_ID_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    ACK_TS_MS_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    TRACEPARENT_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    command_id: str
    cell_id: str
    gate_id: int
    accepted: bool
    ack_ts_ms: int
    reason: str
    traceparent: str
    status: ActuatorAckStatus
    def __init__(self, command_id: _Optional[str] = ..., cell_id: _Optional[str] = ..., gate_id: _Optional[int] = ..., accepted: _Optional[bool] = ..., ack_ts_ms: _Optional[int] = ..., reason: _Optional[str] = ..., traceparent: _Optional[str] = ..., status: _Optional[_Union[ActuatorAckStatus, str]] = ...) -> None: ...

class CellTelemetryEnvelope(_message.Message):
    __slots__ = ("cell_id", "frame", "tote_event", "patch_batch", "actuator_ack", "traceparent")
    CELL_ID_FIELD_NUMBER: _ClassVar[int]
    FRAME_FIELD_NUMBER: _ClassVar[int]
    TOTE_EVENT_FIELD_NUMBER: _ClassVar[int]
    PATCH_BATCH_FIELD_NUMBER: _ClassVar[int]
    ACTUATOR_ACK_FIELD_NUMBER: _ClassVar[int]
    TRACEPARENT_FIELD_NUMBER: _ClassVar[int]
    cell_id: str
    frame: TelemetryFrame
    tote_event: ToteEvent
    patch_batch: GraphPatchBatch
    actuator_ack: ActuatorAck
    traceparent: str
    def __init__(self, cell_id: _Optional[str] = ..., frame: _Optional[_Union[TelemetryFrame, _Mapping]] = ..., tote_event: _Optional[_Union[ToteEvent, _Mapping]] = ..., patch_batch: _Optional[_Union[GraphPatchBatch, _Mapping]] = ..., actuator_ack: _Optional[_Union[ActuatorAck, _Mapping]] = ..., traceparent: _Optional[str] = ...) -> None: ...

class ActuatorCommand(_message.Message):
    __slots__ = ("command_id", "cell_id", "tote_id", "target_gate_id", "action", "issued_ts_ms", "z3_verdict", "unsat_core_summary", "traceparent")
    COMMAND_ID_FIELD_NUMBER: _ClassVar[int]
    CELL_ID_FIELD_NUMBER: _ClassVar[int]
    TOTE_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_GATE_ID_FIELD_NUMBER: _ClassVar[int]
    ACTION_FIELD_NUMBER: _ClassVar[int]
    ISSUED_TS_MS_FIELD_NUMBER: _ClassVar[int]
    Z3_VERDICT_FIELD_NUMBER: _ClassVar[int]
    UNSAT_CORE_SUMMARY_FIELD_NUMBER: _ClassVar[int]
    TRACEPARENT_FIELD_NUMBER: _ClassVar[int]
    command_id: str
    cell_id: str
    tote_id: str
    target_gate_id: int
    action: ActuatorAction
    issued_ts_ms: int
    z3_verdict: str
    unsat_core_summary: str
    traceparent: str
    def __init__(self, command_id: _Optional[str] = ..., cell_id: _Optional[str] = ..., tote_id: _Optional[str] = ..., target_gate_id: _Optional[int] = ..., action: _Optional[_Union[ActuatorAction, str]] = ..., issued_ts_ms: _Optional[int] = ..., z3_verdict: _Optional[str] = ..., unsat_core_summary: _Optional[str] = ..., traceparent: _Optional[str] = ...) -> None: ...
