from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional

DESCRIPTOR: _descriptor.FileDescriptor

class FinStreamTick(_message.Message):
    __slots__ = ("symbol", "seq_no", "event_ts_ms", "bid_ticks", "ask_ticks", "bid_qty", "ask_qty", "tick_size_minor")
    SYMBOL_FIELD_NUMBER: _ClassVar[int]
    SEQ_NO_FIELD_NUMBER: _ClassVar[int]
    EVENT_TS_MS_FIELD_NUMBER: _ClassVar[int]
    BID_TICKS_FIELD_NUMBER: _ClassVar[int]
    ASK_TICKS_FIELD_NUMBER: _ClassVar[int]
    BID_QTY_FIELD_NUMBER: _ClassVar[int]
    ASK_QTY_FIELD_NUMBER: _ClassVar[int]
    TICK_SIZE_MINOR_FIELD_NUMBER: _ClassVar[int]
    symbol: str
    seq_no: int
    event_ts_ms: int
    bid_ticks: int
    ask_ticks: int
    bid_qty: int
    ask_qty: int
    tick_size_minor: int
    def __init__(self, symbol: _Optional[str] = ..., seq_no: _Optional[int] = ..., event_ts_ms: _Optional[int] = ..., bid_ticks: _Optional[int] = ..., ask_ticks: _Optional[int] = ..., bid_qty: _Optional[int] = ..., ask_qty: _Optional[int] = ..., tick_size_minor: _Optional[int] = ...) -> None: ...
