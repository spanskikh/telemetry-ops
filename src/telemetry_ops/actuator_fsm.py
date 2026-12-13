"""Pure deterministic finite state machine for edge diverter actuators."""

from __future__ import annotations

from telemetry_ops.models import (
    ActionKind,
    ActuatorAck,
    ActuatorAckStatus,
    ActuatorFsmState,
    ActuatorTransitionResult,
)

__all__ = [
    "ActuatorFsm",
    "ActuatorFsmState",
    "ActuatorTransitionResult",
]


class ActuatorFsm:
    """Fail-closed actuator ACK and interlock deadtime state machine.

    Enforces:
    - Interlock deadtime >= deadtime_ms (default 150 ms) between commands.
    - Actuator ACK timeout <= ack_timeout_ms (default 400 ms).
    - Strict command_id matching and causal timestamp monotonicity.
    - Latched TIMEOUT_HALT on NACK, mismatch, timeout, or causal inversion.
    - Late-ACK rejection while latched in TIMEOUT_HALT.
    - Operator RESET allowed only after >= deadtime_ms in TIMEOUT_HALT.
    """

    def __init__(
        self,
        *,
        deadtime_ms: int = 150,
        ack_timeout_ms: int = 400,
    ) -> None:
        if deadtime_ms <= 0:
            raise ValueError("deadtime_ms must be positive")
        if ack_timeout_ms <= 0:
            raise ValueError("ack_timeout_ms must be positive")
        self._deadtime_ms = deadtime_ms
        self._ack_timeout_ms = ack_timeout_ms
        self._state: ActuatorFsmState = ActuatorFsmState.IDLE
        self._pending_command_id: str | None = None
        self._pending_gate_id: int = 0
        self._issued_ts_ms: int | None = None
        self._last_ack_ts_ms: int | None = None
        self._halt_ts_ms: int | None = None
        self._halt_reason: str = ""

    @property
    def state(self) -> ActuatorFsmState:
        """Return current FSM state."""
        return self._state

    @property
    def deadtime_ms(self) -> int:
        """Return configured interlock deadtime in milliseconds."""
        return self._deadtime_ms

    @property
    def ack_timeout_ms(self) -> int:
        """Return configured ACK timeout in milliseconds."""
        return self._ack_timeout_ms

    @property
    def pending_command_id(self) -> str | None:
        """Return currently pending command_id, if any."""
        return self._pending_command_id

    @property
    def halt_reason(self) -> str:
        """Return latched fault reason when in TIMEOUT_HALT."""
        return self._halt_reason

    def _latch_halt(
        self,
        *,
        ts_ms: int,
        reason: str,
        command_id: str = "",
        gate_id: int = 0,
    ) -> ActuatorTransitionResult:
        prev = self._state
        self._state = ActuatorFsmState.TIMEOUT_HALT
        self._pending_command_id = None
        self._pending_gate_id = 0
        self._issued_ts_ms = None
        if self._halt_ts_ms is None:
            self._halt_ts_ms = ts_ms
        if not self._halt_reason:
            self._halt_reason = reason
        return ActuatorTransitionResult(
            state=ActuatorFsmState.TIMEOUT_HALT,
            previous_state=prev,
            recommended_action=ActionKind.EMERGENCY_HALT,
            accepted=False,
            command_id=command_id,
            gate_id=max(0, gate_id),
            reason=reason,
        )

    def dispatch_command(
        self,
        command_id: str,
        gate_id: int,
        issued_ts_ms: int,
    ) -> ActuatorTransitionResult:
        """Dispatch a new actuator command from IDLE or cooled-down ACKED."""
        if not command_id.strip():
            raise ValueError("command_id must not be blank")
        if gate_id < 0:
            raise ValueError("gate_id must be non-negative")
        if issued_ts_ms < 0:
            raise ValueError("issued_ts_ms must be non-negative")

        if self._state == ActuatorFsmState.TIMEOUT_HALT:
            return self._latch_halt(
                ts_ms=issued_ts_ms,
                reason="latched_timeout_halt",
                command_id=command_id,
                gate_id=gate_id,
            )

        if self._state == ActuatorFsmState.PENDING:
            return self._latch_halt(
                ts_ms=issued_ts_ms,
                reason="command_already_pending",
                command_id=command_id,
                gate_id=gate_id,
            )

        if self._last_ack_ts_ms is not None:
            if issued_ts_ms < self._last_ack_ts_ms:
                return self._latch_halt(
                    ts_ms=issued_ts_ms,
                    reason="causal_inversion_dispatch",
                    command_id=command_id,
                    gate_id=gate_id,
                )
            if issued_ts_ms - self._last_ack_ts_ms < self._deadtime_ms:
                return self._latch_halt(
                    ts_ms=issued_ts_ms,
                    reason="interlock_deadtime_breach",
                    command_id=command_id,
                    gate_id=gate_id,
                )

        prev = self._state
        self._state = ActuatorFsmState.PENDING
        self._pending_command_id = command_id
        self._pending_gate_id = gate_id
        self._issued_ts_ms = issued_ts_ms
        return ActuatorTransitionResult(
            state=ActuatorFsmState.PENDING,
            previous_state=prev,
            recommended_action=ActionKind.ROUTE_NORMAL,
            accepted=True,
            command_id=command_id,
            gate_id=gate_id,
            reason="",
        )

    def receive_ack(self, ack: ActuatorAck) -> ActuatorTransitionResult:
        """Process an incoming ActuatorAck with strict fail-closed checks."""
        if self._state == ActuatorFsmState.TIMEOUT_HALT:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="late_ack_rejected_in_timeout_halt",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if self._state != ActuatorFsmState.PENDING:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="unsolicited_ack",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if ack.command_id != self._pending_command_id:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="mismatched_command_id",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if self._pending_gate_id > 0 and ack.gate_id != self._pending_gate_id:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="mismatched_gate_id",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if self._issued_ts_ms is None or ack.ack_ts_ms < self._issued_ts_ms:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="causal_inversion_ack",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if ack.ack_ts_ms - self._issued_ts_ms > self._ack_timeout_ms:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason="ack_timeout_exceeded",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        if not ack.accepted or ack.status in {
            ActuatorAckStatus.REJECTED,
            ActuatorAckStatus.TIMEOUT,
        }:
            return self._latch_halt(
                ts_ms=ack.ack_ts_ms,
                reason=ack.reason or "actuator_nack",
                command_id=ack.command_id,
                gate_id=ack.gate_id,
            )

        prev = self._state
        self._state = ActuatorFsmState.ACKED
        self._pending_command_id = None
        self._pending_gate_id = 0
        self._issued_ts_ms = None
        self._last_ack_ts_ms = ack.ack_ts_ms
        return ActuatorTransitionResult(
            state=ActuatorFsmState.ACKED,
            previous_state=prev,
            recommended_action=ActionKind.HEARTBEAT_OK,
            accepted=True,
            command_id=ack.command_id,
            gate_id=ack.gate_id,
            reason="",
        )

    def tick(self, now_ts_ms: int) -> ActuatorTransitionResult:
        """Advance deterministic FSM clock to evaluate timeout or cooldown."""
        if now_ts_ms < 0:
            raise ValueError("now_ts_ms must be non-negative")

        if self._state == ActuatorFsmState.TIMEOUT_HALT:
            return self._latch_halt(
                ts_ms=now_ts_ms,
                reason=self._halt_reason or "latched_timeout_halt",
            )

        if self._state == ActuatorFsmState.PENDING:
            if self._issued_ts_ms is not None:
                if now_ts_ms < self._issued_ts_ms:
                    return self._latch_halt(
                        ts_ms=now_ts_ms,
                        reason="causal_inversion_tick",
                        command_id=self._pending_command_id or "",
                        gate_id=self._pending_gate_id,
                    )
                if now_ts_ms - self._issued_ts_ms > self._ack_timeout_ms:
                    return self._latch_halt(
                        ts_ms=now_ts_ms,
                        reason="ack_timeout_exceeded",
                        command_id=self._pending_command_id or "",
                        gate_id=self._pending_gate_id,
                    )
            return ActuatorTransitionResult(
                state=ActuatorFsmState.PENDING,
                previous_state=ActuatorFsmState.PENDING,
                recommended_action=ActionKind.HEARTBEAT_OK,
                accepted=True,
                command_id=self._pending_command_id or "",
                gate_id=self._pending_gate_id,
                reason="",
            )

        if self._state == ActuatorFsmState.ACKED:
            if self._last_ack_ts_ms is not None:
                if now_ts_ms < self._last_ack_ts_ms:
                    return self._latch_halt(
                        ts_ms=now_ts_ms,
                        reason="causal_inversion_tick",
                    )
                if now_ts_ms - self._last_ack_ts_ms >= self._deadtime_ms:
                    self._state = ActuatorFsmState.IDLE
                    return ActuatorTransitionResult(
                        state=ActuatorFsmState.IDLE,
                        previous_state=ActuatorFsmState.ACKED,
                        recommended_action=ActionKind.HEARTBEAT_OK,
                        accepted=True,
                        reason="",
                    )
            return ActuatorTransitionResult(
                state=ActuatorFsmState.ACKED,
                previous_state=ActuatorFsmState.ACKED,
                recommended_action=ActionKind.HEARTBEAT_OK,
                accepted=True,
                reason="",
            )

        return ActuatorTransitionResult(
            state=ActuatorFsmState.IDLE,
            previous_state=ActuatorFsmState.IDLE,
            recommended_action=ActionKind.HEARTBEAT_OK,
            accepted=True,
            reason="",
        )

    def reset(
        self,
        now_ts_ms: int,
        *,
        operator_id: str = "operator",
    ) -> ActuatorTransitionResult:
        """Explicit operator RESET after >= deadtime_ms in TIMEOUT_HALT."""
        if now_ts_ms < 0:
            raise ValueError("now_ts_ms must be non-negative")
        if not operator_id.strip():
            raise ValueError("operator_id must not be blank")

        prev = self._state
        if (
            self._state == ActuatorFsmState.TIMEOUT_HALT
            and self._halt_ts_ms is not None
            and (
                now_ts_ms < self._halt_ts_ms
                or now_ts_ms - self._halt_ts_ms < self._deadtime_ms
            )
        ):
            return ActuatorTransitionResult(
                state=ActuatorFsmState.TIMEOUT_HALT,
                previous_state=prev,
                recommended_action=ActionKind.EMERGENCY_HALT,
                accepted=False,
                reason="reset_deadtime_not_elapsed",
            )

        self._state = ActuatorFsmState.IDLE
        self._pending_command_id = None
        self._pending_gate_id = 0
        self._issued_ts_ms = None
        self._last_ack_ts_ms = None
        self._halt_ts_ms = None
        self._halt_reason = ""
        return ActuatorTransitionResult(
            state=ActuatorFsmState.IDLE,
            previous_state=prev,
            recommended_action=ActionKind.HEARTBEAT_OK,
            accepted=True,
            reason=f"operator_reset:{operator_id}",
        )
