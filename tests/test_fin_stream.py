"""Red-phase SDET contract tests for FEAT-030 fin_stream profile."""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from telemetry_ops.fin_stream import (
    DoubleEntryLeg,
    FinStreamBatchResult,
    FinStreamInvariantVerifier,
    FinStreamStore,
    FinStreamTick,
    FinStreamVerdict,
    fin_tick_from_proto,
    fin_tick_to_proto,
)
from telemetry_ops.proto.telemetry.v1 import fin_stream_pb2
from telemetry_ops.reporting import (
    ClusterDomainReport,
    export_fin_stream_report,
)

_EXPECTED_COLUMNS = [
    "symbol",
    "seq_no",
    "event_ts_ms",
    "bid_ticks",
    "ask_ticks",
    "bid_qty",
    "ask_qty",
    "tick_size_minor",
]


def _make_tick(
    *,
    symbol: str = "ACME",
    seq_no: int = 1,
    event_ts_ms: int = 1_000,
    bid_ticks: int = 100,
    ask_ticks: int = 102,
    bid_qty: int = 10,
    ask_qty: int = 12,
    tick_size_minor: int = 1,
) -> FinStreamTick:
    """Build a valid FinStreamTick with deterministic defaults."""
    return FinStreamTick(
        symbol=symbol,
        seq_no=seq_no,
        event_ts_ms=event_ts_ms,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        bid_qty=bid_qty,
        ask_qty=ask_qty,
        tick_size_minor=tick_size_minor,
    )


def _has_invariant_prefix(labels: list[str], prefix: str) -> bool:
    """Return True when any tracked label matches the FIN-STR prefix."""
    return any(label.startswith(prefix) for label in labels)


def _assert_clean_unsat_core(verdict: FinStreamVerdict, prefix: str) -> None:
    """Assert UNSAT verdict carries deterministic non-empty tracked core."""
    assert verdict.sat is False
    assert verdict.solver_ms >= 0.0
    assert 1 <= verdict.timeout_ms <= 250
    assert len(verdict.unsat_core) >= 1
    assert len(verdict.violated_invariants) >= 1
    assert _has_invariant_prefix(verdict.unsat_core, prefix)
    assert _has_invariant_prefix(verdict.violated_invariants, prefix)
    for label in verdict.unsat_core:
        assert isinstance(label, str)
        assert label.strip()
        assert not label.startswith("k!")


# ---------------------------------------------------------------------------
# 1. FinStreamTick model & strict validation
# ---------------------------------------------------------------------------


def test_fin_stream_tick_properties_and_strict_config() -> None:
    """FinStreamTick enforces frozen extra=forbid and exact int metrics."""
    tick = FinStreamTick(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=1_000,
        bid_ticks=100,
        ask_ticks=103,
    )
    assert tick.bid_qty == 1
    assert tick.ask_qty == 1
    assert tick.tick_size_minor == 1
    assert tick.spread_ticks == 3
    assert tick.mid_ticks_x2 == 203
    assert isinstance(tick.spread_ticks, int)
    assert isinstance(tick.mid_ticks_x2, int)

    locked = _make_tick(bid_ticks=100, ask_ticks=100)
    assert locked.spread_ticks == 0
    assert locked.mid_ticks_x2 == 200

    field_name = "bid_ticks"
    with pytest.raises(ValidationError):
        setattr(tick, field_name, 99)

    with pytest.raises(ValidationError):
        FinStreamTick.model_validate(
            {
                "symbol": "ACME",
                "seq_no": 1,
                "event_ts_ms": 1_000,
                "bid_ticks": 100,
                "ask_ticks": 102,
                "extra_field": 7,
            }
        )


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"symbol": ""},
        {"symbol": "   "},
        {"seq_no": 0},
        {"event_ts_ms": -1},
        {"bid_ticks": 0},
        {"ask_ticks": 0},
        {"bid_ticks": 105, "ask_ticks": 100},
        {"bid_qty": -1},
        {"ask_qty": -1},
        {"tick_size_minor": 0},
    ],
)
def test_fin_stream_tick_rejects_invalid_values(
    bad_kwargs: dict[str, object],
) -> None:
    """FinStreamTick rejects crossed spreads and out-of-range fields."""
    payload: dict[str, object] = {
        "symbol": "ACME",
        "seq_no": 1,
        "event_ts_ms": 1_000,
        "bid_ticks": 100,
        "ask_ticks": 102,
        "bid_qty": 5,
        "ask_qty": 5,
        "tick_size_minor": 1,
    }
    payload.update(bad_kwargs)
    with pytest.raises(ValidationError):
        FinStreamTick.model_validate(payload)


# ---------------------------------------------------------------------------
# 2. Bounded Z3 QF_LIA FinStreamInvariantVerifier (FIN-STR-01..04)
# ---------------------------------------------------------------------------


def test_verifier_config_bounds() -> None:
    """Verifier validates bounded max_jump_bps and timeout_ms ceilings."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    assert verifier.max_jump_bps == 500
    assert verifier.timeout_ms == 250

    with pytest.raises(ValueError):
        FinStreamInvariantVerifier(max_jump_bps=0)
    with pytest.raises(ValueError):
        FinStreamInvariantVerifier(max_jump_bps=10_001)
    with pytest.raises(ValueError):
        FinStreamInvariantVerifier(timeout_ms=0)
    with pytest.raises(ValueError):
        FinStreamInvariantVerifier(timeout_ms=251)


def test_fin_str_01_uncrossed_book_sat_and_unsat() -> None:
    """FIN-STR-01 accepts uncrossed/locked ticks and rejects crossed books."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)

    nominal = verifier.verify_tick(_make_tick(bid_ticks=100, ask_ticks=101))
    assert nominal.sat is True
    assert nominal.unsat_core == []
    assert nominal.violated_invariants == []

    locked = verifier.verify_tick(_make_tick(bid_ticks=100, ask_ticks=100))
    assert locked.sat is True
    assert locked.unsat_core == []

    crossed = FinStreamTick.model_construct(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=1_000,
        bid_ticks=105,
        ask_ticks=100,
        bid_qty=10,
        ask_qty=10,
        tick_size_minor=1,
    )
    first = verifier.verify_tick(crossed)
    second = verifier.verify_tick(crossed)
    _assert_clean_unsat_core(first, "FIN-STR-01")
    assert first.unsat_core == second.unsat_core
    assert first.violated_invariants == second.violated_invariants


def test_fin_str_02_per_symbol_monotonic_seq_and_ts() -> None:
    """FIN-STR-02 enforces strict seq_no growth and non-decreasing ts."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    prev = _make_tick(seq_no=10, event_ts_ms=5_000)

    same_ts_higher_seq = _make_tick(seq_no=11, event_ts_ms=5_000)
    ok_verdict = verifier.verify_tick(same_ts_higher_seq, prev_tick=prev)
    assert ok_verdict.sat is True
    assert ok_verdict.unsat_core == []

    dup_seq = _make_tick(seq_no=10, event_ts_ms=5_100)
    _assert_clean_unsat_core(verifier.verify_tick(dup_seq, prev_tick=prev), "FIN-STR-02")

    regressed_seq = _make_tick(seq_no=9, event_ts_ms=5_100)
    _assert_clean_unsat_core(verifier.verify_tick(regressed_seq, prev_tick=prev), "FIN-STR-02")

    regressed_ts = _make_tick(seq_no=11, event_ts_ms=4_999)
    _assert_clean_unsat_core(verifier.verify_tick(regressed_ts, prev_tick=prev), "FIN-STR-02")


def test_fin_str_03_exact_mid_ticks_x2_fat_finger_boundary() -> None:
    """FIN-STR-03 checks exact integer mid_ticks_x2 bps jump boundaries."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)

    # Exact even mid_ticks_x2 = 200 -> +/-500 bps allows delta <= 10.
    base_even = _make_tick(seq_no=1, event_ts_ms=1_000, bid_ticks=100, ask_ticks=100)
    up_ok = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=105, ask_ticks=105)
    down_ok = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=95, ask_ticks=95)
    up_bad = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=105, ask_ticks=106)
    down_bad = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=94, ask_ticks=95)

    assert verifier.verify_tick(up_ok, prev_tick=base_even).sat is True
    assert verifier.verify_tick(down_ok, prev_tick=base_even).sat is True
    _assert_clean_unsat_core(verifier.verify_tick(up_bad, prev_tick=base_even), "FIN-STR-03")
    _assert_clean_unsat_core(verifier.verify_tick(down_bad, prev_tick=base_even), "FIN-STR-03")

    # Odd mid_ticks_x2 = 201 -> 500 * 201 = 100_500; delta=10 OK, delta=11 bad.
    base_odd = _make_tick(seq_no=1, event_ts_ms=1_000, bid_ticks=100, ask_ticks=101)
    odd_ok = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=105, ask_ticks=106)
    odd_bad = _make_tick(seq_no=2, event_ts_ms=1_100, bid_ticks=106, ask_ticks=106)
    assert verifier.verify_tick(odd_ok, prev_tick=base_odd).sat is True
    _assert_clean_unsat_core(verifier.verify_tick(odd_bad, prev_tick=base_odd), "FIN-STR-03")


def test_fin_str_03_rejected_tick_does_not_advance_baseline() -> None:
    """Rejected ticks never advance per-symbol baseline; symbols isolate."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    stream = [
        _make_tick(
            symbol="ACME",
            seq_no=1,
            event_ts_ms=1_000,
            bid_ticks=100,
            ask_ticks=100,
        ),
        _make_tick(
            symbol="BETA",
            seq_no=1,
            event_ts_ms=500,
            bid_ticks=50,
            ask_ticks=50,
        ),
        # Fat-finger jump on ACME (+5000 bps) -> MUST be rejected.
        _make_tick(
            symbol="ACME",
            seq_no=2,
            event_ts_ms=1_100,
            bid_ticks=150,
            ask_ticks=150,
        ),
        # Next ACME tick near original 100 baseline -> MUST be accepted.
        _make_tick(
            symbol="ACME",
            seq_no=3,
            event_ts_ms=1_200,
            bid_ticks=102,
            ask_ticks=102,
        ),
        # Non-monotonic seq_no on ACME -> rejected, baseline stays seq=3.
        _make_tick(
            symbol="ACME",
            seq_no=2,
            event_ts_ms=1_300,
            bid_ticks=102,
            ask_ticks=102,
        ),
        # Valid follow-up on BETA -> accepted independently of ACME.
        _make_tick(
            symbol="BETA",
            seq_no=2,
            event_ts_ms=600,
            bid_ticks=51,
            ask_ticks=51,
        ),
    ]

    result = verifier.verify_stream(stream)
    assert isinstance(result, FinStreamBatchResult)
    assert result.valid is False
    assert len(result.verdicts) == len(stream)
    assert [(t.symbol, t.seq_no) for t in result.accepted] == [
        ("ACME", 1),
        ("BETA", 1),
        ("ACME", 3),
        ("BETA", 2),
    ]
    assert len(result.rejected) == 2
    assert result.rejected[0].index == 2
    _assert_clean_unsat_core(result.rejected[0].verdict, "FIN-STR-03")
    assert result.rejected[1].index == 4
    _assert_clean_unsat_core(result.rejected[1].verdict, "FIN-STR-02")


def test_fin_str_04_double_entry_debit_eq_credit_non_negative() -> None:
    """FIN-STR-04 proves debit==credit balance and non-negative legs."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    tick = _make_tick()

    balanced = [
        DoubleEntryLeg(account="cash", debit_minor=10_000, credit_minor=0),
        DoubleEntryLeg(account="inventory", debit_minor=0, credit_minor=7_500),
        DoubleEntryLeg(account="fee", debit_minor=0, credit_minor=2_500),
    ]
    ok_standalone = verifier.verify_double_entry(balanced)
    assert ok_standalone.sat is True
    assert ok_standalone.unsat_core == []

    ok_with_tick = verifier.verify_tick(tick, ledger_legs=balanced)
    assert ok_with_tick.sat is True
    assert ok_with_tick.unsat_core == []

    imbalanced = [
        DoubleEntryLeg(account="cash", debit_minor=10_000, credit_minor=0),
        DoubleEntryLeg(account="inventory", debit_minor=0, credit_minor=9_999),
    ]
    _assert_clean_unsat_core(verifier.verify_double_entry(imbalanced), "FIN-STR-04")
    _assert_clean_unsat_core(verifier.verify_tick(tick, ledger_legs=imbalanced), "FIN-STR-04")

    # Even when sum(debit) == sum(credit), negative leg MUST fail FIN-STR-04.
    negative_legs = [
        DoubleEntryLeg.model_construct(account="cash", debit_minor=-100, credit_minor=0),
        DoubleEntryLeg.model_construct(account="equity", debit_minor=0, credit_minor=-100),
    ]
    _assert_clean_unsat_core(verifier.verify_double_entry(negative_legs), "FIN-STR-04")


def test_multi_violation_tracked_unsat_core() -> None:
    """Simultaneous FIN-STR-01, 02, and 04 faults surface in unsat_core."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    prev = _make_tick(seq_no=5, event_ts_ms=2_000, bid_ticks=100, ask_ticks=100)
    bad_tick = FinStreamTick.model_construct(
        symbol="ACME",
        seq_no=4,
        event_ts_ms=1_500,
        bid_ticks=105,
        ask_ticks=95,
        bid_qty=1,
        ask_qty=1,
        tick_size_minor=1,
    )
    bad_legs = [
        DoubleEntryLeg(account="cash", debit_minor=500, credit_minor=0),
        DoubleEntryLeg(account="equity", debit_minor=0, credit_minor=400),
    ]

    verdict = verifier.verify_tick(bad_tick, prev_tick=prev, ledger_legs=bad_legs)
    _assert_clean_unsat_core(verdict, "FIN-STR-01")
    assert _has_invariant_prefix(verdict.unsat_core, "FIN-STR-02")
    assert _has_invariant_prefix(verdict.unsat_core, "FIN-STR-04")


# ---------------------------------------------------------------------------
# 3. Hypothesis property tests (SAT, UNSAT, tracked unsat_core)
# ---------------------------------------------------------------------------


@settings(max_examples=35, deadline=None)
@given(
    base_bid=st.integers(min_value=100, max_value=10_000),
    spread=st.integers(min_value=0, max_value=20),
    seq_step=st.integers(min_value=1, max_value=100),
    ts_step=st.integers(min_value=0, max_value=5_000),
    delta_ticks=st.integers(min_value=-4, max_value=4),
)
def test_hypothesis_nominal_transition_is_sat(
    base_bid: int,
    spread: int,
    seq_step: int,
    ts_step: int,
    delta_ticks: int,
) -> None:
    """Property: monotonic uncrossed tick within jump cap is always SAT."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    prev = _make_tick(
        seq_no=1,
        event_ts_ms=10_000,
        bid_ticks=base_bid,
        ask_ticks=base_bid + spread,
    )
    next_bid = base_bid + delta_ticks
    curr = _make_tick(
        seq_no=1 + seq_step,
        event_ts_ms=10_000 + ts_step,
        bid_ticks=next_bid,
        ask_ticks=next_bid + spread,
    )
    verdict = verifier.verify_tick(curr, prev_tick=prev)
    assert verdict.sat is True
    assert verdict.unsat_core == []


@settings(max_examples=35, deadline=None)
@given(
    ask_ticks=st.integers(min_value=1, max_value=10_000),
    inversion=st.integers(min_value=1, max_value=500),
)
def test_hypothesis_crossed_book_unsat_fin_str_01(
    ask_ticks: int,
    inversion: int,
) -> None:
    """Property: bid_ticks > ask_ticks fails model and Z3 FIN-STR-01."""
    bid_ticks = ask_ticks + inversion
    with pytest.raises(ValidationError):
        _make_tick(bid_ticks=bid_ticks, ask_ticks=ask_ticks)

    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    crossed = FinStreamTick.model_construct(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=1_000,
        bid_ticks=bid_ticks,
        ask_ticks=ask_ticks,
        bid_qty=1,
        ask_qty=1,
        tick_size_minor=1,
    )
    verdict = verifier.verify_tick(crossed)
    _assert_clean_unsat_core(verdict, "FIN-STR-01")


@settings(max_examples=35, deadline=None)
@given(
    base_px=st.integers(min_value=100, max_value=10_000),
    max_jump_bps=st.integers(min_value=100, max_value=1_000),
    excess_bps=st.integers(min_value=50, max_value=2_000),
)
def test_hypothesis_fat_finger_jump_unsat_fin_str_03(
    base_px: int,
    max_jump_bps: int,
    excess_bps: int,
) -> None:
    """Property: mid_ticks_x2 jump above max_jump_bps fails FIN-STR-03."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=max_jump_bps, timeout_ms=250)
    prev = _make_tick(seq_no=1, event_ts_ms=1_000, bid_ticks=base_px, ask_ticks=base_px)
    min_delta = ((base_px * (max_jump_bps + excess_bps)) // 10_000) + 1
    jumped = _make_tick(
        seq_no=2,
        event_ts_ms=2_000,
        bid_ticks=base_px + min_delta,
        ask_ticks=base_px + min_delta,
    )
    verdict = verifier.verify_tick(jumped, prev_tick=prev)
    _assert_clean_unsat_core(verdict, "FIN-STR-03")


@settings(max_examples=35, deadline=None)
@given(
    leg_a=st.integers(min_value=1, max_value=50_000),
    leg_b=st.integers(min_value=1, max_value=50_000),
    imbalance=st.integers(min_value=1, max_value=5_000),
)
def test_hypothesis_double_entry_conservation_fin_str_04(
    leg_a: int,
    leg_b: int,
    imbalance: int,
) -> None:
    """Property: balanced non-negative legs are SAT; imbalance is UNSAT."""
    verifier = FinStreamInvariantVerifier(max_jump_bps=500, timeout_ms=250)
    total = leg_a + leg_b

    balanced = [
        DoubleEntryLeg(account="cash", debit_minor=total, credit_minor=0),
        DoubleEntryLeg(account="asset_a", debit_minor=0, credit_minor=leg_a),
        DoubleEntryLeg(account="asset_b", debit_minor=0, credit_minor=leg_b),
    ]
    assert verifier.verify_double_entry(balanced).sat is True

    skewed = [
        DoubleEntryLeg(account="cash", debit_minor=total, credit_minor=0),
        DoubleEntryLeg(account="asset_a", debit_minor=0, credit_minor=leg_a),
        DoubleEntryLeg(
            account="asset_b",
            debit_minor=0,
            credit_minor=leg_b + imbalance,
        ),
    ]
    _assert_clean_unsat_core(verifier.verify_double_entry(skewed), "FIN-STR-04")


# ---------------------------------------------------------------------------
# 4. Protobuf Edition 2023 codec
# ---------------------------------------------------------------------------


def test_proto_edition_2023_explicit_field_presence() -> None:
    """Edition 2023 FinStreamTick tracks HasField for unset vs zero values."""
    empty = fin_stream_pb2.FinStreamTick()
    for field_name in _EXPECTED_COLUMNS:
        assert not empty.HasField(field_name)

    zero_set = fin_stream_pb2.FinStreamTick(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=0,
        bid_ticks=100,
        ask_ticks=100,
        bid_qty=0,
        ask_qty=0,
        tick_size_minor=1,
    )
    for field_name in _EXPECTED_COLUMNS:
        assert zero_set.HasField(field_name)

    parsed = fin_stream_pb2.FinStreamTick.FromString(zero_set.SerializeToString())
    assert parsed.HasField("event_ts_ms")
    assert parsed.HasField("bid_qty")
    assert parsed.HasField("ask_qty")
    assert parsed.event_ts_ms == 0
    assert parsed.bid_qty == 0
    assert parsed.ask_qty == 0


def test_proto_codec_roundtrip_and_binary_wire() -> None:
    """fin_tick_to_proto and fin_tick_from_proto round-trip losslessly."""
    tick = _make_tick(
        symbol="BTCUSD",
        seq_no=42,
        event_ts_ms=1_700_000_000_123,
        bid_ticks=50_000,
        ask_ticks=50_005,
        bid_qty=0,
        ask_qty=25,
        tick_size_minor=10,
    )
    proto_msg = fin_tick_to_proto(tick)
    assert isinstance(proto_msg, fin_stream_pb2.FinStreamTick)
    for field_name in _EXPECTED_COLUMNS:
        assert proto_msg.HasField(field_name)

    wire_bytes = proto_msg.SerializeToString()
    restored_proto = fin_stream_pb2.FinStreamTick.FromString(wire_bytes)
    restored_tick = fin_tick_from_proto(restored_proto)
    assert restored_tick == tick


def test_proto_codec_rejects_crossed_and_invalid_payloads() -> None:
    """fin_tick_from_proto rejects crossed, incomplete, or invalid protos."""
    with pytest.raises(ValueError):
        fin_tick_from_proto(fin_stream_pb2.FinStreamTick())

    crossed = fin_stream_pb2.FinStreamTick(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=1_000,
        bid_ticks=110,
        ask_ticks=100,
        bid_qty=5,
        ask_qty=5,
        tick_size_minor=1,
    )
    with pytest.raises(ValueError):
        fin_tick_from_proto(crossed)

    invalid_cases = [
        fin_stream_pb2.FinStreamTick(
            symbol="   ",
            seq_no=1,
            event_ts_ms=1_000,
            bid_ticks=100,
            ask_ticks=101,
            bid_qty=1,
            ask_qty=1,
            tick_size_minor=1,
        ),
        fin_stream_pb2.FinStreamTick(
            symbol="ACME",
            seq_no=0,
            event_ts_ms=1_000,
            bid_ticks=100,
            ask_ticks=101,
            bid_qty=1,
            ask_qty=1,
            tick_size_minor=1,
        ),
        fin_stream_pb2.FinStreamTick(
            symbol="ACME",
            seq_no=1,
            event_ts_ms=-1,
            bid_ticks=100,
            ask_ticks=101,
            bid_qty=1,
            ask_qty=1,
            tick_size_minor=1,
        ),
        fin_stream_pb2.FinStreamTick(
            symbol="ACME",
            seq_no=1,
            event_ts_ms=1_000,
            bid_ticks=0,
            ask_ticks=101,
            bid_qty=1,
            ask_qty=1,
            tick_size_minor=1,
        ),
        fin_stream_pb2.FinStreamTick(
            symbol="ACME",
            seq_no=1,
            event_ts_ms=1_000,
            bid_ticks=100,
            ask_ticks=101,
            bid_qty=1,
            ask_qty=1,
            tick_size_minor=0,
        ),
    ]
    for bad_proto in invalid_cases:
        with pytest.raises(ValueError):
            fin_tick_from_proto(bad_proto)


# ---------------------------------------------------------------------------
# 5. DuckDB FinStreamStore & read-only export_fin_stream_report
# ---------------------------------------------------------------------------


def test_fin_stream_store_exact_8_column_schema_and_ordering(
    tmp_path: Path,
) -> None:
    """FinStreamStore matches fin-ops FinStreamAdapter DuckDB contract."""
    db_path = tmp_path / "fin_stream.duckdb"
    t_beta = _make_tick(
        symbol="BETA",
        seq_no=1,
        event_ts_ms=1_500,
        bid_ticks=50,
        ask_ticks=51,
        bid_qty=5,
        ask_qty=6,
        tick_size_minor=1,
    )
    t_acme_2 = _make_tick(
        symbol="ACME",
        seq_no=2,
        event_ts_ms=2_000,
        bid_ticks=101,
        ask_ticks=102,
        bid_qty=11,
        ask_qty=12,
        tick_size_minor=1,
    )
    t_acme_1 = _make_tick(
        symbol="ACME",
        seq_no=1,
        event_ts_ms=1_000,
        bid_ticks=100,
        ask_ticks=101,
        bid_qty=10,
        ask_qty=10,
        tick_size_minor=1,
    )

    with FinStreamStore(db_path) as store:
        inserted = store.append_ticks([t_beta, t_acme_2, t_acme_1])
        assert inserted == 3
        ordered = store.query_ticks()
        assert ordered == [t_acme_1, t_acme_2, t_beta]
        acme_only = store.query_ticks(symbol="ACME", start_ts_ms=1_500, end_ts_ms=2_500)
        assert acme_only == [t_acme_2]

    # Verify exact 8-column table schema and FinStreamAdapter SQL query.
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        info_rows = conn.execute("PRAGMA table_info('fin_stream_ticks')").fetchall()
        columns = [str(row[1]) for row in info_rows]
        assert columns == _EXPECTED_COLUMNS

        adapter_sql = " ".join(
            (
                "SELECT symbol, seq_no, event_ts_ms, bid_ticks, ask_ticks,",
                "bid_qty, ask_qty, tick_size_minor",
                "FROM fin_stream_ticks",
                "ORDER BY symbol ASC, seq_no ASC, event_ts_ms ASC",
            )
        )
        rows = conn.execute(adapter_sql).fetchall()
        assert rows == [
            ("ACME", 1, 1_000, 100, 101, 10, 10, 1),
            ("ACME", 2, 2_000, 101, 102, 11, 12, 1),
            ("BETA", 1, 1_500, 50, 51, 5, 6, 1),
        ]
    finally:
        conn.close()


def test_export_fin_stream_report_missing_db_zero_file_creation(
    tmp_path: Path,
) -> None:
    """Missing DuckDB returns WARN report without creating any file."""
    missing_db = tmp_path / "missing_fin_stream.duckdb"
    report = export_fin_stream_report(missing_db)

    assert isinstance(report, ClusterDomainReport)
    assert report.schema_version == "1.0.0"
    assert report.repo == "telemetry-ops"
    assert report.domain == "telemetry_fin_stream"
    assert report.status == "WARN"
    assert report.metrics["tick_count"] == 0
    assert report.metrics["symbol_count"] == 0
    assert len(report.alerts) >= 1
    assert not missing_db.exists()


def test_export_fin_stream_report_empty_db_warn_and_sha256_immutable(
    tmp_path: Path,
) -> None:
    """Empty fin_stream DuckDB returns WARN without mutating bytes."""
    db_path = tmp_path / "empty_fin_stream.duckdb"
    with FinStreamStore(db_path):
        pass

    before_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
    report = export_fin_stream_report(db_path)
    after_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()

    assert before_sha == after_sha
    assert report.schema_version == "1.0.0"
    assert report.repo == "telemetry-ops"
    assert report.domain == "telemetry_fin_stream"
    assert report.status == "WARN"
    assert report.metrics["tick_count"] == 0
    assert report.metrics["symbol_count"] == 0
    assert len(report.alerts) >= 1


def test_export_fin_stream_report_populated_read_only_sha256_immutable(
    tmp_path: Path,
) -> None:
    """Populated fin_stream DB exports OK stats with zero SHA-256 drift."""
    db_path = tmp_path / "populated_fin_stream.duckdb"
    with FinStreamStore(db_path) as store:
        store.append_ticks(
            [
                _make_tick(symbol="ACME", seq_no=1, event_ts_ms=1_000),
                _make_tick(symbol="ACME", seq_no=2, event_ts_ms=2_000),
                _make_tick(symbol="BETA", seq_no=1, event_ts_ms=3_000),
            ]
        )

    before_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()
    report = export_fin_stream_report(db_path)
    after_sha = hashlib.sha256(db_path.read_bytes()).hexdigest()

    assert before_sha == after_sha
    assert isinstance(report, ClusterDomainReport)
    assert report.schema_version == "1.0.0"
    assert report.repo == "telemetry-ops"
    assert report.domain == "telemetry_fin_stream"
    assert report.status == "OK"
    assert report.alerts == []
    assert report.metrics["tick_count"] == 3
    assert report.metrics["symbol_count"] == 2
    assert report.metrics["min_event_ts_ms"] == 1_000
    assert report.metrics["max_event_ts_ms"] == 3_000
    assert report.metrics["ticks_by_symbol"] == {"ACME": 2, "BETA": 1}
