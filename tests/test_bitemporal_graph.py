"""Red-phase DuckDB bitemporal graph state tests (AC-05)."""

from __future__ import annotations

from telemetry_ops.models import BitemporalPatch


def _assert_non_overlapping(
    intervals: list[tuple[int, int | None, str]],
) -> None:
    """Assert valid-time intervals are sorted and strictly non-overlapping."""
    for idx in range(len(intervals) - 1):
        curr_from, curr_to, _ = intervals[idx]
        next_from, _, _ = intervals[idx + 1]
        assert curr_to is not None
        assert curr_from < curr_to
        assert curr_to <= next_from


def test_upsert_and_as_of_half_open_boundaries() -> None:
    """UPSERT enforces half-open [valid_from_ms, valid_to_ms) and tx visibility."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    store = BitemporalGraphStore(":memory:")
    try:
        applied = store.apply_batch(
            batch_id="batch-001",
            ingest_ts_ms=100,
            patches=[
                BitemporalPatch(
                    entity_id="tote-001",
                    attribute="zone",
                    value_json='"CHILLED"',
                    valid_from_ms=1_000,
                    valid_to_ms=2_000,
                    op="UPSERT",
                )
            ],
        )
        assert applied is True

        assert store.query_as_of("tote-001", "zone", 1_500, 99) is None
        assert store.query_as_of("tote-001", "zone", 999, 100) is None
        assert store.query_as_of("tote-001", "zone", 1_000, 100) == '"CHILLED"'
        assert store.query_as_of("tote-001", "zone", 1_999, 100) == '"CHILLED"'
        assert store.query_as_of("tote-001", "zone", 2_000, 100) is None
    finally:
        store.close()


def test_close_interval_preserves_historical_tx_snapshot() -> None:
    """CLOSE_INTERVAL ends current valid-time while preserving prior tx views."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    store = BitemporalGraphStore(":memory:")
    try:
        assert store.apply_batch(
            batch_id="batch-open",
            ingest_ts_ms=100,
            patches=[
                BitemporalPatch(
                    entity_id="tote-002",
                    attribute="stage",
                    value_json='"INDUCTED"',
                    valid_from_ms=1_000,
                    valid_to_ms=None,
                    op="UPSERT",
                )
            ],
        )
        assert store.apply_batch(
            batch_id="batch-close",
            ingest_ts_ms=200,
            patches=[
                BitemporalPatch(
                    entity_id="tote-002",
                    attribute="stage",
                    value_json='"INDUCTED"',
                    valid_from_ms=1_000,
                    valid_to_ms=1_500,
                    op="CLOSE_INTERVAL",
                )
            ],
        )

        # Historical transaction view at tx=150 still sees open interval
        assert (
            store.query_as_of("tote-002", "stage", 1_800, 150) == '"INDUCTED"'
        )
        # Current transaction view at tx=200 stops at valid_to_ms=1500
        assert (
            store.query_as_of("tote-002", "stage", 1_499, 200) == '"INDUCTED"'
        )
        assert store.query_as_of("tote-002", "stage", 1_500, 200) is None
    finally:
        store.close()


def test_out_of_order_patch_reconciliation_and_non_overlap() -> None:
    """Out-of-order patches reconcile overlaps without mutating past tx views."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    store = BitemporalGraphStore(":memory:")
    try:
        # Later valid-time arrives first at tx=100
        assert store.apply_batch(
            batch_id="batch-late-first",
            ingest_ts_ms=100,
            patches=[
                BitemporalPatch(
                    entity_id="tote-ooo",
                    attribute="route",
                    value_json='"GATE_2"',
                    valid_from_ms=2_000,
                    valid_to_ms=4_000,
                    op="UPSERT",
                )
            ],
        )
        # Earlier overlapping valid-time arrives out-of-order at tx=200
        assert store.apply_batch(
            batch_id="batch-early-second",
            ingest_ts_ms=200,
            patches=[
                BitemporalPatch(
                    entity_id="tote-ooo",
                    attribute="route",
                    value_json='"GATE_1"',
                    valid_from_ms=1_000,
                    valid_to_ms=2_500,
                    op="UPSERT",
                )
            ],
        )

        # Historical snapshot at tx=150 is untouched
        assert store.query_as_of("tote-ooo", "route", 1_500, 150) is None
        assert store.query_as_of("tote-ooo", "route", 2_200, 150) == '"GATE_2"'

        # Reconciled snapshot at tx=200 splits overlapped tail cleanly
        assert store.query_as_of("tote-ooo", "route", 1_500, 200) == '"GATE_1"'
        assert store.query_as_of("tote-ooo", "route", 2_200, 200) == '"GATE_1"'
        assert store.query_as_of("tote-ooo", "route", 3_000, 200) == '"GATE_2"'

        intervals = store.get_intervals("tote-ooo", "route", tx_ts_ms=200)
        _assert_non_overlapping(intervals)
        assert intervals == [
            (1_000, 2_500, '"GATE_1"'),
            (2_500, 4_000, '"GATE_2"'),
        ]
    finally:
        store.close()


def test_retroactive_middle_split_maintains_non_overlapping_intervals() -> None:
    """Retroactive patch inside an existing span splits it into three parts."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    store = BitemporalGraphStore(":memory:")
    try:
        assert store.apply_batch(
            batch_id="batch-base",
            ingest_ts_ms=100,
            patches=[
                BitemporalPatch(
                    entity_id="zone-chilled",
                    attribute="status",
                    value_json='"NORMAL"',
                    valid_from_ms=1_000,
                    valid_to_ms=5_000,
                    op="UPSERT",
                )
            ],
        )
        assert store.apply_batch(
            batch_id="batch-split",
            ingest_ts_ms=200,
            patches=[
                BitemporalPatch(
                    entity_id="zone-chilled",
                    attribute="status",
                    value_json='"EXCURSION"',
                    valid_from_ms=2_000,
                    valid_to_ms=3_000,
                    op="UPSERT",
                )
            ],
        )

        # Past transaction view still sees single unbroken NORMAL span
        assert (
            store.query_as_of("zone-chilled", "status", 2_500, 150)
            == '"NORMAL"'
        )
        # Current transaction view sees three disjoint spans
        intervals = store.get_intervals(
            "zone-chilled", "status", tx_ts_ms=200
        )
        _assert_non_overlapping(intervals)
        assert intervals == [
            (1_000, 2_000, '"NORMAL"'),
            (2_000, 3_000, '"EXCURSION"'),
            (3_000, 5_000, '"NORMAL"'),
        ]
    finally:
        store.close()


def test_batch_id_idempotency() -> None:
    """Re-applying an existing batch_id is a no-op returning False."""
    from telemetry_ops.bitemporal_graph import BitemporalGraphStore

    store = BitemporalGraphStore(":memory:")
    try:
        patch = BitemporalPatch(
            entity_id="tote-idem",
            attribute="gate",
            value_json="1",
            valid_from_ms=1_000,
            valid_to_ms=3_000,
            op="UPSERT",
        )
        first = store.apply_batch("batch-idem-1", 100, [patch])
        duplicate = store.apply_batch(
            "batch-idem-1",
            300,
            [
                BitemporalPatch(
                    entity_id="tote-idem",
                    attribute="gate",
                    value_json="99",
                    valid_from_ms=1_000,
                    valid_to_ms=3_000,
                    op="UPSERT",
                )
            ],
        )
        assert first is True
        assert duplicate is False
        assert store.query_as_of("tote-idem", "gate", 2_000, 300) == "1"
        intervals = store.get_intervals("tote-idem", "gate", tx_ts_ms=300)
        assert intervals == [(1_000, 3_000, "1")]
    finally:
        store.close()
