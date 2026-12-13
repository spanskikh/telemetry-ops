"""DuckDB-backed bitemporal graph state ledger for Cold-Chain Sorter Cell."""

from __future__ import annotations

from collections.abc import Sequence
from types import TracebackType
from typing import Any

import duckdb

from telemetry_ops.models import BitemporalPatch

IntervalTuple = tuple[int, int | None, str]

_DDL_BATCHES = " ".join(
    (
        "CREATE TABLE IF NOT EXISTS applied_batches (",
        "batch_id VARCHAR PRIMARY KEY,",
        "ingest_ts_ms BIGINT NOT NULL)",
    )
)

_DDL_EDGES = " ".join(
    (
        "CREATE TABLE IF NOT EXISTS bitemporal_edges (",
        "edge_id BIGINT PRIMARY KEY,",
        "entity_id VARCHAR NOT NULL,",
        "attribute VARCHAR NOT NULL,",
        "value_json VARCHAR NOT NULL,",
        "valid_from_ms BIGINT NOT NULL,",
        "valid_to_ms BIGINT,",
        "tx_from_ms BIGINT NOT NULL,",
        "tx_to_ms BIGINT,",
        "batch_id VARCHAR NOT NULL)",
    )
)


class BitemporalGraphStore:
    """Half-open bitemporal state ledger supporting retroactive splits."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn: Any = duckdb.connect(database=db_path)
        self._conn.execute(_DDL_BATCHES)
        self._conn.execute(_DDL_EDGES)
        row = self._conn.execute(
            "SELECT COALESCE(MAX(edge_id), 0) FROM bitemporal_edges"
        ).fetchone()
        self._next_edge_id: int = int(row[0]) + 1 if row is not None else 1

    def __enter__(self) -> BitemporalGraphStore:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        self._conn.close()

    def _alloc_edge_id(self) -> int:
        edge_id = self._next_edge_id
        self._next_edge_id += 1
        return edge_id

    def _insert_edge(
        self,
        *,
        entity_id: str,
        attribute: str,
        value_json: str,
        valid_from_ms: int,
        valid_to_ms: int | None,
        tx_from_ms: int,
        batch_id: str,
    ) -> None:
        edge_id = self._alloc_edge_id()
        sql = " ".join(
            (
                "INSERT INTO bitemporal_edges (",
                "edge_id, entity_id, attribute, value_json,",
                "valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, batch_id",
                ") VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)",
            )
        )
        self._conn.execute(
            sql,
            [
                edge_id,
                entity_id,
                attribute,
                value_json,
                valid_from_ms,
                valid_to_ms,
                tx_from_ms,
                batch_id,
            ],
        )

    def _supersede_edge(self, edge_id: int, tx_to_ms: int) -> None:
        self._conn.execute(
            "UPDATE bitemporal_edges SET tx_to_ms = ? WHERE edge_id = ?",
            [tx_to_ms, edge_id],
        )

    def _apply_upsert(
        self,
        patch: BitemporalPatch,
        ingest_ts_ms: int,
        batch_id: str,
    ) -> None:
        p_from = patch.valid_from_ms
        p_to = patch.valid_to_ms

        if p_to is None:
            sql = " ".join(
                (
                    "SELECT edge_id, valid_from_ms, valid_to_ms, value_json",
                    "FROM bitemporal_edges",
                    "WHERE entity_id = ? AND attribute = ?",
                    "AND tx_to_ms IS NULL",
                    "AND (valid_to_ms IS NULL OR valid_to_ms > ?)",
                    "ORDER BY valid_from_ms ASC, edge_id ASC",
                )
            )
            overlaps = self._conn.execute(
                sql, [patch.entity_id, patch.attribute, p_from]
            ).fetchall()
        else:
            sql = " ".join(
                (
                    "SELECT edge_id, valid_from_ms, valid_to_ms, value_json",
                    "FROM bitemporal_edges",
                    "WHERE entity_id = ? AND attribute = ?",
                    "AND tx_to_ms IS NULL",
                    "AND valid_from_ms < ?",
                    "AND (valid_to_ms IS NULL OR valid_to_ms > ?)",
                    "ORDER BY valid_from_ms ASC, edge_id ASC",
                )
            )
            overlaps = self._conn.execute(
                sql, [patch.entity_id, patch.attribute, p_to, p_from]
            ).fetchall()

        for edge_id, old_from, old_to, old_val in overlaps:
            self._supersede_edge(int(edge_id), ingest_ts_ms)
            old_from_i = int(old_from)
            old_to_i = None if old_to is None else int(old_to)
            old_val_s = str(old_val)

            if old_from_i < p_from:
                self._insert_edge(
                    entity_id=patch.entity_id,
                    attribute=patch.attribute,
                    value_json=old_val_s,
                    valid_from_ms=old_from_i,
                    valid_to_ms=p_from,
                    tx_from_ms=ingest_ts_ms,
                    batch_id=batch_id,
                )
            if p_to is not None and (old_to_i is None or old_to_i > p_to):
                self._insert_edge(
                    entity_id=patch.entity_id,
                    attribute=patch.attribute,
                    value_json=old_val_s,
                    valid_from_ms=p_to,
                    valid_to_ms=old_to_i,
                    tx_from_ms=ingest_ts_ms,
                    batch_id=batch_id,
                )

        self._insert_edge(
            entity_id=patch.entity_id,
            attribute=patch.attribute,
            value_json=patch.value_json,
            valid_from_ms=p_from,
            valid_to_ms=p_to,
            tx_from_ms=ingest_ts_ms,
            batch_id=batch_id,
        )

    def _apply_close_interval(
        self,
        patch: BitemporalPatch,
        ingest_ts_ms: int,
        batch_id: str,
    ) -> None:
        p_to = patch.valid_to_ms
        if p_to is None:
            raise ValueError("CLOSE_INTERVAL requires valid_to_ms")

        sql = " ".join(
            (
                "SELECT edge_id, valid_from_ms, valid_to_ms, value_json",
                "FROM bitemporal_edges",
                "WHERE entity_id = ? AND attribute = ?",
                "AND tx_to_ms IS NULL",
                "AND valid_from_ms < ?",
                "AND (valid_to_ms IS NULL OR valid_to_ms > ?)",
                "ORDER BY valid_from_ms ASC, edge_id ASC",
            )
        )
        rows = self._conn.execute(
            sql, [patch.entity_id, patch.attribute, p_to, p_to]
        ).fetchall()

        for edge_id, old_from, _old_to, old_val in rows:
            self._supersede_edge(int(edge_id), ingest_ts_ms)
            old_from_i = int(old_from)
            if old_from_i < p_to:
                self._insert_edge(
                    entity_id=patch.entity_id,
                    attribute=patch.attribute,
                    value_json=str(old_val),
                    valid_from_ms=old_from_i,
                    valid_to_ms=p_to,
                    tx_from_ms=ingest_ts_ms,
                    batch_id=batch_id,
                )

    def _assert_non_overlapping(
        self,
        entity_id: str,
        attribute: str,
        tx_ts_ms: int,
    ) -> None:
        intervals = self.get_intervals(entity_id, attribute, tx_ts_ms)
        for idx in range(len(intervals) - 1):
            curr_from, curr_to, _ = intervals[idx]
            next_from, _, _ = intervals[idx + 1]
            if curr_to is None or curr_from >= curr_to or curr_to > next_from:
                raise RuntimeError("Overlapping valid-time intervals detected")

    def apply_batch(
        self,
        batch_id: str,
        ingest_ts_ms: int,
        patches: Sequence[BitemporalPatch],
    ) -> bool:
        """Atomically apply a batch of patches; return False if duplicate."""
        if not batch_id.strip():
            raise ValueError("batch_id must not be blank")
        if ingest_ts_ms < 0:
            raise ValueError("ingest_ts_ms must be non-negative")

        existing = self._conn.execute(
            "SELECT 1 FROM applied_batches WHERE batch_id = ?",
            [batch_id],
        ).fetchone()
        if existing is not None:
            return False

        affected: set[tuple[str, str]] = set()
        self._conn.execute("BEGIN TRANSACTION")
        try:
            for patch in patches:
                affected.add((patch.entity_id, patch.attribute))
                if patch.op == "UPSERT":
                    self._apply_upsert(patch, ingest_ts_ms, batch_id)
                elif patch.op == "CLOSE_INTERVAL":
                    self._apply_close_interval(patch, ingest_ts_ms, batch_id)
                else:
                    raise ValueError(f"Unsupported patch op: {patch.op}")

            for entity_id, attribute in affected:
                self._assert_non_overlapping(entity_id, attribute, ingest_ts_ms)

            self._conn.execute(
                " ".join(
                    (
                        "INSERT INTO applied_batches (batch_id, ingest_ts_ms)",
                        "VALUES (?, ?)",
                    )
                ),
                [batch_id, ingest_ts_ms],
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
        return True

    def query_as_of(
        self,
        entity_id: str,
        attribute: str,
        valid_ts_ms: int,
        tx_ts_ms: int,
    ) -> str | None:
        """Query the half-open bitemporal state at (valid_ts_ms, tx_ts_ms)."""
        sql = " ".join(
            (
                "SELECT value_json FROM bitemporal_edges",
                "WHERE entity_id = ? AND attribute = ?",
                "AND valid_from_ms <= ?",
                "AND (valid_to_ms IS NULL OR ? < valid_to_ms)",
                "AND tx_from_ms <= ?",
                "AND (tx_to_ms IS NULL OR ? < tx_to_ms)",
                "ORDER BY tx_from_ms DESC, edge_id DESC",
                "LIMIT 1",
            )
        )
        row = self._conn.execute(
            sql,
            [
                entity_id,
                attribute,
                valid_ts_ms,
                valid_ts_ms,
                tx_ts_ms,
                tx_ts_ms,
            ],
        ).fetchone()
        return None if row is None else str(row[0])

    def get_intervals(
        self,
        entity_id: str,
        attribute: str,
        tx_ts_ms: int,
    ) -> list[IntervalTuple]:
        """Return sorted valid-time intervals visible at tx_ts_ms."""
        sql = " ".join(
            (
                "SELECT valid_from_ms, valid_to_ms, value_json",
                "FROM bitemporal_edges",
                "WHERE entity_id = ? AND attribute = ?",
                "AND tx_from_ms <= ?",
                "AND (tx_to_ms IS NULL OR ? < tx_to_ms)",
                "ORDER BY valid_from_ms ASC, edge_id ASC",
            )
        )
        rows = self._conn.execute(
            sql,
            [entity_id, attribute, tx_ts_ms, tx_ts_ms],
        ).fetchall()
        return [
            (int(vf), None if vt is None else int(vt), str(val))
            for vf, vt, val in rows
        ]
