"""DuckDB-backed bitemporal graph state ledger for Cold-Chain Sorter Cell."""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, Literal

import duckdb

from telemetry_ops import codec
from telemetry_ops.models import (
    AuditExportReceipt,
    BitemporalPatch,
    CellTopology,
    GateOccupancyInterval,
    GraphPatchBatch,
    TraceContext,
)
from telemetry_ops.proto.telemetry.v1 import cell_pb2
from telemetry_ops.verifier import CellInvariantVerifier

IntervalTuple = tuple[int, int | None, str]
AuditFormat = Literal["parquet", "jsonl"]

_LOCK_REGISTRY_GUARD = threading.Lock()
_PATH_LOCKS: dict[str, threading.RLock] = {}

_GATE_OCCUPANCY_ATTRS = frozenset({"gate_occupancy", "gate"})

_DDL_BATCHES = " ".join(
    (
        "CREATE TABLE IF NOT EXISTS applied_batches (",
        "batch_id VARCHAR PRIMARY KEY,",
        "ingest_ts_ms BIGINT NOT NULL,",
        "trace_id VARCHAR NOT NULL DEFAULT '',",
        "span_id VARCHAR NOT NULL DEFAULT '',",
        "patch_count BIGINT NOT NULL DEFAULT 0)",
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

_DDL_PATCHES = " ".join(
    (
        "CREATE TABLE IF NOT EXISTS batch_patches (",
        "batch_id VARCHAR NOT NULL,",
        "patch_idx BIGINT NOT NULL,",
        "ingest_ts_ms BIGINT NOT NULL,",
        "entity_id VARCHAR NOT NULL,",
        "attribute VARCHAR NOT NULL,",
        "value_json VARCHAR NOT NULL,",
        "valid_from_ms BIGINT NOT NULL,",
        "valid_to_ms BIGINT,",
        "op VARCHAR NOT NULL,",
        "PRIMARY KEY (batch_id, patch_idx))",
    )
)

_AUDIT_COLUMNS: tuple[str, ...] = (
    "edge_id",
    "entity_id",
    "attribute",
    "value_json",
    "valid_from_ms",
    "valid_to_ms",
    "tx_from_ms",
    "tx_to_ms",
    "batch_id",
    "ingest_ts_ms",
    "trace_id",
    "span_id",
    "patch_count",
)

_AUDIT_EXPORT_SQL = " ".join(
    (
        "SELECT",
        "e.edge_id, e.entity_id, e.attribute, e.value_json,",
        "e.valid_from_ms, e.valid_to_ms, e.tx_from_ms, e.tx_to_ms,",
        "e.batch_id, b.ingest_ts_ms,",
        "COALESCE(b.trace_id, '') AS trace_id,",
        "COALESCE(b.span_id, '') AS span_id,",
        "COALESCE(b.patch_count, 0) AS patch_count",
        "FROM bitemporal_edges AS e",
        "LEFT JOIN applied_batches AS b ON e.batch_id = b.batch_id",
        "ORDER BY e.tx_from_ms ASC, e.batch_id ASC, e.entity_id ASC,",
        "e.attribute ASC, e.valid_from_ms ASC, e.edge_id ASC",
    )
)


def _lock_for_db_path(db_path: str) -> threading.RLock:
    """Return a per-path RLock for file DBs or a fresh lock for :memory:."""
    if db_path == ":memory:":
        return threading.RLock()
    key = str(Path(db_path).expanduser().resolve())
    with _LOCK_REGISTRY_GUARD:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PATH_LOCKS[key] = lock
        return lock


def _extract_gate_id(value_json: str) -> int | None:
    """Parse an integer gate_id from a JSON scalar or object payload."""
    try:
        parsed = json.loads(value_json)
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, bool):
        return None
    if isinstance(parsed, int):
        return parsed
    if isinstance(parsed, dict):
        raw_gate = parsed.get("gate_id")
        if isinstance(raw_gate, int) and not isinstance(raw_gate, bool):
            return raw_gate
    return None


class BitemporalGraphStore:
    """Half-open bitemporal state ledger supporting retroactive splits."""

    def __init__(
        self,
        db_path: str = ":memory:",
        *,
        topology: CellTopology | None = None,
    ) -> None:
        self._db_path = db_path
        self._lock = _lock_for_db_path(db_path)
        self._topology = topology or CellTopology()
        self._verifier = CellInvariantVerifier(self._topology)
        with self._lock:
            self._conn: Any = duckdb.connect(database=db_path)
            self._conn.execute(_DDL_BATCHES)
            self._conn.execute(_DDL_EDGES)
            self._conn.execute(_DDL_PATCHES)
            self._migrate_schema()
            row = self._conn.execute(
                "SELECT COALESCE(MAX(edge_id), 0) FROM bitemporal_edges"
            ).fetchone()
            self._next_edge_id: int = int(row[0]) + 1 if row is not None else 1

    def _migrate_schema(self) -> None:
        """Idempotently migrate v0.1.0 applied_batches via PRAGMA table_info."""
        rows = self._conn.execute(
            "PRAGMA table_info('applied_batches')"
        ).fetchall()
        existing_cols = {str(row[1]) for row in rows}
        migrations: tuple[tuple[str, str], ...] = (
            ("trace_id", "VARCHAR DEFAULT ''"),
            ("span_id", "VARCHAR DEFAULT ''"),
            ("patch_count", "BIGINT DEFAULT 0"),
        )
        for col_name, col_type in migrations:
            if col_name not in existing_cols:
                self._conn.execute(
                    f"ALTER TABLE applied_batches ADD COLUMN {col_name} {col_type}"
                )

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
        with self._lock:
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

    def _supersede_edge(
        self,
        edge_id: int,
        tx_to_ms: int,
        old_tx_from_ms: int | None = None,
    ) -> None:
        if old_tx_from_ms is not None and old_tx_from_ms == tx_to_ms:
            self._conn.execute(
                "DELETE FROM bitemporal_edges WHERE edge_id = ?",
                [edge_id],
            )
            return
        self._conn.execute(
            "UPDATE bitemporal_edges SET tx_to_ms = ? WHERE edge_id = ?",
            [tx_to_ms, edge_id],
        )

    def _coalesce_adjacent(
        self,
        entity_id: str,
        attribute: str,
        ingest_ts_ms: int,
        batch_id: str,
    ) -> None:
        """Merge touching active intervals sharing identical value_json."""
        sql = " ".join(
            (
                "SELECT edge_id, valid_from_ms, valid_to_ms,",
                "value_json, tx_from_ms",
                "FROM bitemporal_edges",
                "WHERE entity_id = ? AND attribute = ?",
                "AND tx_to_ms IS NULL",
                "ORDER BY valid_from_ms ASC, edge_id ASC",
            )
        )
        rows = self._conn.execute(sql, [entity_id, attribute]).fetchall()
        if len(rows) < 2:
            return

        groups: list[list[tuple[int, int, int | None, str, int]]] = []
        for raw_eid, raw_vf, raw_vt, raw_val, raw_tx in rows:
            item = (
                int(raw_eid),
                int(raw_vf),
                None if raw_vt is None else int(raw_vt),
                str(raw_val),
                int(raw_tx),
            )
            if (
                groups
                and groups[-1][-1][2] is not None
                and groups[-1][-1][2] == item[1]
                and groups[-1][-1][3] == item[3]
            ):
                groups[-1].append(item)
            else:
                groups.append([item])

        for group in groups:
            if len(group) < 2:
                continue
            for eid, _vf, _vt, _val, tx_from in group:
                self._supersede_edge(eid, ingest_ts_ms, tx_from)
            self._insert_edge(
                entity_id=entity_id,
                attribute=attribute,
                value_json=group[0][3],
                valid_from_ms=group[0][1],
                valid_to_ms=group[-1][2],
                tx_from_ms=ingest_ts_ms,
                batch_id=batch_id,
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
                    "SELECT edge_id, valid_from_ms, valid_to_ms,",
                    "value_json, tx_from_ms",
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
                    "SELECT edge_id, valid_from_ms, valid_to_ms,",
                    "value_json, tx_from_ms",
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

        for edge_id, old_from, old_to, old_val, old_tx_from in overlaps:
            self._supersede_edge(int(edge_id), ingest_ts_ms, int(old_tx_from))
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
        self._coalesce_adjacent(
            patch.entity_id, patch.attribute, ingest_ts_ms, batch_id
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
                "SELECT edge_id, valid_from_ms, valid_to_ms,",
                "value_json, tx_from_ms",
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

        for edge_id, old_from, _old_to, old_val, old_tx_from in rows:
            self._supersede_edge(int(edge_id), ingest_ts_ms, int(old_tx_from))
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

    def _apply_single_patch(
        self,
        patch: BitemporalPatch,
        ingest_ts_ms: int,
        batch_id: str,
    ) -> None:
        if patch.op == "UPSERT":
            self._apply_upsert(patch, ingest_ts_ms, batch_id)
        elif patch.op == "CLOSE_INTERVAL":
            self._apply_close_interval(patch, ingest_ts_ms, batch_id)
        else:
            raise ValueError(f"Unsupported patch op: {patch.op}")

    def _rebuild_key_canonical(
        self,
        entity_id: str,
        attribute: str,
    ) -> None:
        """Rebuild bitemporal_edges for (entity_id, attribute) in canonical order."""
        sql = " ".join(
            (
                "SELECT batch_id, ingest_ts_ms, value_json,",
                "valid_from_ms, valid_to_ms, op",
                "FROM batch_patches",
                "WHERE entity_id = ? AND attribute = ?",
                "ORDER BY ingest_ts_ms ASC, batch_id ASC, patch_idx ASC",
            )
        )
        rows = self._conn.execute(sql, [entity_id, attribute]).fetchall()
        self._conn.execute(
            "DELETE FROM bitemporal_edges WHERE entity_id = ? AND attribute = ?",
            [entity_id, attribute],
        )
        for bid, ing_ts, val_json, v_from, v_to, op_str in rows:
            op_lit: Literal["UPSERT", "CLOSE_INTERVAL"] = (
                "CLOSE_INTERVAL" if str(op_str) == "CLOSE_INTERVAL" else "UPSERT"
            )
            patch = BitemporalPatch(
                entity_id=entity_id,
                attribute=attribute,
                value_json=str(val_json),
                valid_from_ms=int(v_from),
                valid_to_ms=None if v_to is None else int(v_to),
                op=op_lit,
            )
            self._apply_single_patch(patch, int(ing_ts), str(bid))

    def _verify_gate_occupancy_invariants(
        self,
        affected_attrs: set[str],
    ) -> None:
        """Fail-closed INV-05 Z3 verification before committing gate mutations."""
        checked = affected_attrs & _GATE_OCCUPANCY_ATTRS
        for attr in sorted(checked):
            sql = " ".join(
                (
                    "SELECT entity_id, value_json, valid_from_ms, valid_to_ms",
                    "FROM bitemporal_edges",
                    "WHERE attribute = ? AND tx_to_ms IS NULL",
                    "AND valid_to_ms IS NOT NULL",
                    "ORDER BY valid_from_ms ASC, entity_id ASC",
                )
            )
            rows = self._conn.execute(sql, [attr]).fetchall()
            intervals: list[GateOccupancyInterval] = []
            for entity_id, val_json, v_from, v_to in rows:
                gate_id = _extract_gate_id(str(val_json))
                if gate_id is None or gate_id < 1:
                    continue
                intervals.append(
                    GateOccupancyInterval(
                        gate_id=gate_id,
                        tote_id=str(entity_id),
                        valid_from_ms=int(v_from),
                        valid_to_ms=int(v_to),
                    )
                )
            if not intervals:
                continue
            verdict = self._verifier.verify_gate_occupancy(intervals)
            if not verdict.sat:
                core = ", ".join(verdict.unsat_core)
                raise ValueError(
                    f"INV-05 gate occupancy verification failed: {core}"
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
        *,
        traceparent: str = "",
    ) -> bool:
        """Atomically apply a batch of patches; return False if duplicate."""
        if not batch_id.strip():
            raise ValueError("batch_id must not be blank")
        if ingest_ts_ms < 0:
            raise ValueError("ingest_ts_ms must be non-negative")

        trace_id = ""
        span_id = ""
        if traceparent.strip():
            ctx = TraceContext.from_traceparent(traceparent)
            trace_id = ctx.trace_id
            span_id = ctx.span_id

        with self._lock:
            existing = self._conn.execute(
                "SELECT 1 FROM applied_batches WHERE batch_id = ?",
                [batch_id],
            ).fetchone()
            if existing is not None:
                return False

            affected: set[tuple[str, str]] = {
                (p.entity_id, p.attribute) for p in patches
            }
            self._conn.execute("BEGIN TRANSACTION")
            try:
                needs_rebuild: set[tuple[str, str]] = set()
                for entity_id, attribute in affected:
                    max_row = self._conn.execute(
                        " ".join(
                            (
                                "SELECT MAX(tx_from_ms), COUNT(*)",
                                "FROM bitemporal_edges",
                                "WHERE entity_id = ? AND attribute = ?",
                            )
                        ),
                        [entity_id, attribute],
                    ).fetchone()
                    max_tx = (
                        None
                        if max_row is None or max_row[0] is None
                        else int(max_row[0])
                    )
                    if max_tx is not None and ingest_ts_ms <= max_tx:
                        patch_cnt_row = self._conn.execute(
                            " ".join(
                                (
                                    "SELECT COUNT(*) FROM batch_patches",
                                    "WHERE entity_id = ? AND attribute = ?",
                                )
                            ),
                            [entity_id, attribute],
                        ).fetchone()
                        if patch_cnt_row and int(patch_cnt_row[0]) > 0:
                            needs_rebuild.add((entity_id, attribute))

                for patch_idx, patch in enumerate(patches):
                    self._conn.execute(
                        " ".join(
                            (
                                "INSERT INTO batch_patches (",
                                "batch_id, patch_idx, ingest_ts_ms,",
                                "entity_id, attribute, value_json,",
                                "valid_from_ms, valid_to_ms, op",
                                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            )
                        ),
                        [
                            batch_id,
                            patch_idx,
                            ingest_ts_ms,
                            patch.entity_id,
                            patch.attribute,
                            patch.value_json,
                            patch.valid_from_ms,
                            patch.valid_to_ms,
                            patch.op,
                        ],
                    )
                    if (patch.entity_id, patch.attribute) not in needs_rebuild:
                        self._apply_single_patch(patch, ingest_ts_ms, batch_id)

                for entity_id, attribute in sorted(needs_rebuild):
                    self._rebuild_key_canonical(entity_id, attribute)

                max_check_ts = ingest_ts_ms
                for entity_id, attribute in affected:
                    row_tx = self._conn.execute(
                        " ".join(
                            (
                                "SELECT COALESCE(MAX(tx_from_ms), ?)",
                                "FROM bitemporal_edges",
                                "WHERE entity_id = ? AND attribute = ?",
                            )
                        ),
                        [ingest_ts_ms, entity_id, attribute],
                    ).fetchone()
                    check_ts = (
                        max(max_check_ts, int(row_tx[0]))
                        if row_tx is not None
                        else max_check_ts
                    )
                    self._assert_non_overlapping(entity_id, attribute, check_ts)

                self._verify_gate_occupancy_invariants(
                    {attr for _ent, attr in affected}
                )

                self._conn.execute(
                    " ".join(
                        (
                            "INSERT INTO applied_batches (",
                            "batch_id, ingest_ts_ms, trace_id,",
                            "span_id, patch_count",
                            ") VALUES (?, ?, ?, ?, ?)",
                        )
                    ),
                    [batch_id, ingest_ts_ms, trace_id, span_id, len(patches)],
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return True

    def apply_patch_batch(
        self,
        batch: cell_pb2.GraphPatchBatch
        | GraphPatchBatch
        | codec.DecodedPatchBatch,
    ) -> bool:
        """Apply a Protobuf, Pydantic, or decoded GraphPatchBatch atomically."""
        if isinstance(batch, cell_pb2.GraphPatchBatch):
            decoded = codec.graph_patch_batch_from_proto(batch)
            return self.apply_batch(
                batch_id=decoded.batch_id,
                ingest_ts_ms=decoded.ingest_ts_ms,
                patches=decoded.patches,
                traceparent=decoded.traceparent,
            )
        return self.apply_batch(
            batch_id=batch.batch_id,
            ingest_ts_ms=batch.ingest_ts_ms,
            patches=batch.patches,
            traceparent=batch.traceparent,
        )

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
        with self._lock:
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
        with self._lock:
            rows = self._conn.execute(
                sql,
                [entity_id, attribute, tx_ts_ms, tx_ts_ms],
            ).fetchall()
        return [
            (int(vf), None if vt is None else int(vt), str(val))
            for vf, vt, val in rows
        ]

    def export_audit_log(
        self,
        output_dir: Path | str,
        *,
        fmt: AuditFormat = "parquet",
    ) -> AuditExportReceipt:
        """Export deterministic audit log as zstd Parquet or canonical JSONL."""
        if fmt not in {"parquet", "jsonl"}:
            raise ValueError(f"Unsupported audit export format: {fmt}")
        out_root = Path(output_dir)
        out_root.mkdir(parents=True, exist_ok=True)
        filename = (
            "bitemporal_audit.parquet"
            if fmt == "parquet"
            else "bitemporal_audit.jsonl"
        )
        target = out_root / filename

        with self._lock:
            rows = self._conn.execute(_AUDIT_EXPORT_SQL).fetchall()
            if fmt == "jsonl":
                lines = [
                    json.dumps(
                        dict(zip(_AUDIT_COLUMNS, row, strict=True)),
                        sort_keys=True,
                        separators=(",", ":"),
                        ensure_ascii=True,
                    )
                    for row in rows
                ]
                payload = ("\n".join(lines) + ("\n" if lines else "")).encode(
                    "utf-8"
                )
                target.write_bytes(payload)
            else:
                escaped = str(target.resolve()).replace("'", "''")
                copy_sql = (
                    f"COPY ({_AUDIT_EXPORT_SQL}) TO '{escaped}' "
                    "(FORMAT PARQUET, COMPRESSION ZSTD)"
                )
                self._conn.execute(copy_sql)
                payload = target.read_bytes()

        digest = hashlib.sha256(payload).hexdigest()
        return AuditExportReceipt(
            filename=filename,
            fmt=fmt,
            row_count=len(rows),
            sha256=digest,
            byte_size=len(payload),
        )
