"""FEAT-030 fin_stream profile: models, Z3 QF_LIA verifier, codec, DuckDB."""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from types import TracebackType
from typing import Any

import duckdb
import z3
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from telemetry_ops.proto.telemetry.v1 import fin_stream_pb2
from telemetry_ops.reporting import export_fin_stream_report

_STRICT_CONFIG = ConfigDict(
    extra="forbid",
    frozen=True,
    allow_inf_nan=False,
)

_FIN_TICK_COLUMNS: tuple[str, ...] = (
    "symbol",
    "seq_no",
    "event_ts_ms",
    "bid_ticks",
    "ask_ticks",
    "bid_qty",
    "ask_qty",
    "tick_size_minor",
)

_TIMEOUT_LABEL = "FIN-STR-TIMEOUT"
_JOINT_UNSAT_LABEL = "FIN-STR-JOINT-UNSAT"

_LOCK_REGISTRY_GUARD = threading.Lock()
_PATH_LOCKS: dict[str, threading.RLock] = {}

_DDL_FIN_STREAM_TICKS = " ".join(
    (
        "CREATE TABLE IF NOT EXISTS fin_stream_ticks (",
        "symbol VARCHAR NOT NULL,",
        "seq_no BIGINT NOT NULL,",
        "event_ts_ms BIGINT NOT NULL,",
        "bid_ticks BIGINT NOT NULL,",
        "ask_ticks BIGINT NOT NULL,",
        "bid_qty BIGINT NOT NULL,",
        "ask_qty BIGINT NOT NULL,",
        "tick_size_minor BIGINT NOT NULL,",
        "PRIMARY KEY (symbol, seq_no))",
    )
)

_INSERT_TICK_SQL = " ".join(
    (
        "INSERT INTO fin_stream_ticks (",
        "symbol, seq_no, event_ts_ms, bid_ticks, ask_ticks,",
        "bid_qty, ask_qty, tick_size_minor",
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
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


class FinStreamTick(BaseModel):
    """Single top-of-book market tick in integer ticks and minor units."""

    model_config = _STRICT_CONFIG

    symbol: str = Field(min_length=1, max_length=32)
    seq_no: int = Field(ge=1)
    event_ts_ms: int = Field(ge=0)
    bid_ticks: int = Field(ge=1)
    ask_ticks: int = Field(ge=1)
    bid_qty: int = Field(default=1, ge=0)
    ask_qty: int = Field(default=1, ge=0)
    tick_size_minor: int = Field(default=1, ge=1)

    @field_validator("symbol")
    @classmethod
    def _validate_symbol(cls, value: str) -> str:
        """Reject empty or whitespace-only ticker symbols."""
        if not value.strip():
            raise ValueError("symbol must not be blank")
        return value

    @model_validator(mode="after")
    def _validate_spread(self) -> FinStreamTick:
        """Enforce FEAT-030 uncrossed tick spread (bid_ticks <= ask_ticks)."""
        if self.bid_ticks > self.ask_ticks:
            msg = (
                f"Crossed tick: bid_ticks ({self.bid_ticks}) "
                f"> ask_ticks ({self.ask_ticks})"
            )
            raise ValueError(msg)
        return self

    @property
    def spread_ticks(self) -> int:
        """Return non-negative integer spread in ticks."""
        return self.ask_ticks - self.bid_ticks

    @property
    def mid_ticks_x2(self) -> int:
        """Return exact 2x mid-price in ticks to avoid float rounding."""
        return self.bid_ticks + self.ask_ticks


class DoubleEntryLeg(BaseModel):
    """Single double-entry accounting leg denominated in integer minor units."""

    model_config = _STRICT_CONFIG

    account: str = Field(min_length=1, max_length=64)
    debit_minor: int = Field(default=0, ge=0)
    credit_minor: int = Field(default=0, ge=0)

    @field_validator("account")
    @classmethod
    def _validate_account(cls, value: str) -> str:
        """Reject empty or whitespace-only account names."""
        if not value.strip():
            raise ValueError("account must not be blank")
        return value


class FinStreamVerdict(BaseModel):
    """Bounded Z3 QF_LIA verification verdict with tracked unsat core."""

    model_config = _STRICT_CONFIG

    sat: bool
    violated_invariants: list[str] = Field(default_factory=list)
    unsat_core: list[str] = Field(default_factory=list)
    solver_ms: float = Field(ge=0.0)
    timeout_ms: int = Field(ge=1, le=250)


class FinStreamRejectedTick(BaseModel):
    """Stream rejection entry linking tick index, tick, and Z3 verdict."""

    model_config = _STRICT_CONFIG

    index: int = Field(ge=0)
    tick: FinStreamTick
    verdict: FinStreamVerdict


class FinStreamBatchResult(BaseModel):
    """Outcome of verifying an ordered sequence of FinStreamTick events."""

    model_config = _STRICT_CONFIG

    valid: bool
    accepted: list[FinStreamTick] = Field(default_factory=list)
    rejected: list[FinStreamRejectedTick] = Field(default_factory=list)
    verdicts: list[FinStreamVerdict] = Field(default_factory=list)


def _encode_double_entry_invariants(
    solver: Any,
    legs: Sequence[DoubleEntryLeg],
) -> list[tuple[str, Any]]:
    """Encode FIN-STR-04 double-entry conservation and non-negativity."""
    if not legs:
        return [
            ("FIN-STR-04_non_negative_legs", z3.BoolVal(True)),
            ("FIN-STR-04_double_entry_balance", z3.BoolVal(True)),
        ]

    debit_vars: list[Any] = []
    credit_vars: list[Any] = []
    non_neg_clauses: list[Any] = []

    for idx, leg in enumerate(legs):
        d_var = z3.Int(f"leg_debit_{idx}")
        c_var = z3.Int(f"leg_credit_{idx}")
        solver.add(
            d_var == leg.debit_minor,
            c_var == leg.credit_minor,
        )
        debit_vars.append(d_var)
        credit_vars.append(c_var)
        non_neg_clauses.append(d_var >= 0)
        non_neg_clauses.append(c_var >= 0)

    return [
        ("FIN-STR-04_non_negative_legs", z3.And(*non_neg_clauses)),
        (
            "FIN-STR-04_double_entry_balance",
            z3.Sum(debit_vars) == z3.Sum(credit_vars),
        ),
    ]


class FinStreamInvariantVerifier:
    """Bounded Z3 QF_LIA verifier enforcing FEAT-030 FIN-STR-01..04."""

    def __init__(
        self,
        max_jump_bps: int = 500,
        timeout_ms: int = 250,
    ) -> None:
        if isinstance(max_jump_bps, bool) or not (1 <= max_jump_bps <= 10_000):
            raise ValueError("max_jump_bps must be in [1, 10000]")
        if isinstance(timeout_ms, bool) or not (1 <= timeout_ms <= 250):
            raise ValueError("timeout_ms must be in [1, 250]")
        self._max_jump_bps = max_jump_bps
        self._timeout_ms = timeout_ms

    @property
    def max_jump_bps(self) -> int:
        """Return configured integer basis-point fat-finger ceiling."""
        return self._max_jump_bps

    @property
    def timeout_ms(self) -> int:
        """Return configured bounded Z3 solver timeout in milliseconds."""
        return self._timeout_ms

    def _new_solver(self) -> Any:
        """Create a fresh bounded QF_LIA solver with tracked unsat cores."""
        solver = z3.SolverFor("QF_LIA")
        solver.set("timeout", self._timeout_ms)
        solver.set("unsat_core", True)
        solver.set("core.minimize", True)
        return solver

    def _evaluate_invariants(
        self,
        solver: Any,
        invariants: Sequence[tuple[str, Any]],
        started: float,
    ) -> FinStreamVerdict:
        """Check invariants jointly and extract deterministic tracked cores."""
        solver.push()
        for label, expr in invariants:
            solver.assert_and_track(expr, label)
        overall = solver.check()

        if overall == z3.sat:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return FinStreamVerdict(
                sat=True,
                violated_invariants=[],
                unsat_core=[],
                solver_ms=elapsed_ms,
                timeout_ms=self._timeout_ms,
            )

        if overall == z3.unknown:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return FinStreamVerdict(
                sat=False,
                violated_invariants=[_TIMEOUT_LABEL],
                unsat_core=[_TIMEOUT_LABEL],
                solver_ms=elapsed_ms,
                timeout_ms=self._timeout_ms,
            )

        primary_core = sorted(str(item) for item in solver.unsat_core())
        solver.pop()

        violated_set: set[str] = set()
        core_set: set[str] = set()

        for label, expr in invariants:
            solver.push()
            solver.assert_and_track(expr, label)
            sub_res = solver.check()
            if sub_res == z3.unsat:
                violated_set.add(label)
                sub_core = [str(item) for item in solver.unsat_core()]
                if sub_core:
                    core_set.update(sub_core)
                else:
                    core_set.add(label)
            elif sub_res == z3.unknown:
                violated_set.add(_TIMEOUT_LABEL)
                core_set.add(_TIMEOUT_LABEL)
            solver.pop()

        if not violated_set:
            fallback = primary_core or [_JOINT_UNSAT_LABEL]
            violated = list(fallback)
            core = list(fallback)
        else:
            violated = sorted(violated_set)
            core = sorted(core_set)

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        return FinStreamVerdict(
            sat=False,
            violated_invariants=violated,
            unsat_core=core,
            solver_ms=elapsed_ms,
            timeout_ms=self._timeout_ms,
        )

    def verify_double_entry(
        self,
        legs: Sequence[DoubleEntryLeg],
    ) -> FinStreamVerdict:
        """Verify FIN-STR-04 debit==credit conservation and non-negativity."""
        started = time.perf_counter()
        solver = self._new_solver()
        invariants = _encode_double_entry_invariants(solver, legs)
        return self._evaluate_invariants(solver, invariants, started)

    def verify_tick(
        self,
        tick: FinStreamTick,
        prev_tick: FinStreamTick | None = None,
        ledger_legs: Sequence[DoubleEntryLeg] | None = None,
    ) -> FinStreamVerdict:
        """Verify FIN-STR-01..04 invariants on a single tick in QF_LIA."""
        started = time.perf_counter()
        solver = self._new_solver()

        bid_var = z3.Int("bid_ticks")
        ask_var = z3.Int("ask_ticks")
        bid_qty_var = z3.Int("bid_qty")
        ask_qty_var = z3.Int("ask_qty")
        tick_size_var = z3.Int("tick_size_minor")
        seq_var = z3.Int("seq_no")
        ts_var = z3.Int("event_ts_ms")

        solver.add(
            bid_var == tick.bid_ticks,
            ask_var == tick.ask_ticks,
            bid_qty_var == tick.bid_qty,
            ask_qty_var == tick.ask_qty,
            tick_size_var == tick.tick_size_minor,
            seq_var == tick.seq_no,
            ts_var == tick.event_ts_ms,
        )

        invariants: list[tuple[str, Any]] = [
            (
                "FIN-STR-01_uncrossed_book",
                z3.And(
                    bid_var >= 1,
                    ask_var >= 1,
                    bid_var <= ask_var,
                    bid_qty_var >= 0,
                    ask_qty_var >= 0,
                    tick_size_var >= 1,
                ),
            ),
        ]

        if prev_tick is not None:
            prev_seq_var = z3.Int("prev_seq_no")
            prev_ts_var = z3.Int("prev_event_ts_ms")
            prev_bid_var = z3.Int("prev_bid_ticks")
            prev_ask_var = z3.Int("prev_ask_ticks")
            prev_mid_x2_var = z3.Int("prev_mid_ticks_x2")
            curr_mid_x2_var = z3.Int("curr_mid_ticks_x2")

            solver.add(
                prev_seq_var == prev_tick.seq_no,
                prev_ts_var == prev_tick.event_ts_ms,
                prev_bid_var == prev_tick.bid_ticks,
                prev_ask_var == prev_tick.ask_ticks,
                prev_mid_x2_var == prev_bid_var + prev_ask_var,
                curr_mid_x2_var == bid_var + ask_var,
            )

            invariants.append(
                (
                    "FIN-STR-02_monotonic_seq",
                    z3.And(seq_var >= 1, seq_var > prev_seq_var),
                )
            )
            invariants.append(
                (
                    "FIN-STR-02_monotonic_ts",
                    z3.And(ts_var >= 0, ts_var >= prev_ts_var),
                )
            )

            bps_cap = self._max_jump_bps
            invariants.append(
                (
                    "FIN-STR-03_fat_finger_jump",
                    z3.And(
                        prev_mid_x2_var > 0,
                        (curr_mid_x2_var - prev_mid_x2_var) * 10_000
                        <= bps_cap * prev_mid_x2_var,
                        (prev_mid_x2_var - curr_mid_x2_var) * 10_000
                        <= bps_cap * prev_mid_x2_var,
                    ),
                )
            )
        else:
            invariants.append(
                (
                    "FIN-STR-02_valid_seq_ts",
                    z3.And(seq_var >= 1, ts_var >= 0),
                )
            )

        if ledger_legs is not None:
            invariants.extend(
                _encode_double_entry_invariants(solver, ledger_legs)
            )

        return self._evaluate_invariants(solver, invariants, started)

    def verify_stream(
        self,
        ticks: Sequence[FinStreamTick],
    ) -> FinStreamBatchResult:
        """Verify ticks per symbol without advancing baseline on rejection."""
        last_by_symbol: dict[str, FinStreamTick] = {}
        accepted: list[FinStreamTick] = []
        rejected: list[FinStreamRejectedTick] = []
        verdicts: list[FinStreamVerdict] = []

        for idx, tick in enumerate(ticks):
            prev = last_by_symbol.get(tick.symbol)
            verdict = self.verify_tick(tick, prev_tick=prev)
            verdicts.append(verdict)
            if verdict.sat:
                last_by_symbol[tick.symbol] = tick
                accepted.append(tick)
            else:
                rejected.append(
                    FinStreamRejectedTick(
                        index=idx,
                        tick=tick,
                        verdict=verdict,
                    )
                )

        return FinStreamBatchResult(
            valid=len(rejected) == 0,
            accepted=accepted,
            rejected=rejected,
            verdicts=verdicts,
        )


def fin_tick_to_proto(tick: FinStreamTick) -> fin_stream_pb2.FinStreamTick:
    """Serialize FinStreamTick to Protobuf Edition 2023 FinStreamTick."""
    return fin_stream_pb2.FinStreamTick(
        symbol=tick.symbol,
        seq_no=tick.seq_no,
        event_ts_ms=tick.event_ts_ms,
        bid_ticks=tick.bid_ticks,
        ask_ticks=tick.ask_ticks,
        bid_qty=tick.bid_qty,
        ask_qty=tick.ask_qty,
        tick_size_minor=tick.tick_size_minor,
    )


def fin_tick_from_proto(proto: fin_stream_pb2.FinStreamTick) -> FinStreamTick:
    """Deserialize and strictly validate Edition 2023 FinStreamTick proto."""
    for field_name in _FIN_TICK_COLUMNS:
        if not proto.HasField(field_name):
            msg = f"Missing required FinStreamTick proto field: {field_name}"
            raise ValueError(msg)

    return FinStreamTick(
        symbol=proto.symbol,
        seq_no=proto.seq_no,
        event_ts_ms=proto.event_ts_ms,
        bid_ticks=proto.bid_ticks,
        ask_ticks=proto.ask_ticks,
        bid_qty=proto.bid_qty,
        ask_qty=proto.ask_qty,
        tick_size_minor=proto.tick_size_minor,
    )


class FinStreamStore:
    """Thread-locked DuckDB producer matching fin-ops FinStreamAdapter."""

    def __init__(self, db_path: Path | str = ":memory:") -> None:
        raw_path = str(db_path)
        if raw_path == ":memory:":
            resolved = ":memory:"
        else:
            target = Path(db_path).expanduser()
            target.parent.mkdir(parents=True, exist_ok=True)
            resolved = str(target)

        self._db_path = resolved
        self._lock = _lock_for_db_path(resolved)
        self._closed = False

        with self._lock:
            self._conn: Any = duckdb.connect(database=resolved)
            self._conn.execute(_DDL_FIN_STREAM_TICKS)
            self._verify_table_schema()

    def _verify_table_schema(self) -> None:
        """Verify fin_stream_ticks matches the exact 8-column contract."""
        rows = self._conn.execute(
            "PRAGMA table_info('fin_stream_ticks')"
        ).fetchall()
        columns = tuple(str(row[1]) for row in rows)
        if columns != _FIN_TICK_COLUMNS:
            msg = (
                "Incompatible fin_stream_ticks schema; "
                f"expected {_FIN_TICK_COLUMNS}, got {columns}"
            )
            raise RuntimeError(msg)

    @property
    def db_path(self) -> str:
        """Return resolved DuckDB path string."""
        return self._db_path

    def close(self) -> None:
        """Close the underlying DuckDB connection idempotently."""
        with self._lock:
            if not self._closed:
                self._conn.close()
                self._closed = True

    def __enter__(self) -> FinStreamStore:
        """Enter context manager returning this store."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Exit context manager and close DuckDB connection."""
        self.close()

    def append_ticks(self, ticks: Sequence[FinStreamTick]) -> int:
        """Insert a sequence of validated FinStreamTick rows atomically."""
        if not ticks:
            return 0
        rows = [
            (
                t.symbol,
                t.seq_no,
                t.event_ts_ms,
                t.bid_ticks,
                t.ask_ticks,
                t.bid_qty,
                t.ask_qty,
                t.tick_size_minor,
            )
            for t in ticks
        ]
        with self._lock:
            self._conn.execute("BEGIN TRANSACTION")
            try:
                self._conn.executemany(_INSERT_TICK_SQL, rows)
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return len(rows)

    def query_ticks(
        self,
        *,
        symbol: str | None = None,
        start_ts_ms: int | None = None,
        end_ts_ms: int | None = None,
    ) -> list[FinStreamTick]:
        """Query ticks in canonical FinStreamAdapter ordering."""
        clauses: list[str] = []
        params: list[Any] = []
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol)
        if start_ts_ms is not None:
            clauses.append("event_ts_ms >= ?")
            params.append(start_ts_ms)
        if end_ts_ms is not None:
            clauses.append("event_ts_ms <= ?")
            params.append(end_ts_ms)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql_parts = [
            "SELECT symbol, seq_no, event_ts_ms, bid_ticks, ask_ticks,",
            "bid_qty, ask_qty, tick_size_minor",
            "FROM fin_stream_ticks",
        ]
        if where_sql:
            sql_parts.append(where_sql)
        sql_parts.append("ORDER BY symbol ASC, seq_no ASC, event_ts_ms ASC")
        query = " ".join(sql_parts)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()

        return [
            FinStreamTick(
                symbol=str(row[0]),
                seq_no=int(row[1]),
                event_ts_ms=int(row[2]),
                bid_ticks=int(row[3]),
                ask_ticks=int(row[4]),
                bid_qty=int(row[5]),
                ask_qty=int(row[6]),
                tick_size_minor=int(row[7]),
            )
            for row in rows
        ]

    def count_ticks(self) -> int:
        """Return total number of stored fin_stream_ticks rows."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM fin_stream_ticks"
            ).fetchone()
        return int(row[0]) if row is not None else 0


def _sample_ticks() -> list[FinStreamTick]:
    """Build deterministic nominal sample ticks for CLI --seed-sample."""
    return [
        FinStreamTick(
            symbol="ACME",
            seq_no=1,
            event_ts_ms=1_000,
            bid_ticks=100,
            ask_ticks=101,
            bid_qty=10,
            ask_qty=12,
            tick_size_minor=1,
        ),
        FinStreamTick(
            symbol="ACME",
            seq_no=2,
            event_ts_ms=2_000,
            bid_ticks=101,
            ask_ticks=102,
            bid_qty=11,
            ask_qty=14,
            tick_size_minor=1,
        ),
        FinStreamTick(
            symbol="BETA",
            seq_no=1,
            event_ts_ms=1_500,
            bid_ticks=50,
            ask_ticks=51,
            bid_qty=8,
            ask_qty=9,
            tick_size_minor=1,
        ),
        FinStreamTick(
            symbol="BETA",
            seq_no=2,
            event_ts_ms=2_500,
            bid_ticks=51,
            ask_ticks=52,
            bid_qty=7,
            ask_qty=10,
            tick_size_minor=1,
        ),
    ]


def _default_cli_db_path() -> str:
    """Resolve default CLI DuckDB path from env or local data directory."""
    env_val = os.environ.get("TELEMETRY_FIN_STREAM_DB_PATH", "").strip()
    return env_val if env_val else "data/fin_stream.duckdb"


def _build_arg_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for telemetry_ops.fin_stream."""
    parser = argparse.ArgumentParser(
        prog="python -m telemetry_ops.fin_stream",
        description="FEAT-030 fin_stream DuckDB producer and Z3 verifier CLI.",
    )
    parser.add_argument(
        "--db-path",
        default=_default_cli_db_path(),
        help="Path to the fin_stream DuckDB database file.",
    )
    parser.add_argument(
        "--seed-sample",
        action="store_true",
        help="Seed deterministic sample FinStreamTick rows into DuckDB.",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify stored ticks against Z3 QF_LIA FIN-STR-01..03.",
    )
    return parser


def _load_ticks_read_only(db_path: Path) -> list[FinStreamTick]:
    """Read ticks strictly read_only=True from an existing DuckDB file."""
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        query = " ".join(
            (
                "SELECT symbol, seq_no, event_ts_ms, bid_ticks, ask_ticks,",
                "bid_qty, ask_qty, tick_size_minor",
                "FROM fin_stream_ticks",
                "ORDER BY symbol ASC, seq_no ASC, event_ts_ms ASC",
            )
        )
        rows = conn.execute(query).fetchall()
    finally:
        conn.close()
    return [
        FinStreamTick(
            symbol=str(row[0]),
            seq_no=int(row[1]),
            event_ts_ms=int(row[2]),
            bid_ticks=int(row[3]),
            ask_ticks=int(row[4]),
            bid_qty=int(row[5]),
            ask_qty=int(row[6]),
            tick_size_minor=int(row[7]),
        )
        for row in rows
    ]


def main(argv: Sequence[str] | None = None) -> int:
    """Run the fin_stream producer/verifier CLI and return an exit code."""
    parser = _build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    db_path = Path(args.db_path).expanduser()

    summary: dict[str, Any] = {"db_path": str(db_path)}

    if args.seed_sample:
        with FinStreamStore(db_path) as store:
            existing = {
                (t.symbol, t.seq_no) for t in store.query_ticks()
            }
            to_insert = [
                t
                for t in _sample_ticks()
                if (t.symbol, t.seq_no) not in existing
            ]
            inserted = store.append_ticks(to_insert)
            summary["seeded_count"] = inserted
            summary["total_ticks"] = store.count_ticks()

    if args.verify:
        if not db_path.is_file():
            summary["valid"] = False
            summary["error"] = "FIN_STREAM_DB_MISSING"
            print(json.dumps(summary, indent=2))
            return 1
        ticks = _load_ticks_read_only(db_path)
        verifier = FinStreamInvariantVerifier()
        result = verifier.verify_stream(ticks)
        summary["valid"] = result.valid
        summary["tick_count"] = len(ticks)
        summary["accepted_count"] = len(result.accepted)
        summary["rejected_count"] = len(result.rejected)
        print(json.dumps(summary, indent=2))
        return 0 if result.valid else 1

    if not args.seed_sample:
        report = export_fin_stream_report(db_path)
        print(report.model_dump_json(indent=2))
        return 0

    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
