# Changelog

All notable changes to `spanskikh/telemetry-ops` are documented in this file.

## [0.4.0] - 2026-12-18 — FEAT-030: Financial Stream Verification Surface

### Added
- `fin_stream` protobuf schema, Z3 `FIN-STR-01..04` invariants, DuckDB store, and read-only report (`76` offline tests).
- `pyproject.toml`, `src/telemetry_ops/__init__.py`, & `CHANGELOG.md`: Synchronized `CAPA-025` minor bump `0.3.0 -> 0.4.0`.

## [0.3.0] - 2026-12-15 — CR-052: Read-Only Bitemporal DuckDB Reporting Surface (FEAT-033)
### Objective & Risk Mitigated
- **Closed Residual Risk:** Added standardized `ClusterDomainReport` v1.0.0 read-only DuckDB exporter (`export_telemetry_report`) preventing accidental DB creation, write-lock contention, or byte mutation during operational reporting.
- **Traceability:** Change Request `CR-052` (`FEAT-033`, `CAPA-025`, `CAPA-022`).

### Added & Changed
- `src/telemetry_ops/reporting.py` & `tests/test_reporting.py` (`AC-04`): Repo-local `ClusterDomainReport` (`extra="forbid"`, `schema_version="1.0.0"`) and `export_telemetry_report()` querying `applied_batches`, `bitemporal_edges`, and `batch_patches` strictly with `read_only=True` and safe missing/empty-DB `WARN` fallback.
- `pyproject.toml`, `src/telemetry_ops/__init__.py`, & `CHANGELOG.md`: Synchronized `CAPA-025` minor bump `0.2.0 -> 0.3.0`.

### Verification Evidence
- `./scripts/run_logged.sh cr052_ruff -- .venv/bin/ruff check src tests`: `All checks passed!` (`EXIT_CODE: 0`).
- `./scripts/run_logged.sh cr052_mypy -- .venv/bin/mypy src tests --strict`: `Success: no issues found in 23 source files` (`EXIT_CODE: 0`).
- `.venv/bin/pytest -v -m "not integration"`: `47 passed, 2 deselected` (`EXIT_CODE: 0`).

## [0.2.0] - 2026-12-13 — CR-043: Gate Occupancy INV-05, ActuatorFsm & W3C Trace Propagation (FEAT-017, BUG-009, CAPA-001)
### Added
- **Additive Protobuf Edition 2023 Wire Extensions (`protos/telemetry/v1/cell.proto`):** Added `ActuatorAckStatus` enum, `ActuatorAck` message (plus `actuator_ack` oneof branch on `CellTelemetryEnvelope`), and W3C `traceparent` propagation across `GraphPatchBatch`, `CellTelemetryEnvelope`, and `ActuatorCommand`.
- **Deterministic Actuator State Machine (`src/telemetry_ops/actuator_fsm.py`):** Pure fail-closed `ActuatorFsm` enforcing `150 ms` interlock deadtime, `400 ms` ACK timeout, strict `command_id` matching, NACK/causal-inversion latching into `TIMEOUT_HALT`, late-ACK rejection while latched, and explicit operator `RESET` after `>= 150 ms`.
- **Z3 `QF_LIA` Gate Occupancy Exclusivity (`INV-05`, `src/telemetry_ops/verifier.py`):** Added `inv_gate_occupancy_exclusivity` and `verify_gate_occupancy()` rejecting overlapping half-open `[valid_from_ms, valid_to_ms)` gate windows across distinct totes and invalid topology gate IDs with `EMERGENCY_HALT`, while permitting touching windows and distinct gates.
- **5th Disjoint FastMCP Tool (`src/telemetry_ops/mcp_server.py`):** Registered `telemetry_verify_gate_occupancy` (100% read-only/offline, zero host paths, W3C `traceparent` echo) bringing the cluster total to 24 disjoint tools.
- **Deterministic Audit Export & Idempotent Schema Migration (`src/telemetry_ops/bitemporal_graph.py`):** Added per-path `threading.RLock` concurrency serialization (`BUG-009`), idempotent `PRAGMA table_info` v0.1.0 schema migration (`CAPA-001`: `trace_id`, `span_id`, `patch_count`), permutation-invariant out-of-order interval splitting/merging with fail-closed `INV-05` commit gating, and deterministic `export_audit_log()` supporting zstd Parquet and canonical JSONL with basename-only `AuditExportReceipt` + SHA-256 digests.
- **Frozen Domain Schemas (`src/telemetry_ops/models.py`):** Added `TraceContext` (W3C `traceparent` + OpenInference span kind + `from_env`), `GraphPatchBatch`, `GateOccupancyInterval`, `ActuatorAckStatus`, `ActuatorFsmState`, `ActuatorAck`, `ActuatorTransitionResult`, and `AuditExportReceipt`.

### Changed
- **Transport & Codec (`src/telemetry_ops/codec.py`, `src/telemetry_ops/transport.py`):** Wired `ActuatorAck`, per-cell `ActuatorFsm`, and W3C `traceparent` propagation end-to-end through `CellControlService.StreamCellControl` and `MqttGrpcBridge`.

## [0.1.0] - 2026-12-13 — CR-042: Cold-Chain Induction & Sorter Cell Baseline
### Added
- **Protobuf Edition 2023 & gRPC Contracts (`protos/telemetry/v1/cell.proto`):** Explicit field presence (`features.field_presence = EXPLICIT`) across `TelemetryFrame`, `ToteEvent`, `GraphPatchBatch`, `ActuatorCommand`, and bidirectional `CellControlService.StreamCellControl`.
- **Z3 SMT Safety Verifier (`src/telemetry_ops/verifier.py`):** Formal safety proofs (`250 ms` timeout, minimal `unsat_core` extraction) enforcing cold-chain excursion limits (`CHILLED` `[0, 4] C` <= 120 s; `FROZEN` `[-25, -18] C` <= 90 s), kinematic transit velocity bounds, diverter gate interlock deadtime (`>= 150 ms`), and monotonic clock-skew bounds (`<= 500 ms`) with strict fail-closed precedence (`EMERGENCY_HALT` > `QUARANTINE_DIVERT` > `BYPASS_HOLDING_LOOP` > `ROUTE_NORMAL` > `HEARTBEAT_OK`).
- **DuckDB Bitemporal Graph Ledger (`src/telemetry_ops/bitemporal_graph.py`):** Half-open `[valid_from_ms, valid_to_ms)` interval reconciliation, retroactive split handling, `(valid_ts_ms, tx_ts_ms)` time-travel queries, and `batch_id` idempotency.
- **Mosquitto MQTT Bridge & Seeded Chaos Harness (`src/telemetry_ops/transport.py`, `src/telemetry_ops/chaos.py`):** Localhost-bound Mosquitto 2.0 adapter (`127.0.0.1:18883`), fail-closed gRPC stream handler, and `Hypothesis` seeded fault injection (`CLOCK_SKEW`, `OUT_OF_ORDER`, `SENSOR_DROPOUT`, `DIVERTER_JAM`).
- **Disjoint FastMCP Server (`src/telemetry_ops/mcp_server.py`):** Four read-only/verifying `telemetry_*` tools (`telemetry_get_cell_topology`, `telemetry_verify_cell_state`, `telemetry_query_bitemporal_state`, `telemetry_run_chaos_simulation`).
