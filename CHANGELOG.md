# Changelog

All notable changes to `spanskikh/telemetry-ops` are documented in this file.

## [0.1.0] - 2026-12-13 — CR-042: Cold-Chain Induction & Sorter Cell Baseline
### Added
- **Protobuf Edition 2023 & gRPC Contracts (`protos/telemetry/v1/cell.proto`):** Explicit field presence (`features.field_presence = EXPLICIT`) across `TelemetryFrame`, `ToteEvent`, `GraphPatchBatch`, `ActuatorCommand`, and bidirectional `CellControlService.StreamCellControl`.
- **Z3 SMT Safety Verifier (`src/telemetry_ops/verifier.py`):** Formal safety proofs (`250 ms` timeout, minimal `unsat_core` extraction) enforcing cold-chain excursion limits (`CHILLED` `[0, 4] C` <= 120 s; `FROZEN` `[-25, -18] C` <= 90 s), kinematic transit velocity bounds, diverter gate interlock deadtime (`>= 150 ms`), and monotonic clock-skew bounds (`<= 500 ms`) with strict fail-closed precedence (`EMERGENCY_HALT` > `QUARANTINE_DIVERT` > `BYPASS_HOLDING_LOOP` > `ROUTE_NORMAL` > `HEARTBEAT_OK`).
- **DuckDB Bitemporal Graph Ledger (`src/telemetry_ops/bitemporal_graph.py`):** Half-open `[valid_from_ms, valid_to_ms)` interval reconciliation, retroactive split handling, `(valid_ts_ms, tx_ts_ms)` time-travel queries, and `batch_id` idempotency.
- **Mosquitto MQTT Bridge & Seeded Chaos Harness (`src/telemetry_ops/transport.py`, `src/telemetry_ops/chaos.py`):** Localhost-bound Mosquitto 2.0 adapter (`127.0.0.1:18883`), fail-closed gRPC stream handler, and `Hypothesis` seeded fault injection (`CLOCK_SKEW`, `OUT_OF_ORDER`, `SENSOR_DROPOUT`, `DIVERTER_JAM`).
- **Disjoint FastMCP Server (`src/telemetry_ops/mcp_server.py`):** Four read-only/verifying `telemetry_*` tools (`telemetry_get_cell_topology`, `telemetry_query_bitemporal_state`, `telemetry_verify_trace_invariants`, `telemetry_list_fault_profiles`).
