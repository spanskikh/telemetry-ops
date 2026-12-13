# Engineering Profile — `telemetry-ops`

> **Architectural Role:** AIoT Edge Telemetry & Neuro-Symbolic Cold-Chain Sorter Cell Verifier (`Protobuf Edition 2023` + `gRPC` + `MQTT` + `DuckDB` Bitemporal Ledger + `Z3` SMT + `FastMCP` `stdio` Server)

## 1. Concepts and Theories
- **Protobuf Edition 2023 Wire Contracts (`features.field_presence = EXPLICIT`):** Enforces explicit wire-level field presence (`HasField`) across `TelemetryFrame`, `ToteEvent`, `GraphPatchBatch`, `ActuatorCommand`, and `CellTelemetryEnvelope` (`oneof payload`), preventing silent zero-value defaults on temperature (`0.0 C`), `valid_to_ms`, or health flags.
- **Formal Safety Verification (`Z3` SMT + Minimal `unsat_core`):** Encodes cold-chain thermal excursion budgets (`CHILLED` `[0.0, 4.0] C` <= 120 s; `FROZEN` `[-25.0, -18.0] C` <= 90 s), belt kinematic transit bounds (`[0.4, 1.8] m/s`), pneumatic diverter interlock deadtime (`>= 150 ms`), and clock-skew ceilings (`<= 500 ms`) as tracked Z3 assertions (`250 ms` solver timeout) with strict fail-closed action precedence (`EMERGENCY_HALT` > `QUARANTINE_DIVERT` > `BYPASS_HOLDING_LOOP` > `ROUTE_NORMAL` > `HEARTBEAT_OK`).
- **Bitemporal Graph Ledger (`valid_time` vs `transaction_time`):** Persists entity state intervals in embedded `DuckDB` using half-open `[valid_from_ms, valid_to_ms)` intervals and ingestion timestamps (`tx_ts_ms`), supporting non-destructive retroactive splits for out-of-order edge patches and deterministic `batch_id` idempotency.
- **Fail-Closed Edge Transport & Seeded Chaos Engineering:** Combines an async `gRPC` bidirectional control stream (`CellControlService.StreamCellControl`) and localhost-bound `Eclipse Mosquitto 2.0` (`127.0.0.1:18883`) bridge with an isolated-PRNG `FaultInjector` (`Hypothesis` property tests) that emits `EMERGENCY_HALT` on malformed frames without dropping the PLC control stream.

## 2. Frameworks and Libraries
| Layer | Technology | Version / Spec | Role in `telemetry-ops` |
| :--- | :--- | :--- | :--- |
| **Wire & RPC** | `protobuf`, `grpcio` | Edition 2023 / `>=1.68.0` | Explicit-presence binary telemetry schemas and bidirectional async `StreamCellControl` RPC. |
| **Edge Broker** | `aiomqtt`, `eclipse-mosquitto` | `>=2.3.0` / `2.0` | Async MQTT topic bridge (`telemetry/<cell_id>/+` -> gRPC -> `telemetry/<cell_id>/commands`) bound strictly to `127.0.0.1:18883`. |
| **Formal Solver** | `z3-solver` | `>=4.13.0` | Proves cold-chain, kinematic, interlock, and clock-skew invariants (`SAT` vs `UNSAT`) with minimal `unsat_core` extraction (`250 ms` timeout). |
| **Data & Bitemporal Store** | `pydantic`, `duckdb` | `>=2.9.0` / `>=1.1.0` | Immutable domain contracts (`frozen=True`, `allow_inf_nan=False`) and bitemporal graph interval ledger. |
| **Agent Protocol & QA** | `fastmcp`, `pytest`, `hypothesis`, `mypy`, `ruff` | Python `>=3.12` | Four disjoint read-only/verifying `telemetry_*` MCP tools, seeded chaos property tests, `--strict` typing, and lint enforcement. |

## 3. Dev Tools and Environment
- **Local Workstation & Container Runtime:** Linux workstation (`Python >=3.12`) with `uv` virtual environments, PID-scoped log wrapper (`scripts/run_logged.sh`), non-root `USER appuser` `python:3.12-slim` `Dockerfile`, and localhost-only `docker-compose.yml` (`127.0.0.1:18883`).
- **Offline-First & Live-Broker Split:** All 35 core unit, Z3, bitemporal, Hypothesis chaos, and FastMCP contract tests run offline in ~`4.7 s`; live Mosquitto + gRPC roundtrip verification is isolated under `@pytest.mark.integration` (`tests/test_live_broker_integration.py`).

## 4. Processes and Procedures
- **Explicit Goals, Implicit Constraints & Non-Claims:** Eliminates undetected cold-chain thermal spoilage, diverter gate collisions, and out-of-order state corruption in automated warehouse induction and sorter cells under local-first zero-cloud-API execution. Explicit non-claims: uses simulated cold-chain cell topology and synthetic fault profiles with zero real warehouse PII or proprietary PLC vendor secrets; offline CI proves formal Z3 invariant soundness, bitemporal query consistency, and seeded chaos determinism rather than physical hardware actuator timing.
- **Success Criteria, Risks & Mitigations:** Exit gates enforce `0.0%` false-`SAT` escape rate across Z3 and `Hypothesis` fault suites, `< 250 ms` Z3 solver timeout ceiling, `100%` bit-identical replay for identical chaos seeds, `100%` `batch_id` idempotency in `DuckDB`, `4/4` disjoint `telemetry_*` `FastMCP` `stdio` tools, and `0` `ruff` / `mypy --strict` errors. Risks (cumulative thermal excursion, belt speed anomalies, simultaneous diverter gate firing `< 150 ms`, jammed diverters, clock skew `> 500 ms`, and late-arriving patches) are mitigated via tracked Z3 `unsat_core` proofs, fail-closed `EMERGENCY_HALT` / `QUARANTINE_DIVERT` / `BYPASS_HOLDING_LOOP` precedence, and half-open bitemporal interval splitting (dual-audience demos in [`README.md`](../README.md)).

## 5. Test Approach, Tools, Environment & Metrics
- **Verification Pyramid:**
  1. *Static & Wire Contract Gates:* `ruff check src tests` (`0` errors), `mypy --strict src` (`0` issues), and `tests/test_proto_contracts.py` (`EDITION_2023` descriptor, `HasField` presence, `oneof` exclusivity, `*_UNSPECIFIED` rejection).
  2. *Formal Z3 & Bitemporal Oracles:* `tests/test_z3_invariants.py` (`INV-01..04` `SAT`/`UNSAT`, minimal `unsat_core`, action precedence) and `tests/test_bitemporal_graph.py` (`(valid_ts_ms, tx_ts_ms)` time-travel, retroactive split, `batch_id` deduplication).
  3. *Chaos, MCP & Live Broker Gates:* `tests/test_chaos_properties.py` (`Hypothesis` seeded determinism and fail-closed safety), `tests/test_mcp_contract.py` (`4` disjoint `telemetry_*` tools), and `tests/test_live_broker_integration.py` (`@pytest.mark.integration` live Mosquitto `127.0.0.1:18883` -> gRPC -> Z3 roundtrip).
- **Empirical Baseline Metrics (`v0.1.0`):**
  - **Offline Fast Suite (`pytest -m "not integration"`):** `35 passed, 1 deselected` in `4.70 s` (`0` `ruff` errors, `0` `mypy --strict` issues).
  - **Live Integration Suite (`pytest -m integration`):** `1 passed` in `1.52 s` against `eclipse-mosquitto:2.0` (`127.0.0.1:18883`).
