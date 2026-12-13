# `telemetry-ops`

**AIoT edge telemetry & neuro-symbolic Cold-Chain Induction & Sorter Cell verifier** combining `Protobuf Edition 2023`, async `gRPC` bidirectional streaming, `Eclipse Mosquitto 2.0` MQTT bridging, a `DuckDB` bitemporal graph ledger, `Z3` SMT safety proofs (`INV-01..05`), a deterministic `ActuatorFsm`, W3C `traceparent` propagation, and 5 disjoint `FastMCP` `stdio` tools.

### How It Works (`Input -> Action -> Output`)

- **Input:** Binary `CellTelemetryEnvelope` frames (`TelemetryFrame`, `ToteEvent`, `GraphPatchBatch`, `ActuatorAck`) carrying W3C `traceparent` headers over `MQTT` (`telemetry/<cell_id>/+`) or `gRPC` `StreamCellControl`.
- **Action:** Validates explicit-presence `Protobuf Edition 2023` fields into frozen `Pydantic v2` models, reconciles out-of-order half-open `[valid_from_ms, valid_to_ms)` intervals in thread-safe `DuckDB` (with zstd Parquet / canonical JSONL audit export), enforces `ActuatorFsm` interlock deadtime (`150 ms`) and ACK timeouts (`400 ms`), and proves thermal, kinematic, diverter interlock, clock-skew, and `QF_LIA` gate occupancy exclusivity (`INV-05`) invariants in `Z3` (`250 ms` timeout, minimal `unsat_core`).
- **Output:** Emits deterministic fail-closed `ActuatorCommand` verdicts (`EMERGENCY_HALT` > `QUARANTINE_DIVERT` > `BYPASS_HOLDING_LOOP` > `ROUTE_NORMAL` > `HEARTBEAT_OK`) with echoed `traceparent` back to edge actuators.

- **Who It Is For:** Industrial AIoT engineers, warehouse automation leads, and AI QA / systems architects verifying safety-critical cyber-physical control loops with formal SMT proofs and bitemporal auditability.
- **Engineering Standards & Verification Pyramid:** [docs/ENGINEERING_PROFILE.md](docs/ENGINEERING_PROFILE.md)
- **Release History:** [CHANGELOG.md](CHANGELOG.md)
- **Portfolio & Engineering SSoT:** [spanskikh/spanskikh](https://github.com/spanskikh/spanskikh)

## Goal-Traceability Matrix

| Explicit Business & Technical Goals | Implicit Constraints & Non-Claims | Success Criteria (Exit Gates) | Risks & Mitigations | Tests & Metrics |
| :--- | :--- | :--- | :--- | :--- |
| **Prevent undetected cold-chain thermal spoilage, diverter gate collisions, actuator ACK stalls, and out-of-order telemetry corruption** in a simulated Cold-Chain Induction & Sorter Cell via `Protobuf Edition 2023` contracts, async `gRPC` + `Mosquitto 2.0` bridging, `DuckDB` bitemporal state tracking + zstd Parquet/JSONL export, `Z3` SMT formal invariants (`INV-01..05`), `ActuatorFsm`, and 5 disjoint `FastMCP` `stdio` tools. | **Local-first, zero paid cloud APIs or external SaaS brokers;** Mosquitto binds strictly to `127.0.0.1:18883` and `Dockerfile` runs as non-root `USER appuser`. **Non-Claims:** uses simulated cell topology and synthetic fault profiles with zero real warehouse PII or proprietary PLC vendor data; offline CI proves formal Z3 invariant soundness, deterministic FSM latching, bitemporal permutation confluence, and seeded chaos determinism rather than physical PLC actuator timing. | `0.0%` false-`SAT` escape rate across Z3 and `Hypothesis` fault suites; `< 250 ms` Z3 solver timeout ceiling; `100%` bit-identical command streams for identical chaos seeds; `100%` permutation-invariant out-of-order `GraphPatchBatch` reconciliation and `batch_id` idempotency in `DuckDB`; `5/5` disjoint `telemetry_*` `FastMCP` `stdio` tools; `0` `ruff` / `mypy --strict` errors. | **Cumulative thermal excursion** (`>120s` chilled / `>90s` frozen) -> `Z3` `inv_thermal_excursion_budget` routes tote to quarantine gate `3` (`QUARANTINE_DIVERT`); **Overlapping gate occupancy across distinct totes or unknown gate IDs** -> `Z3` `QF_LIA` `inv_gate_occupancy_exclusivity` (`INV-05`) fails closed with `EMERGENCY_HALT`; **Late (`>400ms`), mismatched, NACK, or causally inverted actuator ACKs and `<150ms` deadtime breaches** -> `ActuatorFsm` latches `TIMEOUT_HALT` (`EMERGENCY_HALT`) until operator `RESET` after `>=150ms`; **Jammed diverter gate** -> `BYPASS_HOLDING_LOOP`; **Late-arriving edge patches** -> canonical out-of-order half-open `[valid_from_ms, valid_to_ms)` splitting/merging in `DuckDB`. | `44` offline unit, Protobuf Edition 2023, Z3 SMT (`INV-01..05`), `ActuatorFsm`, DuckDB bitemporal migration/export, Hypothesis chaos, and FastMCP contract tests (`tests/test_proto_contracts.py`, `tests/test_z3_invariants.py`, `tests/test_bitemporal_graph.py`, `tests/test_chaos_properties.py`, `tests/test_mcp_contract.py`, `tests/test_gate_occupancy_and_fsm.py`) in `~8.0 s`, plus `2` `@pytest.mark.integration` live Mosquitto-gRPC-Z3 roundtrip tests (`tests/test_live_broker_integration.py`). |

## External Demo Scenarios

### Demo Track A: Business / Hiring Manager

**Goal (60 seconds, zero external APIs or warehouse hardware):** Verify how a formal safety supervisor intercepts cold-chain temperature excursions, overlapping diverter gate occupancy windows, and stalled actuator acknowledgements before perishable inventory is spoiled or sorter lanes collide, while allowing compliant totes to flow uninterrupted.

1. **What fails without this gate:** Network jitter, out-of-order telemetry batches, clock drift, or brief refrigeration spikes cause naive threshold scripts to miss cumulative cold-chain excursions, assign two totes to the same pneumatic diverter gate simultaneously, or accept stale actuator acknowledgements after a timeout.
2. **Run one self-contained offline check:** Execute `.venv/bin/pytest -v tests/test_z3_invariants.py tests/test_gate_occupancy_and_fsm.py` (or `.venv/bin/python -m telemetry_ops.mcp_server`).
3. **Inspect deterministic business evidence:** Compliant chilled totes (`0.0–4.0 C`) and touching gate windows receive `ROUTE_NORMAL`, totes exceeding cumulative thermal excursion budgets (`> 120 s`) automatically divert to Quarantine Gate 3 (`QUARANTINE_DIVERT`), jammed gates reroute to the holding loop (`BYPASS_HOLDING_LOOP`), and overlapping gate assignments or late/mismatched actuator acknowledgements latch `EMERGENCY_HALT` with exact machine-readable root causes and end-to-end trace IDs.

### Demo Track B: Technical / Systems Architect

Reproduce the Protobuf Edition 2023 descriptor checks, Z3 `INV-01..05` `unsat_core` proofs, `ActuatorFsm` latch properties, DuckDB bitemporal migration + zstd Parquet/JSONL export, Hypothesis chaos suites, and live Mosquitto-gRPC roundtrips:

```bash
# 1. Run static lint, strict mypy, and full offline verification suite (44 tests)
.venv/bin/ruff check . && .venv/bin/mypy --strict src tests && .venv/bin/pytest -v -m "not integration"

# 2. Run live Mosquitto (127.0.0.1:18883) -> gRPC -> Z3 -> ActuatorFsm MQTT integration tests (2 tests)
docker compose up -d && .venv/bin/pytest -v -m integration && docker compose down
```
