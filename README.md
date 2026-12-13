# `telemetry-ops`

**AIoT edge telemetry & neuro-symbolic Cold-Chain Induction & Sorter Cell verifier** combining `Protobuf Edition 2023`, async `gRPC` bidirectional streaming, `Eclipse Mosquitto 2.0` MQTT bridging, a `DuckDB` bitemporal graph ledger, `Z3` SMT safety proofs, and `FastMCP` `stdio` tools.

### How It Works (`Input -> Action -> Output`)

- **Input:** Binary `CellTelemetryEnvelope` frames (`TelemetryFrame`, `ToteEvent`, `GraphPatchBatch`) arriving over `MQTT` (`telemetry/<cell_id>/+`) or `gRPC` `StreamCellControl`.
- **Action:** Validates explicit-presence `Protobuf Edition 2023` fields into `Pydantic v2` models, reconciles half-open `[valid_from_ms, valid_to_ms)` intervals in `DuckDB`, and proves thermal, kinematic, diverter interlock, and clock-skew invariants in `Z3` (`250 ms` timeout, minimal `unsat_core`).
- **Output:** Emits deterministic fail-closed `ActuatorCommand` verdicts (`EMERGENCY_HALT` > `QUARANTINE_DIVERT` > `BYPASS_HOLDING_LOOP` > `ROUTE_NORMAL` > `HEARTBEAT_OK`) back to edge actuators.

- **Who It Is For:** Industrial AIoT engineers, warehouse automation leads, and AI QA / systems architects verifying safety-critical cyber-physical control loops with formal SMT proofs and bitemporal auditability.
- **Engineering Standards & Verification Pyramid:** [docs/ENGINEERING_PROFILE.md](docs/ENGINEERING_PROFILE.md)
- **Release History:** [CHANGELOG.md](CHANGELOG.md)
- **Portfolio & Engineering SSoT:** [spanskikh/spanskikh](https://github.com/spanskikh/spanskikh)

## Goal-Traceability Matrix

| Explicit Business & Technical Goals | Implicit Constraints & Non-Claims | Success Criteria (Exit Gates) | Risks & Mitigations | Tests & Metrics |
| :--- | :--- | :--- | :--- | :--- |
| **Prevent undetected cold-chain thermal spoilage, diverter gate collisions, and out-of-order telemetry corruption** in a simulated Cold-Chain Induction & Sorter Cell via `Protobuf Edition 2023` contracts, async `gRPC` + `Mosquitto 2.0` bridging, `DuckDB` bitemporal state tracking, `Z3` SMT formal invariants, and 4 disjoint `FastMCP` `stdio` tools. | **Local-first, zero paid cloud APIs or external SaaS brokers;** Mosquitto binds strictly to `127.0.0.1:18883` and `Dockerfile` runs as non-root `USER appuser`. **Non-Claims:** uses simulated cell topology and synthetic fault profiles with zero real warehouse PII or proprietary PLC vendor data; offline CI proves formal Z3 invariant soundness, bitemporal interval consistency, and seeded chaos determinism rather than physical PLC actuator timing. | `0.0%` false-`SAT` escape rate across Z3 and `Hypothesis` fault suites; `< 250 ms` Z3 solver timeout ceiling; `100%` bit-identical command streams for identical chaos seeds; `100%` `batch_id` idempotency in `DuckDB`; `4/4` disjoint `telemetry_*` `FastMCP` `stdio` tools; `0` `ruff` / `mypy --strict` errors. | **Cumulative thermal excursion** (`>120s` chilled / `>90s` frozen) -> `Z3` `inv_cold_chain_excursion` routes tote to quarantine gate `3` (`QUARANTINE_DIVERT`); **Simultaneous adjacent gate firing (`<150ms`) or clock skew (`>500ms`)** -> fail-closed `EMERGENCY_HALT` with minimal `unsat_core`; **Jammed diverter gate** -> `BYPASS_HOLDING_LOOP`; **Late-arriving edge patches** -> half-open `[valid_from_ms, valid_to_ms)` bitemporal splitting in `DuckDB`. | `35` offline unit, Protobuf Edition 2023, Z3 SMT, DuckDB bitemporal, Hypothesis chaos, and FastMCP contract tests (`tests/test_proto_contracts.py`, `tests/test_z3_invariants.py`, `tests/test_bitemporal_graph.py`, `tests/test_chaos_properties.py`, `tests/test_mcp_contract.py`) in `4.70 s`, plus `@pytest.mark.integration` live Mosquitto-gRPC-Z3 roundtrip test (`tests/test_live_broker_integration.py`). |

## External Demo Scenarios

### Demo Track A: Business / Hiring Manager

**Goal (60 seconds, zero external APIs or warehouse hardware):** Verify how a formal safety supervisor intercepts a cold-chain temperature excursion before a perishable tote is routed into normal dispatch, while allowing compliant totes to flow uninterrupted.

1. **What fails without this gate:** Network jitter, clock drift, or brief refrigeration spikes cause naive threshold scripts to either miss cumulative cold-chain excursions (spoiling chilled/frozen inventory) or trigger conflicting diverter gates simultaneously (jamming sorter lanes).
2. **Run one self-contained offline check:** Execute `.venv/bin/pytest -v tests/test_z3_invariants.py tests/test_chaos_properties.py` (or `.venv/bin/python -m telemetry_ops.mcp_server`).
3. **Inspect deterministic business evidence:** Compliant chilled totes (`0.0–4.0 C`) receive `ROUTE_NORMAL`, totes exceeding cumulative thermal excursion budgets (`> 120 s`) automatically divert to Quarantine Gate 3 (`QUARANTINE_DIVERT`), jammed gates reroute to the holding loop (`BYPASS_HOLDING_LOOP`), and unsafe interlock/clock faults halt the cell (`EMERGENCY_HALT`) with exact machine-readable root causes.

### Demo Track B: Technical / Systems Architect

Reproduce the Protobuf Edition 2023 descriptor checks, Z3 `unsat_core` proofs, DuckDB bitemporal time-travel queries, Hypothesis chaos suites, and live Mosquitto-gRPC roundtrip:

```bash
# 1. Run static lint, strict mypy, and full offline verification suite (35 tests)
.venv/bin/ruff check src tests && .venv/bin/mypy --strict src && .venv/bin/pytest -v -m "not integration"

# 2. Run live Mosquitto (127.0.0.1:18883) -> gRPC -> Z3 -> MQTT integration test
docker compose up -d && .venv/bin/pytest -v -m integration && docker compose down
```
