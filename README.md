# telemetry-ops

Deterministic AIoT edge telemetry and neuro-symbolic safety verification for a
**Cold-Chain Induction & Sorter Cell**.

## Business Purpose

Cold-chain logistics cells handle chilled (`0..4 C`) and frozen (`-25..-18 C`)
totes on high-speed conveyor sorters. Unchecked thermal excursions spoil
inventory, while belt overspeed, diverter interlock races, or clock skew risk
mechanical damage and misrouting. `telemetry-ops` enforces fail-closed actuator
control with mathematical proof artifacts and full bitemporal auditability.

## Core Capabilities

- **Wire Contracts (`codec.py`)**: Strict Protobuf Edition 2023 converters with
  explicit scalar presence, rejecting `*_UNSPECIFIED` enums, empty `oneof`
  envelopes, and negative timestamps.
- **Z3 Safety Verifier (`verifier.py`)**: Bounded `250 ms` SMT solver with named
  `assert_and_track` invariants, minimal `unsat_core` extraction, and strict
  fail-closed precedence:
  `EMERGENCY_HALT > QUARANTINE_DIVERT > BYPASS_HOLDING_LOOP > ROUTE_NORMAL > HEARTBEAT_OK`.
- **Bitemporal State Ledger (`bitemporal_graph.py`)**: DuckDB-backed half-open
  `[valid_from_ms, valid_to_ms)` and `[tx_from_ms, tx_to_ms)` history supporting
  `UPSERT`, `CLOSE_INTERVAL`, retroactive split reconciliation, and `batch_id`
  idempotency.
- **Chaos & Edge Transport (`chaos.py`, `transport.py`)**: Seeded, PRNG-isolated
  fault injection plus async gRPC bidirectional streaming (`CellControlService`)
  and a loopback Mosquitto MQTT bridge.
- **Read-Only FastMCP Server (`mcp_server.py`)**: Offline stdio MCP server
  exposing `telemetry_*` inspection, verification, bitemporal query, and chaos
  simulation tools disjoint from cluster-management surfaces.

## Local Broker & Verification

Start the loopback-only Mosquitto broker (`127.0.0.1:18883`):

```bash
docker compose up -d mosquitto
```

Run offline verification via the logged wrapper:

```bash
./scripts/run_logged.sh ruff -- .venv/bin/ruff check src tests
./scripts/run_logged.sh mypy -- .venv/bin/mypy --strict src
./scripts/run_logged.sh pytest -- .venv/bin/pytest -v -m "not integration"
```
