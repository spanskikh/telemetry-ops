"""Red-phase FastMCP server contract and offline read-only tests (AC-07)."""

from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Any

import pytest
from fastmcp import FastMCP


def _extract_payload(result: Any) -> dict[str, Any]:
    """Extract structured dict payload from a FastMCP ToolResult."""
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    content = getattr(result, "content", [])
    assert content, "ToolResult returned empty content"
    text = getattr(content[0], "text", "")
    parsed = json.loads(text)
    assert isinstance(parsed, dict)
    return parsed


def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail immediately if an offline MCP tool attempts network I/O."""

    def _forbid(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Offline MCP tool attempted network I/O")

    monkeypatch.setattr(socket.socket, "connect", _forbid)
    monkeypatch.setattr(socket, "create_connection", _forbid)


async def test_mcp_exposes_telemetry_tools_disjoint_from_cluster() -> None:
    """MCP exposes >=4 telemetry_* tools disjoint from 19 cluster tools."""
    from telemetry_ops.mcp_server import EXPECTED_CLUSTER_TOOLS, mcp

    assert isinstance(mcp, FastMCP)
    assert len(EXPECTED_CLUSTER_TOOLS) == 19
    assert all(
        isinstance(name, str) and len(name.strip()) > 0
        for name in EXPECTED_CLUSTER_TOOLS
    )

    tools = await mcp.list_tools()
    tool_names = {tool.name for tool in tools}

    assert len(tool_names) >= 4
    assert all(name.startswith("telemetry_") for name in tool_names)
    assert tool_names.isdisjoint(EXPECTED_CLUSTER_TOOLS)


async def test_mcp_tool_schemas_and_read_only_surface() -> None:
    """Every telemetry_* tool publishes a valid read-only JSON schema."""
    from telemetry_ops.mcp_server import mcp

    forbidden_verbs = (
        "delete",
        "drop",
        "reset",
        "commit",
        "push",
        "kill",
        "write",
    )
    tools = await mcp.list_tools()
    assert len(tools) >= 4

    for tool in tools:
        assert isinstance(tool.description, str)
        assert len(tool.description.strip()) > 0
        assert isinstance(tool.parameters, dict)
        assert tool.parameters.get("type") == "object"
        lowered = tool.name.lower()
        for verb in forbidden_verbs:
            assert verb not in lowered


async def test_mcp_offline_read_only_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All four core telemetry_* tools run offline, read-only, and clean."""
    from telemetry_ops.mcp_server import mcp

    _block_network(monkeypatch)
    home_dir = Path.home().as_posix()

    # 1. Read-only cell topology inspection is immutable across calls
    topo_res_a = await mcp.call_tool("telemetry_get_cell_topology", {})
    topo_res_b = await mcp.call_tool("telemetry_get_cell_topology", {})
    topo_a = _extract_payload(topo_res_a)
    topo_b = _extract_payload(topo_res_b)
    assert topo_a == topo_b
    assert "cell_id" in topo_a
    assert "gates" in topo_a
    assert home_dir not in json.dumps(topo_a)

    # 2. Offline Z3 verification for nominal and excursion states
    sat_res = await mcp.call_tool(
        "telemetry_verify_cell_state",
        {
            "zone": "CHILLED",
            "temperature_c": 2.0,
            "belt_speed_mps": 1.0,
            "sensor_healthy": True,
            "excursion_duration_s": 0.0,
            "elapsed_since_last_gate_ms": 250,
            "heartbeat_age_ms": 50,
            "clock_skew_ms": 0,
            "diverter_jammed": False,
        },
    )
    sat_payload = _extract_payload(sat_res)
    assert sat_payload.get("sat") is True
    assert sat_payload.get("recommended_action") == "ROUTE_NORMAL"

    quarantine_res = await mcp.call_tool(
        "telemetry_verify_cell_state",
        {
            "zone": "CHILLED",
            "temperature_c": 7.0,
            "belt_speed_mps": 1.0,
            "sensor_healthy": True,
            "excursion_duration_s": 130.0,
            "elapsed_since_last_gate_ms": 250,
            "heartbeat_age_ms": 50,
            "clock_skew_ms": 0,
            "diverter_jammed": False,
        },
    )
    quarantine_payload = _extract_payload(quarantine_res)
    assert quarantine_payload.get("sat") is False
    assert (
        quarantine_payload.get("recommended_action") == "QUARANTINE_DIVERT"
    )
    assert home_dir not in json.dumps(quarantine_payload)

    # 3. Offline read-only bitemporal as-of query
    graph_res = await mcp.call_tool(
        "telemetry_query_bitemporal_state",
        {
            "entity_id": "tote-001",
            "attribute": "zone",
            "valid_ts_ms": 1_500,
            "tx_ts_ms": 200,
        },
    )
    graph_payload = _extract_payload(graph_res)
    assert isinstance(graph_payload, dict)
    assert home_dir not in json.dumps(graph_payload)

    # 4. Offline deterministic chaos simulation summary
    sim_a = _extract_payload(
        await mcp.call_tool(
            "telemetry_run_chaos_simulation",
            {"seed": 42, "steps": 6, "fault_rate": 0.5},
        )
    )
    sim_b = _extract_payload(
        await mcp.call_tool(
            "telemetry_run_chaos_simulation",
            {"seed": 42, "steps": 6, "fault_rate": 0.5},
        )
    )
    assert sim_a == sim_b
    assert home_dir not in json.dumps(sim_a)
