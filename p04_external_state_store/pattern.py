"""Pattern 4 - External State Store: the database is the source of truth.

The model proposes facts; application code decides identity and integrity.
"""
from __future__ import annotations

import uuid
from typing import Any, TypedDict

import asyncpg
from langgraph.graph import END, START, StateGraph

from common.keys import entity_key as entity_key


class StoreState(TypedDict, total=False):
    operation: str
    conn: asyncpg.Connection
    pool: asyncpg.Pool
    entity_type: str
    key: str
    data: dict[str, Any]
    source_agent: str
    source: uuid.UUID
    target: uuid.UUID
    relation: str
    limit: int
    entity_id: uuid.UUID
    rows: list[asyncpg.Record]


async def upsert(conn, entity_type: str, key: str, data: dict[str, Any],
                 source_agent: str) -> uuid.UUID:
    result = await store_graph.ainvoke({
        "operation": "upsert",
        "conn": conn,
        "entity_type": entity_type,
        "key": key,
        "data": data,
        "source_agent": source_agent,
    })
    return result["entity_id"]


async def _upsert(state: StoreState) -> dict[str, uuid.UUID]:
    entity_id = await state["conn"].fetchval(
        """INSERT INTO agent_entities (entity_type, unique_key, data, source_agent)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (entity_type, unique_key) DO UPDATE
               SET data = agent_entities.data || EXCLUDED.data, updated_at = now()
           RETURNING entity_id""",
        state["entity_type"], state["key"], state["data"], state["source_agent"])
    return {"entity_id": entity_id}


async def link(conn, source: uuid.UUID, target: uuid.UUID, relation: str) -> None:
    await store_graph.ainvoke({
        "operation": "link", "conn": conn, "source": source,
        "target": target, "relation": relation,
    })


async def _link(state: StoreState) -> dict[str, Any]:
    await state["conn"].execute(
        """INSERT INTO entity_relationships VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING""", state["source"], state["target"], state["relation"])
    return {}


async def neighbors(pool: asyncpg.Pool, source: uuid.UUID, limit: int = 20) -> list[asyncpg.Record]:
    """Bounded read, so an agent never loads the whole graph into context."""
    result = await store_graph.ainvoke({
        "operation": "neighbors", "pool": pool, "source": source, "limit": limit,
    })
    return result["rows"]


async def _neighbors(state: StoreState) -> dict[str, list[asyncpg.Record]]:
    rows = await state["pool"].fetch(
        """SELECT r.relationship_type, e.entity_type, e.data
             FROM entity_relationships r
             JOIN agent_entities e ON e.entity_id = r.target_entity_id
            WHERE r.source_entity_id = $1
            ORDER BY r.created_at DESC LIMIT $2""",
        state["source"], state["limit"])
    return {"rows": rows}


def _route(state: StoreState) -> str:
    return state["operation"]


def _build_store_graph():
    builder = StateGraph(StoreState)
    builder.add_node("upsert", _upsert)
    builder.add_node("link", _link)
    builder.add_node("neighbors", _neighbors)
    builder.add_conditional_edges(START, _route, {
        "upsert": "upsert",
        "link": "link",
        "neighbors": "neighbors",
    })
    for operation in ("upsert", "link", "neighbors"):
        builder.add_edge(operation, END)
    return builder.compile()


store_graph = _build_store_graph()
