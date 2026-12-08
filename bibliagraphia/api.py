"""Bibliagraphia single-file DuckDB graph API.

A single FastAPI app that opens the materialised data/bible.db and runs
parameterized recursive SQL for traversal / path / search. All queries use ?
placeholders — no string interpolation — so there is no SQL-injection
surface (the original TypeQL loader built queries by f-string).

The UI is the standalone React frontend in `frontend/` (the Vite dev server
proxies to this API; in production nginx serves the built SPA and proxies
the JSON routes here). This process serves the JSON API only.

The graph is heterogeneous (versions, books, verses, regions, locations),
so endpoints take a `label` and an `edge` where relevant.
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Optional

import duckdb
import logging
from fastapi import FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

logger = logging.getLogger("bibliagraphia.access")
logger.setLevel(logging.INFO)
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("CLIENT %(message)s"))
    logger.addHandler(_handler)
    logger.propagate = False

# MCP server (FastMCP) — built before the app so its lifespan can be wired
# into the FastAPI constructor; mounted at /mcp at the bottom of this file.
from bibliagraphia.mcp import mcp

_mcp_app = mcp.http_app(path="/mcp")

REPO_ROOT = Path(__file__).resolve().parent.parent

app = FastAPI(
    title="Bibliagraphia DuckDB Graph API",
    lifespan=_mcp_app.lifespan,
)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)


# --- Client IP Resolution --------------------------------------------------------
# Traffic chain: CloudFlare - Railway Edge - Frontend Nginx - API
# Each hop rewrites X-Forwarded-For/X-Real-IP, so the only header that still
# carries the true visitor is the Cloudflare set at the edge
# CF-Connecting-IP passes through Railway's edge and nginx untouched

def get_client_ip(request: Request) -> str:
    """
    Best-effort client IP for logging/analytics

    Order of trust:
    1. CF-Connecting-IP - set by Cloudflare at the edge only present when traffic
        actually arrived via Cloudflare
    2. X-Real-IP - set by nginx (frontend) for direct-to-railway
        traffic bypassing Cloudflare
    3. request.client.host - last resort; proxy IP, never blank
    """

    cf_ip = request.headers.get("cf-connecting-ip")
    if cf_ip:
        return cf_ip.strip()
    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        return real_ip.strip()
    return request.client.host if request.client else "unknown"


@app.middleware("http")
async def log_client_ip(request: Request, call_next):
    response = await call_next(request)
    logger.info(
        '%s %s %s -> %s',
        get_client_ip(request),
        request.method,
        request.url.path,
        response.status_code
    )
    return response


# Resolve the database path once. Docker mounts the volume at /data;
# locally fall back to ./data in the repo.
_DEFAULT_DB = os.environ.get("BIBLE_DB_PATH", "/data/bible.db")
DB_PATH = _DEFAULT_DB if Path(_DEFAULT_DB).exists() else str(
    REPO_ROOT / "data" / "bible.db"
)


def init_db() -> None:
    """Create the schema if missing and auto-build from JSON when empty.

    Lets the API run with zero setup as long as the canonical JSON sources
    are present.
    """
    conn = duckdb.connect(DB_PATH)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS nodes (
                id            VARCHAR PRIMARY KEY,
                label         VARCHAR NOT NULL,
                name          VARCHAR,
                version_code  VARCHAR,
                book_code     VARCHAR,
                chapter       INTEGER,
                verse_number  INTEGER,
                attrs         JSON
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS edges (
                from_id   VARCHAR NOT NULL,
                to_id     VARCHAR NOT NULL,
                label     VARCHAR NOT NULL,
                attrs     JSON,   -- figure_relative_of: {"relationship": ...}
                PRIMARY KEY (from_id, to_id, label)
            );
            """
        )
        for stmt in (
            "CREATE INDEX IF NOT EXISTS idx_nodes_label ON nodes(label)",
            "CREATE INDEX IF NOT EXISTS idx_nodes_book_code ON nodes(book_code)",
            "CREATE INDEX IF NOT EXISTS idx_nodes_version ON nodes(version_code)",
            "CREATE INDEX IF NOT EXISTS idx_nodes_name ON nodes(name)",
            "CREATE INDEX IF NOT EXISTS idx_edges_from ON edges(from_id)",
            "CREATE INDEX IF NOT EXISTS idx_edges_to ON edges(to_id)",
            "CREATE INDEX IF NOT EXISTS idx_edges_label ON edges(label)",
            "CREATE INDEX IF NOT EXISTS idx_edges_from_label ON edges(from_id, label)",
        ):
            conn.execute(stmt)

        count = conn.execute("SELECT COUNT(*) FROM nodes").fetchone()[0]
        if count == 0:
            # Auto-build from the canonical JSON via the build script.
            import importlib.util
            build = REPO_ROOT / "bibliagraphia" / "scripts" / "build_db.py"
            if build.exists() and (REPO_ROOT / "data" / "verses.json").exists():
                conn.close()  # the build script opens the DB itself
                spec = importlib.util.spec_from_file_location("build_db", build)
                mod = importlib.util.module_from_spec(spec)
                # Point the build at this DB path.
                os.environ["BIBLE_DB_PATH"] = DB_PATH
                spec.loader.exec_module(mod)
                mod.main()
                conn = duckdb.connect(DB_PATH)
            else:
                app.state.empty_db = True
                return
        app.state.empty_db = False
    finally:
        conn.close()


init_db()


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _row_to_node(row, columns) -> dict:
    n = dict(zip(columns, row))
    # attrs comes back as a JSON-typed value; render it as a dict for JSON.
    attrs = n.get("attrs")
    if isinstance(attrs, str):
        try:
            n["attrs"] = json.loads(attrs)
        except (ValueError, TypeError):
            pass
    return n


def _parse_attrs(value) -> Optional[dict]:
    """Render a JSON-typed edge attrs value as a dict for JSON responses.

    Only figure_relative_of (kinship) edges carry attrs —
    {"relationship": "father" | "mother" | "parent" | "sibling" | "partner"}
    — every other edge label returns None.
    """
    if value is None or isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value)
    except (ValueError, TypeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _resolve(conn, label: str, name: str) -> Optional[str]:
    """Resolve a node by exact ID or name within a label; return its id or None.

    Codes are the canonical identifiers — short, unique, and stable
    (books: GEN, JOH, REV; versions: KJV, VUL, DRB) — so they are tried
    before names. Names go from exact to loose, so users can type any
    of "JOH", "John", or "The Gospel According to John":
      1. exact name match
      2. book_code / version_code match (case-insensitive)
      3. name prefix ("ACT" matches "Acts")
      4. name contains ("John" matches "The Gospel According to John")
      5. for regions and figures, keywords in attrs (e.g. "Syria" matches
         keyword "Damascus"; "Cephas" matches figure "Peter")
    """
    row = conn.execute(
        "SELECT id FROM nodes WHERE id = ? AND label = ?",
        [name, label],
    ).fetchone()
    if row:
        return row[0]
    if name.startswith(f"{label}:"):
        return None
    row = conn.execute(
        """
        SELECT id FROM nodes
        WHERE label = ?
          AND (name = ? OR name ILIKE ? OR name ILIKE ?
               OR UPPER(book_code) = UPPER(?)
               OR UPPER(version_code) = UPPER(?)
               OR (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?))
        ORDER BY name = ? DESC,
                 UPPER(book_code) = UPPER(?) DESC,
                 UPPER(version_code) = UPPER(?) DESC,
                 name ILIKE ? DESC,
                 (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?) DESC,
                 length(name), name
        LIMIT 1
        """,
        [label, name, f"{name}%", f"%{name}%", name, name,
         f"%{name}%", name, name, name, f"{name}%", f"%{name}%"],
    ).fetchone()
    return row[0] if row else None


def _figure_info(label: str, attrs) -> dict:
    """Testament/category/description for figure rows (empty for other labels).

    The frontend can show these details directly from the search result.
    """
    if label != "figure" or not attrs:
        return {}
    a = json.loads(attrs) if isinstance(attrs, str) else attrs
    return {k: a.get(k) for k in ("testament", "category", "description")}


# --------------------------------------------------------------------------- #
# Endpoints
# --------------------------------------------------------------------------- #
@app.get("/health")
def health():
    return {"status": "ok", "db": DB_PATH, "empty": getattr(app.state, "empty_db", True)}


@app.get("/search")
def search(
    q: str = Query("", description="Search text; empty returns initial suggestions"),
    label: Optional[str] = Query(None, description="restrict to a node label"),
    limit: int = Query(20, le=100),
):
    """Autocomplete: match names or codes, or browse when `q` is empty.

    Codes are the canonical identifiers, so "JOH" finds John's Gospel even
    though its name ("The Gospel According to John") doesn't start with JOH.
    Books/versions/regions/figures sort before locations and verses — the latter
    are per-mention instances that also carry book_code, and would otherwise
    flood the results for any code search. Figures matched only by a
    keyword (e.g. "Jerusalem" in David's keywords) sort last, so they never
    push out a direct name match.
    """
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        like = f"{q}%"
        contains_like = f"%{q}%"
        if label:
            rows = conn.execute(
                """
                SELECT id, label, name, book_code, chapter, verse_number, version_code, attrs
                FROM nodes
                WHERE label = ?
                  AND (name ILIKE ? OR name ILIKE ?
                       OR UPPER(book_code) ILIKE UPPER(?)
                       OR UPPER(version_code) ILIKE UPPER(?)
                       OR (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?)
                       OR (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?))
                ORDER BY (label = 'figure' AND name NOT ILIKE ?),
                         label IN ('location', 'verse'), label,
                         (name ILIKE ? OR UPPER(book_code) = UPPER(?)
                          OR UPPER(version_code) = UPPER(?)) DESC,
                         name ILIKE ? DESC, name, chapter, verse_number, version_code, id
                LIMIT ?;
                """,
                [label, like, contains_like, like, like, like, contains_like, contains_like,
                 q, q, q, like, limit],
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT id, label, name, book_code, chapter, verse_number, version_code, attrs
                FROM nodes
                WHERE name ILIKE ? OR name ILIKE ?
                   OR UPPER(book_code) ILIKE UPPER(?)
                   OR UPPER(version_code) ILIKE UPPER(?)
                   OR (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?)
                   OR (label IN ('region', 'figure') AND json_extract_string(attrs, 'keywords') ILIKE ?)
                ORDER BY (label = 'figure' AND name NOT ILIKE ?),
                         label IN ('location', 'verse'), label,
                         (name ILIKE ? OR UPPER(book_code) = UPPER(?)
                          OR UPPER(version_code) = UPPER(?)) DESC,
                         name ILIKE ? DESC, name, chapter, verse_number, version_code, id
                LIMIT ?;
                """,
                [like, contains_like, like, like, like, contains_like, contains_like,
                 q, q, q, like, limit],
            ).fetchall()
        return {"query": q, "results": [
            {"id": r[0], "label": r[1], "name": r[2],
             "book_code": r[3], "chapter": r[4], "verse_number": r[5],
             "version_code": r[6], **_figure_info(r[1], r[7])}
            for r in rows
        ]}
    finally:
        conn.close()


class TraversalRequest(BaseModel):
    start_node: str          # node ID, name or code to resolve
    label: str = "book"      # label of the start node
    edge: str = "verse_in_book"  # edge label to recurse along


@app.post("/traverse")
def traverse(request: TraversalRequest):
    """Return all descendants of `start_node` reached by recursive edges of
    the given `label`, plus the edges between them. Direction is from->to
    (container -> leaf), e.g. a book fans out to its verses via verse_in_book.
    """
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        start_id = _resolve(conn, request.label, request.start_node)
        if start_id is None:
            return {"error": f"No {request.label} named '{request.start_node}'"}

        rows = conn.execute(
            """
            WITH RECURSIVE descendants AS (
                SELECT to_id AS node_id, 1 AS level
                FROM edges
                WHERE from_id = ? AND label = ?
                UNION ALL
                SELECT e.to_id, d.level + 1
                FROM edges e
                JOIN descendants d ON e.from_id = d.node_id
                WHERE e.label = ?
            )
            SELECT n.id, n.label, n.name, n.version_code, n.book_code,
                   n.chapter, n.verse_number, n.attrs, d.level
            FROM descendants d
            JOIN nodes n ON n.id = d.node_id
            ORDER BY d.level, n.book_code, n.chapter, n.verse_number, n.name;
            """,
            [start_id, request.edge, request.edge],
        ).fetchall()
        columns = [d[0] for d in conn.description]
        nodes = [_row_to_node(r, columns) for r in rows]

        # Start node itself, for context.
        start_row = conn.execute(
            "SELECT id,label,name,version_code,book_code,chapter,verse_number,attrs "
            "FROM nodes WHERE id = ?",
            [start_id],
        ).fetchone()
        start_cols = [d[0] for d in conn.description]
        start_node = _row_to_node(start_row, start_cols) if start_row else {"id": start_id}

        # Derive a clean edge set: for each returned node, walk its incoming
        # edge of this label whose source is also in the result set.
        ids = {n["id"] for n in nodes}
        edges = (
            [
                {"source": from_id, "target": to_id, "label": request.edge,
                 "attrs": _parse_attrs(attrs)}
                for (from_id, to_id, attrs) in conn.execute(
                    """
                    SELECT e.from_id, e.to_id, e.attrs FROM edges e
                    WHERE e.label = ?
                      AND e.to_id IN (SELECT unnest(?))
                      AND e.from_id IN (SELECT unnest(?))
                    """,
                    [request.edge, list(ids) or [""], [start_id] + list(ids)],
                ).fetchall()
            ]
            if ids
            else []
        )
        return {
            "start": request.start_node,
            "start_id": start_id,
            "start_node": start_node,
            "edge": request.edge,
            "count": len(nodes),
            "nodes": nodes,
            "edges": edges,
        }
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    finally:
        conn.close()


class PathRequest(BaseModel):
    source: str
    source_label: str = "verse"
    target: str
    target_label: str = "region"


@app.post("/path")
def path(req: PathRequest):
    """Shortest path between two named nodes (BFS), walking edges in either
    direction. DuckDB recursive CTEs can't cheaply maintain a visited set
    over ~360k edges, so we load the adjacency once and do a plain BFS in
    Python — the graph is small and the result is a handful of hops.
    """
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        src_id = _resolve(conn, req.source_label, req.source)
        tgt_id = _resolve(conn, req.target_label, req.target)
        if src_id is None:
            return {"error": f"No {req.source_label} named '{req.source}'. "
                            "Try the Search tool to find the exact name, "
                            "or a book code like JOH."}
        if tgt_id is None:
            return {"error": f"No {req.target_label} named '{req.target}'. "
                            "Try the Search tool to find the exact name."}
        if src_id == tgt_id:
            return {"found": True, "depth": 0, "source": req.source,
                    "target": req.target, "path": [src_id], "edges": []}

        # Load adjacency (both directions) once. ~360k edges -> ~tens of MB, fine.
        rows = conn.execute(
            "SELECT from_id, to_id, label, attrs FROM edges"
        ).fetchall()
        adj: dict[str, list[tuple[str, str, object]]] = {}
        for f, t, lbl, eattrs in rows:
            adj.setdefault(f, []).append((t, lbl, eattrs))
            adj.setdefault(t, []).append((f, lbl, eattrs))

        # Plain BFS.
        from collections import deque
        prev: dict[str, tuple[str, str, object]] = {src_id: (None, None, None)}
        q = deque([src_id])
        found = False
        while q:
            cur = q.popleft()
            if cur == tgt_id:
                found = True
                break
            for nbr, lbl, eattrs in adj.get(cur, []):
                if nbr not in prev:
                    prev[nbr] = (cur, lbl, eattrs)
                    q.append(nbr)
        if not found:
            return {"source": req.source, "target": req.target,
                    "path": [], "edges": [], "found": False}

        # Reconstruct. Edges keep their stored attrs, so kinship kinds
        # (father/mother/sibling/...) read correctly whichever way the
        # walk ran against the stored direction.
        path_ids = []
        path_edges = []
        cur = tgt_id
        while cur is not None:
            path_ids.append(cur)
            p, l, a = prev[cur]
            if l is not None:
                path_edges.append({"source": p, "target": cur, "label": l,
                                    "attrs": _parse_attrs(a)})
            cur = p
        path_ids.reverse()
        path_edges.reverse()

        node_rows = conn.execute(
            "SELECT id,label,name,version_code,book_code,chapter,verse_number,attrs "
            "FROM nodes WHERE id IN (SELECT unnest(?))",
            [path_ids],
        ).fetchall()
        cols = [d[0] for d in conn.description]
        by_id = {_row_to_node(r, cols)["id"]: _row_to_node(r, cols) for r in node_rows}
        nodes = [by_id[i] for i in path_ids if i in by_id]
        return {
            "source": req.source, "target": req.target,
            "source_id": src_id, "target_id": tgt_id,
            "found": True, "depth": len(path_ids) - 1,
            "path": nodes,
            "edges": path_edges,
        }
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    finally:
        conn.close()


@app.get("/graph")
def graph(
    node: str = Query(..., min_length=1, description="start node: code or name"),
    label: str = Query(..., description="label of the start node"),
    hops: int = 1,   # neighborhood radius; Relationships UI offers 1–20
    limit: int = 200,  # 10–500, max nodes returned
    node_id: Optional[str] = None,
    balanced: bool = False,
    branch_expansion: int = 1,
):
    """Ego-graph for the force-directed visualisation.

    The whole database (~150k nodes, ~360k edges) is far too large to draw,
    so the UI queries the neighborhood of one node instead: BFS out from
    the start node up to `hops` levels, return every node reached (capped
    at `limit`) plus the edges among them. Level-by-level BFS means the cap
    cuts the outermost ring first. Balanced mode prioritises passages and
    limits each branch by neighbour type; branch_expansion widens only the
    centre's branch. Omitted neighbours are counted separately from the cap.
    Edges carry their attrs: figure_relative_of (kinship) edges name their
    kind (father/mother/parent/sibling/partner) so the UI can label them.
    """
    from collections import deque

    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        if node_id:
            row = conn.execute(
                "SELECT id FROM nodes WHERE id = ? AND label = ?",
                [node_id, label],
            ).fetchone()
            start_id = row[0] if row else None
        else:
            start_id = _resolve(conn, label, node)
        if start_id is None:
            return {"error": f"No {label} named '{node}'. Try Search, or a "
                            "book/version code like JOH or KJV."}

        rows = conn.execute(
            "SELECT from_id, to_id, label, attrs FROM edges"
        ).fetchall()
        adj: dict[str, list[tuple[str, str]]] = {}
        for f, t, lbl, _eattrs in rows:
            adj.setdefault(f, []).append((t, lbl))
            adj.setdefault(t, []).append((f, lbl))

        node_info = {}
        branch_limits = {"verse": 10, "location": 5, "book": 5, "version": 5, "region": 5,
                         "figure": 5}
        type_order = {"verse": 0, "book": 1, "version": 2, "location": 3, "region": 4,
                      "figure": 5}
        if balanced:
            if not 1 <= branch_expansion <= 20:
                return {"error": "Branch expansion must be between 1 and 20."}
            node_info = {
                row[0]: (row[1], row[2] or "", row[0])
                for row in conn.execute("SELECT id, label, name FROM nodes").fetchall()
            }

        def neighbours(cur):
            candidates = list(dict.fromkeys(nbr for nbr, _ in adj.get(cur, [])))
            if not balanced:
                return candidates
            candidates.sort(key=lambda nbr: (
                type_order.get(node_info[nbr][0], 5), node_info[nbr][1], nbr
            ))
            counts = {}
            selected = []
            multiplier = branch_expansion if cur == start_id else 1
            for nbr in candidates:
                kind = node_info[nbr][0]
                counts[kind] = counts.get(kind, 0) + 1
                if counts[kind] <= branch_limits.get(kind, 5) * multiplier:
                    selected.append(nbr)
            return selected

        # Level-by-level BFS with a node cap.
        included: dict[str, int] = {start_id: 0}  # id -> hop distance
        truncated = False
        frontier = [start_id]
        for level in range(1, hops + 1):
            if truncated:
                break
            if balanced:
                frontier.sort(key=lambda cur: (type_order.get(node_info[cur][0], 5), cur))
            next_frontier = []
            for cur in frontier:
                for nbr in neighbours(cur):
                    if nbr in included:
                        continue
                    if len(included) >= limit:
                        truncated = True
                        break
                    included[nbr] = level
                    next_frontier.append(nbr)
                if truncated:
                    break
            frontier = next_frontier
            if not frontier:
                break

        hidden_connections = {}
        if balanced:
            for cur, distance in included.items():
                if distance >= hops:
                    continue
                hidden = {}
                for nbr in set(nbr for nbr, _ in adj.get(cur, [])):
                    if nbr not in included:
                        kind = node_info[nbr][0]
                        hidden[kind] = hidden.get(kind, 0) + 1
                if hidden:
                    hidden_connections[cur] = hidden

        # Edges among the included nodes only. Kinship edges
        # (figure_relative_of) carry their kind in attrs so the UI can
        # label them ("Father of", "Sibling of", ...).
        links = [
            {"source": f, "target": t, "label": lbl, "attrs": _parse_attrs(eattrs)}
            for f, t, lbl, eattrs in rows
            if f in included and t in included
        ]

        node_rows = conn.execute(
            "SELECT id,label,name,version_code,book_code,chapter,verse_number,attrs "
            "FROM nodes WHERE id IN (SELECT unnest(?))",
            [list(included)],
        ).fetchall()
        cols = [d[0] for d in conn.description]
        nodes = [_row_to_node(r, cols) for r in node_rows]
        for n in nodes:
            n["dist"] = included[n["id"]]
        nodes.sort(key=lambda n: (n["dist"], n["label"], n["name"] or ""))
        return {
            "start": node, "start_id": start_id, "hops": hops,
            "truncated": truncated,
            "count": len(nodes),
            "nodes": nodes,
            "links": links,
            "hidden_connections": hidden_connections,
            "branch_limited": bool(hidden_connections),
            "branch_expansion": branch_expansion if balanced else 1,
        }
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    finally:
        conn.close()


@app.get("/map/points")
def map_points(
    region: Optional[str] = None,  # region name, e.g. Syria
    book: Optional[str] = None,   # book code, e.g. JOH
    limit: int = 1000,  # 10–3000, max points returned
):
    """Location points for the map view.

    Every location mention-instance carries latitude/longitude in attrs.
    The scope is required — 7,460 points at once is too much for the
    browser — and is either a region (all mentions located in that region)
    or a book (all places that book mentions). Popups show the KJV text,
    so each point carries a short verse reference too.
    """
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        where, params, scope = [], [], {}
        if region:
            region_id = _resolve(conn, "region", region)
            if region_id is None:
                return {"error": f"No region named '{region}'. Try Search first."}
            region_name = conn.execute(
                "SELECT name FROM nodes WHERE id = ?", [region_id]
            ).fetchone()[0]
            where.append("json_extract_string(attrs, 'region') = ?")
            params.append(region_name)
            scope["region"] = region_name
        if book:
            code = book.upper()
            exists = conn.execute(
                "SELECT count(*) FROM nodes WHERE label='book' AND UPPER(book_code) = ?",
                [code],
            ).fetchone()[0]
            if not exists:
                return {"error": f"No book with code '{book}'. Try Search, or a "
                                "code like JOH or GEN."}
            where.append("UPPER(book_code) = ?")
            params.append(code)
            scope["book"] = code
        if not where:
            return {"error": "Provide a region or a book to scope the map — "
                            "the whole database is too large to draw."}

        rows = conn.execute(
            """
            SELECT name,
                   json_extract_string(attrs, 'secondary_name'),
                   json_extract_string(attrs, 'region'),
                   book_code, chapter, verse_number,
                   json_extract(attrs, 'latitude')::DOUBLE,
                   json_extract(attrs, 'longitude')::DOUBLE,
                   json_extract_string(attrs, 'kjv_text')
            FROM nodes
            WHERE label = 'location'
              AND json_extract_string(attrs, 'latitude') IS NOT NULL
              AND """ + " AND ".join(where) + "\n            LIMIT ?;",
            params + [limit],
        ).fetchall()
        return {
            **scope,
            "count": len(rows),
            "truncated": len(rows) >= limit,
            "points": [
                {"name": r[0], "secondary_name": r[1], "region": r[2],
                 "book_code": r[3], "chapter": r[4], "verse_number": r[5],
                 "lat": r[6], "lng": r[7], "text": r[8]}
                for r in rows
            ],
        }
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    finally:
        conn.close()


@app.get("/map/places")
def map_places():
    """Return unique, mappable places with repeated mention coordinates grouped."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT id, name,
                   json_extract_string(attrs, 'secondary_name'),
                   json_extract_string(attrs, 'region'),
                   book_code, chapter, verse_number,
                   json_extract(attrs, 'latitude')::DOUBLE,
                   json_extract(attrs, 'longitude')::DOUBLE
            FROM nodes
            WHERE label = 'location'
              AND json_extract_string(attrs, 'latitude') IS NOT NULL
              AND json_extract_string(attrs, 'longitude') IS NOT NULL
            ORDER BY name, book_code, chapter, verse_number, id;
            """
        ).fetchall()

        def normalise_name(value):
            return re.sub(r"\s+\d+$", "", value or "").strip().casefold()

        parents = list(range(len(rows)))

        def find(index):
            while parents[index] != index:
                parents[index] = parents[parents[index]]
                index = parents[index]
            return index

        def union(left, right):
            left_root, right_root = find(left), find(right)
            if left_root != right_root:
                parents[right_root] = left_root

        alias_owner = {}
        for index, row in enumerate(rows):
            region_key = (row[3] or "").casefold()
            aliases = {
                alias for alias in (
                    normalise_name(row[1]),
                    normalise_name(row[2]),
                ) if alias
            }
            for alias in aliases:
                key = (region_key, alias)
                if key in alias_owner:
                    union(index, alias_owner[key])
                else:
                    alias_owner[key] = index

        groups = {}
        for index, row in enumerate(rows):
            groups.setdefault(find(index), []).append(row)

        places = []
        for group in groups.values():
            name_counts = {}
            aliases = set()
            references = set()
            for row in group:
                name = re.sub(r"\s+\d+$", "", row[1] or "").strip()
                secondary_name = re.sub(r"\s+\d+$", "", row[2] or "").strip()
                if name:
                    name_counts[name] = name_counts.get(name, 0) + 1
                    aliases.add(name)
                if secondary_name:
                    aliases.add(secondary_name)
                references.add((row[4], row[5], row[6]))

            name = min(name_counts, key=lambda value: (-name_counts[value], value))
            places.append({
                "id": group[0][0],
                "name": name,
                "aliases": sorted(aliases, key=str.casefold),
                "region": group[0][3],
                "lat": sum(row[7] for row in group) / len(group),
                "lng": sum(row[8] for row in group) / len(group),
                "mention_count": len(references),
            })

        places.sort(key=lambda place: (place["name"].casefold(), place["region"] or ""))
        return {"count": len(places), "places": places}
    finally:
        conn.close()


@app.get("/verse")
def verse(
    book_code: str = Query(...),
    chapter: int = Query(..., ge=1),
    verse_number: int = Query(..., ge=1),
):
    """Cross-version comparison: return the same verse across all versions."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT id, version_code, json_extract_string(attrs, 'text') AS text
            FROM nodes
            WHERE label = 'verse' AND book_code = ? AND chapter = ? AND verse_number = ?
            ORDER BY version_code;
            """,
            [book_code, chapter, verse_number],
        ).fetchall()
        return {"book_code": book_code, "chapter": chapter,
                "verse_number": verse_number,
                "verses": [{"id": r[0], "version": r[1], "text": r[2]} for r in rows]}
    finally:
        conn.close()


@app.get("/reader/catalog")
def reader_catalog(version_code: str = Query("KJV")):
    """Return books, versions, and chapters available in the selected version."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        books = conn.execute(
            """
            SELECT book_code, name, json_extract_string(attrs, 'testament')
            FROM nodes
            WHERE label = 'book'
            ORDER BY rowid;
            """
        ).fetchall()
        versions = conn.execute(
            """
            SELECT version_code, name, json_extract_string(attrs, 'full_name')
            FROM nodes
            WHERE label = 'version'
            ORDER BY rowid;
            """
        ).fetchall()
        chapters = conn.execute(
            """
            SELECT book_code, list(DISTINCT chapter ORDER BY chapter)
            FROM nodes
            WHERE label = 'verse' AND version_code = UPPER(?)
            GROUP BY book_code;
            """,
            [version_code],
        ).fetchall()
        return {
            "books": [
                {"code": row[0], "name": row[1], "testament": row[2]}
                for row in books
            ],
            "versions": [
                {"code": row[0], "name": row[1], "full_name": row[2]}
                for row in versions
            ],
            "chapters": {row[0]: row[1] for row in chapters},
        }
    finally:
        conn.close()


@app.get("/chapter")
def read_chapter(
    book_code: str = Query(..., min_length=1),
    chapter: int = Query(..., ge=1),
    version_code: str = Query("KJV", min_length=1),
):
    """Return an ordered chapter of Bible text in the selected version."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        row = conn.execute(
            """
            SELECT name
            FROM nodes
            WHERE label = 'book' AND UPPER(book_code) = UPPER(?)
            LIMIT 1;
            """,
            [book_code],
        ).fetchone()
        verses = conn.execute(
            """
            SELECT verse_number, json_extract_string(attrs, 'text') AS text
            FROM nodes
            WHERE label = 'verse'
              AND UPPER(book_code) = UPPER(?)
              AND chapter = ?
              AND UPPER(version_code) = UPPER(?)
            ORDER BY verse_number;
            """,
            [book_code, chapter, version_code],
        ).fetchall()
        locations = conn.execute(
            """
            SELECT l.id, l.verse_number, l.name,
                   json_extract_string(l.attrs, 'secondary_name') AS secondary_name,
                   json_extract_string(l.attrs, 'region') AS region
            FROM nodes l
            JOIN nodes v
              ON v.label = 'verse'
             AND v.book_code = l.book_code
             AND v.chapter = l.chapter
             AND v.verse_number = l.verse_number
             AND UPPER(v.version_code) = UPPER(?)
            WHERE l.label = 'location'
              AND UPPER(l.book_code) = UPPER(?)
              AND l.chapter = ?
            ORDER BY l.verse_number, l.name, l.id;
            """,
            [version_code, book_code, chapter],
        ).fetchall()
        return {
            "book_code": book_code.upper(),
            "book_name": row[0] if row else book_code.upper(),
            "chapter": chapter,
            "version": version_code.upper(),
            "verses": [{"number": verse[0], "text": verse[1]} for verse in verses],
            "locations": [
                {
                    "id": location[0],
                    "verse_number": location[1],
                    "name": location[2],
                    "aliases": [alias for alias in (location[2], location[3]) if alias],
                    "region": location[4],
                }
                for location in locations
            ],
            "figures": [
                {
                    "id": figure[0], "label": "figure", "name": figure[1],
                    "verse_number": figure[2],
                    "aliases": json.loads(figure[3]) if figure[3] else [],
                }
                for figure in conn.execute(
                    """
                    SELECT f.id, f.name, v.verse_number,
                           json_extract(f.attrs, 'aliases')
                    FROM nodes v
                    JOIN edges e ON e.from_id = v.id AND e.label = 'figure_in_verse'
                    JOIN nodes f ON f.id = e.to_id AND f.label = 'figure'
                    WHERE v.label = 'verse' AND UPPER(v.book_code) = UPPER(?)
                      AND v.chapter = ? AND UPPER(v.version_code) = UPPER(?)
                    ORDER BY v.verse_number, f.name, f.id;
                    """,
                    [book_code, chapter, version_code],
                ).fetchall()
            ],
        }
    finally:
        conn.close()


@app.get("/reader/person-relations")
def person_relations(person_id: str = Query(..., min_length=1)):
    """All directly recorded kinship connections for one exact person."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        person = conn.execute(
            """
            SELECT id, label, name, version_code, book_code, chapter, verse_number, attrs
            FROM nodes WHERE id = ? AND label = 'figure';
            """,
            [person_id],
        ).fetchone()
        cols = [column[0] for column in conn.description]
        if not person:
            return {"error": "Person not found."}
        rows = conn.execute(
            """
            SELECT n.id, n.label, n.name, n.version_code, n.book_code,
                   n.chapter, n.verse_number, n.attrs,
                   e.from_id, e.to_id, e.attrs
            FROM edges e
            JOIN nodes n
              ON n.id = CASE WHEN e.from_id = ? THEN e.to_id ELSE e.from_id END
            WHERE e.label = 'figure_relative_of'
              AND (e.from_id = ? OR e.to_id = ?)
              AND n.label = 'figure'
            ORDER BY n.name, n.id, e.from_id, e.to_id;
            """,
            [person_id, person_id, person_id],
        ).fetchall()
        return {
            "person": _row_to_node(person, cols),
            "relationships": [
                {
                    "person": _row_to_node(row[:8], cols),
                    "source": row[8],
                    "target": row[9],
                    "label": "figure_relative_of",
                    "attrs": _parse_attrs(row[10]),
                }
                for row in rows
            ],
        }
    finally:
        conn.close()


@app.get("/place/relations")
def place_relations(location_id: str = Query(..., min_length=1)):
    """Return translations and other Bible references for a location mention."""
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        location = conn.execute(
            """
            SELECT id, name, book_code, chapter, verse_number,
                   json_extract_string(attrs, 'secondary_name') AS secondary_name,
                   json_extract_string(attrs, 'region') AS region,
                   json_extract(attrs, 'latitude')::DOUBLE AS latitude,
                   json_extract(attrs, 'longitude')::DOUBLE AS longitude
            FROM nodes
            WHERE id = ? AND label = 'location';
            """,
            [location_id],
        ).fetchone()
        if not location:
            return {"error": "Location mention not found."}

        def normalise_name(value):
            return re.sub(r"\s+\d+$", "", value or "").strip().casefold()

        aliases = sorted({
            alias for alias in (
                normalise_name(location[1]),
                normalise_name(location[5]),
            ) if alias
        })
        rows = conn.execute(
            """
            SELECT l.id, l.book_code, b.name AS book_name, l.chapter, l.verse_number,
                   v.version_code, json_extract_string(v.attrs, 'text') AS text
            FROM nodes l
            JOIN nodes v
              ON v.label = 'verse'
             AND v.book_code = l.book_code
             AND v.chapter = l.chapter
             AND v.verse_number = l.verse_number
            LEFT JOIN nodes b
              ON b.label = 'book' AND b.book_code = l.book_code
            WHERE l.label = 'location'
              AND (
                  lower(regexp_replace(l.name, '\\s+\\d+$', '')) IN (SELECT unnest(?))
                  OR lower(regexp_replace(
                      json_extract_string(l.attrs, 'secondary_name'), '\\s+\\d+$', ''
                  )) IN (SELECT unnest(?))
              )
            ORDER BY l.book_code, l.chapter, l.verse_number, v.version_code;
            """,
            [aliases, aliases],
        ).fetchall()

        references = {}
        current_key = (location[2], location[3], location[4])
        for mention_id, book_code, book_name, chapter, verse_number, version_code, text in rows:
            key = (book_code, chapter, verse_number)
            reference = references.setdefault(key, {
                "book_code": book_code,
                "book_name": book_name or book_code,
                "chapter": chapter,
                "verse_number": verse_number,
                "translations": [],
                "location_ids": [],
            })
            if not any(item["id"] == mention_id for item in reference["location_ids"]):
                reference["location_ids"].append({"id": mention_id})
            translation = {"code": version_code, "text": text}
            if translation not in reference["translations"]:
                reference["translations"].append(translation)

        current_reference = references.pop(current_key, {
            "book_code": location[2],
            "book_name": location[2],
            "chapter": location[3],
            "verse_number": location[4],
            "translations": [],
            "location_ids": [{"id": location[0]}],
        })
        return {
            "place": {
                "id": location[0],
                "name": location[1],
                "region": location[6],
                "attrs": {"latitude": location[7], "longitude": location[8]},
                "aliases": aliases,
            },
            "reference": current_reference,
            "mentions": sorted(
                references.values(),
                key=lambda item: (
                    item["book_code"],
                    item["chapter"],
                    item["verse_number"],
                ),
            ),
        }
    finally:
        conn.close()


@app.get("/explain")
def explain(
    book_code: str = Query(..., min_length=1),
    chapter: int = Query(..., ge=1),
    verse_number: int = Query(..., ge=1),
    version_code: str = Query("KJV", min_length=1),
):
    """Explain a verse with the Mistral model.

    The backend gathers the graph context first — the selected verse
    across every translation, the verses immediately above and below,
    the location mentions linked to the verse, and those places' region
    descriptions — packs it into a system + user prompt pair, and asks
    the model for a chat reply on the significance of the passage, the
    place, and the persons involved. Needs MISTRAL_API_KEY on the
    server; see bibliagraphia/explain.py for the MISTRAL_* configuration.
    """
    from bibliagraphia.explain import ExplainError, explain_verse

    try:
        return explain_verse(book_code, chapter, verse_number, version_code)
    except ExplainError as exc:
        return {"error": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}


# MCP over streamable HTTP — same process, same port as the JSON API.
# Mounted at root so the endpoint is exactly /mcp (no trailing-slash redirect);
# API routes are registered first, so they always win over this catch-all.
app.mount("/", _mcp_app)
