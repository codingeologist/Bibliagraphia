"""Tests for the Bibliagraphia single-file DuckDB graph.

Builds the DB into a temp path (so we never touch the repo's data/bible.db)
and checks the shape the API and the docs rely on: node/edge counts, a
traversal, a cross-partition path, and a cross-version verse lookup.
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pytest

REPO = Path(__file__).resolve().parent.parent
DATA = REPO / "data"


@pytest.fixture(scope="module")
def db_path(tmp_path_factory):
    p = tmp_path_factory.mktemp("bibliagraphia") / "bible.db"
    env = os.environ.copy()
    os.environ["BIBLE_DB_PATH"] = str(p)
    os.environ["BIBLE_DATA_DIR"] = str(DATA)
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location("build_db", REPO / "bibliagraphia" / "scripts" / "build_db.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.main()
    finally:
        os.environ.clear()
        os.environ.update(env)
    return p


def test_builds_and_counts(db_path):
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        n = dict(conn.execute("SELECT label, COUNT(*) FROM nodes GROUP BY label").fetchall())
        assert n["version"] == 5
        assert n["book"] == 73
        assert n["verse"] == 141788
        assert n["region"] == 36
        assert n["location"] == 7460
        assert n["figure"] == 243
        e = dict(conn.execute("SELECT label, COUNT(*) FROM edges GROUP BY label").fetchall())
        assert e["verse_in_book"] == 141788
        assert e["verse_in_version"] == 141788
        assert e["location_in_region"] == 7460
        assert e["location_in_verse"] > 0
    finally:
        conn.close()


def test_traverse_verses_in_a_book(db_path):
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        start = conn.execute(
            "SELECT id FROM nodes WHERE label='book' AND book_code='GEN' LIMIT 1"
        ).fetchone()[0]
        rows = conn.execute(
            """
            WITH RECURSIVE d AS (
                SELECT to_id FROM edges WHERE from_id=? AND label='verse_in_book'
                UNION ALL
                SELECT e.to_id FROM edges e JOIN d ON e.from_id=d.to_id WHERE e.label='verse_in_book'
            )
            SELECT COUNT(*) FROM d
            """, [start]
        ).fetchone()[0]
        assert rows == 6127  # Genesis across the 4 versions with an OT (SRG is NT only)
    finally:
        conn.close()


def test_locations_in_a_region(db_path):
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        n = conn.execute(
            """
            SELECT COUNT(*) FROM nodes r
            JOIN edges e ON e.from_id=r.id AND e.label='location_in_region'
            JOIN nodes l ON l.id=e.to_id
            WHERE r.label='region' AND r.name='Syria'
            """
        ).fetchone()[0]
        assert n > 100  # Syria is well-attested
    finally:
        conn.close()


def test_cross_version_verse(db_path):
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT version_code, json_extract_string(attrs,'text')
            FROM nodes WHERE label='verse' AND book_code='JOH'
              AND chapter=3 AND verse_number=16 ORDER BY version_code
            """
        ).fetchall()
        assert [r[0] for r in rows] == ["DRB", "KJV", "LEB", "SRG", "VUL"]
        assert all(any(w in r[1] for w in ("God", "Deus", "Θεὸς")) for r in rows)
    finally:
        conn.close()


def test_path_verse_to_region(db_path):
    # Pick a location that mentions a verse, walk to its region, and confirm
    # a 2-hop path exists: verse -> location (location_in_verse) ... then
    # region -> location (location_in_region). The BFS endpoint walks both
    # directions, so a verse should reach its region in <= 3 hops.
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        # any Syria location and its DRB verse
        loc = conn.execute(
            """
            SELECT l.id, l.book_code, l.chapter, l.verse_number FROM nodes l
            JOIN edges e ON e.to_id=l.id AND e.label='location_in_region'
            JOIN nodes r ON r.id=e.from_id
            WHERE r.name='Syria' LIMIT 1
            """
        ).fetchone()
        assert loc is not None
        vid = conn.execute(
            "SELECT id FROM nodes WHERE label='verse' AND version_code='DRB' "
            "AND book_code=? AND chapter=? AND verse_number=? LIMIT 1",
            [loc[1], loc[2], loc[3]]
        ).fetchone()
        assert vid is not None
        # bidirectional reachability check
        reachable = conn.execute(
            """
            WITH RECURSIVE b(node, depth) AS (
                SELECT to_id, 1 FROM edges WHERE from_id=?
                UNION
                SELECT from_id, 1 FROM edges WHERE to_id=?
                UNION
                SELECT CASE WHEN e.from_id=b.node THEN e.to_id ELSE e.from_id END, b.depth+1
                FROM edges e JOIN b ON (e.from_id=b.node OR e.to_id=b.node)
                WHERE b.depth < 5
            )
            SELECT EXISTS(SELECT 1 FROM b WHERE node=(
                SELECT id FROM nodes WHERE label='region' AND name='Syria' LIMIT 1))
            """, [vid[0], vid[0]]
        ).fetchone()[0]
        assert reachable
    finally:
        conn.close()


def test_figure_kinship_edges_carry_relationship_kind(db_path):
    # Kinship edges need the STEP Bible download; skip when the build was offline.
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        total, named = conn.execute(
            "SELECT COUNT(*), COUNT(json_extract_string(attrs, 'relationship')) "
            "FROM edges WHERE label = 'figure_relative_of'"
        ).fetchone()
        if total == 0:
            pytest.skip("no STEP Bible data (offline build)")
        kinds = {r[0] for r in conn.execute(
            "SELECT DISTINCT json_extract_string(attrs, 'relationship') "
            "FROM edges WHERE label = 'figure_relative_of'"
        ).fetchall()}
    finally:
        conn.close()
    assert total == named  # every kinship edge names its kind
    assert kinds <= {"father", "mother", "parent", "sibling", "partner"}
    assert "father" in kinds


def test_kinship_attrs_surface_in_api_responses(db_path, monkeypatch):
    """The /graph, /path, and /traverse responses carry the kinship kind
    on their edges, so the UI can label figure_relative_of connections
    ("Father of", "Sibling of", ...) instead of the raw edge label.
    """
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        has_kinship = conn.execute(
            "SELECT COUNT(*) FROM edges WHERE label = 'figure_relative_of'"
        ).fetchone()[0]
    finally:
        conn.close()
    if has_kinship == 0:
        pytest.skip("no STEP Bible data (offline build)")

    monkeypatch.setenv("BIBLE_DB_PATH", str(db_path))
    import importlib

    import bibliagraphia.api as api
    api = importlib.reload(api)  # re-read BIBLE_DB_PATH from the environment
    kinds = {"father", "mother", "parent", "sibling", "partner"}

    # /graph: the ego-graph around Salmon carries kinship links with kinds.
    ego = api.graph(node="Salmon", label="figure", hops=1)
    kinship = [l for l in ego["links"] if l["label"] == "figure_relative_of"]
    assert kinship
    assert all(l["attrs"] and l["attrs"]["relationship"] in kinds for l in kinship)
    assert any(
        l["source"] == "figure:Salmon" and l["attrs"]["relationship"] == "father"
        for l in kinship
    )  # Salmon -> Boaz runs parent -> child

    # /path: David -> Solomon is a direct father edge.
    result = api.path(api.PathRequest(
        source="David", source_label="figure",
        target="Solomon", target_label="figure",
    ))
    assert result["found"] and result["depth"] == 1
    edge = result["edges"][0]
    assert edge["label"] == "figure_relative_of"
    assert edge["attrs"]["relationship"] in ("father", "parent")

    # /traverse: Abraham's family tree along kinship edges, kinds intact.
    tree = api.traverse(api.TraversalRequest(
        start_node="Abraham", label="figure", edge="figure_relative_of"
    ))
    assert "Isaac" in {n["name"] for n in tree["nodes"]}
    assert tree["edges"]
    assert all(
        e["attrs"] and e["attrs"].get("relationship") in kinds
        for e in tree["edges"]
    )


def test_figure_in_verse_follows_each_versions_numbering(db_path):
    # Figure edges need the STEP Bible download; skip when the build was offline.
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        n = conn.execute("SELECT COUNT(*) FROM edges WHERE label='figure_in_verse'").fetchone()[0]
        if n == 0:
            pytest.skip("no STEP Bible data (offline build)")
        linked = {r[0] for r in conn.execute(
            "SELECT from_id FROM edges WHERE label='figure_in_verse' AND to_id=?",
            ["figure:David"],
        ).fetchall()}
        # Psalm 23's title names David: KJV folds it into 23:1, while the
        # Douay-Rheims numbers it Psalm 22 (Latin numbering).
        assert "verse:KJV:PSA:23:1" in linked
        assert "verse:DRB:PSA:22:1" in linked
        assert "verse:DRB:PSA:1:1" not in linked  # Psalm 1 has no title
        # Same-name figures stay apart: Mary Magdalene, not Mary of Bethany.
        assert conn.execute(
            "SELECT COUNT(*) FROM edges WHERE label='figure_in_verse' "
            "AND from_id='verse:KJV:JOH:20:18' AND to_id='figure:Mary of Bethany'"
        ).fetchone()[0] == 0
    finally:
        conn.close()
