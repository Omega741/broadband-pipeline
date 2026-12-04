"""
Unit tests for the SQL transformation layer (transforms/transform.py).

Each test builds a tiny fake raw layer in an in-memory DuckDB database,
runs the real staging and mart SQL against it, and checks the output.
No network, no broadband.db file, runs in well under a second.
"""

import duckdb
import pytest

from transforms.transform import MART_MODELS, STAGING_MODELS

RAW_COLUMNS = """
    geography_name VARCHAR, state VARCHAR, {extra}
    total_households VARCHAR, households_with_internet VARCHAR,
    households_broadband_any VARCHAR, households_fiber_optic VARCHAR,
    households_cable_dsl_satellite VARCHAR, households_no_internet VARCHAR,
    broadband_penetration_pct VARCHAR, data_source VARCHAR,
    ingested_at VARCHAR, loaded_at VARCHAR
"""


def state_row(name, fips, total, broadband, no_internet):
    pct = round(broadband / total * 100, 2) if total else None
    return (name, fips, total, total - no_internet, broadband, 0, 0,
            no_internet, pct, "test", "2026-01-01", "2026-01-01")


def county_row(name, county_fips, state_fips, total, broadband, no_internet):
    pct = round(broadband / total * 100, 2) if total else None
    return (name, state_fips, county_fips, total, total - no_internet, broadband,
            0, 0, no_internet, pct, "test", "2026-01-01", "2026-01-01")


@pytest.fixture
def conn():
    """In-memory DuckDB with the same raw/staging/marts schemas as the real pipeline."""
    con = duckdb.connect(":memory:")
    for schema in ("raw", "staging", "marts"):
        con.execute(f"CREATE SCHEMA {schema}")
    con.execute(f"CREATE TABLE raw.census_state ({RAW_COLUMNS.format(extra='')})")
    con.execute(f"CREATE TABLE raw.census_county ({RAW_COLUMNS.format(extra='county VARCHAR,')})")
    yield con
    con.close()


def run_pipeline(con, states, counties=()):
    """Load fake raw rows, then run every staging and mart model in order."""
    if states:
        con.executemany(f"INSERT INTO raw.census_state VALUES ({', '.join('?' * 12)})", states)
    if counties:
        con.executemany(f"INSERT INTO raw.census_county VALUES ({', '.join('?' * 13)})", counties)
    for sql in STAGING_MODELS.values():
        con.execute(sql)
    for sql in MART_MODELS.values():
        con.execute(sql)


def test_staging_drops_rows_with_zero_or_missing_households(conn):
    run_pipeline(conn, [
        state_row("Good State", "01", 1000, 900, 50),
        state_row("Empty State", "02", 0, 0, 0),
        ("Null State", "03", None, None, None, None, None, None, None, "test", "x", "x"),
    ])
    names = [r[0] for r in conn.execute("SELECT state_name FROM staging.stg_census_state").fetchall()]
    assert names == ["Good State"]


@pytest.mark.parametrize("no_internet, expected", [
    (199, False),   # 19.9% without internet
    (200, False),   # exactly 20% -> not underserved (rule is "> 20%")
    (201, True),    # 20.1% -> underserved
])
def test_county_underserved_threshold_is_strictly_above_20_percent(conn, no_internet, expected):
    run_pipeline(conn,
                 [state_row("Ohio", "39", 1000, 900, 50)],
                 [county_row("Test County", "001", "39", 1000, 700, no_internet)])
    flag = conn.execute("SELECT is_underserved FROM staging.stg_census_county").fetchone()[0]
    assert flag is expected


@pytest.mark.parametrize("broadband, tier", [
    (950, "High Access"),     # 95%
    (900, "High Access"),     # exactly 90% is still High
    (870, "Medium Access"),
    (820, "Low Access"),
    (790, "Critical Gap"),
])
def test_state_access_tier_buckets(conn, broadband, tier):
    run_pipeline(conn, [state_row("State", "01", 1000, broadband, 50)])
    got = conn.execute("SELECT access_tier FROM marts.mart_state_broadband_summary").fetchone()[0]
    assert got == tier


def test_state_rank_orders_by_penetration_descending(conn):
    run_pipeline(conn, [
        state_row("Low", "01", 1000, 800, 100),
        state_row("High", "02", 1000, 950, 10),
        state_row("Mid", "03", 1000, 880, 50),
    ])
    ranked = conn.execute(
        "SELECT state_name, broadband_rank FROM marts.mart_state_broadband_summary ORDER BY broadband_rank"
    ).fetchall()
    assert ranked == [("High", 1), ("Mid", 2), ("Low", 3)]


def test_underserved_mart_only_keeps_underserved_counties_and_joins_state(conn):
    run_pipeline(conn,
                 [state_row("Ohio", "39", 1000, 900, 50)],
                 [county_row("Fine County", "001", "39", 1000, 900, 50),     # 5% offline
                  county_row("Rural County", "003", "39", 1000, 650, 300)])  # 30% offline
    rows = conn.execute("""
        SELECT county_name, state_name, pct_below_state_avg, underserved_severity
        FROM marts.mart_underserved_counties
    """).fetchall()
    assert rows == [("Rural County", "Ohio", 25.0, "Critical")]  # 90% state - 65% county
