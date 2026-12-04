"""
Unit tests for the coverage layer (transforms/transform_coverage.py).

Builds a few fake FCC locations and addresses on real H3 cells around
Lincoln, NE, runs the real staging and mart SQL in an in-memory DuckDB,
and checks gap status, Spectrum/Cox counts and expansion targets.
"""

import duckdb
import pytest

from transforms.transform_coverage import MART_MODELS, STAGING_MODELS, setup

LAT, LON = 40.8136, -96.7026   # Lincoln, NE


@pytest.fixture
def conn():
    con = duckdb.connect(":memory:")
    setup(con)
    con.execute("""
        CREATE TABLE raw.fcc_served_unserved (location_id VARCHAR, block_geoid VARCHAR, h3_res8_id VARCHAR,
            any_dl100_ul20 VARCHAR, wired_dl100_ul20 VARCHAR, terrestrial_dl100_ul20 VARCHAR);
        CREATE TABLE raw.fcc_coverage (frn VARCHAR, provider_id VARCHAR, brand_name VARCHAR, location_id VARCHAR,
            technology VARCHAR, max_advertised_download_speed VARCHAR, max_advertised_upload_speed VARCHAR,
            low_latency VARCHAR, business_residential_code VARCHAR, state_usps VARCHAR, block_geoid VARCHAR,
            h3_res8_id VARCHAR, provider VARCHAR);
        CREATE TABLE raw.addresses (address_id VARCHAR, number VARCHAR, street VARCHAR, unit VARCHAR,
            postcode VARCHAR, city VARCHAR, state_usps VARCHAR, lon DOUBLE, lat DOUBLE, source_dataset VARCHAR);
    """)
    yield con
    con.close()


def cells(con):
    """A served hex, a neighbouring hex, and a hex far away (not touching)."""
    center = con.execute(f"SELECT h3_latlng_to_cell_string({LAT}, {LON}, 8)").fetchone()[0]
    neighbour = con.execute(f"SELECT h3_grid_ring('{center}', 1)[1]").fetchone()[0]
    far = con.execute(f"SELECT h3_grid_ring('{center}', 5)[1]").fetchone()[0]
    return center, neighbour, far


def add_location(con, loc_id, h3, wired_100_20):
    flag = "1" if wired_100_20 else "0"
    con.execute("INSERT INTO raw.fcc_served_unserved VALUES (?, 'b', ?, '1', ?, ?)", [loc_id, h3, flag, flag])


def add_coverage(con, loc_id, h3, provider, tech="40", down="1000"):
    con.execute("INSERT INTO raw.fcc_coverage VALUES ('f', 'p', ?, ?, ?, ?, '35', '1', 'R', 'NE', 'b', ?, ?)",
                [provider, loc_id, tech, down, h3, provider])


def run(con):
    for sql in {**STAGING_MODELS, **MART_MODELS}.values():
        con.execute(sql)


def hex_row(con, h3):
    return con.execute("SELECT * FROM marts.mart_hex_coverage WHERE h3 = ?", [h3]).fetchdf().iloc[0]


def test_gap_status_served_partial_and_gap(conn):
    center, neighbour, far = cells(conn)
    add_location(conn, "1", center, True)          # served hex
    add_location(conn, "2", neighbour, True)       # partial hex: one served,
    add_location(conn, "3", neighbour, False)      #   one without wired 100/20
    add_location(conn, "4", far, False)            # gap hex
    run(conn)
    assert hex_row(conn, center).gap_status == "served"
    assert hex_row(conn, neighbour).gap_status == "partial"
    assert hex_row(conn, far).gap_status == "gap"


def test_provider_counts_and_speeds_per_hex(conn):
    center, _, _ = cells(conn)
    add_location(conn, "1", center, True)
    add_location(conn, "2", center, True)
    add_coverage(conn, "1", center, "Spectrum", down="1000")
    add_coverage(conn, "2", center, "Spectrum", tech="50", down="2000")
    add_coverage(conn, "2", center, "Cox", down="500")
    run(conn)
    row = hex_row(conn, center)
    assert (row.spectrum_locations, row.spectrum_max_down_mbps) == (2, 2000)
    assert (row.cox_locations, row.cox_max_down_mbps) == (1, 500)


def test_expansion_target_only_when_gap_touches_spectrum_or_cox(conn):
    center, neighbour, far = cells(conn)
    add_location(conn, "1", center, True)
    add_coverage(conn, "1", center, "Spectrum")
    add_location(conn, "2", neighbour, False)      # gap right next to Spectrum -> target
    add_location(conn, "3", far, False)            # gap far from any provider -> not a target
    run(conn)
    assert hex_row(conn, neighbour).is_expansion_target
    assert not hex_row(conn, far).is_expansion_target
    assert not hex_row(conn, center).is_expansion_target   # no gap there


def test_addresses_inherit_their_hex_status(conn):
    center, _, _ = cells(conn)
    add_location(conn, "1", center, False)
    conn.execute(f"""INSERT INTO raw.addresses VALUES
        ('a1', '100', 'Main St', NULL, '68508', 'Lincoln', 'NE', {LON}, {LAT}, 'NAD'),
        ('a2', '1', 'Nowhere Rd', NULL, NULL, 'Far', 'NE', -101.5, 42.5, 'NAD')""")
    run(conn)
    rows = dict(conn.execute("SELECT address_id, hex_gap_status FROM marts.mart_address_status").fetchall())
    assert rows == {"a1": "gap", "a2": "no_fcc_locations"}
    street = conn.execute("SELECT street_address FROM marts.mart_address_status WHERE address_id = 'a1'").fetchone()[0]
    assert street == "100 Main St"   # NULL unit is skipped, no trailing space
