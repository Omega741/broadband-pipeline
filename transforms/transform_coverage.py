"""
transform_coverage.py
---------------------
Coverage layer for the broadband globe: FCC broadband availability +
address points, joined on the H3 hexagon grid (resolution 8, ~0.7 km²).

  raw     (tables)  fcc_served_unserved, fcc_coverage, addresses
  staging (views)   stg_fcc_locations, stg_fcc_coverage, stg_addresses
  marts   (tables)  mart_hex_coverage   one row per hex: locations, gaps,
                                        Spectrum / Cox counts and speeds,
                                        expansion-target flag
                    mart_address_status one row per address with its hex's
                                        coverage status

"Gap" = no wired 100/20 Mbps service (the FCC's served threshold), which
covers both unserved (<25/3) and underserved (25/3 to 100/20) locations.

An "expansion target" is a hex with gap locations that touches (or is) a
hex where Spectrum or Cox already serves locations.

Exports to data/output/globe/ for the globe app.

Author: Joey | Broadband Pipeline Portfolio Project
"""

import argparse
import json
import os

import duckdb
from loguru import logger

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
DB_PATH = os.path.join(BASE_DIR, "broadband.db")
FCC_DIR = os.path.join(BASE_DIR, "data", "raw", "fcc")
ADDRESS_DIR = os.path.join(BASE_DIR, "data", "raw", "overture")
OUTPUT_DIR = os.path.join(BASE_DIR, "data", "output", "globe")

H3_RES = 8
PROVIDER_FILES = {"charter": "Spectrum", "cox": "Cox"}   # coverage_<key>.csv -> display name

# FCC BDC technology codes
TECHNOLOGY_SQL = """
    CASE technology
        WHEN '10' THEN 'Copper'           WHEN '40' THEN 'Cable'
        WHEN '50' THEN 'Fiber'            WHEN '60' THEN 'GSO Satellite'
        WHEN '61' THEN 'NGSO Satellite'   WHEN '70' THEN 'Unlicensed Fixed Wireless'
        WHEN '71' THEN 'Licensed Fixed Wireless'
        WHEN '72' THEN 'LBR Fixed Wireless'
        ELSE 'Other'
    END
"""

STAGING_MODELS = {

    "stg_fcc_locations": """
        CREATE OR REPLACE VIEW staging.stg_fcc_locations AS
        SELECT
            location_id,
            block_geoid,
            h3_res8_id                          AS h3,
            any_dl100_ul20 = '1'                AS has_any_100_20,
            wired_dl100_ul20 = '1'              AS has_wired_100_20
        FROM raw.fcc_served_unserved
    """,

    "stg_fcc_coverage": f"""
        CREATE OR REPLACE VIEW staging.stg_fcc_coverage AS
        SELECT
            location_id,
            provider,
            brand_name,
            {TECHNOLOGY_SQL}                    AS technology,
            CAST(max_advertised_download_speed AS INTEGER) AS max_down_mbps,
            CAST(max_advertised_upload_speed AS INTEGER)   AS max_up_mbps,
            business_residential_code,
            block_geoid,
            h3_res8_id                          AS h3
        FROM raw.fcc_coverage
    """,

    "stg_addresses": f"""
        CREATE OR REPLACE VIEW staging.stg_addresses AS
        SELECT
            address_id,
            concat_ws(' ', number, street, unit) AS street_address,
            concat_ws(' ', number, street)      AS building_address,
            nullif(trim(unit), '')              AS unit,
            city,
            state_usps,
            postcode,
            lon,
            lat,
            h3_latlng_to_cell_string(lat, lon, {H3_RES}) AS h3,
            source_dataset
        FROM raw.addresses
        WHERE lat IS NOT NULL AND lon IS NOT NULL
    """,
}

MART_MODELS = {

    "mart_hex_coverage": """
        CREATE OR REPLACE TABLE marts.mart_hex_coverage AS
        WITH locations AS (
            SELECT
                h3,
                count(*)                                        AS fcc_locations,
                count(*) FILTER (WHERE NOT has_wired_100_20)    AS gap_locations
            FROM staging.stg_fcc_locations
            GROUP BY h3
        ),
        providers AS (
            SELECT
                h3,
                count(DISTINCT location_id) FILTER (WHERE provider = 'Spectrum') AS spectrum_locations,
                max(max_down_mbps)          FILTER (WHERE provider = 'Spectrum') AS spectrum_max_down_mbps,
                count(DISTINCT location_id) FILTER (WHERE provider = 'Cox')      AS cox_locations,
                max(max_down_mbps)          FILTER (WHERE provider = 'Cox')      AS cox_max_down_mbps
            FROM staging.stg_fcc_coverage
            GROUP BY h3
        ),
        expansion AS (
            -- gap hexes whose ring of neighbours (or themselves) has Spectrum/Cox service
            SELECT DISTINCT l.h3
            FROM locations l
            CROSS JOIN LATERAL (SELECT unnest(h3_grid_disk(l.h3, 1)) AS neighbour) n
            JOIN providers p ON p.h3 = n.neighbour
            WHERE l.gap_locations > 0
        )
        SELECT
            l.h3,
            l.fcc_locations,
            l.gap_locations,
            CASE
                WHEN l.gap_locations = 0               THEN 'served'
                WHEN l.gap_locations = l.fcc_locations THEN 'gap'
                ELSE 'partial'
            END                                         AS gap_status,
            coalesce(p.spectrum_locations, 0)           AS spectrum_locations,
            p.spectrum_max_down_mbps,
            coalesce(p.cox_locations, 0)                AS cox_locations,
            p.cox_max_down_mbps,
            e.h3 IS NOT NULL                            AS is_expansion_target,
            h3_cell_to_lat(l.h3)                        AS center_lat,
            h3_cell_to_lng(l.h3)                        AS center_lon,
            h3_cell_to_boundary_wkt(l.h3)               AS boundary_wkt
        FROM locations l
        LEFT JOIN providers p ON p.h3 = l.h3
        LEFT JOIN expansion e ON e.h3 = l.h3
    """,

    "mart_address_status": """
        CREATE OR REPLACE TABLE marts.mart_address_status AS
        SELECT
            a.address_id,
            a.street_address,
            a.building_address,
            a.unit,
            a.city,
            a.state_usps,
            a.postcode,
            a.lon,
            a.lat,
            a.h3,
            coalesce(h.gap_status, 'no_fcc_locations')  AS hex_gap_status,
            coalesce(h.spectrum_locations, 0) > 0       AS hex_has_spectrum,
            coalesce(h.cox_locations, 0) > 0            AS hex_has_cox,
            coalesce(h.is_expansion_target, FALSE)      AS hex_is_expansion_target,
            a.source_dataset
        FROM staging.stg_addresses a
        LEFT JOIN marts.mart_hex_coverage h ON h.h3 = a.h3
    """,
}


def setup(conn: duckdb.DuckDBPyConnection):
    """Load the H3 extension and create the schemas."""
    conn.execute("INSTALL h3 FROM community; LOAD h3;")
    for schema in ("raw", "staging", "marts"):
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")


def latest_subdir(path: str) -> str:
    """Newest release folder (folder names are dates, so they sort)."""
    subdirs = sorted(d for d in os.listdir(path) if os.path.isdir(os.path.join(path, d)))
    if not subdirs:
        raise FileNotFoundError(f"No release folders in {path}; run the ingestion scripts first")
    return os.path.join(path, subdirs[-1])


def state_folders(fcc_release: str, states: list[str] | None = None) -> list[str]:
    """FCC state folders (named by FIPS code) to load: all downloaded, or the ones asked for."""
    found = sorted(d for d in os.listdir(fcc_release)
                   if os.path.isfile(os.path.join(fcc_release, d, "served_unserved.csv")))
    if states:
        missing = sorted(set(states) - set(found))
        if missing:
            raise FileNotFoundError(f"No FCC data for state(s) {missing}; run ingestion/fetch_fcc_bdc.py --state <fips>")
        found = [d for d in found if d in states]
    if not found:
        raise FileNotFoundError(f"No FCC state folders in {fcc_release}; run the ingestion scripts first")
    return [os.path.join(fcc_release, d) for d in found]


def sql_list(paths: list[str]) -> str:
    """A DuckDB list literal of file paths."""
    return "[" + ", ".join("'" + p.replace("\\", "/") + "'" for p in paths) + "]"


def load_raw(conn: duckdb.DuckDBPyConnection, states: list[str] | None = None, usps: list[str] | None = None):
    """
    Load the latest FCC and Overture files into the raw schema: every state
    downloaded (or only `states` / `usps`), stacked into one table each, so
    the globe shows all states at once and hexes on a state line join up.
    """
    folders = state_folders(latest_subdir(FCC_DIR), states)
    address_dir = latest_subdir(ADDRESS_DIR)
    address_files = sorted(
        os.path.join(address_dir, f) for f in os.listdir(address_dir)
        if f.startswith("addresses_") and f.endswith(".parquet")
        and (not usps or f[len("addresses_"):-len(".parquet")].upper() in {u.upper() for u in usps})
    )
    if not address_files:
        raise FileNotFoundError(f"No address files in {address_dir}; run ingestion/fetch_overture_addresses.py")
    logger.info(f"Loading FCC states {[os.path.basename(f) for f in folders]}, "
                f"addresses {[os.path.basename(f) for f in address_files]}")

    conn.execute(f"""
        CREATE OR REPLACE TABLE raw.fcc_served_unserved AS
        SELECT * FROM read_csv({sql_list([os.path.join(f, "served_unserved.csv") for f in folders])},
                               all_varchar = true, union_by_name = true)
    """)
    coverage = " UNION ALL BY NAME ".join(
        f"SELECT *, '{name}' AS provider FROM read_csv({sql_list(files)}, all_varchar = true, union_by_name = true)"
        for key, name in PROVIDER_FILES.items()
        if (files := [p for f in folders if os.path.exists(p := os.path.join(f, f"coverage_{key}.csv"))])
    )
    conn.execute(f"CREATE OR REPLACE TABLE raw.fcc_coverage AS {coverage}")
    conn.execute(f"CREATE OR REPLACE TABLE raw.addresses AS SELECT * FROM read_parquet({sql_list(address_files)}, union_by_name = true)")
    for table in ("fcc_served_unserved", "fcc_coverage", "addresses"):
        n = conn.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0]
        logger.success(f"raw.{table}: {n:,} rows")


def run_models(conn: duckdb.DuckDBPyConnection):
    for name, sql in {**STAGING_MODELS, **MART_MODELS}.items():
        conn.execute(sql)
        logger.success(f"{name} OK")


def export_for_globe(conn: duckdb.DuckDBPyConnection):
    """Write the marts as Parquet for the globe app."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for table in ("mart_hex_coverage", "mart_address_status"):
        path = os.path.join(OUTPUT_DIR, f"{table}.parquet")
        conn.execute(f"COPY marts.{table} TO '{path}' (FORMAT parquet)")
        logger.success(f"Exported -> data/output/globe/{table}.parquet")


# Globe layers: one GeoJSON Lines file per on/off layer in Broadband Atlas.
# Styling uses simplestyle properties (fill, fill-opacity, stroke), which the
# globe's GeoJSON layer reads per feature.
GLOBE_LAYERS = {
    "atlas_gaps": {
        "where": "gap_locations > 0",
        "name": "'Broadband gap: ' || gap_locations || ' of ' || fcc_locations || ' locations lack wired 100/20 Mbps'",
        "fill": "'#ff8a8a'",
        # light, see-through tints; a little stronger where more of the hex lacks service
        "fill_opacity": "round(0.18 + 0.27 * gap_locations / fcc_locations, 2)",
        "stroke": "'#ffb3b3'",
    },
    "atlas_spectrum": {
        "where": "spectrum_locations > 0",
        "name": "'Spectrum: ' || spectrum_locations || ' locations, up to ' || spectrum_max_down_mbps || ' Mbps'",
        "fill": "'#8cc4ff'",
        "fill_opacity": "0.32",
        "stroke": "'#b3d8ff'",
    },
    "atlas_cox": {
        # purple, so it doesn't read as the amber "partly served" address dots
        "where": "cox_locations > 0",
        "name": "'Cox: ' || cox_locations || ' locations, up to ' || cox_max_down_mbps || ' Mbps'",
        "fill": "'#c8a2ff'",
        "fill_opacity": "0.32",
        "stroke": "'#dcc6ff'",
    },
    "atlas_expansion": {
        "where": "is_expansion_target",
        "name": "'Expansion target: ' || gap_locations || ' locations without wired 100/20, next to Spectrum/Cox'",
        "fill": "'#fff08a'",
        "fill_opacity": "0.38",
        "stroke": "'#fff6b8'",
    },
}
# Hex outlines: thin and half see-through, so the map shows through.
GLOBE_STROKE_OPACITY = 0.7


def export_globe_layers(conn: duckdb.DuckDBPyConnection):
    """Write one GeoJSON Lines file per globe layer (hex polygons, styled)."""
    conn.execute("INSTALL spatial; LOAD spatial;")
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for name, spec in GLOBE_LAYERS.items():
        rows = conn.execute(f"""
            SELECT json_object(
                'type', 'Feature',
                'geometry', ST_AsGeoJSON(ST_GeomFromText(boundary_wkt))::JSON,
                'properties', json_object(
                    'name', {spec['name']},
                    'h3', h3,
                    'fcc_locations', fcc_locations,
                    'gap_locations', gap_locations,
                    'spectrum_locations', spectrum_locations,
                    'cox_locations', cox_locations,
                    'fill', {spec['fill']},
                    'fill-opacity', {spec['fill_opacity']},
                    'stroke', {spec['stroke']},
                    'stroke-opacity', {GLOBE_STROKE_OPACITY},
                    'stroke-width', 1
                )
            )
            FROM marts.mart_hex_coverage
            WHERE {spec['where']}
        """).fetchall()
        path = os.path.join(OUTPUT_DIR, f"{name}.geojsonl")
        with open(path, "w", encoding="utf-8") as fh:
            fh.writelines(f"{r[0]}\n" for r in rows)
        logger.success(f"Exported {len(rows):,} features -> data/output/globe/{name}.geojsonl")


# Address points are far too many to draw at once (Nebraska alone has 862k),
# so they are split into tiles: one file per H3 resolution-7 cell (~5 km²,
# a dense city tile holds a few thousand). The globe loads only the tiles
# around the camera when zoomed in close.
ADDRESS_TILE_RES = 7
ADDRESS_STATUS_STYLE = {
    # hex_gap_status -> (marker colour, label)
    "served":           ("#3ddc84", "Area served: wired 100/20 Mbps available"),
    "partial":          ("#ffb020", "Area partly served: some locations lack wired 100/20"),
    "gap":              ("#ff3b3b", "Area unserved: no wired 100/20 Mbps"),
    "no_fcc_locations": ("#9aa4b2", "No FCC broadband locations in this area"),
}


def export_address_tiles(conn: duckdb.DuckDBPyConnection):
    """Write address points as per-cell GeoJSON Lines tiles plus an index of the tiles."""
    tile_dir = os.path.join(OUTPUT_DIR, "addresses")
    os.makedirs(tile_dir, exist_ok=True)
    for old in os.listdir(tile_dir):
        os.remove(os.path.join(tile_dir, old))
    colours = " ".join(f"WHEN '{k}' THEN '{c}'" for k, (c, _) in ADDRESS_STATUS_STYLE.items())
    labels = " ".join(f"WHEN '{k}' THEN '{l}'" for k, (_, l) in ADDRESS_STATUS_STYLE.items())
    # Units of one building (apartments, suites) share a point, so their dots
    # would sit exactly on top of each other. One feature per building and
    # spot instead, listing every unit; multi-unit buildings get a bigger dot.
    result = conn.execute(f"""
        WITH buildings AS (
            SELECT
                h3_cell_to_parent(h3, {ADDRESS_TILE_RES})   AS tile,
                round(lon, 6)                               AS lon,
                round(lat, 6)                               AS lat,
                building_address,
                city,
                any_value(postcode)                         AS postcode,
                any_value(hex_gap_status)                   AS hex_gap_status,
                bool_or(hex_has_spectrum)                   AS hex_has_spectrum,
                bool_or(hex_has_cox)                        AS hex_has_cox,
                bool_or(hex_is_expansion_target)            AS hex_is_expansion_target,
                count(*)                                    AS addresses,
                count(DISTINCT unit)                        AS units,
                string_agg(unit, ', ' ORDER BY length(unit), unit) AS unit_list  -- natural order: 2 before 10
            FROM marts.mart_address_status
            GROUP BY tile, round(lon, 6), round(lat, 6), building_address, city
        )
        SELECT
            tile,
            json_object(
                'type', 'Feature',
                'geometry', json_object('type', 'Point', 'coordinates', [lon, lat]),
                'properties', json_object(
                    -- one unit: part of the address ("12 Main St APT 3, City");
                    -- several: the building, with how many ("12 Main St, City (8 units)")
                    'name', CASE WHEN units = 1
                                 THEN concat_ws(', ', building_address || ' ' || unit_list, city)
                                 ELSE concat_ws(', ', building_address, city)
                                      || CASE WHEN units > 1 THEN ' (' || units || ' units)' ELSE '' END
                            END,
                    -- the card shows this as a paragraph: every unit, readable at a glance
                    'description', CASE WHEN units > 0
                                        THEN CASE WHEN units = 1 THEN 'Unit: ' ELSE 'Units (' || units || '): ' END || unit_list
                                   END,
                    'zip', postcode,
                    'units', units,
                    'unit_list', unit_list,
                    'status', CASE hex_gap_status {labels} END,
                    'spectrum_in_area', hex_has_spectrum,
                    'cox_in_area', hex_has_cox,
                    'expansion_target', hex_is_expansion_target,
                    'marker-color', CASE hex_gap_status {colours} END,
                    'marker-size', CASE WHEN units > 1 THEN 'medium' ELSE 'small' END
                )
            )                                               AS feature,
            addresses
        FROM buildings
        ORDER BY tile
    """)
    index, current, lines = {}, None, []

    def flush():
        if current is not None:
            with open(os.path.join(tile_dir, f"{current}.geojsonl"), "w", encoding="utf-8") as fh:
                fh.writelines(lines)
            index[current] = len(lines)

    # Streamed in batches: millions of features would not fit in memory at once.
    total_addresses = buildings = 0
    while batch := result.fetchmany(50_000):
        for tile, feature, addresses in batch:
            if tile != current:
                flush()
                current, lines = tile, []
            lines.append(f"{feature}\n")
            total_addresses += addresses
        buildings += len(batch)
    flush()
    with open(os.path.join(tile_dir, "index.json"), "w", encoding="utf-8") as fh:
        json.dump({"resolution": ADDRESS_TILE_RES, "tiles": index}, fh)
    logger.success(
        f"Exported {total_addresses:,} addresses as {buildings:,} buildings in {len(index):,} tiles"
        " -> data/output/globe/addresses/"
    )


# The address search index is split by house number so a search fetches one
# small file. Keep in step with the atlas (src/atlas/addressSearch.js).
ADDRESS_SEARCH_SHARDS = 1024


def export_address_search(conn: duckdb.DuckDBPyConnection):
    """
    Write the address search index: every addressed spot, grouped by house
    number, in ADDRESS_SEARCH_SHARDS files (shard = the number's digits mod
    the shard count). Each row: [street, city, zip, state, lon, lat, units].
    """
    out_dir = os.path.join(OUTPUT_DIR, "address-search")
    os.makedirs(out_dir, exist_ok=True)
    for old in os.listdir(out_dir):
        os.remove(os.path.join(out_dir, old))
    result = conn.execute(f"""
        WITH spots AS (
            SELECT
                split_part(building_address, ' ', 1)               AS number,
                substr(building_address, length(split_part(building_address, ' ', 1)) + 2) AS street,
                city,
                any_value(postcode)                                AS postcode,
                any_value(state_usps)                              AS state,
                round(lon, 6)                                      AS lon,
                round(lat, 6)                                      AS lat,
                coalesce(string_agg(DISTINCT unit, ','), '')       AS units
            FROM marts.mart_address_status
            WHERE regexp_matches(split_part(building_address, ' ', 1), '\\d')
            GROUP BY building_address, city, round(lon, 6), round(lat, 6)
        )
        SELECT
            CAST(right(regexp_extract(number, '(\\d+)', 1), 9) AS BIGINT) % {ADDRESS_SEARCH_SHARDS} AS shard,
            number, street, city, postcode, state, lon, lat, units
        FROM spots
        WHERE street <> ''
        ORDER BY shard, number
    """)
    current, rows, files, total = None, {}, 0, 0

    def flush():
        nonlocal files
        if current is not None:
            with open(os.path.join(out_dir, f"{current}.json"), "w", encoding="utf-8") as fh:
                json.dump(rows, fh, separators=(",", ":"))
            files += 1

    while batch := result.fetchmany(50_000):
        for shard, number, street, city, postcode, state, lon, lat, units in batch:
            if shard != current:
                flush()
                current, rows = shard, {}
            rows.setdefault(number.lower(), []).append([street, city, postcode, state, lon, lat, units])
            total += 1
    flush()
    logger.success(f"Exported {total:,} addressed spots for search in {files:,} files -> data/output/globe/address-search/")


STATE_BOUNDARIES = os.path.join(BASE_DIR, "data", "raw", "census", "cb_2024_us_state_5m.zip")


def export_state_layer(conn: duckdb.DuckDBPyConnection):
    """
    Write the state borders layer: one polygon per state (50 + DC + Puerto
    Rico) with that state's broadband numbers, or a note that none are
    loaded yet. Clicking a state in the globe fits it in view.
    """
    if not os.path.exists(STATE_BOUNDARIES):
        logger.warning("No state boundaries; run ingestion/fetch_state_boundaries.py (skipping the borders layer)")
        return
    conn.execute("INSTALL spatial; LOAD spatial;")
    shp = "/vsizip/" + STATE_BOUNDARIES.replace(os.sep, "/") + "/cb_2024_us_state_5m.shp"
    rows = conn.execute(f"""
        WITH fcc AS (
            SELECT left(block_geoid, 2)                         AS fips,
                   count(*)                                     AS fcc_locations,
                   count(*) FILTER (WHERE NOT has_wired_100_20) AS gap_locations
            FROM staging.stg_fcc_locations GROUP BY 1
        ),
        providers AS (
            SELECT left(block_geoid, 2)                                         AS fips,
                   count(DISTINCT location_id) FILTER (WHERE provider = 'Spectrum') AS spectrum_locations,
                   count(DISTINCT location_id) FILTER (WHERE provider = 'Cox')      AS cox_locations
            FROM staging.stg_fcc_coverage GROUP BY 1
        ),
        addresses AS (
            SELECT state_usps AS usps, count(*) AS addresses
            FROM staging.stg_addresses GROUP BY 1
        )
        SELECT json_object(
            'type', 'Feature',
            'geometry', ST_AsGeoJSON(s.geom)::JSON,
            'properties', json_object(
                'name', s.NAME,
                'usps', s.STUSPS,
                'fips', s.STATEFP,
                'has_data', f.fips IS NOT NULL,
                'description', CASE WHEN f.fips IS NULL
                    THEN 'No broadband data loaded for this state yet.'
                    ELSE format('{{:,}} of {{:,}} FCC locations ({{}}%) lack wired 100/20 Mbps.',
                                f.gap_locations, f.fcc_locations,
                                round(100.0 * f.gap_locations / f.fcc_locations, 1))
                    END,
                'fcc_locations', f.fcc_locations,
                'gap_locations', f.gap_locations,
                'spectrum_locations', coalesce(p.spectrum_locations, 0),
                'cox_locations', coalesce(p.cox_locations, 0),
                'addresses', a.addresses,
                -- a faint tint (so the inside is clickable) and a clear border;
                -- states with data get the accent colour
                'fill', '#4fe3ff',
                'fill-opacity', 0.04,
                'stroke', CASE WHEN f.fips IS NULL THEN '#e6edf3' ELSE '#4fe3ff' END,
                'stroke-opacity', CASE WHEN f.fips IS NULL THEN 0.45 ELSE 0.9 END,
                'stroke-width', CASE WHEN f.fips IS NULL THEN 1 ELSE 2 END
            )
        )
        FROM ST_Read('{shp}') s
        LEFT JOIN fcc f       ON f.fips = s.STATEFP
        LEFT JOIN providers p ON p.fips = s.STATEFP
        LEFT JOIN addresses a ON a.usps = s.STUSPS
        WHERE s.STATEFP <= '56' OR s.STATEFP = '72'
        ORDER BY s.NAME
    """).fetchall()
    path = os.path.join(OUTPUT_DIR, "atlas_states.geojsonl")
    with open(path, "w", encoding="utf-8") as fh:
        fh.writelines(f"{r[0]}\n" for r in rows)
    logger.success(f"Exported {len(rows)} state borders -> data/output/globe/atlas_states.geojsonl")


def summary(conn: duckdb.DuckDBPyConnection):
    df = conn.execute("""
        SELECT
            count(*)                                        AS hexes,
            sum(fcc_locations)                              AS fcc_locations,
            sum(gap_locations)                              AS gap_locations,
            count(*) FILTER (WHERE spectrum_locations > 0)  AS spectrum_hexes,
            count(*) FILTER (WHERE cox_locations > 0)       AS cox_hexes,
            count(*) FILTER (WHERE is_expansion_target)     AS expansion_hexes,
            sum(gap_locations) FILTER (WHERE is_expansion_target) AS expansion_gap_locations
        FROM marts.mart_hex_coverage
    """).fetchdf()
    logger.success(f"\nHex coverage summary:\n{df.to_string(index=False)}")
    df = conn.execute("""
        SELECT hex_gap_status, count(*) AS addresses
        FROM marts.mart_address_status GROUP BY 1 ORDER BY 2 DESC
    """).fetchdf()
    logger.success(f"\nAddresses by hex status:\n{df.to_string(index=False)}")


def run_coverage_transforms(states: list[str] | None = None, usps: list[str] | None = None):
    conn = duckdb.connect(DB_PATH)
    # Stay well inside a 16 GB machine; DuckDB spills to disk past this.
    conn.execute("SET memory_limit = '4GB'")
    spill = os.path.abspath(os.path.join(BASE_DIR, "data", "staging", "duckdb_tmp"))
    os.makedirs(spill, exist_ok=True)
    conn.execute(f"SET temp_directory = '{spill.replace(os.sep, '/')}'")
    setup(conn)
    load_raw(conn, states, usps)
    run_models(conn)
    export_for_globe(conn)
    export_globe_layers(conn)
    export_address_tiles(conn)
    export_address_search(conn)
    export_state_layer(conn)
    summary(conn)
    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--state", nargs="*", help="state FIPS codes to load (default: every state downloaded)")
    parser.add_argument("--usps", nargs="*", help="state postal codes for addresses (default: every state downloaded)")
    args = parser.parse_args()
    run_coverage_transforms(args.state, args.usps)
