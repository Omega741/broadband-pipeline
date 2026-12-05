"""
fetch_overture_addresses.py
---------------------------
Ingestion for address points from Overture Maps (free, open data).

In the US, Overture's addresses come from the National Address Database
(NAD, US DOT), built from state and county address programs, with state
and county sources filling NAD's gaps. Each address has a house number,
street, unit, city, postcode and exact coordinates.

DuckDB reads Overture's GeoParquet straight from its public S3 bucket and
keeps only one state, so no full national download is needed.

Output: data/raw/overture/<release>/addresses_<state>.parquet (gitignored)

Usage:
  python ingestion/fetch_overture_addresses.py             # Nebraska
  python ingestion/fetch_overture_addresses.py --state 04  # Arizona
  (another state: add it to STATES first)

Author: Joey | Broadband Pipeline Portfolio Project
"""

import argparse
import os

import duckdb
from loguru import logger

RAW_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "overture")

# Pinned so a new Overture release (the addresses theme is still "alpha")
# can't change the schema under the pipeline. Bump deliberately.
OVERTURE_RELEASE = "2026-11-18.0"
SOURCE = ("s3://overturemaps-us-west-2/release/{release}"
          "/theme=addresses/type=address/*.parquet")

# state FIPS -> (USPS code, bounding box lon_min, lat_min, lon_max, lat_max)
# The bbox only speeds up the S3 scan; the USPS code does the real filtering.
STATES = {
    "04": ("AZ", (-114.82, 31.33, -109.04, 37.01)),
    "31": ("NE", (-104.06, 39.99, -95.30, 43.01)),
}


def extract_query(source: str, usps: str, bbox: tuple) -> str:
    """SQL that pulls one state's addresses into a flat, analysis-friendly shape."""
    xmin, ymin, xmax, ymax = bbox
    return f"""
        SELECT
            id                                  AS address_id,
            number,
            street,
            unit,
            postcode,
            address_levels[2].value             AS city,
            address_levels[1].value             AS state_usps,
            bbox.xmin                           AS lon,
            bbox.ymin                           AS lat,
            sources[1].dataset                  AS source_dataset
        FROM read_parquet('{source}', hive_partitioning = 1)
        WHERE country = 'US'
          AND address_levels[1].value = '{usps}'
          AND bbox.xmin BETWEEN {xmin} AND {xmax}
          AND bbox.ymin BETWEEN {ymin} AND {ymax}
    """


def run_address_ingestion(state_fips: str = "31", release: str = OVERTURE_RELEASE) -> str:
    """Download one state's address points. Returns the parquet path."""
    usps, bbox = STATES[state_fips]
    out_dir = os.path.join(RAW_DIR, release)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"addresses_{usps.lower()}.parquet")
    if os.path.exists(path):
        logger.info(f"Already have {os.path.relpath(path)}, skipping")
        return path

    logger.info(f"Reading Overture {release} addresses for {usps} from S3 (takes a minute or two)...")
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; SET s3_region = 'us-west-2';")
    sql = extract_query(SOURCE.format(release=release), usps, bbox)
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    n = con.execute(f"SELECT count(*) FROM '{path}'").fetchone()[0]
    con.close()
    logger.success(f"Saved {n:,} addresses -> {os.path.relpath(path)}")
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--state", default="31", help="state FIPS code (must be in STATES)")
    run_address_ingestion(parser.parse_args().state)
