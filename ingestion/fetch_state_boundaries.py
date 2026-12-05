"""
fetch_state_boundaries.py
-------------------------
Ingestion for US state boundaries: the Census Bureau's cartographic
boundary file at 1:5,000,000 (public domain). Generalized for maps:
shorelines are smoothed, but state lines sit within a few hundred metres.

Output: data/raw/census/cb_<year>_us_state_5m.zip (gitignored). The
transform reads the shapefile inside the zip directly with DuckDB spatial.

Usage:
  python ingestion/fetch_state_boundaries.py

Author: Joey | Broadband Pipeline Portfolio Project
"""

import os

import requests
from loguru import logger

RAW_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "census")

# Pinned vintage; bump deliberately.
BOUNDARY_YEAR = 2024
URL = "https://www2.census.gov/geo/tiger/GENZ{year}/shp/cb_{year}_us_state_5m.zip"


def boundary_zip_path(year: int = BOUNDARY_YEAR) -> str:
    return os.path.join(RAW_DIR, f"cb_{year}_us_state_5m.zip")


def run_boundary_ingestion(year: int = BOUNDARY_YEAR) -> str:
    """Download the state boundary zip once. Returns its path."""
    path = boundary_zip_path(year)
    if os.path.exists(path):
        logger.info(f"Already have {os.path.relpath(path)}, skipping")
        return path
    os.makedirs(RAW_DIR, exist_ok=True)
    url = URL.format(year=year)
    logger.info(f"Downloading {url} ...")
    response = requests.get(url, timeout=300, headers={"User-Agent": "broadband-pipeline-portfolio/1.0"})
    response.raise_for_status()
    if not response.content.startswith(b"PK"):
        raise RuntimeError(f"{url} did not return a zip file")
    with open(path, "wb") as fh:
        fh.write(response.content)
    logger.success(f"Saved {len(response.content) / 1e6:.1f} MB -> {os.path.relpath(path)}")
    return path


if __name__ == "__main__":
    run_boundary_ingestion()
