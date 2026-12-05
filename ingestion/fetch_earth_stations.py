"""
fetch_earth_stations.py
-----------------------
Ingestion for satellite dishes: the FCC's Incumbent C-Band Earth Station
List (DA 25-960, November 14, 2025), a public spreadsheet of every
registered C-band receive dish in the contiguous US, with the owner, call
sign and the antenna's coordinates.

Cable companies receive TV channels at their hubs with these dishes; the
transform keeps Spectrum's (Charter) and Cox's.

Output: data/raw/fcc_earth_stations/DA-25-960A2.xlsx (gitignored).

Usage:
  python ingestion/fetch_earth_stations.py

Author: Joey | Broadband Pipeline Portfolio Project
"""

import os

import requests
from loguru import logger

RAW_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "fcc_earth_stations")

# Pinned release; bump deliberately when the FCC updates the list.
LIST_FILE = "DA-25-960A2.xlsx"
URL = f"https://docs.fcc.gov/public/attachments/{LIST_FILE}"


def earth_station_list_path() -> str:
    return os.path.join(RAW_DIR, LIST_FILE)


def run_earth_station_ingestion() -> str:
    """Download the earth station list once. Returns its path."""
    path = earth_station_list_path()
    if os.path.exists(path):
        logger.info(f"Already have {os.path.relpath(path)}, skipping")
        return path
    os.makedirs(RAW_DIR, exist_ok=True)
    logger.info(f"Downloading {URL} ...")
    response = requests.get(URL, timeout=300, headers={"User-Agent": "broadband-pipeline-portfolio/1.0"})
    response.raise_for_status()
    # An .xlsx is a zip; the FCC answers a missing file with an HTML page.
    if not response.content.startswith(b"PK"):
        raise RuntimeError(f"{URL} did not return a spreadsheet")
    with open(path, "wb") as fh:
        fh.write(response.content)
    logger.success(f"Saved {len(response.content) / 1e6:.1f} MB -> {os.path.relpath(path)}")
    return path


if __name__ == "__main__":
    run_earth_station_ingestion()
