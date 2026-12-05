"""
fetch_fcc_bdc.py
----------------
Ingestion for FCC National Broadband Map (Broadband Data Collection) data.

For one state, downloads from the FCC public API:
  - the state's Served/Unserved file: one row per broadband-serviceable
    location, flagging whether 100/20 Mbps service is available
  - each selected provider's Location Coverage file: one row per location
    the provider reports serving, with technology and max speeds

Every row carries location_id, block_geoid and h3_res8_id. No street
addresses or coordinates are public (those are in the licensed FCC Fabric).

Files land in data/raw/fcc/<as_of_date>/<state_fips>/ (gitignored).

Usage:
  python ingestion/fetch_fcc_bdc.py              # Nebraska, Spectrum + Cox
  python ingestion/fetch_fcc_bdc.py --state 04   # Arizona

Author: Joey | Broadband Pipeline Portfolio Project
"""

import argparse
import io
import json
import os
import zipfile
from datetime import datetime

from loguru import logger

from fcc_client import BASE_URL, get_session, list_as_of_dates

RAW_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "fcc")

DEFAULT_STATE_FIPS = "31"   # Nebraska
PROVIDERS = {
    "130235": "charter",    # brand name: Spectrum
    "130360": "cox",
}


def latest_availability_date(dates: list[dict]) -> str:
    """Newest availability release, e.g. '2026-06-30'."""
    return max(d["as_of_date"] for d in dates if d.get("data_type") == "availability")


def select_files(files: list[dict], state_fips: str, provider_ids: dict) -> list[dict]:
    """
    From the FCC's list of ~10k downloadable files, pick the ones this
    pipeline needs for one state: the Served/Unserved file plus each
    selected provider's fixed broadband Location Coverage file.
    """
    picked = []
    for f in files:
        if f.get("state_fips") != state_fips or f.get("technology_type") != "Fixed Broadband":
            continue
        if f.get("subcategory") == "Served-Unserved":
            picked.append(f)
        elif f.get("subcategory") == "Location Coverage" and f.get("provider_id") in provider_ids:
            picked.append(f)
    return picked


def output_name(f: dict, provider_ids: dict) -> str:
    """Stable local file name, e.g. 'served_unserved.csv' or 'coverage_charter.csv'."""
    if f["subcategory"] == "Served-Unserved":
        return "served_unserved.csv"
    return f"coverage_{provider_ids[f['provider_id']]}.csv"


def download_file(session, f: dict, path: str):
    """Download one FCC file (a zip holding one CSV) and save the CSV."""
    logger.info(f"Downloading {f['file_name']} ({int(f['record_count']):,} rows)...")
    response = session.get(f"{BASE_URL}/downloads/downloadFile/availability/{f['file_id']}", timeout=1800)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as z:
        csv_name = next(n for n in z.namelist() if n.endswith(".csv"))
        with z.open(csv_name) as src, open(path, "wb") as dst:
            dst.write(src.read())
    logger.success(f"Saved {os.path.relpath(path)}")


def run_fcc_ingestion(state_fips: str = DEFAULT_STATE_FIPS, provider_ids: dict = PROVIDERS) -> str:
    """Download the state's FCC files for the latest release. Returns the output folder."""
    session = get_session()
    as_of = latest_availability_date(list_as_of_dates(session))
    out_dir = os.path.join(RAW_DIR, as_of, state_fips)
    os.makedirs(out_dir, exist_ok=True)
    logger.info(f"FCC availability release {as_of}, state FIPS {state_fips} -> {out_dir}")

    response = session.get(f"{BASE_URL}/downloads/listAvailabilityData/{as_of}", timeout=120)
    response.raise_for_status()
    files = select_files(response.json()["data"], state_fips, provider_ids)
    if not files:
        raise RuntimeError(f"No FCC files found for state {state_fips} in release {as_of}")

    manifest = {"as_of_date": as_of, "state_fips": state_fips,
                "downloaded_at": datetime.now().isoformat(), "files": []}
    for f in files:
        path = os.path.join(out_dir, output_name(f, provider_ids))
        if os.path.exists(path):
            logger.info(f"Already have {os.path.basename(path)}, skipping")
        else:
            download_file(session, f, path)
        manifest["files"].append({"local": os.path.basename(path), "fcc_file": f["file_name"],
                                  "provider": f.get("provider_name"), "rows": int(f["record_count"])})

    with open(os.path.join(out_dir, "manifest.json"), "w") as fh:
        json.dump(manifest, fh, indent=2)
    logger.success(f"FCC ingestion complete: {len(files)} files")
    return out_dir


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--state", default=DEFAULT_STATE_FIPS, help="state FIPS code, e.g. 31 = Nebraska")
    run_fcc_ingestion(parser.parse_args().state)
