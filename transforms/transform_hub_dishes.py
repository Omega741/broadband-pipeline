"""
transform_hub_dishes.py
-----------------------
Spectrum (Charter) and Cox satellite dishes from the FCC Incumbent C-Band
Earth Station List, as a map layer for the atlas.

These are receive-only dishes at cable hubs (headends): they take in TV
channels sent down by C-band satellites. Internet traffic does not use
them; it reaches the hubs over fiber.

The FCC list rarely names the satellite a dish points at (most register
"ALSAT", any US-licensed satellite), so no dish-to-satellite link is drawn.

Input:  data/raw/fcc_earth_stations/DA-25-960A2.xlsx (fetch_earth_stations.py)
Output: data/output/globe/atlas_hub_dishes.geojsonl, one feature per site

Usage:
  python transforms/transform_hub_dishes.py

Author: Joey | Broadband Pipeline Portfolio Project
"""

import json
import os
import re

import duckdb
from loguru import logger

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
LIST_PATH = os.path.join(BASE_DIR, "data", "raw", "fcc_earth_stations", "DA-25-960A2.xlsx")
OUTPUT_PATH = os.path.join(BASE_DIR, "data", "output", "globe", "atlas_hub_dishes.geojsonl")
SHEET = "Inc Earth Stations-Alphabetical"
HUB_SPAN_DEG = 0.003

# Each company's dots in its coverage layer's colour (atlas broadbandLayers.js).
COMPANY_STYLE = {
    "Spectrum": "#2f8cff",
    "Cox": "#ff9f1a",
}
COMPANIES = tuple(COMPANY_STYLE)


def company_of(applicant: str | None) -> str | None:
    """
    The cable company a registrant belongs to, or None. Spectrum's dishes are
    filed by Charter's "Spectrum ..., LLC" subsidiaries; Cox's by CoxCom and
    the regional "Cox Communications ..." companies. Cox Radio and Cox
    Television are other (former) Cox businesses, not the cable company.
    """
    name = (applicant or "").strip()
    if re.match(r"(?i)^(coxcom\b|cox communications\b)", name):
        return "Cox"
    if re.match(r"(?i)^(spectrum\b|charter communications\b)", name):
        return "Spectrum"
    return None


def dms_to_degrees(deg, minutes, sec, hemisphere) -> float | None:
    """Degrees, minutes, seconds and N/S/E/W as signed decimal degrees."""
    try:
        value = float(deg) + float(minutes or 0) / 60 + float(sec or 0) / 3600
    except (TypeError, ValueError):
        return None
    return -value if str(hemisphere).strip().upper() in ("S", "W") else value


def read_stations(path: str = LIST_PATH) -> list[dict]:
    """Every row of the list, as dicts keyed by its header row."""
    conn = duckdb.connect()
    conn.execute("INSTALL excel; LOAD excel;")
    # Row 1 is the sheet's title; the header is row 2.
    rel = conn.execute(
        "SELECT * FROM read_xlsx(?, sheet = ?, all_varchar = true, range = 'A2:Z100000', header = true)",
        [path, SHEET],
    )
    columns = [d[0] for d in rel.description]
    return [dict(zip(columns, row)) for row in rel.fetchall()]


def hub_sites(rows: list[dict]) -> list[dict]:
    """Spectrum and Cox antennas, gathered into one entry per site."""
    sites: dict[tuple, dict] = {}
    for row in rows:
        company = company_of(row.get("#ApplicantName"))
        if not company:
            continue
        lat = dms_to_degrees(row.get("LatDeg"), row.get("LatMin"), row.get("LatSec"), row.get("LatHem"))
        lon = dms_to_degrees(row.get("LonDeg"), row.get("LonMin"), row.get("LonSec"), row.get("LonHem"))
        if lat is None or lon is None:
            continue
        # A hub's dishes each have their own call sign, metres apart: one
        # site per company and ~300 m spot.
        key = (company, round(lat / HUB_SPAN_DEG), round(lon / HUB_SPAN_DEG))
        site = sites.setdefault(key, {
            "company": company,
            "registrant": row["#ApplicantName"].strip(),
            "callsigns": set(),
            "street": (row.get("SiteStreet1") or "").strip(),
            "city": (row.get("SiteCity") or "").strip().title(),
            "state": (row.get("SiteState") or "").strip(),
            "zip": (row.get("SiteZipCode") or "").strip(),
            "file_numbers": set(),
            "antennas": 0,
            "lat": lat,
            "lon": lon,
        })
        try:
            site["antennas"] += int(float(row.get("Quantity") or 1))
        except ValueError:
            site["antennas"] += 1
        if row.get("Callsign"):
            site["callsigns"].add(row["Callsign"])
        if row.get("FileNumber"):
            site["file_numbers"].add(row["FileNumber"])
    return list(sites.values())


def site_feature(site: dict) -> dict:
    where = ", ".join(p for p in (site["city"], site["state"]) if p)
    antennas = site["antennas"]
    callsigns = ", ".join(sorted(site["callsigns"]))
    signs = "call sign" if len(site["callsigns"]) == 1 else "call signs"
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [round(site["lon"], 6), round(site["lat"], 6)]},
        "properties": {
            "name": f"{site['company']} hub dish · {where}",
            "description": (
                f"{antennas} C-band receive dish{'es' if antennas != 1 else ''} registered to "
                f"{site['registrant']} (FCC {signs} {callsigns}). Receives TV channels "
                "from satellites; internet traffic reaches hubs over fiber."
            ),
            "company": site["company"],
            "registrant": site["registrant"],
            "callsigns": callsigns,
            "address": ", ".join(p for p in (site["street"], where, site["zip"]) if p),
            "antennas": antennas,
            "fcc_files": ", ".join(sorted(site["file_numbers"])),
            "source": "FCC Incumbent C-Band Earth Station List (DA 25-960, Nov 14 2025)",
            "marker-color": COMPANY_STYLE[site["company"]],
            "marker-size": "medium",
        },
    }


def run_hub_dishes(path: str = LIST_PATH, out: str = OUTPUT_PATH) -> int:
    sites = hub_sites(read_stations(path))
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        for site in sorted(sites, key=lambda s: (s["company"], s["state"], s["city"])):
            fh.write(json.dumps(site_feature(site)) + "\n")
    by_company = {c: sum(1 for s in sites if s["company"] == c) for c in COMPANIES}
    logger.success(f"Exported {len(sites)} hub dish sites {by_company} -> {os.path.relpath(out)}")
    return len(sites)


if __name__ == "__main__":
    run_hub_dishes()
