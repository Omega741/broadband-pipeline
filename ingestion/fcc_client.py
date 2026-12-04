"""
fcc_client.py
-------------
Minimal client for the FCC National Broadband Map public API
(Broadband Data Collection, https://broadbandmap.fcc.gov).

The API is free but needs an FCC account token. Credentials come from
.env (gitignored), never from code:

  FCC_USERNAME=...
  FCC_API_TOKEN=...

Run this file directly to check the credentials work:
  python ingestion/fcc_client.py

Author: Joey | Broadband Pipeline Portfolio Project
"""

import os

import requests
from dotenv import load_dotenv
from loguru import logger

BASE_URL = "https://broadbandmap.fcc.gov/api/public/map"
ENV_PATH = os.path.join(os.path.dirname(__file__), "..", ".env")


def get_session() -> requests.Session:
    """Session with the FCC auth headers set from .env."""
    load_dotenv(ENV_PATH)
    username = os.getenv("FCC_USERNAME")
    token = os.getenv("FCC_API_TOKEN")
    if not username or not token:
        raise RuntimeError("FCC_USERNAME and FCC_API_TOKEN must be set in .env")
    session = requests.Session()
    session.headers.update({
        "username": username,
        "hash_value": token,
        "User-Agent": "broadband-pipeline-portfolio/1.0",
    })
    return session


def list_as_of_dates(session: requests.Session) -> list[dict]:
    """Data releases the FCC has published (e.g. availability as of June 2025)."""
    response = session.get(f"{BASE_URL}/listAsOfDates", timeout=60)
    response.raise_for_status()
    return response.json().get("data", [])


if __name__ == "__main__":
    try:
        dates = list_as_of_dates(get_session())
    except requests.HTTPError as e:
        logger.error(f"FCC API refused the request ({e.response.status_code}): {e.response.text[:200]}")
        raise SystemExit(1)
    availability = sorted(d["as_of_date"] for d in dates if d.get("data_type") == "availability")
    logger.success(f"FCC API login works. {len(availability)} availability releases, latest: {availability[-1:]}")
