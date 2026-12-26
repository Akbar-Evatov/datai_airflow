"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path
import csv

_FILE_RE = re.compile(r"^(.+?)(?:_v(\d+))?\.csv$", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    
    day_dir = Path(landing_dir) / "sales" / business_date.isoformat() # build path for the given business_date
    if not day_dir.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}

    for entry in day_dir.iterdir():
        if not entry.is_file() or entry.stat().st_size == 0:
            continue

        match = _FILE_RE.fullmatch(entry.name)
        if not match:
            continue

        store_id = match.group(1).upper()
        version = int(match.group(2)) if match.group(2) else 1

        
        if store_id not in best or version > best[store_id][0]:
            best[store_id] = (version, entry)

    return {store_id: path for store_id, (_, path) in best.items()}

def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    stores_path = Path(landing_dir) / "stores.csv"
    expected: list[str] = []

    with stores_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_raw = row["closed_on"].strip()
            closed_on = dt.date.fromisoformat(closed_raw) if closed_raw else None
        
            if (opened_on <= business_date and (closed_on is None or business_date < closed_on)):
                expected.append(row["store_id"].strip().upper())
    
    return sorted(expected)
    



def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if not expected:
        return True
    
    found = list_sales_files(landing_dir, business_date)
    arrived = len([store_id for store_id in expected if store_id in found])
    return (arrived / len(expected)) >= min_share
