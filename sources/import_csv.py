"""Import an external site list (CSV or GeoJSON) into external/<category>.json.

This is the catch-all for lists that don't have a dedicated adapter: ASI
circle lists, state archaeology board notifications, university department
gazetteers, etc. Assemble the list into a CSV (or GeoJSON) with at least a
name and coordinates, then run:

    python sources/import_csv.py path/to/list.csv --category "asi chennai circle"
    python sources/import_csv.py path/to/sites.geojson --category "kerala state monuments"

CSV column names are matched loosely (case-insensitive):
    name  <- name | title | monument | site
    lat   <- lat | latitude | y
    lng   <- lng | lon | long | longitude | x
    note  <- note | description | remarks | district (optional)
    url   <- url | link | source (optional)

GeoJSON: Point features; name/note/url taken from properties via the same
loose matching.

The output record shape matches the scraped Google lists, so the merge in
convert.py picks the file up and dedups against existing places by
name + proximity.
"""

import argparse
import csv
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from convert import atomic_write_json, safe_http_url  # noqa: E402

EXTERNAL_DIR = "external"

COLUMN_ALIASES = {
    "name": ["name", "title", "monument", "site", "monument name", "site name"],
    "lat": ["lat", "latitude", "y"],
    "lng": ["lng", "lon", "long", "longitude", "x"],
    "note": ["note", "description", "remarks", "district", "village"],
    "url": ["url", "link", "source"],
}


def pick(props, field):
    lower = {str(k).strip().lower(): v for k, v in props.items() if v is not None}
    for alias in COLUMN_ALIASES[field]:
        if alias in lower and str(lower[alias]).strip():
            return str(lower[alias]).strip()
    return ""


def records_from_csv(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            yield row


def records_from_geojson(path):
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    for feat in data.get("features", []):
        geom = feat.get("geometry") or {}
        if geom.get("type") != "Point":
            continue
        props = dict(feat.get("properties") or {})
        lng, lat = geom["coordinates"][:2]
        props.setdefault("lat", lat)
        props.setdefault("lng", lng)
        yield props


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input", help="CSV or GeoJSON file")
    ap.add_argument("--category", required=True,
                    help="category name for the explorer (also the output file name)")
    args = ap.parse_args()

    if args.input.lower().endswith((".geojson", ".json")):
        rows = records_from_geojson(args.input)
    else:
        rows = records_from_csv(args.input)

    records, skipped = [], 0
    for row in rows:
        name = pick(row, "name")
        try:
            lat, lng = float(pick(row, "lat")), float(pick(row, "lng"))
        except ValueError:
            skipped += 1
            continue
        if not name:
            name = f"{lat:.5f},{lng:.5f}"
        records.append({
            "name": name,
            "lat": lat,
            "lng": lng,
            "url": safe_http_url(pick(row, "url")) or f"https://www.google.com/maps?q={lat},{lng}",
            "note": pick(row, "note"),
            "tags": "",
        })

    if not records:
        sys.exit("No usable rows found — check the column names "
                 f"(expected something like {COLUMN_ALIASES['name'] + COLUMN_ALIASES['lat'] + COLUMN_ALIASES['lng']})")

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    out = os.path.join(EXTERNAL_DIR, f"{args.category.strip().lower()}.json")
    atomic_write_json(out, records)
    print(f"✅ {len(records)} places -> {out}" + (f" ({skipped} rows skipped: no coordinates)" if skipped else ""))
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
