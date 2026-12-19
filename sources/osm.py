"""Fetch heritage-relevant OpenStreetMap data for South Asia via the Overpass API.

OSM is the only source that approaches "exhaustive" WITH coordinates: tens of
thousands of mapped temples, mosques, forts, archaeological sites… Each enabled
tag family becomes one external/<category>.json in the standard record shape.

Dedup hooks: when an OSM object carries a wikidata=Q… tag, that QID becomes the
record's ext_id, so the merge in convert.py unifies it with the Wikidata
designation records (and through them, Google places) automatically.

Usage:
    python sources/osm.py               # fetch missing categories
    python sources/osm.py --refresh     # refetch everything
    python sources/osm.py --only "osm hindu temples"
    python convert.py --merge-only

Overpass is a shared resource: queries run sequentially with pauses, retries
use exponential backoff, and mirrors are rotated on failure. A full refresh is
~9 queries and takes a few minutes.
"""

import json
import os
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from browse_addresses import osm_address  # noqa: E402
from convert import atomic_write_json  # noqa: E402

EXTERNAL_DIR = "external"
USER_AGENT = "heritage-explorer/1.0 (personal heritage map; github.com/novastar53/heritage_explorer)"

ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://overpass.private.coffee/api/interpreter",
]

# Category -> Overpass element filter (applied across the covered countries)
# + label for unnamed features. Queries use `out center`, so ways/relations
# resolve to their centroid.
CATEGORIES = {
    "osm hindu temples":        {"filter": 'nwr["amenity"="place_of_worship"]["religion"="hindu"]',    "label": "Hindu temple", "enabled": True},
    "osm mosques":              {"filter": 'nwr["amenity"="place_of_worship"]["religion"="muslim"]',   "label": "Mosque", "enabled": True},
    "osm churches":             {"filter": 'nwr["amenity"="place_of_worship"]["religion"="christian"]', "label": "Church", "enabled": True},
    "osm jain temples":         {"filter": 'nwr["amenity"="place_of_worship"]["religion"="jain"]',     "label": "Jain temple", "enabled": True},
    "osm buddhist temples":     {"filter": 'nwr["amenity"="place_of_worship"]["religion"="buddhist"]', "label": "Buddhist temple", "enabled": True},
    "osm sikh gurdwaras":       {"filter": 'nwr["amenity"="place_of_worship"]["religion"="sikh"]',     "label": "Gurdwara", "enabled": True},
    "osm forts":                {"filter": 'nwr["historic"~"^(fort|castle)$"]',                        "label": "Fort", "enabled": True},
    "osm archaeological sites": {"filter": 'nwr["historic"="archaeological_site"]',                    "label": "Archaeological site", "enabled": True},
    "osm stepwells":            {"filter": 'nwr["man_made"="stepwell"]',                               "label": "Stepwell", "enabled": True},
}

# India plus the neighbours the Explorer covers (see modernCountries in
# explorer-admin.js): Afghanistan, Bangladesh, Bhutan, Nepal, Pakistan, Sri Lanka.
QUERY_TEMPLATE = """[out:json][timeout:600];
area["ISO3166-1"~"^(IN|AF|BD|BT|NP|PK|LK)$"]->.a;
{filter}(area.a);
out center tags;"""

PAUSE_BETWEEN = 15  # seconds; be polite to the shared endpoint


def overpass(query, retries=6):
    body = urllib.parse.urlencode({"data": query}).encode()
    for attempt in range(retries):
        endpoint = ENDPOINTS[attempt % len(ENDPOINTS)]
        req = urllib.request.Request(endpoint, data=body, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=660) as r:
                return json.load(r)
        except Exception as e:
            wait = min(30 * (attempt + 1), 120)
            print(f"  ⚠️  attempt {attempt + 1} via {endpoint.split('/')[2]} failed: {e} — retrying in {wait}s")
            time.sleep(wait)
    return None


def to_record(el, label):
    tags = el.get("tags") or {}
    if el["type"] == "node":
        lat, lng = el.get("lat"), el.get("lon")
    else:
        center = el.get("center") or {}
        lat, lng = center.get("lat"), center.get("lon")
    if lat is None or lng is None:
        return None
    name = tags.get("name:en") or tags.get("name") or f"Unnamed {label.lower()}"
    note = tags.get("addr:state") or tags.get("is_in:state") or tags.get("addr:district") or ""
    extra = {k: v for k, v in tags.items() if k in
             ("historic", "denomination", "heritage", "archaeological_site", "man_made",
              "start_date", "place", "boundary")}
    address = osm_address(tags)
    return {
        "name": name,
        **({"address": address} if address else {}),
        "lat": lat,
        "lng": lng,
        "url": f"https://www.google.com/maps?q={lat},{lng}",
        # a wikidata tag unifies this record with the Wikidata designation
        # categories (and via them, Google places) during the merge
        "ext_id": tags.get("wikidata") or f"osm/{el['type']}/{el['id']}",
        "source_url": (f"https://en.wikipedia.org/wiki/{urllib.parse.quote(tags['wikipedia'].split(':', 1)[1])}"
                       if tags.get("wikipedia", "").startswith("en:")
                       else f"https://www.openstreetmap.org/{el['type']}/{el['id']}"),
        "source_label": "Wikipedia" if tags.get("wikipedia", "").startswith("en:") else "OpenStreetMap",
        "note": note,
        "tags": "; ".join(f"{k}={v}" for k, v in sorted(extra.items())),
        "eras": [],
    }


def fetch_category(category, cfg):
    print(f"Fetching {category}…")
    data = overpass(QUERY_TEMPLATE.format(filter=cfg["filter"]))
    if data is None:
        print(f"❌ giving up on {category} — existing file left untouched")
        return None
    records, seen = [], set()
    for el in data.get("elements", []):
        rec = to_record(el, cfg["label"])
        if rec and rec["ext_id"] not in seen:
            seen.add(rec["ext_id"])
            records.append(rec)
    return records


def main():
    refresh = "--refresh" in sys.argv
    only = None
    if "--only" in sys.argv:
        only = sys.argv[sys.argv.index("--only") + 1]

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    first = True
    for category, cfg in CATEGORIES.items():
        if not cfg["enabled"] or (only and category != only):
            continue
        out = os.path.join(EXTERNAL_DIR, f"{category}.json")
        if os.path.exists(out) and not refresh and not only:
            print(f"Skipping {category} (exists; use --refresh to refetch)")
            continue
        if not first:
            time.sleep(PAUSE_BETWEEN)
        first = False
        records = fetch_category(category, cfg)
        if records is None:
            continue
        if not records and os.path.exists(out):
            print(f"⚠️  0 results for {category} — keeping existing {out}")
            continue
        atomic_write_json(out, records, compact=True)
        print(f"✅ {len(records)} places -> {out}")

    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
