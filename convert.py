"""Scrape lat/lng coordinates from Google Maps list exports (google_lists/*.csv).

For each CSV, visits every place URL with headless Chromium (Playwright),
extracts the coordinates from the resolved Google Maps URL, and writes
processed/<list name>.json. Also emits a combined processed/all.json with a
"categories" field per place (deduplicated across lists).

Results are cached in places_cache.json keyed by Google Place ID, so re-runs
only scrape new places.

Usage:
    python convert.py                # scrape all lists (cached), then merge
    python convert.py --merge-only   # rebuild processed/all.json from existing JSON
"""

import os
import sys
import glob
import csv
import re
import json
import random
from pathlib import Path
import asyncio

from browse_addresses import ADDRESS_FIELDS, address_text
from browse_data import build_browse_data

MAX_CONCURRENT = 8   # be polite; Google Maps will throttle aggressive scraping
MAX_RETRIES = 3
CACHE_FILE = "places_cache.json"
PROCESSED_DIR = "processed"
EXTERNAL_DIR = "external"
REVIEWED_FILE = "reviewed_sites.json"
MEMBERSHIPS_FILE = "site_memberships.json"
LOCATIONS_FILE = "location_overrides.json"
FAILED_FILE = os.path.join(PROCESSED_DIR, "failed.csv")

PLACE_ID_RE = re.compile(r'1s(0x[0-9a-fA-F]+:0x[0-9a-fA-F]+)')
COORD_RE = re.compile(r'@([-0-9.]+),([-0-9.]+)')

DUPLICATES_FILE = os.path.join(PROCESSED_DIR, "duplicates.csv")

# Google lists often split into parts: "... 2", "... 3", "(1)". These suffixes
# are stripped to recover the base list name.
SUFFIX_RE = re.compile(r'\s*(?:\(\d+\)|\d+)$')

# Spelling variants of the same list map to one canonical category.
# "Favourite …" lists stay their own category, separate from the base list.
CATEGORY_ALIASES = {
    'old_hindu_temples': 'old hindu temples',
    'favorite hindu temples': 'favourite hindu temples',
    'favorite forts in india': 'favourite forts of india',
}

# ---------- Eras ----------
# Ordered era keys with display labels. The explorer shows them in this order.
ERA_ORDER = [
    ('harappan', 'Harappan (c. 2600–1900 BCE)'),
    ('ancient', 'Ancient (c. 700 BCE – 600 CE)'),
    ('early-medieval', 'Early medieval (600–1200)'),
    ('late-medieval', 'Late medieval (1200–1750)'),
    ('colonial', 'Colonial (1750–1947)'),
    ('modern', 'Modern (1947–)'),
    ('unclassified', 'Unclassified'),
]

# Approximate era(s) per canonical category. Lists that genuinely span periods
# (forts, old temples) get several eras; places inherit the union of their
# categories' eras. Categories not listed here (personal trips, vernacular
# architecture) end up "unclassified".
CATEGORY_ERAS = {
    'harappan sites': ['harappan'],
    'archaeological sites': ['harappan', 'ancient', 'early-medieval'],
    'silk road': ['ancient', 'early-medieval', 'late-medieval'],
    'buddhist sites in india': ['ancient', 'early-medieval'],
    'favourite buddhist sites in india': ['ancient', 'early-medieval'],
    'cave temples': ['ancient', 'early-medieval'],
    'arches in ancient india': ['ancient'],
    'torans': ['ancient'],
    'ancient indian infrastructure': ['ancient'],
    'old hindu temples': ['ancient', 'early-medieval', 'late-medieval'],
    'favourite hindu temples': ['ancient', 'early-medieval', 'late-medieval'],
    'hindu temple ruins': ['ancient', 'early-medieval', 'late-medieval'],
    'hindu temples outside india': ['ancient', 'early-medieval'],
    'stepwells': ['early-medieval', 'late-medieval'],
    'favourite stepwells': ['early-medieval', 'late-medieval'],
    'forts of india': ['early-medieval', 'late-medieval'],
    'favourite forts of india': ['early-medieval', 'late-medieval'],
    'islamic tombs in india': ['late-medieval'],
    'old mosques in india': ['late-medieval'],
    'maratha architecture': ['late-medieval'],
    'palaces of india': ['late-medieval', 'colonial'],
    'favourite palaces of india': ['late-medieval', 'colonial'],
    'indian frescos': ['early-medieval', 'late-medieval'],
    'indian painting': ['early-medieval', 'late-medieval'],
    'british colonial monuments': ['colonial'],
    'british destruction locations': ['colonial'],
    'new hindu temples': ['modern'],
}
ERA_LABELS = dict(ERA_ORDER)


def canonical_category(list_name):
    """Map a raw list file name to its canonical category (e.g. both
    'Hindu temple ruins 3' and 'hindu temple ruins' -> 'hindu temple ruins').
    Canonical categories are always lowercase so differently-cased exports
    of the same list still merge."""
    base = SUFFIX_RE.sub('', list_name).strip().lower()
    return CATEGORY_ALIASES.get(base, base)


def is_private_category(category):
    return bool(re.search(r'\bfavou?rites?\b', category, re.IGNORECASE))


def curated_categories(directory="google_lists"):
    imported = {canonical_category(Path(path).stem) for path in glob.glob(os.path.join(directory, "*.csv"))}
    return sorted(category for category in imported if not is_private_category(category))


def load_json(path, default):
    if os.path.exists(path):
        with open(path, 'r', encoding='utf-8') as f:
            return json.load(f)
    return default


def atomic_write_json(path, data, compact=False):
    tmp = os.fspath(path) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        if compact:
            json.dump(data, f, ensure_ascii=False, separators=(',', ':'))
        else:
            json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def extract_place_id(url):
    m = PLACE_ID_RE.search(url or "")
    return m.group(1) if m else None


def safe_http_url(url):
    """Only http(s) URLs may flow into all.json — the explorer renders them
    as links, and a javascript:/data: scheme from an imported list would be
    an XSS vector."""
    url = (url or "").strip()
    return url if re.match(r'https?://', url, re.I) else ""


def compact_url(url, place_id):
    """Shortest stable Google Maps link for a place. The second half of the
    hex place ID is the feature's cid, and https://www.google.com/maps?cid=N
    opens the exact place page (~50 bytes vs ~250 for a full share URL).
    URLs without a place ID (external sources, raw pins) are kept as-is."""
    url = safe_http_url(url)
    pid = place_id or extract_place_id(url)
    if pid:
        try:
            return f"https://www.google.com/maps?cid={int(pid.split(':')[1], 16)}"
        except (ValueError, IndexError):
            pass
    return url


def cache_key_for(url):
    pid = extract_place_id(url)
    return pid if pid else url  # fall back to the raw URL for non-place links


async def fetch_place(browser, row, cache, semaphore):
    title = (row.get('Title') or '').strip()
    note = (row.get('Note') or '').strip()
    tags = (row.get('Tags') or '').strip()
    url = (row.get('URL') or '').strip()
    if not url:
        return None, ('no-url', title, url)

    key = cache_key_for(url)
    if key in cache:
        return cache[key], None

    async with semaphore:
        for attempt in range(MAX_RETRIES):
            page = None
            try:
                page = await browser.new_page()
                # small random delay to look less robotic
                await page.wait_for_timeout(random.randint(300, 1200))
                await page.goto(url, timeout=60000)
                await page.wait_for_timeout(4000)  # wait for JS redirect
                final_url = page.url
                await page.close()
                page = None

                match = COORD_RE.search(final_url)
                if match:
                    lat, lng = match.groups()
                    record = {
                        "name": title,
                        "lat": float(lat),
                        "lng": float(lng),
                        "url": final_url,
                        "place_id": extract_place_id(final_url) or extract_place_id(url),
                        "note": note,
                        "tags": tags,
                    }
                    cache[key] = record
                    return record, None
            except Exception as e:
                print(f"⚠️  Attempt {attempt + 1} failed for {title}: {e}")
            finally:
                if page is not None:
                    try:
                        await page.close()
                    except Exception:
                        pass
            # exponential backoff with jitter before retrying
            await asyncio.sleep(2 ** attempt + random.random())

        return None, (title, url)


def write_failed(rows):
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    with open(FAILED_FILE, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["list", "title", "url"])
        w.writerows(rows)


async def scrape_all(cache):
    from playwright.async_api import async_playwright
    from tqdm.asyncio import tqdm

    os.makedirs(PROCESSED_DIR, exist_ok=True)
    failed = []

    for input_file in sorted(glob.glob("google_lists/*.csv")):
        base_name = os.path.splitext(os.path.basename(input_file))[0]
        output_file = os.path.join(PROCESSED_DIR, f"{base_name}.json")

        with open(input_file, 'r', encoding='utf-8') as f:
            rows = [row for row in csv.DictReader(f) if row.get('URL')]

        places = []
        semaphore = asyncio.Semaphore(MAX_CONCURRENT)
        tasks = []

        try:
            async with async_playwright() as p:
                browser = await p.chromium.launch(headless=True)
                tasks = [asyncio.create_task(fetch_place(browser, row, cache, semaphore))
                         for row in rows]

                for coro in tqdm.as_completed(tasks, total=len(tasks),
                                              desc=f"Processing {base_name}"):
                    record, failure = await coro
                    if record:
                        places.append(record)
                    elif failure:
                        failed.append([base_name] + list(failure))

                await browser.close()
        except KeyboardInterrupt:
            # cancel pending scrapes, persist what we have, then stop
            for t in tasks:
                t.cancel()
            print("\n⏹  Interrupted — writing partial results...")
            atomic_write_json(output_file, places)
            atomic_write_json(CACHE_FILE, cache)
            write_failed(failed)
            sys.exit(130)

        atomic_write_json(output_file, places)
        atomic_write_json(CACHE_FILE, cache)
        print(f"✅ Extracted {len(places)} places (out of {len(rows)}) to {output_file}")

    write_failed(failed)
    if failed:
        print(f"⚠️  {len(failed)} places failed after {MAX_RETRIES} retries — see {FAILED_FILE}")


def haversine_m(lat1, lng1, lat2, lng2):
    from math import radians, sin, cos, asin, sqrt
    r = 6371000
    a = (sin(radians(lat2 - lat1) / 2) ** 2
         + cos(radians(lat1)) * cos(radians(lat2)) * sin(radians(lng2 - lng1) / 2) ** 2)
    return 2 * r * asin(sqrt(a))


# The ASI and curated lists use these two names for the same Vidisha site.
SITE_NAME_ALIASES = {'bija mandal vidisha': 'bija mandal'}


def norm_name(name):
    normalized = re.sub(r'[^a-z0-9]+', ' ', (name or '').lower()).strip()
    return SITE_NAME_ALIASES.get(normalized, normalized)


def audit_duplicates(merged, drift_rows):
    """Write processed/duplicates.csv: likely duplicate places that survived the
    place_id merge (same normalized name within 200 m under different IDs),
    plus same-ID records whose scraped coordinates drifted between lists."""
    rows = list(drift_rows)

    CELL = 0.002  # ~220 m grid for the proximity scan
    buckets = {}
    for key, rec in merged.items():
        if rec.get('lat') is None:
            continue
        cell = (int(rec['lat'] / CELL), int(rec['lng'] / CELL))
        buckets.setdefault(cell, []).append((key, rec))

    seen_pairs = set()
    for (cy, cx), cell_recs in buckets.items():
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                for key2, rec2 in buckets.get((cy + dy, cx + dx), []):
                    for key1, rec1 in cell_recs:
                        pair = tuple(sorted((key1, key2)))
                        if key1 >= key2 or pair in seen_pairs:
                            continue
                        if norm_name(rec1['name']) != norm_name(rec2['name']) or not norm_name(rec1['name']):
                            continue
                        dist = haversine_m(rec1['lat'], rec1['lng'], rec2['lat'], rec2['lng'])
                        if dist > 200:
                            continue
                        seen_pairs.add(pair)
                        rows.append(['same-name-nearby', rec1['name'], rec2['name'],
                                     '|'.join(rec1['categories']), '|'.join(rec2['categories']),
                                     rec1['lat'], rec1['lng'], round(dist, 1),
                                     rec1['url'], rec2['url']])

    os.makedirs(PROCESSED_DIR, exist_ok=True)
    with open(DUPLICATES_FILE, 'w', encoding='utf-8', newline='') as f:
        w = csv.writer(f)
        w.writerow(['type', 'name', 'other_name', 'categories', 'other_categories',
                    'lat', 'lng', 'dist_m', 'url', 'other_url'])
        w.writerows(rows)
    if rows:
        print(f"⚠️  {len(rows)} suspected duplicates / coord drift — see {DUPLICATES_FILE}")


def source_lists():
    for d in (PROCESSED_DIR, EXTERNAL_DIR):
        for path in sorted(glob.glob(os.path.join(d, "*.json"))):
            if os.path.basename(path) in ("all.json", "eras.json", "lists.json"):
                continue
            category = canonical_category(Path(path).stem)
            if not is_private_category(category):
                yield category, path


def available_categories():
    return sorted(set(curated_categories()) | {category for category, _ in source_lists()})


def membership_keys(record):
    """Stable IDs first, with the merge's rounded pin as a fallback."""
    pid = record.get("pid") or record.get("place_id") or extract_place_id(record.get("url"))
    ext_id = record.get("ext_id")
    keys = tuple(key for key in (pid, ext_id) if key)
    if keys:
        return keys
    lat, lng = record.get("lat"), record.get("lng")
    if lat is not None and lng is not None:
        return (f"{lat:.4f},{lng:.4f}",)
    return (record["google_place_id"],) if record.get("google_place_id") else ()


def membership_override(record, overrides):
    return next((overrides[key] for key in membership_keys(record) if key in overrides), {})


def iter_source_records():
    """Yield (category, record) from scraped Google lists and external sources."""
    for category, path in source_lists():
        for rec in load_json(path, []):
            yield category, rec
    for approved in load_json(REVIEWED_FILE, {}).values():
        if not is_private_category(approved["category"]):
            yield approved["category"], approved["record"]


MATCH_CELL = 0.002      # ~220 m grid cells for name+proximity matching
MATCH_RADIUS_M = 200


def merge_processed():
    """Build processed/all.json from per-list and external JSONs, deduplicating.

    Identity: Google place ID when known, else the source's ext_id, else
    rounded coordinates. Records without a place ID (external sources like
    Wikidata or imported lists) are additionally matched against existing
    records by same normalized name within 200 m, so an ASI/Wikidata entry
    for a fort you already have from Google becomes one record with both
    categories. Also writes the generated era and list catalogs and duplicates.csv.
    """
    buffered = []
    for category, rec in iter_source_records():
        pid = rec.get('place_id') or extract_place_id(rec.get('url'))
        buffered.append((category, rec, pid))

    merged = {}   # key -> record
    grid = {}     # coarse cell -> [keys], for name+proximity matching
    drift_rows = []

    def grid_add(key, rec):
        if rec.get('lat') is None or rec.get('lng') is None:
            return
        cell = (int(rec['lat'] / MATCH_CELL), int(rec['lng'] / MATCH_CELL))
        grid.setdefault(cell, []).append(key)

    def find_match(rec):
        """Key of an existing record that is the same physical place (same
        normalized name within MATCH_RADIUS_M), or None."""
        if rec.get('lat') is None or rec.get('lng') is None:
            return None
        want = norm_name(rec.get('name'))
        if not want:
            return None
        cy, cx = int(rec['lat'] / MATCH_CELL), int(rec['lng'] / MATCH_CELL)
        best, best_d = None, MATCH_RADIUS_M
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                for key in grid.get((cy + dy, cx + dx), []):
                    m = merged[key]
                    if norm_name(m['name']) != want:
                        continue
                    d = haversine_m(m['lat'], m['lng'], rec['lat'], rec['lng'])
                    if d < best_d:
                        best, best_d = key, d
        return best

    def absorb(target, rec, category):
        if category not in target['categories']:
            target['categories'].append(category)
        target['_eras'].update(rec.get('eras') or [])
        for f in ('ext_id', 'source_label', 'google_place_id'):
            if not target.get(f) and rec.get(f):
                target[f] = rec[f]
        if not target.get('source_url') and safe_http_url(rec.get('source_url')):
            target['source_url'] = safe_http_url(rec['source_url'])
        for f in ('note', 'tags'):
            if not target.get(f) and rec.get(f):
                target[f] = rec[f]
        if address := address_text([target.get('address'), *(rec.get(field) for field in ADDRESS_FIELDS)]):
            target['address'] = address
        if rec.get('name') and rec['name'] != target['name']:
            aliases = target.setdefault('aliases', [])
            if rec['name'] not in aliases:
                aliases.append(rec['name'])

    # Records with a Google place ID first, so external records match onto them.
    for category, rec, pid in sorted(buffered, key=lambda t: t[2] is None):
        lat, lng = rec.get('lat'), rec.get('lng')
        key = next(iter(membership_keys(rec)), None)
        if key is None:
            continue
        if key in merged:
            m = merged[key]
            absorb(m, rec, category)
            # Same place scraped from two lists should land on the same
            # coordinates; big drift means one scrape resolved wrong.
            if lat and lng and m['lat'] and m['lng'] and haversine_m(m['lat'], m['lng'], lat, lng) > 50:
                drift_rows.append(['coord-drift', m['name'], rec.get('name'),
                                   '|'.join(m['categories']), category,
                                   m['lat'], m['lng'],
                                   round(haversine_m(m['lat'], m['lng'], lat, lng), 1),
                                   m['url'], rec.get('url')])
            continue
        if not pid:
            match = find_match(rec)
            if match:
                absorb(merged[match], rec, category)
                continue
        new = {
            "name": rec.get("name"),
            "lat": lat,
            "lng": lng,
            "url": compact_url(rec.get("url"), pid),
            "pid": pid,
            "note": rec.get("note", ""),
            "tags": rec.get("tags", ""),
            "categories": [category],
            "_eras": set(rec.get('eras') or []),
        }
        for f in ('ext_id', 'source_label', 'google_place_id'):
            if rec.get(f):
                new[f] = rec[f]
        if address := address_text(rec.get(field) for field in ADDRESS_FIELDS):
            new['address'] = address
        if safe_http_url(rec.get('source_url')):
            new['source_url'] = safe_http_url(rec['source_url'])
        merged[key] = new
        grid_add(key, new)

    era_order = [k for k, _ in ERA_ORDER]
    overrides = load_json(MEMBERSHIPS_FILE, {})
    locations = load_json(LOCATIONS_FILE, {})
    for rec in merged.values():
        edit = membership_override(rec, overrides)
        removed = set(edit.get('remove', []))
        categories = rec['categories'] = list(dict.fromkeys(
            category for category in [*rec['categories'], *edit.get('add', [])]
            if category not in removed and not is_private_category(category)
        ))
        # hand-placed coordinates from locate.html win over any source
        fix = membership_override(rec, locations)
        if fix:
            rec['lat'], rec['lng'] = fix['lat'], fix['lng']
            if (rec.get('url') or '').startswith('https://www.google.com/maps?q='):
                rec['url'] = f"https://www.google.com/maps?q={fix['lat']},{fix['lng']}"
        eras = rec.pop('_eras')
        for category in categories:
            eras.update(CATEGORY_ERAS.get(category, []))
        rec['eras'] = sorted(eras, key=era_order.index) if eras else ['unclassified']

    present = {e for rec in merged.values() for e in rec['eras']}
    eras_out = [{"key": k, "label": ERA_LABELS[k]} for k in era_order if k in present]
    atomic_write_json(os.path.join(PROCESSED_DIR, "eras.json"), eras_out)
    print(f"✅ Wrote {len(eras_out)} eras to {os.path.join(PROCESSED_DIR, 'eras.json')}")

    curated = curated_categories()
    atomic_write_json(os.path.join(PROCESSED_DIR, "lists.json"), curated)
    audit_duplicates(merged, drift_rows)

    all_places = sorted(merged.values(), key=lambda r: (next(iter(r["categories"]), ""), r["name"] or ""))
    out = os.path.join(PROCESSED_DIR, "all.json")
    atomic_write_json(out, all_places, compact=True)
    build_browse_data(PROCESSED_DIR, all_places, set(curated), eras_out)
    print(f"✅ Merged {len(all_places)} unique places into {out}")
    return all_places


def main():
    if "--merge-only" in sys.argv:
        merge_processed()
        return

    cache = load_json(CACHE_FILE, {})
    try:
        asyncio.run(scrape_all(cache))
    except KeyboardInterrupt:
        sys.exit(130)
    merge_processed()


if __name__ == "__main__":
    main()
