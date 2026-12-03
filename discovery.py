"""Discover candidates, remember review decisions, and publish approvals locally."""

import hashlib
import json
import logging
import math
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from pathlib import Path

from convert import (
    EXTERNAL_DIR, PROCESSED_DIR, REVIEWED_FILE, atomic_write_json, canonical_category, curated_categories,
    extract_place_id, haversine_m, load_json, merge_processed, safe_http_url,
)
from discovery_rules import FAVOURITES, PATRONS, RULES, lead_subject, specific_site

STATE_DIR = Path(".discovery")
WIKI_CACHE = STATE_DIR / "wikipedia.json"
REJECTED_FILE = STATE_DIR / "rejected.json"
PROCESSED = Path(PROCESSED_DIR)
ALL_PLACES = PROCESSED / "all.json"
WIKI_API = "https://en.wikipedia.org/w/api.php"
USER_AGENT = "HeritageExplorer/1.0 (https://github.com/novastar53/heritage_explorer)"
MATCH_RADIUS = 200
SAME_PIN_RADIUS = 25
CELL_SIZE = 0.01
PAGE_SIZE = 24
DESCRIPTOR_SUFFIXES = {"ancient", "historic", "old", "monument", "reservoir", "stepwell", "site",
                       "temple", "ruins", "complex", "fort", "palace", "mosque", "tomb", "archaeological", "excavation"}
COUNTRIES = {
    "india": "IN", "pakistan": "PK", "bangladesh": "BD", "nepal": "NP", "bhutan": "BT",
    "sri lanka": "LK", "myanmar": "MM", "afghanistan": "AF", "china": "CN",
}
LOCATION = re.compile(r"\bin (" + "|".join(COUNTRIES) + r")\b", re.IGNORECASE)
PIN_NAME = re.compile(r"^(?:[0-9A-Z]{4,8}\+[0-9A-Z]{2,3}\b|[-+]?\d+(?:\.\d+)?\s*[°º])", re.I)


def normalized_name(name):
    folded = unicodedata.normalize("NFKD", name.casefold())
    bare = "".join(ch for ch in folded if not unicodedata.combining(ch))
    return " ".join(re.findall(r"[^\W_]+", bare))


def name_forms(name):
    words = normalized_name(name).split()
    full = "".join(words)
    while len(words) > 1 and words[-1] in DESCRIPTOR_SUFFIXES:
        words.pop()
    return full, "".join(words)


def same_name(first, second, aliases):
    full, short = first
    other, other_short = second
    if full and full == other:
        return True
    if not aliases:
        return False
    # A short source name can be the distinctive part of a longer curated label.
    return (len(full) >= 6 and full == other_short) or (len(other) >= 6 and other == short)


def place_keys(record):
    return tuple(dict.fromkeys(filter(None, (
        record.get("pid") or record.get("place_id") or extract_place_id(record.get("url")),
        record.get("ext_id"),
    ))))


def valid_point(record):
    return all(
        isinstance(record.get(key), (int, float)) and not isinstance(record[key], bool)
        and math.isfinite(record[key]) and -limit <= record[key] <= limit
        for key, limit in (("lat", 90), ("lng", 180))
    )


def review_key(category, record):
    ids = place_keys(record)
    identity = ids[0] if ids else (
        f"{normalized_name(record['name'])}/{record['lat']:.5f}/{record['lng']:.5f}"
    )
    return hashlib.sha256(f"{category}\n{identity}".encode()).hexdigest()[:24]


class PlaceIndex:
    def __init__(self, places=()):
        self.by_id = defaultdict(list)
        self.by_cell = defaultdict(list)
        for place in places:
            if valid_point(place):
                self.add(place)

    @staticmethod
    def cell(place):
        return (math.floor(place["lat"] / CELL_SIZE), math.floor(place["lng"] / CELL_SIZE))

    def add(self, place):
        for key in place_keys(place):
            self.by_id[key].append(place)
        self.by_cell[self.cell(place)].append(place)

    def compare(self, place, aliases=False, *, skip=None, radius=MATCH_RADIUS, match_ids=True):
        """Find an established match and the nearest record with a different name."""
        if match_ids:
            for key in place_keys(place):
                match = next((record for record in self.by_id.get(key, ()) if record is not skip), None)
                if match is not None:
                    return match, None
        cy, cx = self.cell(place)
        lat, lng = place["lat"], place["lng"]
        lon_cells = min(18000, max(1, math.ceil(0.002 / max(0.000001, math.cos(math.radians(lat))) / CELL_SIZE)))
        longitude = 36000
        name = name_forms(place["name"])
        near = None
        for dy in (-1, 0, 1):
            for dx in range(-lon_cells, lon_cells + 1):
                col = (cx + dx + 18000) % longitude - 18000
                for other in self.by_cell.get((cy + dy, col), ()):
                    if other is skip:
                        continue
                    distance = haversine_m(lat, lng, other["lat"], other["lng"])
                    if distance > radius:
                        continue
                    if same_name(name, name_forms(other.get("name") or ""), aliases):
                        return other, proximity(other, distance)
                    if near is None or distance < near["meters"]:
                        near = proximity(other, distance)
        return None, near


def proximity(record, distance):
    return {"name": record.get("name") or "Unnamed pin", "meters": round(distance),
            "url": safe_http_url(record.get("url"))}


def already_listed(record, exclusions):
    if not exclusions.by_cell:
        return False
    match, _ = exclusions.compare(record, aliases=True)
    if match:
        return True
    # Two sources can use different descriptions for a pin with the same site name.
    first_word = normalized_name(record["name"]).partition(" ")[0]
    if len(first_word) < 7 or first_word in DESCRIPTOR_SUFFIXES:
        return False
    _, nearby = exclusions.compare(record, radius=SAME_PIN_RADIUS, match_ids=False)
    return bool(nearby and normalized_name(nearby["name"]).partition(" ")[0] == first_word)


def source_records():
    for path in sorted(Path(EXTERNAL_DIR).glob("*.json")):
        category = canonical_category(path.stem)
        for record in load_json(path, []):
            if not valid_point(record) or not named_place(record.get("name", "")):
                continue
            if not specific_site(record, category):
                continue
            yield category, record


def named_place(name):
    return bool(name and not name.startswith("Unnamed ") and not PIN_NAME.match(name))


def evidence_for(rule, source, record, text):
    country = record.get("country", "").upper()
    if source.startswith("osm ") or source in PATRONS or source == "tn hrce temples":
        country = "IN"
    # Many Wikipedia coordinates omit the country. This envelope only rules out
    # obvious mismatches, leaving sites near India's borders to the reviewer.
    near_india = 6 <= record["lat"] <= 38 and 67 <= record["lng"] <= 98
    if rule.scope == "india" and (country != "IN" if country else not near_india):
        return None
    if rule.scope == "outside" and (country == "IN" if country else near_india):
        return None
    if rule.scope == "bhopal" and haversine_m(23.26, 77.41, record["lat"], record["lng"]) > 80000:
        return None
    detail = rule.evidence.search(text) if rule.evidence else None
    if rule.evidence and not detail:
        return None
    if source in rule.feeds:
        reason = f"Listed in {source}."
    elif match := rule.match.search(text):
        reason = f"Source mentions “{match.group()}”."
    else:
        return None
    return f"{reason} Evidence to check: {detail.group()}." if detail else reason


def candidate_records(targets, wiki):
    for source, record in source_records():
        text = f"{record['name']} {record.get('tags') or ''} {record.get('note') or ''}"
        for category in targets:
            rule = RULES.get(FAVOURITES.get(category, category))
            if rule is None:
                continue
            reason = evidence_for(rule, source, record, text)
            if reason:
                priority = 1 if source in PATRONS or source in rule.feeds else 3
                yield priority, category, record, reason, rule.review

    for category in targets:
        base = FAVOURITES.get(category, category)
        rule = RULES.get(base)
        for record in wiki.get(base, {}).values():
            if not specific_site(record, "wikipedia"):
                continue
            text = f"{record['name']} {record.get('note') or ''}"
            reason = record.get("reason") or (evidence_for(rule, "wikipedia", record, text) if rule else None)
            if reason:
                yield 0, category, record, reason, rule.review


def build_queue(targets, reviewed, rejected, wiki):
    places = load_json(ALL_PLACES, [])
    index = PlaceIndex(places)
    curated = set(curated_categories())
    listed = PlaceIndex(place for place in places if curated.intersection(place["categories"]))
    seen = {category: PlaceIndex() for category in targets}
    exclusions = PlaceIndex(item["record"] for item in reviewed.values())
    for item in rejected.values():
        if item["category"] == "":
            exclusions.add(item["record"])
    for item in rejected.values():
        category = item["category"]
        if category in seen:
            seen[category].add(item["record"])
    candidates = {}
    for priority, category, record, reason, review in sorted(
        candidate_records(targets, wiki), key=lambda item: item[0],
    ):
        if not valid_point(record) or not named_place(record.get("name", "")):
            continue
        duplicate, nearby = listed.compare(record, aliases=True)
        if duplicate or already_listed(record, exclusions):
            continue
        matched, _ = index.compare(record)
        if nearby is None:
            _, nearby = index.compare(record, skip=matched, radius=SAME_PIN_RADIUS, match_ids=False)
        key = review_key(category, matched or record)
        if key in reviewed or key in rejected or key in candidates:
            continue
        queued, _ = seen[category].compare(record, aliases=True)
        if queued:
            continue

        candidate = {k: record[k] for k in (
            "name", "lat", "lng", "note", "tags", "eras", "ext_id", "source_label", "source_url", "url",
        ) if k in record}
        identity = matched or record
        if pid := identity.get("pid") or identity.get("place_id") or extract_place_id(identity.get("url")):
            candidate["place_id"] = pid
        elif matched:
            # Use the mapped record's name and point for the merge's name/proximity fallback.
            candidate.update({k: matched[k] for k in ("name", "lat", "lng", "url")})
            if matched.get("ext_id"):
                candidate["ext_id"] = matched["ext_id"]
        candidate["url"] = safe_http_url(candidate.get("url")) or (
            f"https://www.google.com/maps?q={candidate['lat']},{candidate['lng']}"
        )
        candidate["source_url"] = safe_http_url(candidate.get("source_url"))
        candidates[key] = {
            "id": key, "category": category, "record": candidate, "reason": reason,
            "review": review, "nearby": nearby, "mapped": bool(matched),
        }
        seen[category].add(candidate)
    return group_candidates(candidates.values())


def group_candidates(candidates):
    groups = {}
    index = PlaceIndex()
    for candidate in sorted(candidates, key=lambda item: item["nearby"] is not None):
        record = candidate["record"]
        match, _ = index.compare(record, aliases=True)
        if match:
            group = groups[match["group_id"]]
        else:
            group_id = review_key("", record)
            group = {"id": group_id, "record": record, "nearby": candidate["nearby"],
                     "mapped": candidate["mapped"], "suggestions": []}
            groups[group_id] = group
            index.add({**record, "group_id": group_id})
        if not any(s["category"] == candidate["category"] for s in group["suggestions"]):
            group["suggestions"].append({field: candidate[field] for field in ("id", "category", "reason", "review")})
    for group in groups.values():
        group["suggestions"].sort(key=lambda s: (s["category"] in FAVOURITES, s["category"]))
    return groups


def wikipedia_page(query, offset, rule):
    params = {
        "action": "query", "generator": "search", "gsrsearch": query,
        "gsrnamespace": "0", "gsrlimit": "20", "gsroffset": offset,
        "prop": "coordinates|pageprops|pageterms|info|extracts", "wbptterms": "description",
        "exintro": "1", "explaintext": "1", "exchars": "420", "exlimit": "20",
        "ppprop": "wikibase_item|disambiguation", "inprop": "url",
        "coprop": "type|country", "coprimary": "primary", "format": "json", "formatversion": "2",
    }
    request = urllib.request.Request(
        f"{WIKI_API}?{urllib.parse.urlencode(params)}",
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        data = json.load(response)
    if "error" in data:
        raise ValueError(data["error"].get("info", "Wikipedia returned an error."))
    records = {}
    for page in data.get("query", {}).get("pages", []):
        props = page.get("pageprops", {})
        coord = next(iter(page.get("coordinates", [])), {})
        name = page.get("title", "")
        if not coord or coord.get("globe", "earth") != "earth" or "disambiguation" in props or not named_place(name):
            continue
        item_id = props.get("wikibase_item") or f"enwiki:{page['pageid']}"
        extract = page.get("extract") or ""
        record = {
            "name": name, "lat": coord["lat"], "lng": coord["lon"],
            "ext_id": item_id, "source_url": page.get("fullurl", ""),
            "source_label": "Wikipedia", "country": coord.get("country") or "",
            "note": next(iter(page.get("terms", {}).get("description", [])), ""),
            "coordinate_type": coord.get("type") or "", "lead_subject": lead_subject(extract),
        }
        if valid_point(record) and specific_site(record, "wikipedia"):
            text = " ".join((name, record["note"], extract))
            if not record["country"] and (location := LOCATION.search(record["note"])):
                record["country"] = COUNTRIES[location.group(1).lower()]
            if reason := evidence_for(rule, "wikipedia", record, text):
                records[item_id] = {**record, "reason": reason}
    return records, data.get("continue", {}).get("gsroffset")


class Discovery:
    def __init__(self):
        self.lock = threading.Lock()
        self.queue = {}
        self.job = {"running": False, "message": "Scan sources to start reviewing candidates."}

    def snapshot(self, category, page, include_possible=False):
        with self.lock:
            targets = curated_categories()
            counts = dict.fromkeys(targets, 0)
            items = []
            possible = 0
            site_total = 0
            for item in self.queue.values():
                categories = [suggestion["category"] for suggestion in item["suggestions"]]
                in_filter = not category or category in categories
                if item["nearby"] and in_filter:
                    possible += 1
                if item["nearby"] and not include_possible:
                    continue
                site_total += 1
                for name in categories:
                    counts[name] += 1
                if in_filter:
                    items.append(item)
            pages = max(1, math.ceil(len(items) / PAGE_SIZE))
            page = min(page, pages)
            start = (page - 1) * PAGE_SIZE
            return {"job": self.job, "counts": counts, "items": items[start:start + PAGE_SIZE],
                    "page": page, "pages": pages, "total": len(items), "site_total": site_total,
                    "possible": possible}

    def start(self, online, category, region):
        with self.lock:
            if self.job["running"]:
                return False
            self.job = {"running": True, "message": "Scanning sources…"}
        threading.Thread(target=self.scan, args=(online, category, region), daemon=True).start()
        return True

    def scan(self, online, category, region):
        try:
            targets = curated_categories()
            cache = load_json(WIKI_CACHE, {"records": {}, "offsets": {}})
            failures = []
            searched = 0
            if online:
                keys = [category] if category else targets
                bases = sorted({FAVOURITES.get(key, key) for key in keys} & RULES.keys())
                for i, base in enumerate(bases, 1):
                    rule = RULES[base]
                    query = " ".join(filter(None, (rule.query, region or rule.default_area)))
                    with self.lock:
                        self.job = {"running": True, "message": f"Searching Wikipedia ({i}/{len(bases)}) · {base}"}
                    try:
                        offset = cache["offsets"].get(query)
                        if query in cache["offsets"] and offset is None:
                            continue
                        records, next_offset = wikipedia_page(query, offset or 0, rule)
                        cache["records"].setdefault(base, {}).update(records)
                        cache["offsets"][query] = next_offset
                        STATE_DIR.mkdir(exist_ok=True)
                        atomic_write_json(WIKI_CACHE, cache, compact=True)
                        searched += 1
                    except (OSError, ValueError) as error:
                        failures.append(str(error))
                        if isinstance(error, urllib.error.HTTPError):
                            if error.code in (429, 503):
                                break
                        elif isinstance(error, OSError):
                            break
                    time.sleep(0.25)

            with self.lock:
                reviewed = load_json(REVIEWED_FILE, {})
                rejected = load_json(REJECTED_FILE, {})
                self.queue = build_queue(targets, reviewed, rejected, cache["records"])
                message = "Discovery scan complete."
                if online and not searched and not failures:
                    message += " That Wikipedia search has no more pages. Try another region."
                if failures:
                    message += f" Wikipedia search incomplete: {failures[0]}"
                self.job = {"running": False, "message": message}
        except Exception:
            logging.exception("Discovery scan failed")
            with self.lock:
                self.job = {"running": False, "message": "Discovery failed. See the server log and try again."}

    def decide(self, key, approve, known=False, categories=None):
        with self.lock:
            reviewed = load_json(REVIEWED_FILE, {})
            previous = [entry for entry in reviewed.values() if entry.get("site_id") == key]
            if previous:
                if not approve or (categories and set(categories) != {entry["category"] for entry in previous}):
                    return False
                self.publish()
                self.remove_matches(previous[0]["record"])
                return True

            item = self.queue[key]
            record = item["record"]
            suggestions = {s["category"]: s["id"] for s in item["suggestions"]}
            if approve:
                selected = categories if categories is not None else [next(iter(suggestions))]
                if not selected or not set(selected) <= set(curated_categories()):
                    raise ValueError("Choose at least one of your existing lists.")
                for category in selected:
                    membership = suggestions.get(category) or review_key(category, record)
                    reviewed[membership] = {"category": category, "record": record, "site_id": key}
                atomic_write_json(REVIEWED_FILE, reviewed)
                self.publish()
                self.remove_matches(record)
                return True

            rejected = load_json(REJECTED_FILE, {})
            if known:
                rejected[review_key("", record)] = {"category": "", "record": record}
            else:
                for category, suggestion_id in suggestions.items():
                    rejected[suggestion_id] = {"category": category, "record": record}
            STATE_DIR.mkdir(exist_ok=True)
            atomic_write_json(REJECTED_FILE, rejected, compact=True)
            if known:
                self.remove_matches(record)
            else:
                self.queue.pop(key)
            return True

    def remove_matches(self, record):
        index = PlaceIndex([record])
        self.queue = {key: item for key, item in self.queue.items()
                      if not already_listed(item["record"], index)}

    @staticmethod
    def publish():
        changed = Path(REVIEWED_FILE).stat().st_mtime_ns
        generated = [ALL_PLACES, PROCESSED / "eras.json", PROCESSED / "lists.json", PROCESSED / "duplicates.csv"]
        if any(not path.exists() or path.stat().st_mtime_ns < changed for path in generated):
            merge_processed()
