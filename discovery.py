"""Discover candidates, remember review decisions, and publish approvals locally."""

import hashlib
import json
import logging
import math
import random
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from itertools import chain
from pathlib import Path

from convert import (
    EXTERNAL_DIR, MEMBERSHIPS_FILE, PROCESSED_DIR, REVIEWED_FILE, atomic_write_json,
    available_categories, canonical_category, curated_categories, extract_place_id, haversine_m,
    load_json, membership_keys, membership_override, merge_processed, safe_http_url,
)
from discovery_rules import FAVOURITES, GOOGLE_QUERIES, PATRONS, RULES, lead_subject, specific_site
from google_photos import PLACE_ID, coordinates, feature_cid, maps_cid, photo_entries
from sources.osm import ENDPOINTS as OVERPASS_ENDPOINTS, to_record as osm_record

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
GOOGLE_SAMPLE_SIZE = 5
GOOGLE_QUERY_PAGES = 3
COORDINATE_RADIUS = 250
COORDINATE_LIMIT = 5
OVERPASS_ASIA = "https://ovp.dresel.systems/api-as/interpreter"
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
    pid = record.get("pid") or record.get("place_id") or extract_place_id(record.get("url"))
    cid = record.get("google_cid") or feature_cid(pid)
    return tuple(dict.fromkeys(filter(None, (
        pid, record.get("ext_id"), record.get("google_place_id"), f"cid:{cid}" if cid else None,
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
            self.add(place)

    @staticmethod
    def cell(place):
        return (math.floor(place["lat"] / CELL_SIZE), math.floor(place["lng"] / CELL_SIZE))

    def add(self, place):
        for key in place_keys(place):
            self.by_id[key].append(place)
        if valid_point(place):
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
    if not exclusions.by_cell and not exclusions.by_id:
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


def in_scope(rule, source, record):
    country = record.get("country", "").upper()
    if source.startswith("osm ") or source in PATRONS or source == "tn hrce temples":
        country = "IN"
    # Many Wikipedia coordinates omit the country. This envelope only rules out
    # obvious mismatches, leaving sites near India's borders to the reviewer.
    near_india = 6 <= record["lat"] <= 38 and 67 <= record["lng"] <= 98
    if rule.scope == "india" and (country != "IN" if country else not near_india):
        return False
    if rule.scope == "outside" and (country == "IN" if country else near_india):
        return False
    return True


def evidence_for(rule, source, record, text):
    if not in_scope(rule, source, record):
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


def google_site(place):
    place_id = place.get("id") or ""
    name = ((place.get("displayName") or {}).get("text") or "").strip()
    location = place.get("location") or {}
    point = coordinates(location.get("latitude"), location.get("longitude"))
    if not PLACE_ID.fullmatch(place_id) or not named_place(name) or point is None:
        return None
    country = next((part.get("shortText") or "" for part in place.get("addressComponents", [])
                    if "country" in part.get("types", [])), "")
    record = {
        "name": name, "lat": point[0], "lng": point[1], "source_label": "Google Maps",
        "url": safe_http_url(place.get("googleMapsUri")) or maps_link(point, place_id),
        "google_place_id": place_id, "google_cid": maps_cid(place), "country": country,
        "google_types": [place.get("primaryType"), *place.get("types", [])],
    }
    return record if specific_site(record, "google maps") else None


def google_lookup_details(record, place=None):
    details = {"name": record["name"], "lat": record["lat"], "lng": record["lng"]}
    if place:
        details.update({
            "address": place.get("formattedAddress", ""),
            "category": (place.get("primaryTypeDisplayName") or {}).get("text", ""),
            "website": safe_http_url(place.get("websiteUri")),
            "phone": place.get("internationalPhoneNumber", ""),
            "rating": place.get("rating"),
            "ratings": place.get("userRatingCount"),
            "hours": (place.get("regularOpeningHours") or {}).get("weekdayDescriptions", []),
            "description": (place.get("editorialSummary") or {}).get("text", ""),
            "photos": photo_entries(place),
        })
    return details


def maps_link(point, place_id):
    return "https://www.google.com/maps/search/?" + urllib.parse.urlencode({
        "api": "1", "query": f"{point[0]},{point[1]}", "query_place_id": place_id,
    })


def google_candidates(targets, batches, allow_unsorted=False):
    source = "google maps"
    for base, records in batches.items():
        for record in records.values():
            text = " ".join([record["name"], *(kind.replace("_", " ") for kind in record["google_types"] if kind)])
            suggested = False
            for category in targets:
                target = FAVOURITES.get(category, category)
                rule = RULES.get(target)
                if rule is None or not in_scope(rule, source, record):
                    continue
                if reason := evidence_for(rule, source, record, text):
                    suggested = True
                    yield 2, category, record, f"Google Maps · {reason}", rule.review
                elif target == base:
                    suggested = True
                    yield 2, category, record, f"Google Maps result for {base}.", rule.review
            if allow_unsorted and not base and not suggested:
                yield 2, "", record, "", ""


def osm_candidates(targets, records):
    for record in records:
        text = f"{record['name']} {record.get('tags', '')}"
        suggested = False
        for category in targets:
            rule = RULES.get(FAVOURITES.get(category, category))
            if rule and (reason := evidence_for(rule, "openstreetmap", record, text)):
                suggested = True
                yield 1, category, record, f"OpenStreetMap · {reason}", rule.review
        if not suggested:
            yield 1, "", record, "", ""


def build_queue(targets, reviewed, rejected, wiki, google=None, *, allow_unsorted_google=False, include_saved=True, osm=()):
    places = load_json(ALL_PLACES, [])
    overrides = load_json(MEMBERSHIPS_FILE, {})
    index = PlaceIndex(places)
    curated = set(curated_categories())
    listed = PlaceIndex(place for place in places if curated.intersection(place["categories"]))
    seen = {category: PlaceIndex() for category in [*targets, ""]}
    exclusions = PlaceIndex(item["record"] for item in reviewed.values())
    for item in rejected.values():
        if item["category"] == "":
            exclusions.add(item["record"])
    for item in rejected.values():
        category = item["category"]
        if category in seen:
            seen[category].add(item["record"])
    candidates = []
    saved = candidate_records(targets, wiki) if include_saved else ()
    osm_ids = {record["ext_id"] for record in osm}
    sources = chain(saved, osm_candidates(targets, osm), google_candidates(targets, google or {}, allow_unsorted_google))
    for _, category, record, reason, review in sorted(
        sources, key=lambda item: item[0],
    ):
        if not valid_point(record) or not named_place(record.get("name", "")):
            continue
        duplicate, nearby = listed.compare(record, aliases=True)
        if duplicate or already_listed(record, exclusions):
            continue
        from_google = "google_types" in record
        matched, _ = index.compare(record, aliases=from_google)
        if category in membership_override(matched or record, overrides).get("remove", []):
            continue
        if nearby is None:
            _, nearby = index.compare(record, skip=matched, radius=SAME_PIN_RADIUS, match_ids=False)
        key = review_key(category, matched or record)
        if key in reviewed or key in rejected:
            continue
        queued, _ = seen[category].compare(record, aliases=True)
        if queued and not from_google:
            continue

        display = matched if from_google and matched else record
        candidate = {k: display[k] for k in (
            "name", "lat", "lng", "note", "tags", "eras", "ext_id", "source_label", "source_url", "url",
            "google_place_id", "wikipedia_url",
        ) if k in display}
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
        entry = {
            "id": key, "category": category, "record": candidate, "reason": reason,
            "review": review, "nearby": nearby, "mapped": bool(matched),
            "needs_source": from_google and not matched,
            "google": {"id": record["google_place_id"], "url": record["url"]} if from_google else None,
        }
        if record.get("ext_id") in osm_ids:
            entry["osm_id"] = record["ext_id"]
        candidates.append(entry)
        seen[category].add(candidate)
    return group_candidates(candidates)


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
                     "mapped": candidate["mapped"], "suggestions": [],
                     "needs_source": candidate["needs_source"], "google": candidate["google"]}
            groups[group_id] = group
            index.add({**record, "group_id": group_id})
        if group["needs_source"] and not candidate["needs_source"]:
            group.update(record=record, needs_source=False, mapped=candidate["mapped"])
        if not group["google"] and candidate["google"]:
            group["google"] = candidate["google"]
        if "osm_id" in candidate:
            group.setdefault("osm_id", candidate["osm_id"])
        if candidate["category"] and not any(s["category"] == candidate["category"] for s in group["suggestions"]):
            group["suggestions"].append({field: candidate[field] for field in ("id", "category", "reason", "review")})
    for group in groups.values():
        group["suggestions"].sort(key=lambda s: (s["category"] in FAVOURITES, s["category"]))
    return groups


def verified_google_record(item, details):
    if not isinstance(details, dict):
        raise ValueError("Enter the site name and coordinates.")
    name, point = details.get("name"), details.get("point")
    if not isinstance(name, str) or not isinstance(point, str):
        raise ValueError("Enter the site name and coordinates.")
    url = details.get("url", "")
    if not isinstance(url, str):
        raise ValueError("Enter an independent source URL or leave it blank.")
    name, url = name.strip(), url.strip()
    lat, _, lng = point.partition(",")
    center = coordinates(lat, lng)
    try:
        host = urllib.parse.urlsplit(safe_http_url(url)).hostname or ""
    except ValueError:
        host = ""
    if not named_place(name) or len(name) > 250 or center is None:
        raise ValueError("Enter a site name and valid latitude, longitude coordinates.")
    if url and (not host or re.search(r"(?:^|\.)google\.|(?:^|\.)(?:goo\.gl|g\.co)$", host)):
        raise ValueError("Use a source link such as Wikipedia, OpenStreetMap, or an official site.")
    place_id = item["google"]["id"]
    return {
        "name": name, "lat": center[0], "lng": center[1],
        "source_url": url, "source_label": host or "Google Maps",
        "google_place_id": place_id, "url": maps_link(center, place_id),
    }


def osm_features(point, radius):
    lat, lng = point
    filters = ('["amenity"="place_of_worship"]', '["historic"]', '["building"]',
               '["tourism"~"^(museum|attraction)$"]', '["man_made"="stepwell"]')
    selectors = "".join(f"nwr{tag}(around:{radius},{lat:.8f},{lng:.8f});" for tag in filters)
    query = f"[out:json][timeout:6];({selectors});out tags center;"
    params = urllib.parse.urlencode({"data": query})
    endpoints = [OVERPASS_ENDPOINTS[-1], OVERPASS_ENDPOINTS[0]]
    if 6 <= lat <= 38 and 67 <= lng <= 98:
        endpoints.insert(0, OVERPASS_ASIA)
    for endpoint in endpoints:
        request = urllib.request.Request(f"{endpoint}?{params}",
                                         headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=8) as response:
                data = json.load(response)
            if not data.get("remark") or data.get("elements"):
                return data.get("elements", [])
        except (OSError, ValueError):
            continue
    raise ValueError("OpenStreetMap did not finish the lookup.")


def find_osm_details(site):
    lat, lng = site["lat"], site["lng"]
    name = name_forms(re.split(r"[,|–—(]", site["name"], maxsplit=1)[0])
    matches = []
    for feature in osm_features((lat, lng), MATCH_RADIUS):
        record = osm_record(feature, "site")
        if not record or not valid_point(record) or not named_place(record["name"]):
            continue
        tags = feature.get("tags", {})
        names = [tags.get(key, "") for key in ("name", "name:en", "alt_name", "official_name")]
        if not any(same_name(name, name_forms(alias), aliases=True) for alias in names if alias):
            continue
        distance = haversine_m(lat, lng, record["lat"], record["lng"])
        if distance <= MATCH_RADIUS:
            matches.append((distance, record, feature))

    if not matches:
        return None
    distance, record, feature = min(matches, key=lambda match: match[0])
    return {
        "name": record["name"], "point": f"{record['lat']}, {record['lng']}",
        "url": f"https://www.openstreetmap.org/{feature['type']}/{feature['id']}",
        "meters": round(distance),
    }


def osm_sites_near(point, radius):
    sites = []
    for feature in osm_features(point, radius):
        record = osm_record(feature, "site")
        if not record or not valid_point(record) or not named_place(record["name"]):
            continue
        tags = feature.get("tags") or {}
        typed = (tags.get("historic") or tags.get("amenity") == "place_of_worship"
                 or tags.get("tourism") == "museum" or tags.get("man_made") == "stepwell")
        if not specific_site({**record, "osm_site_type": bool(typed)}, "openstreetmap"):
            continue
        if haversine_m(*point, record["lat"], record["lng"]) > radius:
            continue
        if record["source_label"] == "Wikipedia":
            record["wikipedia_url"] = record["source_url"]
        record["source_label"] = "OpenStreetMap"
        record["source_url"] = f"https://www.openstreetmap.org/{feature['type']}/{feature['id']}"
        facts = {
            "address": ", ".join(filter(None, (
                " ".join(filter(None, (tags.get("addr:housenumber"), tags.get("addr:street")))),
                tags.get("addr:city"), tags.get("addr:postcode"),
            ))),
            "category": (tags.get("historic") or tags.get("amenity") or tags.get("building")
                         or tags.get("tourism") or tags.get("man_made") or "").replace("_", " "),
            "website": safe_http_url(tags.get("website") or tags.get("contact:website")),
            "phone": tags.get("phone") or tags.get("contact:phone") or "",
            "hours": tags.get("opening_hours") or "",
            "description": tags.get("description:en") or tags.get("description") or "",
            "wikidata": tags.get("wikidata") or "",
        }
        sites.append((record, facts))
    return sites


def saved_osm_sites_near(point, radius):
    sites = []
    for path in Path(EXTERNAL_DIR).glob("osm *.json"):
        for record in load_json(path, []):
            if not valid_point(record) or not named_place(record.get("name", "")):
                continue
            if not specific_site(record, canonical_category(path.stem)):
                continue
            lat, lng = record["lat"], record["lng"]
            if haversine_m(*point, lat, lng) <= radius:
                source = safe_http_url(record.get("source_url"))
                url = source if urllib.parse.urlsplit(source).hostname == "www.openstreetmap.org" else (
                    f"https://www.openstreetmap.org/?mlat={lat}&mlon={lng}#map=20/{lat}/{lng}"
                )
                sites.append((record, {"url": url, "saved": True, "wikidata": record.get("ext_id") or ""}))
    return sites


def sample_google_results(queue):
    ready, possible = [], []
    for item in queue.values():
        if item["google"]:
            (possible if item["nearby"] else ready).append(item["google"]["id"])
    sample = random.sample(ready, min(GOOGLE_SAMPLE_SIZE, len(ready)))
    return sample + random.sample(possible, min(GOOGLE_SAMPLE_SIZE - len(sample), len(possible)))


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
    def __init__(self, google=None):
        self.lock = threading.Lock()
        self.queue = {}
        self.link_queue = {}
        self.google = google
        self.google_query = None
        self.google_batches = {}
        self.google_tokens = {}
        self.google_sample = None
        self.job = {"running": False, "message": "Scan sources to start reviewing candidates."}

    def lookup_link(self, url):
        place = self.google.place_from_link(url, load_json(ALL_PLACES, []))
        results, targets = self.lookup_records([place])
        if not results:
            raise ValueError("This link did not resolve to a specific building, complex, or site.")
        return {**results[0], "lists": targets}

    def lookup_coordinates(self, point):
        sources = {"OpenStreetMap": (osm_sites_near, point, COORDINATE_RADIUS)}
        if self.google and self.google.api_key:
            sources["Google Maps"] = (self.google.nearby_sites, point, COORDINATE_RADIUS)
        found = {}
        unavailable = [] if "Google Maps" in sources else ["Google Maps (no API key)"]
        with ThreadPoolExecutor(max_workers=len(sources)) as pool:
            pending = {name: pool.submit(call, *args) for name, (call, *args) in sources.items()}
            for name, future in pending.items():
                try:
                    found[name] = future.result()
                except (OSError, ValueError):
                    unavailable.append(name)
        osm = found.get("OpenStreetMap")
        saved_osm = saved_osm_sites_near(point, COORDINATE_RADIUS) if osm is None else []
        results, targets = self.lookup_records(found.get("Google Maps", ()), osm or saved_osm, point)
        return {"results": results, "lists": targets, "point": point, "radius": COORDINATE_RADIUS,
                "unavailable": unavailable, "saved_osm": bool(saved_osm)}

    def lookup_records(self, places, osm_sites=(), point=None):
        raw = {}
        google = {}
        for place in places:
            if record := google_site(place):
                if point and haversine_m(*point, record["lat"], record["lng"]) > COORDINATE_RADIUS:
                    continue
                place_id = record["google_place_id"]
                google[place_id] = record
                raw[place_id] = place
        osm = {record["ext_id"]: (record, facts) for record, facts in osm_sites if record.get("ext_id")}
        targets = curated_categories()
        if not google and not osm:
            return [], targets

        with self.lock:
            target_set = set(targets)
            listed = PlaceIndex(p for p in load_json(ALL_PLACES, []) if target_set.intersection(p["categories"]))
            already = {}
            pending_google = {}
            pending_osm = []
            for record in chain((record for record, _ in osm.values()), google.values()):
                place_id = record.get("google_place_id")
                existing, _ = listed.compare(record, aliases=True)
                if existing:
                    key = membership_keys(existing)[0]
                    item = already.setdefault(key, {"record": {
                        **record, **{field: existing[field] for field in ("name", "note", "tags", "source_url")
                                     if existing.get(field)},
                    }, "listed": {"id": key, "categories": existing["categories"]}})
                    if place_id:
                        item["google"] = {"id": place_id, "url": record["url"]}
                    else:
                        item.setdefault("osm_id", record["ext_id"])
                elif place_id:
                    pending_google[place_id] = record
                else:
                    pending_osm.append(record)
            pending = build_queue(targets, {}, {}, {}, {"": pending_google}, allow_unsorted_google=True,
                                  include_saved=False, osm=pending_osm)
            results = []
            for item in chain(already.values(), pending.values()):
                record = item["record"]
                place_id = (item.get("google") or {}).get("id")
                shown = google.get(place_id) or record
                details = google_lookup_details(shown, raw.get(place_id))
                if source := osm.get(item.get("osm_id")):
                    osm_record, facts = source
                    details["osm"] = {"url": osm_record.get("source_url", ""), **facts}
                if point:
                    details["meters"] = round(haversine_m(*point, shown["lat"], shown["lng"]))
                results.append({"item": item, "details": details})
            if point:
                results.sort(key=lambda result: result["details"]["meters"])
                results = results[:COORDINATE_LIMIT]
            for result in results:
                item = result["item"]
                if "id" in item:
                    key = item["id"]
                    self.link_queue.pop(key, None)
                    if len(self.link_queue) >= PAGE_SIZE:
                        self.link_queue.pop(next(iter(self.link_queue)))
                    self.link_queue[key] = item
        return results, targets

    def snapshot(self, category, page, include_possible=False, google_only=False):
        with self.lock:
            targets = curated_categories()
            counts = dict.fromkeys(targets, 0)
            items = []
            possible = 0
            site_total = 0
            queue = self.queue.values()
            if google_only:
                by_place = {item["google"]["id"]: item for item in queue if item["google"]}
                queue = by_place.values() if self.google_sample is None else (
                    by_place[place_id] for place_id in self.google_sample if place_id in by_place
                )
            for item in queue:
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
                    "google_available": bool(self.google and self.google.api_key),
                    "page": page, "pages": pages, "total": len(items), "site_total": site_total,
                    "possible": possible}

    def start(self, online, category, region, maps=False, query=""):
        with self.lock:
            if self.job["running"]:
                return False
            self.job = {"running": True, "message": "Scanning sources…"}
        threading.Thread(target=self.scan, args=(online, category, region, maps, query), daemon=True).start()
        return True

    def search_google(self, queries, pages=1):
        scope = tuple(queries)
        if self.google_query != scope:
            self.google_query = scope
            self.google_batches = {}
            self.google_tokens = {}
        searched, failures = 0, []
        for i, (base, query) in enumerate(queries, 1):
            for _ in range(pages):
                if self.google_tokens.get(base) == "":
                    break
                with self.lock:
                    self.job = {"running": True, "message": f"Searching Google Maps ({i}/{len(queries)})"}
                try:
                    places, token = self.google.search_sites(query, self.google_tokens.get(base, ""))
                except (OSError, ValueError) as error:
                    if isinstance(error, urllib.error.HTTPError) and error.code == 400:
                        self.google_tokens.pop(base, None)
                    failures.append(str(error))
                    return searched, failures
                batch = self.google_batches.setdefault(base, {})
                for raw in places:
                    if record := google_site(raw):
                        batch[record["google_place_id"]] = record
                self.google_tokens[base] = token
                searched += 1
        return searched, failures

    def scan(self, online, category, region, maps=False, query=""):
        try:
            targets = curated_categories()
            cache = load_json(WIKI_CACHE, {"records": {}, "offsets": {}})
            failures = []
            searched = 0
            keys = [category] if category else targets
            bases = sorted({FAVOURITES.get(key, key) for key in keys} & RULES.keys())
            if maps and query:
                searched, failures = self.search_google([("", query)], GOOGLE_QUERY_PAGES)
            elif maps:
                queries = []
                for base in bases:
                    rule = RULES[base]
                    default_area = {"india": "India", "outside": "Nepal"}.get(rule.scope, "")
                    area = region or rule.default_area or default_area
                    queries.append((base, GOOGLE_QUERIES[base] + (f" in {area}" if area else "")))
                searched, failures = self.search_google(queries)
            elif online:
                for i, base in enumerate(bases, 1):
                    rule = RULES[base]
                    wiki_query = " ".join(filter(None, (rule.query, region or rule.default_area)))
                    with self.lock:
                        self.job = {"running": True, "message": f"Searching Wikipedia ({i}/{len(bases)}) · {base}"}
                    try:
                        offset = cache["offsets"].get(wiki_query)
                        if wiki_query in cache["offsets"] and offset is None:
                            continue
                        records, next_offset = wikipedia_page(wiki_query, offset or 0, rule)
                        cache["records"].setdefault(base, {}).update(records)
                        cache["offsets"][wiki_query] = next_offset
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
                self.queue = build_queue(targets, reviewed, rejected, cache["records"], self.google_batches,
                                         allow_unsorted_google=bool(query) or (not maps and self.google_sample is not None))
                message = "Discovery scan complete."
                source = "Google Maps" if maps else "Wikipedia"
                if maps and query:
                    self.google_sample = sample_google_results(self.queue)
                    message = ("Google Maps review sample ready." if self.google_sample
                               else "Google Maps found no new sites to review for that query.")
                elif maps:
                    self.google_sample = None
                if (online or maps) and not query and not searched and not failures:
                    message += f" That {source} search has no more pages. Try another area."
                if failures:
                    message += f" {source} search incomplete: {failures[0]}"
                self.job = {"running": False, "message": message}
        except Exception:
            logging.exception("Discovery scan failed")
            with self.lock:
                self.job = {"running": False, "message": "Discovery failed. See the server log and try again."}

    def decide(self, key, approve, known=False, categories=None, verified=None, save_link=False, label=""):
        with self.lock:
            reviewed = load_json(REVIEWED_FILE, {})
            previous = [entry for entry in reviewed.values() if entry.get("site_id") == key]
            if previous:
                if not approve or (categories and set(categories) != {entry["category"] for entry in previous}):
                    return False
                self.publish()
                self.remove_matches(previous[0]["record"])
                return True

            item = self.link_queue.get(key) or self.queue[key]
            record = item["record"]
            suggestions = {s["category"]: s["id"] for s in item["suggestions"]}
            if approve:
                selected = categories if categories is not None else list(suggestions)[:1]
                curated = set(curated_categories())
                if not selected or not set(selected) <= curated:
                    raise ValueError("Choose at least one of your existing lists.")
                if save_link:
                    if not item["needs_source"]:
                        raise ValueError("Use Add to selected lists for this site.")
                    place_id = item["google"]["id"]
                    record = {"google_place_id": place_id, "source_label": "Google Maps", "name": label.strip(),
                              "url": "https://www.google.com/maps/search/?" + urllib.parse.urlencode({
                                  "api": "1", "query": "Google Maps", "query_place_id": place_id,
                              })}
                elif item["needs_source"]:
                    record = verified_google_record(item, verified)
                    listed = PlaceIndex(place for place in load_json(ALL_PLACES, [])
                                        if curated.intersection(place["categories"]))
                    if already_listed(record, listed):
                        raise ValueError("That site is already listed. Edit its lists in the Site Viewer.")
                elif item["google"]:
                    record = {**record, "google_place_id": item["google"]["id"]}
                self.save_approval(reviewed, key, record, selected, {} if item["needs_source"] else suggestions)
                return True

            rejected = load_json(REJECTED_FILE, {})
            if item["needs_source"]:
                record = {"google_place_id": item["google"]["id"]}
            elif item["google"]:
                record = {**record, "google_place_id": item["google"]["id"]}
            if known or not suggestions:
                rejected[review_key("", record)] = {"category": "", "record": record}
            else:
                for category, suggestion_id in suggestions.items():
                    rejected[suggestion_id] = {"category": category, "record": record}
            STATE_DIR.mkdir(exist_ok=True)
            atomic_write_json(REJECTED_FILE, rejected, compact=True)
            if known or not suggestions:
                self.remove_matches(record)
            else:
                self.queue.pop(key, None)
                self.link_queue.pop(key, None)
            return True

    def save_approval(self, reviewed, key, record, categories, suggestions):
        for category in categories:
            membership = suggestions.get(category) or review_key(category, record)
            reviewed[membership] = {"category": category, "record": record, "site_id": key}
        atomic_write_json(REVIEWED_FILE, reviewed)
        self.publish()
        self.remove_matches(record)

    def add_manual_site(self, point, name, note, source, categories):
        if not isinstance(name, str) or not named_place(name.strip()) or len(name) > 250 or not any(
            character.isalpha() for character in name
        ):
            raise ValueError("Enter the name of a specific building, complex, or site.")
        if not isinstance(note, str) or len(note) > 2000:
            raise ValueError("Enter notes of 2,000 characters or fewer.")
        if not isinstance(source, str) or len(source) > 1200:
            raise ValueError("Enter a valid source URL or leave it blank.")
        source = source.strip()
        if source:
            try:
                parsed = urllib.parse.urlsplit(safe_http_url(source))
                if (not parsed.hostname or parsed.username is not None
                        or any(character.isspace() or ord(character) < 32 or character == "\\" for character in source)):
                    raise ValueError
            except ValueError:
                raise ValueError("Enter a valid source URL starting with http:// or https://, or leave it blank.") from None
        if not isinstance(categories, list) or not categories or not all(isinstance(c, str) for c in categories):
            raise ValueError("Choose at least one of your existing lists.")

        lat, lng = point
        record = {"name": name.strip(), "lat": lat, "lng": lng, "note": note.strip(),
                  "source_label": "Manual entry", "source_url": source,
                  "url": f"https://www.google.com/maps?q={lat},{lng}"}
        key = "manual:" + review_key("", record)
        record["ext_id"] = key
        selected = list(dict.fromkeys(categories))
        duplicate_message = "This site is already in your lists. You can change its lists in the Site Viewer."
        with self.lock:
            curated = set(curated_categories())
            if not set(selected) <= curated:
                raise ValueError("Choose from your existing lists.")
            reviewed = load_json(REVIEWED_FILE, {})
            previous = [entry for entry in reviewed.values() if entry.get("site_id") == key]
            if previous:
                if set(selected) != {entry["category"] for entry in previous} or previous[0]["record"] != record:
                    raise ValueError(duplicate_message)
                self.publish()
                self.remove_matches(record)
            else:
                listed = PlaceIndex(place for place in load_json(ALL_PLACES, [])
                                    if curated.intersection(place["categories"]))
                if already_listed(record, listed):
                    raise ValueError(duplicate_message)
                self.save_approval(reviewed, key, record, selected, {})

            published, _ = PlaceIndex(load_json(ALL_PLACES, [])).compare(record)
            return {"id": membership_keys(published)[0] if published else "", "name": record["name"]}

    def find_source(self, key):
        with self.lock:
            item = self.link_queue.get(key) or self.queue[key]
            if not item["needs_source"]:
                raise KeyError(key)
            site = item["record"]
        return find_osm_details(site)

    def remove_matches(self, record):
        index = PlaceIndex([record])
        self.queue = {key: item for key, item in self.queue.items()
                      if not already_listed(item["record"], index)}
        self.link_queue = {key: item for key, item in self.link_queue.items()
                           if not already_listed(item["record"], index)}

    def edit_memberships(self, key, add, remove):
        """Apply only the requested changes, preserving edits from another tab."""
        with self.lock:
            places = self.publish()
            if places is None:
                places = load_json(ALL_PLACES, [])
            record = next((place for place in places if membership_keys(place)[:1] == (key,)), None)
            if record is None:
                raise KeyError(key)
            current = set(record["categories"])
            available = set(available_categories())
            if add - available or remove - (available | current):
                raise ValueError("Choose from the available lists.")

            add, remove = add - current, remove & current
            if add or remove:
                overrides = load_json(MEMBERSHIPS_FILE, {})
                edit = membership_override(record, overrides)
                overrides[key] = {
                    "add": sorted((set(edit.get("add", [])) | add) - remove),
                    "remove": sorted((set(edit.get("remove", [])) | remove) - add),
                }
                atomic_write_json(MEMBERSHIPS_FILE, overrides)
                places = merge_processed()
                record = next(place for place in places if membership_keys(place)[:1] == (key,))
                if set(curated_categories()).intersection(add):
                    self.remove_matches(record)
            return {field: record[field] for field in ("categories", "eras")}

    @staticmethod
    def publish():
        changed = max(
            (path.stat().st_mtime_ns for path in map(Path, (REVIEWED_FILE, MEMBERSHIPS_FILE)) if path.exists()),
            default=None,
        )
        generated = [
            ALL_PLACES, PROCESSED / "eras.json", PROCESSED / "lists.json", PROCESSED / "duplicates.csv",
        ]
        if changed is not None and (
            not (PROCESSED / "browse" / "manifest.json").exists()
            or any(not path.exists() or path.stat().st_mtime_ns < changed for path in generated)
        ):
            return merge_processed()
