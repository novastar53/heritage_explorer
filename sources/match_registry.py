"""Attach coordinates to a no-coordinates registry by name-matching against
the mapped data (processed/all.json — Google lists, Wikidata, OSM).

Two passes, both conservative:

1. Village-anchored: the registry's village name is geolocated against OSM
   place=village/town/hamlet nodes in Tamil Nadu (cached in
   registries/tn_villages.json), then a mapped temple within VILLAGE_RADIUS_M
   whose name shares a distinctive token with the registry name wins.
2. Name-only: accepted only when the distinctive-token match is unambiguous —
   the matched token set must be rare across the whole candidate pool (common
   single-deity names like "Mariamman" match hundreds of temples and are
   rejected without village corroboration).

Matched entries are written as external/<category>.json using the *matched
place's* name and coordinates, so convert.py's merge unifies them into the
existing record and the registry category simply tags it. Unmatched entries
go to registries/<name>_unmatched.csv for later geocoding.

Usage:
    python sources/match_registry.py registries/tn_hrce_temples.csv --category "tn hrce temples"
    python convert.py --merge-only
"""

import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from convert import atomic_write_json, haversine_m  # noqa: E402

EXTERNAL_DIR = "external"
VILLAGES_CACHE = os.path.join("registries", "tn_villages.json")
OVERPASS = ["https://overpass-api.de/api/interpreter",
            "https://overpass.kumi.systems/api/interpreter",
            "https://overpass.private.coffee/api/interpreter"]
USER_AGENT = "heritage-explorer/1.0 (personal heritage map; github.com/novastar53/heritage_explorer)"

# Words that carry no identity: honorifics, deity-generic terms, structure
# words — in both Latin transliteration and Tamil script.
GENERIC = set("""
sri shri sree thiru thirumigu arulmigu arulthiru swamy swami samy perumal
ammman amman ammai nayagi nayagam koil kovil temple thirukkoil thirukoil
thirukudam aalayam alayam devasthanam devasthanam sannadhi sannidhi
temples historic old new big small
kattalai arakkattalai chatram chathiram nithya nivedhana ilaiyam
""".split())
GENERIC_TA = {
    "அருள்மிகு", "ஸ்ரீ", "ஸ்ரீமத்", "திரு", "ஸ்வாமி", "சுவாமி", "திருக்கோயில்",
    "கோயில்", "கோவில்", "அம்மன்", "அம்மையார்", "நாயகி", "பெருமாள்", "தேவஸ்தானம்",
    "ஆலயம்", "சன்னதி", "மற்றும்", "உள்ள", "பழமையான",
    "கட்டளை", "அறக்கட்டளை", "சத்திரம்", "நித்திய", "நிவேதன",
}

# Deity names so common that a match on them alone means nothing without
# village corroboration (skeletons: vinayagar, pillaiyar, mariamman, kaliamman).
COMMON_DEITY_SKELS = {"vnkr", "vnk", "pllr", "mrmn", "klmn", "klm"}

# Tamil Nadu bounding box — registry entries can only match inside it.
TN_BBOX = (7.9, 76.2, 13.7, 80.6)  # lat_min, lng_min, lat_max, lng_max
VILLAGE_RADIUS_M = 2000
AMBIGUOUS_TOKEN_DF = 3  # a token appearing in more candidate names than this is a common deity/place word


def tokens(name):
    """Distinctive tokens of a name, Latin or Tamil script."""
    words = re.findall(r"[a-z0-9]+|[஀-௿]+", (name or "").lower())
    out = []
    for w in words:
        w = w.strip()
        if len(w) < 2 or w in GENERIC or w in GENERIC_TA:
            continue
        out.append(w)
    return out


# Tamil consonant -> Latin phonetic code (vowels/signs dropped). Retroflex and
# dental variants collapse together, as do s/c — matching is by skeleton.
# ய (y) is dropped on both sides: it appears/vanishes unpredictably in
# transliteration ("Ayyanar" ↔ அய்யனார் → 'nr').
TA_CONS = {
    "க": "k", "ங": "n", "ச": "s", "ஜ": "s", "ஞ": "n", "ட": "t", "ண": "n",
    "த": "t", "ந": "n", "ன": "n", "ப": "p", "ம": "m", "ர": "r",
    "ல": "l", "வ": "v", "ழ": "l", "ள": "l", "ற": "r", "ஸ": "s", "ஷ": "s",
    "ஶ": "s", "ஹ": "h", "ஃ": "p",
}
TAMIL_RE = re.compile(r"[஀-௿]")


def skeleton(tok):
    """Script-independent consonant skeleton of a token, so Tamil
    கைலாசநாதர் and Latin "Kailasanathar" both reduce to 'klsntr'.
    Voiced/unvoiced pairs collapse (b/p, d/t, g/k) since Tamil stops don't
    distinguish them."""
    if TAMIL_RE.search(tok):
        s = "".join(TA_CONS.get(ch, "") for ch in tok)
    else:
        s = tok.lower()
        for a, b in (("th", "t"), ("dh", "d"), ("sh", "s"), ("ch", "s"),
                     ("kh", "k"), ("gh", "g"), ("ph", "p"), ("bh", "b")):
            s = s.replace(a, b)
        s = re.sub(r"[aeiouy]", "", s)
        s = re.sub(r"[^a-z]", "", s)
        s = s.translate(str.maketrans({"b": "p", "d": "t", "g": "k", "c": "s",
                                       "j": "s", "w": "v", "z": "s", "q": "k", "f": "p"}))
    return re.sub(r"(.)\1+", r"\1", s)  # collapse repeats


def skel_tokens(name):
    """Distinctive skeleton tokens (min length 3 to stay meaningful)."""
    return {sk for sk in (skeleton(t) for t in tokens(name)) if len(sk) >= 3}


def norm_place(name):
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9஀-௿ ]+", " ", (name or "").lower())).strip()


def fetch_villages(refresh=False):
    """OSM villages/towns/hamlets in TN, cached: [{name variants…, lat, lng}]."""
    if os.path.exists(VILLAGES_CACHE) and not refresh:
        return json.load(open(VILLAGES_CACHE, encoding="utf-8"))
    query = ('[out:json][timeout:600];area["name"="Tamil Nadu"]["admin_level"="4"]->.a;'
             'nwr["place"~"^(village|town|hamlet)$"](area.a);out center tags;')
    body = urllib.parse.urlencode({"data": query}).encode()
    data = None
    for attempt in range(6):
        ep = OVERPASS[attempt % len(OVERPASS)]
        try:
            req = urllib.request.Request(ep, data=body, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=660) as r:
                data = json.load(r)
            break
        except Exception as e:
            print(f"  ⚠️  villages fetch attempt {attempt + 1} failed: {e}")
            time.sleep(30 * (attempt + 1))
    if data is None:
        sys.exit("❌ could not fetch TN villages from Overpass")
    villages = []
    for el in data.get("elements", []):
        tags = el.get("tags") or {}
        if el["type"] == "node":
            lat, lng = el.get("lat"), el.get("lon")
        else:
            c = el.get("center") or {}
            lat, lng = c.get("lat"), c.get("lon")
        if lat is None:
            continue
        names = {norm_place(tags.get(k)) for k in ("name", "name:en", "name:ta") if tags.get(k)}
        names.discard("")
        if names:
            villages.append({"names": sorted(names), "lat": lat, "lng": lng})
    os.makedirs(os.path.dirname(VILLAGES_CACHE), exist_ok=True)
    atomic_write_json(VILLAGES_CACHE, villages, compact=True)
    print(f"fetched {len(villages)} TN villages -> {VILLAGES_CACHE}")
    return villages


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("registry", help="CSV with at least a name column")
    ap.add_argument("--category", required=True, help="category for matched places")
    ap.add_argument("--name-col", default="name")
    ap.add_argument("--village-col", default="village")
    ap.add_argument("--id-col", default="temple_id")
    ap.add_argument("--min-tokens", type=int, default=1,
                    help="minimum distinctive tokens a registry name must have")
    ap.add_argument("--refresh-villages", action="store_true")
    args = ap.parse_args()

    places = json.load(open(os.path.join("processed", "all.json"), encoding="utf-8"))
    lat_min, lng_min, lat_max, lng_max = TN_BBOX
    places = [p for p in places
              if p.get("lat") and lat_min <= p["lat"] <= lat_max and lng_min <= p["lng"] <= lng_max]

    # token -> candidate places; skeleton tokens bridge Tamil/Latin scripts
    index = defaultdict(list)
    place_tokens = []
    for i, p in enumerate(places):
        toks = skel_tokens(p.get("name"))
        place_tokens.append(toks)
        for t in toks:
            index[t].append(i)

    # village name -> [(lat, lng)], keyed by both normalized name and skeleton
    villages = fetch_villages(args.refresh_villages)
    village_index = defaultdict(list)
    for v in villages:
        keys = set(v["names"])
        for n in v["names"]:
            keys |= {sk for sk in (skeleton(t) for t in n.split()) if len(sk) >= 3}
        for k in keys:
            village_index[k].append((v["lat"], v["lng"]))

    # spatial grid of candidate places for the village-anchored pass
    CELL = 0.02  # ~2.2 km
    grid = defaultdict(list)
    for i, p in enumerate(places):
        grid[(int(p["lat"] / CELL), int(p["lng"] / CELL))].append(i)

    def near(lat, lng, radius_m):
        out = []
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                for i in grid.get((int(lat / CELL) + dy, int(lng / CELL) + dx), []):
                    p = places[i]
                    if haversine_m(lat, lng, p["lat"], p["lng"]) <= radius_m:
                        out.append(i)
        return out

    with open(args.registry, encoding="utf-8") as f:
        registry = list(csv.DictReader(f))

    # First decide a match per registry row…
    decisions = []  # (row, best_i, via_village)
    stats = defaultdict(int)
    for row in registry:
        reg_name = row.get(args.name_col, "")
        rtoks = skel_tokens(reg_name)
        if len(rtoks) < args.min_tokens:
            stats["too-few-tokens"] += 1
            decisions.append((row, None, False))
            continue

        best_i, via_village = None, False
        # Pass 1: village-anchored — geolocate the village, then a nearby
        # temple sharing a distinctive name token.
        vname = norm_place(row.get(args.village_col, ""))
        vkeys = {vname} if vname else set()
        if vname:
            vkeys |= {sk for sk in (skeleton(t) for t in vname.split()) if len(sk) >= 3}
        vlocs = []
        for k in vkeys:
            vlocs.extend(village_index.get(k, []))
        if vlocs:
            best_score = -1.0
            for vlat, vlng in vlocs:
                for i in near(vlat, vlng, VILLAGE_RADIUS_M):
                    inter = rtoks & place_tokens[i]
                    if not inter:
                        continue
                    # village anchoring disambiguates common deity names, so
                    # a single shared distinctive token is enough here
                    score = len(inter) / max(1, min(len(rtoks), len(place_tokens[i])))
                    score += 0.5 if rtoks == place_tokens[i] else 0
                    score -= haversine_m(vlat, vlng, places[i]["lat"], places[i]["lng"]) / 100000
                    if score > best_score:
                        best_i, best_score = i, score
            if best_i is not None:
                via_village = True
                stats["matched-village"] += 1

        # Pass 2: name-only, unambiguous tokens with a clear margin. Only
        # longer skeletons count — 3-char ones collide too easily without
        # village evidence to back them up.
        if best_i is None:
            distinctive = {t for t in rtoks - COMMON_DEITY_SKELS if len(t) >= 4}
            # a match resting only on a common deity name needs a village
            if distinctive and all(len(index.get(t, [])) <= AMBIGUOUS_TOKEN_DF for t in distinctive):
                cand_ids = set()
                for t in distinctive:
                    cand_ids.update(index.get(t, []))
                b_score, runner = 0.0, 0.0
                for ci in cand_ids:
                    ptoks = place_tokens[ci]
                    inter = rtoks & ptoks
                    if not (inter - COMMON_DEITY_SKELS):
                        continue
                    score = len(inter) / min(len(rtoks), len(ptoks))
                    if rtoks == ptoks:
                        score += 0.5
                    if score > b_score:
                        best_i, b_score, runner = ci, score, b_score
                    elif score > runner:
                        runner = score
                if best_i is not None and (b_score < 1.0 or b_score - runner < 0.25):
                    best_i = None
                elif best_i is not None:
                    stats["matched-name"] += 1

        decisions.append((row, best_i, via_village))

    # …then reject many-to-one name-only matches: a single mapped place
    # claimed by many registry entries means a common name ("Mariamman
    # temple") collapsed onto whichever candidate happened to be in script.
    # Village-anchored matches are exempt — the village disambiguates them.
    MAX_CLAIMS_PER_PLACE = 2
    claims = defaultdict(int)
    for row, best_i, via_village in decisions:
        if best_i is not None and not via_village:
            claims[best_i] += 1

    matched, unmatched = [], []
    for row, best_i, via_village in decisions:
        if best_i is not None and not via_village and claims[best_i] > MAX_CLAIMS_PER_PLACE:
            stats["matched-name"] -= 1
            stats["rejected-many-to-one"] += 1
            best_i = None
        if best_i is not None:
            p = places[best_i]
            reg_name = row.get(args.name_col, "")
            matched.append({
                "name": p["name"],  # merge unifies by name+proximity
                "lat": p["lat"],
                "lng": p["lng"],                "url": p.get("url", ""),
                "ext_id": row.get(args.id_col) or None,
                "source_url": (f"https://hrce.tn.gov.in/hrcehome/index_temple.php?tid={row.get(args.id_col)}"
                               if row.get(args.id_col) else "https://hrce.tn.gov.in/hrcehome/temple_list.php"),
                "source_label": "TN HR&CE",
                "note": ", ".join(x for x in (row.get(args.village_col), row.get("district")) if x),
                "tags": f"hrce_name={reg_name}",
                "eras": [],
            })
            stats["matched"] += 1
        else:
            stats["no-confident-match"] += 1
            unmatched.append(row)

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    out = os.path.join(EXTERNAL_DIR, f"{args.category.strip().lower()}.json")
    atomic_write_json(out, matched, compact=True)

    base = os.path.splitext(os.path.basename(args.registry))[0]
    unmatched_file = os.path.join(os.path.dirname(args.registry), f"{base}_unmatched.csv")
    if unmatched:
        with open(unmatched_file, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(registry[0].keys()))
            w.writeheader()
            w.writerows(unmatched)

    total = len(registry)
    print(f"✅ matched {stats['matched']}/{total} ({100 * stats['matched'] / max(total, 1):.1f}%) -> {out}")
    print(f"   by pass: village-anchored {stats['matched-village']}, name-only {stats['matched-name']}")
    print(f"   unmatched: {stats['no-confident-match']} (no confident match), "
          f"{stats['too-few-tokens']} (name too generic) -> {unmatched_file}")
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
