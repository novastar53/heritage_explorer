"""Fetch Indian heritage designations from Wikidata (SPARQL) into external/.

Each enabled designation becomes one external/<category>.json in the same
record shape as the scraped Google lists, so convert.py's merge picks it up.
Records carry a stable ext_id (the Wikidata QID), a source link, the state
(from P131), and per-item eras derived from the inception date (P571) where
Wikidata has one — better than the category-level era approximation.

Usage:
    python sources/wikidata.py            # fetch all enabled designations
    python convert.py --merge-only        # then rebuild processed/all.json
"""

import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from convert import atomic_write_json, ERA_ORDER  # noqa: E402

SPARQL = "https://query.wikidata.org/sparql"
EXTERNAL_DIR = "external"
USER_AGENT = "heritage-explorer/1.0 (personal heritage map; github.com/novastar53/heritage_explorer)"

# Wikidata heritage designation -> category name for this project.
# Set enabled=False to skip one without deleting it.
DESIGNATIONS = {
    "Q17047513": {"category": "asi monuments of national importance", "enabled": True},
    "Q17047640": {"category": "state protected monuments", "enabled": True},
    "Q9259":     {"category": "unesco world heritage sites", "enabled": True},
    # Components of WHS serial nominations (individual temples, stretches of
    # railways…). Large and noisy; enable if you want them.
    "Q43113623": {"category": "unesco world heritage components", "enabled": False},
    # City/state-level designations:
    "Q51368786": {"category": "kolkata municipal heritage (grade i)", "enabled": False},
    "Q67008129": {"category": "west bengal heritage commission sites", "enabled": False},
    "Q98801355": {"category": "pune municipal heritage (grade i)", "enabled": False},
    "Q98801366": {"category": "pune municipal heritage (grade ii)", "enabled": False},
    "Q98801368": {"category": "pune municipal heritage (grade iii)", "enabled": False},
    "Q75738052": {"category": "indian railways heritage inventory", "enabled": False},
}

QUERY_TEMPLATE = """
SELECT ?item ?itemLabel ?d ?coord ?article ?stateLabel ?inception WHERE {{
  VALUES ?d {{ {values} }}
  ?item wdt:P1435 ?d .
  OPTIONAL {{ ?item wdt:P17 ?country }}
  FILTER(!BOUND(?country) || ?country = wd:Q668)
  ?item wdt:P625 ?coord .
  OPTIONAL {{ ?article schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/>. }}
  {state_clause}
  OPTIONAL {{ ?item wdt:P571 ?inception }}
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
}}
"""

# The P131* transitive path is the expensive part; if the endpoint times out
# we retry without it (state just ends up empty).
STATE_CLAUSE = "OPTIONAL { ?item wdt:P131* ?state . ?state wdt:P31 wd:Q1149652 . }"
COORD_RE = re.compile(r"Point\((-?[\d.]+) (-?[\d.]+)\)")


def sparql(query, retries=4):
    url = SPARQL + "?" + urllib.parse.urlencode({"query": query, "format": "json"})
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                return json.load(r)
        except Exception as e:
            print(f"  ⚠️  SPARQL attempt {attempt + 1} failed: {e}")
            # wdqs sometimes rate-limits to 1 req/min (esp. during outages)
            time.sleep(65 if "429" in str(e) else 10 * (attempt + 1))
    return None


def inception_to_era(iso):
    """Map an xsd:dateTime (possibly negative year) to an era key."""
    m = re.match(r"(-?\d+)-", iso or "")
    if not m:
        return None
    y = int(m.group(1))
    if y < -1900: return "harappan"
    if y < 600: return "ancient"
    if y < 1200: return "early-medieval"
    if y < 1750: return "late-medieval"
    if y < 1947: return "colonial"
    return "modern"


def fetch_all(enabled):
    """One combined query for all enabled designations (the endpoint
    rate-limits aggressively, so a single request beats one per designation)."""
    values = " ".join(f"wd:{qid}" for qid in enabled)
    for state_clause in (STATE_CLAUSE, ""):
        data = sparql(QUERY_TEMPLATE.format(values=values, state_clause=state_clause))
        if data is not None:
            break
    if data is None:
        sys.exit("❌ SPARQL failed for all attempts — existing external/*.json left untouched. "
                 "Re-run later (the endpoint rate-limits to 1 req/min during outages).")

    order = [k for k, _ in ERA_ORDER]
    by_cat = {qid: {} for qid in enabled}
    for b in data["results"]["bindings"]:
        qid = b["d"]["value"].rsplit("/", 1)[-1]
        if qid not in by_cat:
            continue
        item_qid = b["item"]["value"].rsplit("/", 1)[-1]
        coord = COORD_RE.match(b["coord"]["value"])
        if not coord:
            continue
        lng, lat = float(coord.group(1)), float(coord.group(2))
        label = b.get("itemLabel", {}).get("value", "")
        if label.endswith("@"):
            label = label[:-1]
        if not label or label == item_qid:  # no English label
            label = item_qid
        era = inception_to_era(b.get("inception", {}).get("value"))
        records = by_cat[qid]
        rec = records.get(item_qid)
        if rec:
            # duplicate row (multiple states/inceptions): keep first, union eras
            if era and era not in rec["eras"]:
                rec["eras"].append(era)
                rec["eras"].sort(key=order.index)
            continue
        rec = {
            "name": label,
            "lat": lat,
            "lng": lng,
            # generic pin link so "Open in Google Maps" works without a place page
            "url": f"https://www.google.com/maps?q={lat},{lng}",
            "ext_id": item_qid,
            "source_url": b.get("article", {}).get("value") or b["item"]["value"],
            "source_label": "Wikipedia" if "article" in b else "Wikidata",
            "note": b.get("stateLabel", {}).get("value", ""),
            "tags": "",
            "eras": [era] if era else [],
        }
        records[item_qid] = rec
    return by_cat


def main():
    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    enabled = {qid: cfg for qid, cfg in DESIGNATIONS.items() if cfg["enabled"]}
    print(f"Fetching {len(enabled)} designations in one query: "
          + ", ".join(cfg["category"] for cfg in enabled.values()))
    by_cat = fetch_all(enabled)
    for qid, cfg in enabled.items():
        recs = list(by_cat[qid].values())
        out = os.path.join(EXTERNAL_DIR, f"{cfg['category']}.json")
        if not recs and os.path.exists(out):
            print(f"⚠️  0 results for {cfg['category']} — keeping existing {out}")
            continue
        atomic_write_json(out, recs)
        print(f"✅ {len(recs)} places -> {out}")


if __name__ == "__main__":
    main()
