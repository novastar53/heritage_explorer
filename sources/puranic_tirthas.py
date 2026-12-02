"""Import the pre-1200 tirtha gazetteer (JSON extracts of pilgrimage-site
lists from 11 Sanskrit sources: Mahabharata, Puranas, Vishnusmriti,
Krtyakalpataru...) into the explorer.

Each source file becomes one category "tirthas (<source id>)". Entries are
placed at their proposed modern identification (nearest_modern_city_or_area)
via state-filtered GeoNames lookup, falling back to a name match against the
already-mapped data. Entries that are rivers/regions or have no resolvable
modern identification stay in registries/puranic_tirthas.csv.

Same-named tirthas from different sources geocode to the same town and are
unified by convert.py's merge into one record with several categories.

Usage:
    python sources/puranic_tirthas.py /path/to/pre1200_tirtha_json --geonames /path/to/geonames
    python convert.py --merge-only
"""

import argparse
import csv
import glob
import json
import os
import re
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from convert import atomic_write_json  # noqa: E402
from sources.match_registry import skeleton  # noqa: E402
from sources.goel_list import load_geonames, norm  # noqa: E402

REGISTRY_DIR = "registries"
EXTERNAL_DIR = "external"

# strip IAST diacritics for matching
IAST_FOLD = str.maketrans("āīūṛṝḷḹṅñṭḍṇśṣḥṁ", "aiurrllnntdnsshm")


def fold_iast(s):
    return (s or "").translate(IAST_FOLD)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("corpus_dir", help="dir with the pre-1200 tirtha JSON files")
    ap.add_argument("--geonames", required=True)
    args = ap.parse_args()

    admin1, admin2, gplaces = load_geonames(args.geonames)
    by_name = defaultdict(list)
    by_skel = defaultdict(list)
    for gp in gplaces:
        for n in gp["names"]:
            if len(n) >= 3:
                by_name[n].append(gp)
                sk = skeleton(n)
                if len(sk) >= 4:
                    by_skel[sk].append(gp)

    def geocode(latin_name, state=None):
        pname = norm(fold_iast(latin_name))
        cands = list(by_name.get(pname, []))
        if not cands:
            sk = skeleton(pname)
            cands = list(by_skel.get(sk, [])) if len(sk) >= 4 else []
        if state:
            in_state = [g for g in cands if admin1.get(state.lower()) == g["admin1"]]
            if not in_state:
                return None
            cands = in_state
        cands.sort(key=lambda g: -g["pop"])
        if not cands:
            return None
        if len(cands) == 1:
            return cands[0]
        factor = 3 if state else 10
        floor = 0 if state else 20000
        if cands[0]["pop"] >= floor and cands[0]["pop"] >= factor * max(cands[1]["pop"], 1):
            return cands[0]
        return None

    existing = []
    if os.path.exists(os.path.join("processed", "all.json")):
        existing = json.load(open(os.path.join("processed", "all.json"), encoding="utf-8"))

    def find_mapped(latin_name):
        sk = skeleton(norm(fold_iast(latin_name)))
        if len(sk) < 4:
            return None
        for p in existing:
            for tok in re.findall(r"[a-z0-9]+", (p.get("name") or "").lower()):
                if skeleton(tok) == sk:
                    return {"lat": p["lat"], "lng": p["lng"]}
        return None

    def state_of(region):
        """First recognizable Indian state in a region string."""
        for part in re.split(r"[–—/,;]|\s+and\s+", region or ""):
            p = part.strip().lower().replace(" region", "")
            if p in admin1:
                return p
        return None

    os.makedirs(REGISTRY_DIR, exist_ok=True)
    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    registry_rows = []
    totals = defaultdict(int)

    for path in sorted(glob.glob(os.path.join(args.corpus_dir, "*.json"))):
        if os.path.basename(path) == "index.json":
            continue
        data = json.load(open(path, encoding="utf-8"))
        source_id = data.get("source_id") or os.path.splitext(os.path.basename(path))[0]
        source_title = data.get("source_title", source_id)
        category = f"tirthas ({source_id.replace('_', ' ')})"

        matched = []
        for i, site in enumerate(data.get("sites", [])):
            name = site.get("name_iast") or site.get("name") or ""
            loc = site.get("modern_location") or {}
            modern = loc.get("nearest_modern_city_or_area")
            region = loc.get("state_or_region") or ""
            confidence = loc.get("identification_confidence", "")
            site_type = site.get("site_type") or loc.get("feature_type") or ""
            ref = site.get("source_reference", "")
            status = site.get("attestation_status", "")

            gp = None
            if modern and confidence != "unresolved" and site_type not in ("river", "region"):
                st = state_of(region)
                # try each part of "Prabhas Patan (Somnath)"-style names
                parts = [p for p in re.split(r"[(),;/]", modern) if p.strip()]
                for part in [modern, *parts]:
                    gp = geocode(part.strip(), state=st) or geocode(part.strip())
                    if gp:
                        break
                if not gp:
                    gp = find_mapped(modern)
            registry_rows.append({
                "source": source_id, "name": name, "reference": ref,
                "site_type": site_type, "confidence": confidence,
                "modern": modern or "", "region": region,
                "mapped": "yes" if gp else "no",
            })
            if not gp:
                continue
            matched.append({
                "name": f"{name} — {modern}",
                "lat": gp["lat"],
                "lng": gp["lng"],
                "url": f"https://www.google.com/maps?q={gp['lat']},{gp['lng']}",
                "ext_id": f"ptirtha:{source_id}/{norm(fold_iast(name))}/{i}",
                "source_url": site.get("reference_url") or "",
                "source_label": source_title,
                "note": f"{source_title} {ref}".strip(),
                "tags": f"attestation={status}; confidence={confidence}; type={site_type}",
                "eras": ["ancient", "early-medieval"],
            })

        out = os.path.join(EXTERNAL_DIR, f"{category}.json")
        if matched:
            atomic_write_json(out, matched, compact=True)
        elif os.path.exists(out):
            os.remove(out)
        totals["matched"] += len(matched)
        totals["sites"] += len(data.get("sites", []))
        print(f"✅ {source_title}: {len(matched)}/{len(data.get('sites', []))} placed -> {out}")

    reg_file = os.path.join(REGISTRY_DIR, "puranic_tirthas.csv")
    with open(reg_file, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["source", "name", "reference", "site_type",
                                          "confidence", "modern", "region", "mapped"])
        w.writeheader()
        w.writerows(registry_rows)
    print(f"\n✅ {totals['matched']}/{totals['sites']} sites placed overall; registry -> {reg_file}")
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
