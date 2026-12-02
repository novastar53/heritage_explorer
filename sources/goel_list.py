"""Extract the temple-site list from Sita Ram Goel's "Hindu Temples: What
Happened to Them" (Vol 1) and geolocate the places via GeoNames.

The book's survey chapter is a state-by-state factual list:

    ANDHRA PRADESH
    II. Anantpur District.
    2. Kadiri, Jãmi‘ Masjid. Temple site.
    4. Penukonda
    (ii) Masjid in the Fort. Converted Temple.

This script parses that structure into registries/goel_temples.csv (facts
only: monument, place, district, state, fate), then geocodes each *place*
against the GeoNames India dump (town-level precision — the exact sites are
mostly lost; records are flagged accordingly) and writes
external/<category>.json for the explorer.

Inputs (download separately, e.g. from archive.org / download.geonames.org):
    vol1 djvu text, IN.zip (GeoNames India), admin1CodesASCII.txt, admin2Codes.txt

Usage:
    python sources/goel_list.py /path/to/vol1.txt --geonames /path/to/geonames_dir
    python convert.py --merge-only
"""

import argparse
import csv
import json
import os
import re
import sys
import unicodedata
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from convert import atomic_write_json  # noqa: E402

REGISTRY_DIR = "registries"
EXTERNAL_DIR = "external"

# State headers used in the book -> GeoNames admin1 names (via aliases below)
STATE_ALIASES = {
    "BENGAL": "West Bengal",
    "ORISSA": "Odisha",
    "KASHMIR": "Jammu and Kashmir",
    "PUNJAB": "Punjab",
    "DIU": "Goa",
    "LAKSHADWEEP": "Lakshadweep",
}

# OCR'd diacritics come out mangled (ã for ā, î for ī…); fold to ASCII.
def fold(s):
    s = (s or "").replace("‘", "'").replace("’", "'").replace("“", '"').replace("”", '"')
    s = unicodedata.normalize("NFKD", s)
    return re.sub(r"[^\x00-\x7F]+", "", s)


STATE_RE = re.compile(r"^([A-Z][A-Z &'-]{2,30})\s*$")
DISTRICT_RE = re.compile(r"^[IVXLC]+\.\s+(.+?)\s+District\.?\s*$", re.I)
ENTRY_RE = re.compile(r"^(\d+)\.\s+(.+)$")
SUBENTRY_RE = re.compile(r"^\((?:i{1,3}|iv|v|vi{0,3}|ix|xi{0,2})\)\s+(.+)$", re.I)
FATE_RE = re.compile(r"(Temple site and materials used|Temple materials used|Temple site|"
                     r"Converted\s+[\w' -]*[Tt]emple|Converted\s+\S+ shrine)\.?\s*$")
NOISE = {"Rarest Archiver", "Mute Witnesses", ""}


def parse_book(path):
    """Yield {monument, place, district, state, fate} facts from the survey chapter."""
    text = open(path, encoding="utf-8", errors="replace").read()
    lines = [ln.strip() for ln in text.splitlines()]

    state_names = set()
    for ln in lines:
        m = STATE_RE.match(ln)
        if m and m.group(1) not in ("CONTENTS", "PREFACE", "APPENDIX"):
            state_names.add(m.group(1))

    records = []
    state = district = None
    cur_place = None
    in_survey = False
    for ln in lines:
        if ln == "Let the Mute Witnesses Speak":
            in_survey = True
        if ln.startswith("INCIDENTS OF COMMUNAL"):
            break
        if not in_survey or ln in NOISE or re.fullmatch(r"\d+", ln or " "):
            continue

        m = STATE_RE.match(ln)
        if m and m.group(1) in state_names and len(m.group(1)) > 3:
            state = m.group(1)
            district = cur_place = None
            continue
        m = DISTRICT_RE.match(ln)
        if m:
            district = m.group(1).strip()
            cur_place = None
            continue

        m = ENTRY_RE.match(ln)
        if m and state and district:
            body = m.group(2).strip()
            place, rest = (body.split(",", 1) + [""])[:2] if "," in body else (body, "")
            cur_place = place.strip().rstrip(".")
            if rest.strip():
                records.append(make_record(rest.strip(), cur_place, district, state))
            continue
        m = SUBENTRY_RE.match(ln)
        if m and state and district and cur_place:
            records.append(make_record(m.group(1).strip(), cur_place, district, state))
    return records


def make_record(desc, place, district, state):
    fate_m = FATE_RE.search(desc)
    fate = fate_m.group(1).strip() if fate_m else ""
    monument = FATE_RE.sub("", desc).strip().rstrip(".").strip()
    monument = re.sub(r"\s+", " ", monument)
    return {
        "monument": fold(monument),
        "place": fold(place),
        "district": fold(district),
        "state": STATE_ALIASES.get(state, state.title()),
        "fate": fate,
    }


def load_geonames(gdir):
    """GeoNames India populated places + admin code name maps."""
    admin1 = {}
    with open(os.path.join(gdir, "admin1CodesASCII.txt"), encoding="utf-8") as f:
        for ln in f:
            code, name = ln.split("\t")[:2]
            if code.startswith("IN."):
                admin1[name.lower()] = code.split(".")[1]
    admin2 = {}
    with open(os.path.join(gdir, "admin2Codes.txt"), encoding="utf-8") as f:
        for ln in f:
            parts = ln.rstrip("\n").split("\t")
            if parts[0].startswith("IN."):
                admin2[parts[0]] = parts[1].lower()

    places = []
    with open(os.path.join(gdir, "IN.txt"), encoding="utf-8") as f:
        for ln in f:
            c = ln.rstrip("\n").split("\t")
            if c[6] != "P":  # populated places only
                continue
            alts = [a for a in c[3].split(",") if a and a.isascii()]
            names = {c[1].lower(), c[2].lower(), *(a.lower() for a in alts)}
            places.append({
                "names": names,
                "lat": float(c[4]), "lng": float(c[5]),
                "admin1": c[10], "admin2": c[11],
                "pop": int(c[14] or 0),
                "name": c[2],
            })
    return admin1, admin2, places


def norm(s):
    return re.sub(r"[^a-z0-9 ]+", "", (s or "").lower()).strip()


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("book_text", help="path to the Vol 1 djvu text")
    ap.add_argument("--geonames", required=True, help="dir with IN.txt, admin1CodesASCII.txt, admin2Codes.txt")
    ap.add_argument("--category", default="temple sites (sita ram goel)")
    args = ap.parse_args()

    records = parse_book(args.book_text)
    print(f"parsed {len(records)} entries from the book")

    os.makedirs(REGISTRY_DIR, exist_ok=True)
    reg_file = os.path.join(REGISTRY_DIR, "goel_temples.csv")
    with open(reg_file, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["monument", "place", "district", "state", "fate"])
        w.writeheader()
        w.writerows(records)
    print(f"registry -> {reg_file}")

    admin1, admin2, gplaces = load_geonames(args.geonames)
    # state name -> admin1 code (book states are title-cased GeoNames-ish names)
    state_code = {}
    for s in {r["state"] for r in records}:
        code = admin1.get(s.lower()) or admin1.get(s.lower().replace("and", "&"))
        if code:
            state_code[s] = code
    # name -> places, for candidate lookup
    by_name = defaultdict(list)
    for gp in gplaces:
        for n in gp["names"]:
            by_name[n].append(gp)

    matched, unmatched = [], []
    for r in records:
        pname = norm(r["place"])
        scode = state_code.get(r["state"])
        cands = [g for g in by_name.get(pname, []) if g["admin1"] == scode] if scode else []
        if not cands:
            cands = [g for g in by_name.get(pname, []) if g["admin1"] == scode] if scode else []
        if cands:
            # prefer same district, then population
            dnorm = norm(r["district"])
            same_dist = [g for g in cands
                         if dnorm and dnorm in norm(admin2.get(f"IN.{g['admin1']}.{g['admin2']}", ""))]
            best = max(same_dist or cands, key=lambda g: g["pop"])
            name = f"{r['monument']}, {r['place']}" if r["monument"] else r["place"]
            matched.append({
                "name": fold(name).strip(" ,"),
                "lat": best["lat"],
                "lng": best["lng"],
                "url": f"https://www.google.com/maps?q={best['lat']},{best['lng']}",
                "ext_id": f"goel:{norm(r['state'])}/{norm(r['district'])}/{norm(r['place'])}/{len(matched)}",
                "source_url": "https://archive.org/details/hindu-temples-what-happened-to-them-vol-1",
                "source_label": "Goel, Hindu Temples Vol 1",
                "note": ", ".join(x for x in (r["district"] + " district" if r["district"] else "",
                                              r["state"], r["fate"]) if x),
                "tags": "location=approx town centroid",
                "eras": ["late-medieval"],
            })
        else:
            unmatched.append(r)

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    out = os.path.join(EXTERNAL_DIR, f"{args.category}.json")
    atomic_write_json(out, matched, compact=True)
    un_file = os.path.join(REGISTRY_DIR, "goel_temples_unmatched.csv")
    if unmatched:
        with open(un_file, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["monument", "place", "district", "state", "fate"])
            w.writeheader()
            w.writerows(unmatched)
    print(f"✅ geocoded {len(matched)}/{len(records)} "
          f"({100 * len(matched) / max(len(records), 1):.1f}%) -> {out}")
    print(f"   unmatched: {len(unmatched)} -> {un_file}")
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
