"""Extract the tirtha (pilgrimage site) lists from Lakshmidhara's
Tirthavivecana-kanda (Krtya-kalpataru, 12th c.; Baroda ed. 1942, CC-0
digitization) and place them on the map via modern cities.

The edition's appendices carry a Classified Index of Tirthas — subsidiary
tirtha names grouped under their parent kshetra (Kuruksetra, Gaya, Dvaraka…)
— and Topographical Notes identifying many ancient names with modern places.
The Sanskrit text is public domain; only factual name lists and place
identifications are extracted.

Pipeline:
  1. parse the Classified Index  -> registries/tirtha_index.csv
     (parent kshetra + tirtha name, Devanagari + transliteration)
  2. parse the Topographical Notes' identifications (best-effort)
  3. cross-reference with modern geography:
     - parent kshetras via a curated alias map to modern cities
     - other names by skeleton-matching (script-independent consonant
       skeletons) against GeoNames India and the existing mapped places
  4. write external/<category>.json

Usage:
    python sources/tirtha_list.py /path/to/tirtha.txt --geonames /path/to/geonames
    python convert.py --merge-only
"""

import argparse
import csv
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

# ---------- Devanagari -> rough Latin (for skeleton matching) ----------
DEVA = {
    "क": "k", "ख": "kh", "ग": "g", "घ": "gh", "ङ": "n",
    "च": "c", "छ": "ch", "ज": "j", "झ": "jh", "ञ": "n",
    "ट": "t", "ठ": "th", "ड": "d", "ढ": "dh", "ण": "n",
    "त": "t", "थ": "th", "द": "d", "ध": "dh", "न": "n",
    "प": "p", "फ": "ph", "ब": "b", "भ": "bh", "म": "m",
    "य": "y", "र": "r", "ल": "l", "व": "v",
    "श": "s", "ष": "s", "स": "s", "ह": "h", "ळ": "l",
    "अ": "a", "आ": "a", "इ": "i", "ई": "i", "उ": "u", "ऊ": "u",
    "ऋ": "r", "ए": "e", "ऐ": "ai", "ओ": "o", "औ": "au",
}
MATRA = {
    "ा": "a", "ि": "i", "ी": "i", "ु": "u", "ू": "u", "ृ": "r",
    "े": "e", "ै": "ai", "ो": "o", "ौ": "au", "ं": "m", "ः": "h",
}
DEVA_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")
DEVA_RE = re.compile(r"[ऀ-ॿ]")


def translit(word):
    """Devanagari word -> rough Latin with inherent-a handling."""
    out, i = [], 0
    chars = list(word)
    while i < len(chars):
        ch = chars[i]
        if ch in DEVA:
            base = DEVA[ch]
            nxt = chars[i + 1] if i + 1 < len(chars) else ""
            if nxt == "्":            # virama: no inherent vowel
                out.append(base)
                i += 2
                continue
            if nxt in MATRA:          # explicit vowel sign
                out.append(base + MATRA[nxt])
                i += 2
                continue
            out.append(base + ("a" if ch not in "अआइईउऊऋएऐओऔ" else ""))
            i += 1
        else:
            out.append(MATRA.get(ch, ""))
            i += 1
    return "".join(out)


# Parent kshetra (Classified-Index group / mahatmya chapter) -> modern city.
# Values are GeoNames-resolvable names; None = river/concept or unidentified.
PARENT_CITIES = {
    "वाराणसी": ("Varanasi", "Kashi / Varanasi", "Uttar Pradesh"),
    "प्रयाग": ("Prayagraj", "Prayaga / Prayagraj", "Uttar Pradesh"),
    "गया": ("Gaya", "Gaya", "Bihar"),
    "कुरुक्षेत्र": ("Kurukshetra", "Kurukshetra (Thanesar)", "Haryana"),
    "पृथूदक": ("Pehowa", "Prithudaka / Pehowa", "Haryana"),
    "पुष्कर": ("Pushkar", "Pushkar", "Rajasthan"),
    "मथुरा": ("Mathura", "Mathura", "Uttar Pradesh"),
    "उज्जयिनी": ("Ujjain", "Ujjayini / Ujjain", "Madhya Pradesh"),
    "अवन्ती": ("Ujjain", "Avanti / Ujjain", "Madhya Pradesh"),
    "बद्रीका": ("Badrinath", "Badrika / Badrinath", "Uttarakhand"),
    "मन्दार": ((24.872, 87.468), "Mandara / Mandar Hill", "Bihar"),
    "द्वारका": ("Dwarka", "Dvaraka / Dwarka", "Gujarat"),
    "केदार": ("Kedarnath", "Kedara / Kedarnath", "Uttarakhand"),
    "नैमिष": ("Naimisharanya", "Naimisha / Naimisharanya", "Uttar Pradesh"),
    "लोहार्गल": ("Lohargal", "Lohargala / Lohargal", "Rajasthan"),
    "अयोध्या": ("Ayodhya", "Ayodhya", "Uttar Pradesh"),
    "अमरकण्टक": ("Amarkantak", "Amarakantaka / Amarkantak", "Madhya Pradesh"),
    "अर्बुद": ("Mount Abu", "Arbuda / Mount Abu", "Rajasthan"),
    "कनखल": ("Haridwar", "Kanakhala / Haridwar", "Uttarakhand"),
    "हरिद्वार": ("Haridwar", "Haridwar", "Uttarakhand"),
    "प्रभास": ((20.888, 70.401), "Prabhasa / Somnath", "Gujarat"),
    "गोकर्ण": ("Gokarna", "Gokarna", "Karnataka"),
    "काञ्ची": ("Kanchipuram", "Kanchi / Kanchipuram", "Tamil Nadu"),
    "नर्मदा": ("Omkareshwar", "Narmada — Amareshvara / Omkareshwar", "Madhya Pradesh"),
    "शालिग्राम": (None, "Saligrama (Muktinath, Nepal)", ""),
    "गङ्गा": (None, "Ganga (river)", ""),
    "कुब्जाम्र": (None, "Kubjamra (unidentified)", ""),
    "सूकर": (None, "Sukara (unidentified)", ""),
    "कोकामुख": (None, "Kokamukha (unidentified)", ""),
    "स्तुतस्वामि": (None, "Stutasvami (unidentified)", ""),
    "नानातीर्थ": (None, "miscellaneous tirthas", ""),
}

GROUP_HEAD_RE = re.compile(r"^(.{2,30}?(?:ती[र]?[थट]\S*|क्षेत्राण\S*))\s*(?:\(([^)]*)\))?\s*$")
PAGE_NUM_RE = re.compile(r"^[०-९0-9| ़]+$")


def deva_digits(s):
    return s.translate(DEVA_DIGITS)


def parse_classified_index(lines):
    """Groups of tirtha names under parent kshetras."""
    try:
        start = next(i for i, ln in enumerate(lines)
                     if ln.strip() == "Classified Index of Tirthas")
        end = next(i for i, ln in enumerate(lines)
                   if ln.strip() == "General Index of Tirthas" and i > start)
    except StopIteration:
        sys.exit("could not locate the Classified Index")
    section = [ln.strip() for ln in lines[start + 1:end]]

    groups = []           # (parent, declared_count)
    records = []          # {parent, tirtha}
    parent = None
    for ln in section:
        if not ln or "Digitized by" in ln or "Public Domain" in ln or PAGE_NUM_RE.match(ln):
            continue
        if not DEVA_RE.search(ln):
            continue
        ln = re.sub(r"^[०-९0-9]+\s*\|?\s*", "", ln)  # leading page number
        m = GROUP_HEAD_RE.match(ln)
        if m and ("तीर" in ln or "तीथ" in ln or "क्षेत्र" in ln):
            head = m.group(1)
            # parent = leading place-name part before the tirtha/kshetra suffix
            p = re.sub(r"(ती[र]?[थट].*|क्षेत्राण.*)$", "", head)
            cnt = m.group(2)
            parent = p
            groups.append((p, deva_digits(cnt) if cnt else ""))
            continue
        # a name line: strip page numbers/pipes, keep Devanagari words
        name = re.sub(r"[०-९0-9|.,;]+", " ", ln).strip()
        name = re.sub(r"\s+", " ", name)
        if name and DEVA_RE.search(name) and parent:
            records.append({"parent": parent, "tirtha": name})
    return groups, records


def parse_topographical_notes(lines):
    """Best-effort modern identifications: name -> modern place string."""
    try:
        start = next(i for i, ln in enumerate(lines) if ln.strip() == "TOPOGRAPHICAL NOTES.")
    except StopIteration:
        return {}
    section = [ln.strip() for ln in lines[start + 1:start + 700]]
    notes = {}
    pat = re.compile(r"^([A-Z][A-Za-z'’ -]{2,30})[,(]")
    for ln in section:
        m = pat.match(ln)
        if not m:
            continue
        name = m.group(1).strip()
        modern = ""
        for rx in (r"modern\s+([A-Z][A-Za-z ]{2,25})", r"[Nn]ow\s+(?:named|called)\s+([A-Z][A-Za-z ]{2,25})",
                   r"\)\.?\s*(?:or\s+\w+\s+)?(?:is\s+)?(?:the\s+)?([A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+)?)",
                   r"near\s+([A-Z][A-Za-z ]{2,25})"):
            mm = re.search(rx, ln)
            if mm:
                modern = mm.group(1).strip().rstrip(" .")
                break
        if modern:
            notes[name] = modern
    return notes


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("book_text", help="path to the Tirthavivecana djvu text")
    ap.add_argument("--geonames", required=True)
    ap.add_argument("--category", default="tirthas (lakshmidhara)")
    args = ap.parse_args()

    lines = open(args.book_text, encoding="utf-8", errors="replace").read().splitlines()

    groups, records = parse_classified_index(lines)
    print(f"parsed {len(records)} tirtha names in {len(groups)} kshetra groups")

    # registry CSV: everything, with transliteration
    os.makedirs(REGISTRY_DIR, exist_ok=True)
    reg_file = os.path.join(REGISTRY_DIR, "tirtha_index.csv")
    with open(reg_file, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["parent", "parent_latin", "tirtha", "tirtha_latin"])
        for r in records:
            w.writerow([r["parent"], translit(r["parent"]), r["tirtha"], translit(r["tirtha"])])
    print(f"registry -> {reg_file}")

    notes = parse_topographical_notes(lines)
    print(f"topographical notes: {len(notes)} identifications")

    # --- cross-reference with modern geography ---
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
        """Unique or dominant GeoNames match for a Latin place name,
        optionally restricted to a state (tirtha names are common temple
        names with same-named villages all over India)."""
        pname = norm(latin_name)
        cands = list(by_name.get(pname, []))
        if not cands:
            sk = skeleton(pname)
            cands = list(by_skel.get(sk, [])) if len(sk) >= 4 else []
        if state:
            in_state = [g for g in cands if admin1.get(state.lower()) == g["admin1"]]
            if in_state:
                cands = in_state
            else:
                return None
        cands.sort(key=lambda g: -g["pop"])
        if not cands:
            return None
        if state and len(cands) >= 1:
            return cands[0] if (len(cands) == 1 or cands[0]["pop"] >= 3 * max(cands[1]["pop"], 1)) else None
        if len(cands) == 1:
            return cands[0]
        if cands[0]["pop"] >= 20000 and cands[0]["pop"] >= 10 * max(cands[1]["pop"], 1):
            return cands[0]
        return None

    # existing mapped places (OSM/Wikidata/Google lists) — famous tirthas
    # like Somnath, Kedarnath, Badrinath are already there
    existing = []
    if os.path.exists(os.path.join("processed", "all.json")):
        existing = json.load(open(os.path.join("processed", "all.json"), encoding="utf-8"))

    def find_mapped(latin_name):
        sk = skeleton(norm(latin_name))
        if len(sk) < 4:
            return None
        for p in existing:
            for tok in re.findall(r"[a-z0-9]+", (p.get("name") or "").lower()):
                if skeleton(tok) == sk:
                    return {"lat": p["lat"], "lng": p["lng"]}
        return None

    def haversine_km(a, b):
        from math import radians, sin, cos, asin, sqrt
        lat1, lng1, lat2, lng2 = a["lat"], a["lng"], b["lat"], b["lng"]
        x = (sin(radians(lat2 - lat1) / 2) ** 2
             + cos(radians(lat1)) * cos(radians(lat2)) * sin(radians(lng2 - lng1) / 2) ** 2)
        return 2 * 6371 * asin(sqrt(x))

    matched, seen = [], set()

    def add(name, latin, gp, note, approx):
        key = (round(gp["lat"], 3), round(gp["lng"], 3), name)
        if key in seen:
            return
        seen.add(key)
        matched.append({
            "name": name,
            "lat": gp["lat"],
            "lng": gp["lng"],
            "url": f"https://www.google.com/maps?q={gp['lat']},{gp['lng']}",
            "ext_id": f"tirtha:{norm(latin)}/{len(matched)}",
            "source_url": "https://archive.org/details/silz-krtya-kalpataru-tirtha-vivecana-kanda-by-bhatta-la",
            "source_label": "Lakshmidhara, Tirthavivecana-kanda",
            "note": note,
            "tags": "location=approx town centroid" if approx else "",
            "eras": ["early-medieval"],
        })

    # 1) parent kshetras -> modern cities: state-filtered GeoNames first,
    #    already-mapped places as fallback. parent_coords feeds the
    #    subsidiary gate below.
    parent_coords = {}
    for parent_deva, (city, label, state) in PARENT_CITIES.items():
        if city is None:
            continue
        if isinstance(city, tuple):  # curated coords for places GeoNames lacks
            gp = {"lat": city[0], "lng": city[1]}
            latin = label.split(" / ")[-1]
        else:
            latin = city
            gp = geocode(city, state=state or None) or find_mapped(city)
        if gp:
            parent_coords[parent_deva] = gp
            add(label, latin, gp, "major tirtha / kshetra (Tirthavivecana-kanda)", False)
        else:
            print(f"  ⚠️  could not geocode {city}")

    # 2) Topographical-Notes identifications ("Arbuda = Mount Abu"); skip
    #    junk parses, duplicates of an already-placed major, and river
    #    identifications (a single pin misrepresents a river)
    NOTE_SKIP = {"maha-ganga", "vipasa", "langulint", "alakananda", "arjunita"}
    parent_skels = {skeleton(translit(k)) for k in PARENT_CITIES}
    notes_done = 0
    for ancient, modern in notes.items():
        first = ancient.split()[0].lower().rstrip("s")
        if first in NOTE_SKIP or skeleton(norm(ancient.split()[0])) in parent_skels:
            continue
        if (len(modern) < 4 or len(modern.split()) > 3 or not modern[0].isupper()
                or "'" in ancient or "’" in ancient
                or skeleton(norm(modern)) == skeleton(norm(ancient.split()[0]))):
            continue
        gp = geocode(modern) or find_mapped(modern)
        if gp and not any(haversine_km(gp, m) < 5 for m in matched):
            add(f"{ancient} (= {modern})", ancient, gp,
                "identified in the edition's Topographical Notes", True)
            notes_done += 1

    # 3) subsidiary tirthas: skeleton-match against GeoNames, but accept only
    #    within 150 km of the parent kshetra — these are local tirthas, and
    #    name-only matches against distant modern towns are coincidental.
    stats = {"matched": 0}
    unmatched = []
    for r in records:
        latin = translit(r["tirtha"])
        pc = parent_coords.get(r["parent"])
        gp = geocode(latin) if pc else None
        if gp and pc and haversine_km(gp, pc) <= 150:
            add(f"{latin.title()} (tirtha)", latin, gp,
                f"tirtha of the {translit(r['parent']).title()} kshetra (Tirthavivecana-kanda)", True)
            stats["matched"] += 1
        else:
            unmatched.append({"parent": r["parent"], "tirtha": r["tirtha"], "latin": latin})

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    out = os.path.join(EXTERNAL_DIR, f"{args.category}.json")
    atomic_write_json(out, matched, compact=True)
    un_file = os.path.join(REGISTRY_DIR, "tirtha_index_unmatched.csv")
    if unmatched:
        with open(un_file, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["parent", "tirtha", "latin"])
            w.writeheader()
            w.writerows(unmatched)
    print(f"✅ {len(matched)} places on the map "
          f"({stats['matched']} subsidiary matches, {notes_done} topographical-note IDs) -> {out}")
    print(f"   unmatched subsidiary tirthas: {len(unmatched)} -> {un_file}")
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
