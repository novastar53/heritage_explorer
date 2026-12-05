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
    "DELHI": "Delhi",  # GeoNames admin1 name
}


def canon_state(s):
    return STATE_ALIASES.get(s) or STATE_ALIASES.get((s or "").upper()) or (s or "").title()


# The book predates the 2000/2014 state splits: an "Andhra Pradesh" entry may
# be in today's Telangana, "Bihar" may be Jharkhand, etc. Geocoding accepts
# any state in the same group.
STATE_GROUPS = [
    {"Andhra Pradesh", "Telangana"},
    {"Bihar", "Jharkhand"},
    {"Madhya Pradesh", "Chhattisgarh"},
    {"Uttar Pradesh", "Uttarakhand"},
    {"Punjab", "Haryana", "Himachal Pradesh", "Chandigarh"},
    {"Assam", "Meghalaya", "Mizoram", "Nagaland", "Tripura", "Arunachal Pradesh"},
    {"Jammu and Kashmir", "Ladakh"},
]


def state_group(state):
    for g in STATE_GROUPS:
        if state in g:
            return g
    return {state}

# OCR'd diacritics come out mangled (ã for ā, î for ī…); fold to ASCII.
def fold(s):
    s = (s or "").replace("‘", "'").replace("’", "'").replace("“", '"').replace("”", '"')
    s = unicodedata.normalize("NFKD", s)
    return re.sub(r"[^\x00-\x7F]+", "", s)


STATE_RE = re.compile(r"^([A-Z][A-Z &'-]{2,30})\s*$")
DISTRICT_RE = re.compile(r"^[IVXLC]+\.\s+(.+?)\s+District\.?\s*$", re.I)
# Delhi numbers its locality headers like districts but without the word:
# "I. Mehrauli" … "XVII. Other Areas". Only Delhi uses this form.
LOCALITY_RE = re.compile(r"^[IVXLC]+\.\s+([A-Z].{1,40}?)\.?\s*$")
ENTRY_RE = re.compile(r"^(\d+)\.\s+(.+)$")
SUBENTRY_RE = re.compile(r"^\((?:\d{1,2}|i{1,3}|iv|v|vi{0,3}|ix|xi{0,2})\)\s+(.+)$", re.I)
FATE_RE = re.compile(r"(Temple site and materials used|Temple materials used|Temple site|"
                     r"Converted\s+[\w' -]*[Tt]emple|Converted\s+\S+ shrine)\.?\s*$")
NOISE = {"Rarest Archiver", "Mute Witnesses", ""}


def parse_book(path):
    """Yield {monument, place, district, state, fate, description} facts from
    the survey chapter. description is the entry's full text — the OCR wraps
    longer entries across lines, and the wrapped part often carries the
    details that help locate the site (and sometimes the fate itself)."""
    text = open(path, encoding="utf-8", errors="replace").read()
    lines = [ln.strip() for ln in text.splitlines()]

    state_names = set()
    for ln in lines:
        m = STATE_RE.match(ln)
        if m and m.group(1) not in ("CONTENTS", "PREFACE", "APPENDIX"):
            state_names.add(m.group(1))

    def is_boundary(ln):
        return (not ln or ln in NOISE or ENTRY_RE.match(ln) or SUBENTRY_RE.match(ln)
                or DISTRICT_RE.match(ln) or LOCALITY_RE.match(ln)
                or (STATE_RE.match(ln) and STATE_RE.match(ln).group(1) in state_names)
                or ln.startswith(". "))

    def full_text(i, first):
        """Entry text plus wrapped continuation lines (skipping page numbers)."""
        parts = [first]
        for j in range(i + 1, min(i + 6, len(lines))):
            ln = lines[j]
            if re.fullmatch(r"\d+", ln):
                continue  # page number
            if is_boundary(ln):
                break
            parts.append(ln)
        return re.sub(r"\s+", " ", " ".join(parts)).strip()

    records = []
    state = district = None
    cur_place = None
    locality_style = False  # Delhi: roman locality headers, entries are monuments
    in_survey = False
    for i, ln in enumerate(lines):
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
            locality_style = False
            continue
        m = DISTRICT_RE.match(ln)
        if m:
            district = m.group(1).strip()
            cur_place = None
            locality_style = False
            continue
        m = LOCALITY_RE.match(ln)
        if m and state:
            district = m.group(1).strip()
            cur_place = None
            locality_style = True
            continue

        # Delhi's numbered lines are monuments at the current locality ("4.
        # Dargah of Shykh Qutbu'd-Din…", or "… in Kotla Mubarakpur"); some lost
        # their number to OCR and start with ". " instead.
        if locality_style and district and (ENTRY_RE.match(ln) or ln.startswith(". ")):
            body = ENTRY_RE.match(ln).group(2).strip() if ENTRY_RE.match(ln) else ln[2:].strip()
            description = full_text(i, body)
            in_m = re.search(r"\bin\s+([A-Z][A-Za-z'’ -]{2,25})\.?\s*$", body)
            records.append(make_record(body, in_m.group(1) if in_m else district, "", state,
                                       description))
            continue

        m = ENTRY_RE.match(ln)
        if m and state:
            # Delhi, Kashmir, Kerala, Assam and Lakshadweep have no district
            # sub-headers in the book — their entries carry an empty district
            body = m.group(2).strip()
            place, rest = (body.split(",", 1) + [""])[:2] if "," in body else (body, "")
            cur_place = place.strip().rstrip(".")
            if rest.strip():
                records.append(make_record(rest.strip(), cur_place, district or "", state,
                                           full_text(i, body)))
            continue
        m = SUBENTRY_RE.match(ln)
        if m and state and cur_place:
            records.append(make_record(m.group(1).strip(), cur_place, district or "", state,
                                       full_text(i, m.group(1).strip())))
            continue

        # one-line sections with no numbering at all (Himachal Pradesh, Diu)
        if (state and not cur_place and FATE_RE.search(ln) and len(ln) < 90):
            place, rest = (ln.split(",", 1) + [""])[:2] if "," in ln else ("", ln)
            records.append(make_record(rest.strip() or ln,
                                       (place or district or state).strip(), district or "", state,
                                       full_text(i, ln)))
    return records


def make_record(desc, place, district, state, description=""):
    fate_m = FATE_RE.search(desc)
    fate = fate_m.group(1).strip() if fate_m else ""
    monument = FATE_RE.sub("", desc).strip().rstrip(".").strip()
    # a lost parent numbered line leaves the "(iii)" marker on the sub-entry
    monument = re.sub(r"^\((?:\d{1,2}|i{1,3}|iv|v|vi{0,3}|ix|xi{0,2})\)\s*", "", monument, flags=re.I)
    monument = re.sub(r"\s+", " ", monument)
    description = fold(description).strip()
    # drop the description when it adds nothing beyond place + monument + fate
    # (fold each part first: norm() drops accented letters outright, so an
    # unfolded "Idgáh" would never match the folded description's "Idgah")
    extra = norm(description)
    parts = sorted((norm(fold(place)), norm(fold(monument)), norm(fold(fate))), key=len, reverse=True)
    for part in parts:
        if part:
            extra = extra.replace(part, " ")
    if not extra.strip():
        description = ""
    return {
        "monument": fold(monument),
        "place": fold(place).lstrip(". ").strip(),
        "district": fold(district),
        "state": canon_state(state),
        "fate": fate,
        "description": description,
    }


# ---------- Vol 2: epigraphic-evidence site list ----------
# Chapter 6 is a numbered site-by-site survey (1. Delhi … 21. Cumbum), each
# entry locating itself in its opening prose ("…in the Mehsana District of
# Gujarat"). Earlier in the chapter is a shorter numbered list of individual
# inscriptions ("…discovered in the Jami Masjid at Srikakulam in Andhra
# Pradesh"). Facts only: place, district, state, monument name.

V2_EPIGRAPH_START = "THE EPIGRAPHIC EVIDENCE"
V2_EPIGRAPH_END = "THE LITERARY EVIDENCE"
V2_SITE_RE = re.compile(r"^(\d{1,2})\.\s+([A-Z][A-Za-z'’ -]{2,30})\s*$")
V2_INSC_RE = re.compile(r"^(\d)\.\s+(?:An?|Another)\s+(?:\w+\s+)?inscription\b")
V2_DIST_STATE_RE = re.compile(r"([A-Z][A-Za-z]+)\s+District\s+of\s+((?:[A-Z][A-Za-z]+\s*){1,3})")
V2_IN_STATE_RE = re.compile(r"\bin\s+([A-Z][A-Za-z]+(?:\s+[A-Z][A-Za-z]+)?)\s*[.,]")
V2_MONUMENT_RE = re.compile(r"([A-Z][A-Za-z'’()-]*(?:\s+[A-Za-z'’()-]+){0,3}\s+"
                            r"(?:Masjid|Dargah|Idgah|Mazar|mosque))\b")
V2_MONUMENT_STRIP = re.compile(
    r"^(?:(?:A|An|The|Its|Their|This|It|There|town|has|is|big|old|small|famous|well-known|only)\s+)+", re.I)
V2_STATES = {"Andhra Pradesh", "Arunachal Pradesh", "Assam", "Bihar", "Gujarat", "Haryana",
             "Himachal Pradesh", "Jammu and Kashmir", "Karnataka", "Kerala",
             "Madhya Pradesh", "Maharashtra", "Manipur", "Meghalaya", "Odisha", "Orissa",
             "Punjab", "Rajasthan", "Sikkim", "Tamil Nadu", "Tripura", "Uttar Pradesh",
             "Uttarakhand", "West Bengal", "Delhi", "Goa", "NCT"}


def valid_state(s):
    """Longest leading run of words that names a state ('Haryana States That…'
    -> 'Haryana'); OCR often glues the next sentence on without a period."""
    words = (s or "").split()
    for k in (3, 2, 1):
        cand = " ".join(words[:k])
        if cand in V2_STATES:
            return cand
    return ""


def clean_monument(s):
    s = V2_MONUMENT_STRIP.sub("", (s or "").strip())
    if re.fullmatch(r"(?i)(jami\s+)?(masjid|mosque|dargah|idgah|mazar)", s):
        return ""
    return s


V2_LIT_START = "THE LITERARY EVIDENCE"
V2_LIT_END = "CHAPTER EIGHT"
# place sub-headings inside the literary chapter: "Varanasi (Uttar Pradesh)",
# "Ujjain (Madhya Pradesh)", bare "Bihar", "Kashmir"…
V2_PLACE_HEAD_RE = re.compile(r"^([A-Z][A-Za-z'’ ]{1,30}?)(?:\s*\(([A-Z][A-Za-z ]{2,30})\))?\s*$")
V2_RULER_RE = re.compile(r"^(.{3,70}?)\s*\(AD\s+[\d\s–—-]+\)\s*$")
V2_KEYWORD_RE = re.compile(r"\b(temple|temples|idol|idols|idol-house|pagoda|deval|mandir)\b", re.I)
V2_BOOKTITLE_RE = re.compile(r"-[aiu]-|^[A-Z][a-z]+-i-|\b(Masir|Futuh|Namah|Akhbari|Tabari|"
                             r"Nasiri|Siyar|Wassaf|Daudi|Khani|Siphir|Bilad|Kilam|Amsar|Mahru|Shahi|Alfi|Masir)\b")


def parse_book_vol2_literary(lines):
    """Place sub-headings in the literary chapter whose following prose talks
    about temples/idols. Facts only: place, state, and the ruler context."""
    try:
        start = next(i for i, ln in enumerate(lines) if ln == V2_LIT_START)
        end = next(i for i, ln in enumerate(lines) if ln == V2_LIT_END and i > start)
    except StopIteration:
        sys.exit("could not locate the literary chapter")
    chapter = [ln.strip() for ln in lines[start:end]]

    records = []
    ruler = ""
    for i, ln in enumerate(chapter):
        if not ln:
            continue
        m = V2_RULER_RE.match(ln)
        if m:
            ruler = m.group(1).strip()
            continue
        m = V2_PLACE_HEAD_RE.match(ln)
        if not m:
            continue
        name, state = m.group(1).strip(), (m.group(2) or "").strip()
        if (V2_BOOKTITLE_RE.search(name) or len(name.split()) > 3
                or re.search(r"\d", name + state) or name.isupper()
                or HEADING_STOPLIST.match(name)
                or re.search(r"\b(evidence|places|islands?|environs)\b", name, re.I)):
            continue
        st = valid_state(state) if state else ""
        if state and not st:  # parenthetical that isn't a state -> not a place heading
            continue
        # the following prose must actually discuss temple destruction
        blob = " ".join(x for x in chapter[i + 1:i + 40] if x)
        if not V2_KEYWORD_RE.search(blob):
            continue
        fate = f"Literary evidence ({ruler})" if ruler else "Literary evidence"
        # compound headings ("Vidisha and Ujjain") are two localities
        parts = [p.strip() for p in re.split(r"\s+and\s+|\s+&\s+", name) if p.strip()]
        for part in parts:
            records.append({
                "monument": "Temple site",
                "place": fold(part),
                "district": "",
                "state": canon_state(st) if st else "",
                "fate": fate,
            })
    return records


def parse_book_vol2(path):
    lines = [ln.strip() for ln in open(path, encoding="utf-8", errors="replace")]
    try:
        start = next(i for i, ln in enumerate(lines) if ln == V2_EPIGRAPH_START)
        end = next(i for i, ln in enumerate(lines) if ln == V2_EPIGRAPH_END and i > start)
    except StopIteration:
        sys.exit("could not locate the epigraphic chapter")
    chapter = lines[start:end]

    records = []

    def loc_from(text):
        m = V2_DIST_STATE_RE.search(text)
        if m:
            st = valid_state(m.group(2))
            if st:
                return m.group(1), st
        m = V2_IN_STATE_RE.search(text)
        if m:
            st = valid_state(m.group(1))
            if st:
                return "", st
        return "", ""

    # 1) the short numbered inscription list
    for i, ln in enumerate(chapter):
        if V2_INSC_RE.match(ln):
            blob = " ".join(chapter[i:i + 4])
            place_m = re.search(r"\bat\s+(?:the\s+[\w' -]+?\s+)?(?:Jami\s+Masjid\s+(?:at|in)\s+)?"
                                r"([A-Z][A-Za-z' -]{2,25}?)\s+in\b", blob)
            district, state = loc_from(blob)
            monument_m = V2_MONUMENT_RE.search(blob)
            if place_m:
                records.append({
                    "monument": fold(clean_monument(monument_m.group(1))) if monument_m else "Inscription",
                    "place": fold(place_m.group(1).strip()),
                    "district": fold(district),
                    "state": canon_state(state) if state else "",
                    "fate": "Epigraphic evidence",
                })

    # 2) the 21 numbered sites
    n = None
    for i, ln in enumerate(chapter):
        m = V2_SITE_RE.match(ln)
        if not (m and (n is None and int(m.group(1)) == 1 or n is not None and int(m.group(1)) == n + 1)):
            continue
        n = int(m.group(1))
        place = m.group(2).strip()
        blob = " ".join(x for x in chapter[i + 1:i + 12] if x)
        district, state = loc_from(blob)
        monument_m = V2_MONUMENT_RE.search(blob)
        records.append({
            "monument": fold(clean_monument(monument_m.group(1))) if monument_m else "Inscription site",
            "place": fold(place),
            "district": fold(district),
            "state": canon_state(state) if state else "",
            "fate": "Epigraphic evidence",
        })

    # 3) the literary chapter's place sub-headings; a place already covered by
    # the epigraphic list gets its fates merged instead of a second record
    by_place = {(norm(r["place"]), norm(r["state"])): r for r in records}
    for r in parse_book_vol2_literary(lines):
        key = (norm(r["place"]), norm(r["state"]))
        existing = by_place.get(key) or next(
            (v for (p, s), v in by_place.items() if p == key[0] and (not s or not key[1])), None)
        if existing:
            if r["fate"] not in existing["fate"]:
                existing["fate"] += "; " + r["fate"]
        else:
            records.append(r)
            by_place[key] = r
    return records


# Medieval/alternate spellings in the text -> a GeoNames-resolvable modern name.
PLACE_ALIASES = {
    "warrangal": "Warangal", "devagiri": "Daulatabad", "vijayanagar": "Hampi",
    "srinangapatnam": "Srirangapatna", "srirangapatnam": "Srirangapatna",
    "kumbhalgadh": "Kumbhalgarh", "mandalgadh": "Mandalgarh",
    "ranthambhor": "Ranthambore", "kalahasti": "Srikalahasti",
    "dwarasamudra": "Halebid", "nagarkot kangra": "Kangra",
    "dewarconda": "Devarakonda", "girnar": "Junagadh", "kullum": "Gulbarga",
    "kambhalner": "Kambhalner",
}

# Literary-chapter headings that are people, topics or meta-notes, not places.
HEADING_STOPLIST = re.compile(
    r"^(sufi\b|general\b|akhbarat|sikh temples|unidentified)", re.I)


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
    ap.add_argument("book_text", help="path to the volume's djvu text")
    ap.add_argument("--geonames", required=True, help="dir with IN.txt, admin1CodesASCII.txt, admin2Codes.txt")
    ap.add_argument("--vol2", action="store_true",
                    help="parse Vol 2's epigraphic-evidence site list instead of the Vol 1 survey")
    ap.add_argument("--category", default=None)
    args = ap.parse_args()

    if args.vol2:
        records = parse_book_vol2(args.book_text)
        category = args.category or "temple sites (goel vol 2)"
        reg_name, un_name = "goel_vol2_sites.csv", "goel_vol2_sites_unmatched.csv"
        source_url = "https://archive.org/details/hindu_temples_what_happened_to_them__-__vol2__sitaram_goel"
        source_label = "Goel, Hindu Temples Vol 2"
        id_prefix = "goel2"
    else:
        records = parse_book(args.book_text)
        category = args.category or "temple sites (sita ram goel)"
        reg_name, un_name = "goel_temples.csv", "goel_temples_unmatched.csv"
        source_url = "https://archive.org/details/hindu-temples-what-happened-to-them-vol-1"
        source_label = "Goel, Hindu Temples Vol 1"
        id_prefix = "goel"
    print(f"parsed {len(records)} entries from the book")

    os.makedirs(REGISTRY_DIR, exist_ok=True)
    reg_file = os.path.join(REGISTRY_DIR, reg_name)
    with open(reg_file, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["monument", "place", "district", "state", "fate", "description"])
        w.writeheader()
        w.writerows(records)
    print(f"registry -> {reg_file}")

    admin1, admin2, gplaces = load_geonames(args.geonames)
    # name -> places, for candidate lookup; space-squashed keys too, since the
    # book writes "Biharsharif" where GeoNames has "Bihar Sharif"
    by_name = defaultdict(list)
    for gp in gplaces:
        for n in gp["names"]:
            by_name[n].append(gp)
            by_name[n.replace(" ", "")].append(gp)

    matched, unmatched = [], []
    for r in records:
        pname = norm(r["place"])
        pname = norm(PLACE_ALIASES.get(pname, pname))
        gnames = state_group(r["state"]) | {r["state"]}
        scodes = {admin1[s.lower()] for s in gnames if s.lower() in admin1}
        cands = [g for g in by_name.get(pname, []) if g["admin1"] in scodes] if scodes else []
        if not cands:
            cands = [g for g in by_name.get(pname.replace(" ", ""), []) if g["admin1"] in scodes] if scodes else []
        if not cands and r["state"] == "Delhi":
            # Delhi's entries are localities of one city — town-level
            # resolution means the city centre is the honest placement
            cands = sorted((g for g in by_name.get("delhi", []) if g["admin1"] in scodes),
                           key=lambda g: -g["pop"])[:1]
        if not cands:
            # stateless (or state mismatch — the book's geography is medieval):
            # accept a unique India-wide name (Somnath…) or a dominant city
            # that dwarfs the runner-up (Delhi, Mathura…)
            allc = sorted(by_name.get(pname, []), key=lambda g: -g["pop"])
            if len(allc) == 1:
                cands = allc
            elif allc and allc[0]["pop"] >= 50000 and allc[0]["pop"] >= 10 * max(allc[1]["pop"], 1):
                cands = [allc[0]]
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
                "ext_id": f"{id_prefix}:{norm(r['state'])}/{norm(r['district'])}/{norm(r['place'])}/{len(matched)}",
                "source_url": source_url,
                "source_label": source_label,
                "note": "; ".join(x for x in (
                    ", ".join(x for x in (r["district"] + " district" if r["district"] else "",
                                          r["state"], r["fate"]) if x),
                    r.get("description", "")) if x),
                "tags": "location=approx town centroid",
                "eras": ["late-medieval"],
            })
        else:
            unmatched.append(r)

    os.makedirs(EXTERNAL_DIR, exist_ok=True)
    out = os.path.join(EXTERNAL_DIR, f"{category}.json")
    atomic_write_json(out, matched, compact=True)
    un_file = os.path.join(REGISTRY_DIR, un_name)
    if unmatched:
        with open(un_file, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["monument", "place", "district", "state", "fate", "description"])
            w.writeheader()
            w.writerows(unmatched)
    elif os.path.exists(un_file):
        os.remove(un_file)
    print(f"✅ geocoded {len(matched)}/{len(records)} "
          f"({100 * len(matched) / max(len(records), 1):.1f}%) -> {out}")
    print(f"   unmatched: {len(unmatched)} -> {un_file}")
    print("Now run: python convert.py --merge-only")


if __name__ == "__main__":
    main()
