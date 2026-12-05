"""Parse the official HR&CE English temple-list PDF into a matchable registry.

The PDF ("THIRUKOIL - Temple List for Tamil Nadu", downloaded from
hrce.tn.gov.in) is converted to text with `pdftotext -layout` first; this
script parses that text, splits each "Name, Locality, Town - 600004" into
parts, and joins the result with the Tamil portal scrape
(registries/tn_hrce_temples.csv) on temple_id so the Tamil name is kept.
Rows present only in the Tamil scrape are appended unchanged.

Output: registries/tn_hrce_temples_en.csv with columns
    temple_id, name, village, pincode, district, name_ta
Run sources/match_registry.py on it (English names match OSM name:en far
better than the Tamil-script portal names did).

Usage:
    pdftotext -layout tn_hrce_temple_list_en.pdf temples.txt
    python sources/tn_hrce_pdf.py temples.txt
"""

import csv
import os
import re
import sys

TAMIL_REGISTRY = os.path.join("registries", "tn_hrce_temples.csv")
OUT_FILE = os.path.join("registries", "tn_hrce_temples_en.csv")

# "  123  TM000123  Arulmigu X Temple, Mylapore, Chennai - 600004   Chennai   Joint Commissioner, …"
ROW_RE = re.compile(r"^\s*\d+\s+(TM\d{6})\s+(.+?)\s{2,}(\S.*?)\s{2,}(\S.*?)\s*$")
PIN_RE = re.compile(r"\s*-\s*(\d{6})\s*$")
GENERIC_SEG = re.compile(r"temple|kovil|koil|alayam|devasthanam", re.I)


def parse_rows(text):
    rows = []
    for line in text.splitlines():
        m = ROW_RE.match(line)
        if m:
            rows.append({"temple_id": m.group(1), "name": m.group(2).strip(),
                         "district": m.group(3).strip(), "office": m.group(4).strip()})
        elif rows and line.strip() and "Temple ID" not in line and "THIRUKOIL" not in line \
                and not line.strip().isdigit() and "Generated on" not in line:
            # wrapped continuation of the previous temple's name
            prev = rows[-1]
            if not prev["office"].endswith(")"):
                prev["name"] += " " + line.strip()
    return rows


def split_name(raw):
    """'Arulmigu X Temple, Mylapore, Chennai - 600004' -> name, village, pin.

    The segment before the pin is the town; the one before that (when it
    isn't part of the temple's own name) is the locality. Prefer the locality
    as the geocoding anchor — it is the finer place."""
    pin = ""
    m = PIN_RE.search(raw)
    if m:
        pin = m.group(1)
        raw = raw[:m.start()]
    segments = [s.strip() for s in raw.split(",") if s.strip()]
    village = ""
    if len(segments) >= 3 and not GENERIC_SEG.search(segments[-2]):
        village = segments[-2]
    elif len(segments) >= 2 and not GENERIC_SEG.search(segments[-1]):
        village = segments[-1]
    return ", ".join(segments), village, pin


def main():
    text_path = sys.argv[1]
    rows = parse_rows(open(text_path, encoding="utf-8").read())
    print(f"parsed {len(rows)} rows from the PDF text")

    tamil = {}
    if os.path.exists(TAMIL_REGISTRY):
        for r in csv.DictReader(open(TAMIL_REGISTRY, encoding="utf-8")):
            tamil[r["temple_id"]] = r

    out, seen = [], set()
    for row in rows:
        if row["temple_id"] in seen:
            continue
        seen.add(row["temple_id"])
        name, village, pin = split_name(row["name"])
        out.append({
            "temple_id": row["temple_id"], "name": name, "village": village,
            "pincode": pin, "district": row["district"],
            "name_ta": (tamil.get(row["temple_id"]) or {}).get("name", ""),
        })

    pdf_ids = set(seen)
    only_tamil = 0
    for tid, r in tamil.items():
        if tid not in pdf_ids:
            only_tamil += 1
            out.append({"temple_id": tid, "name": r["name"], "village": r["village"],
                        "pincode": r["pincode"], "district": r["district"], "name_ta": r["name"]})

    with open(OUT_FILE, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["temple_id", "name", "village", "pincode",
                                          "district", "name_ta"])
        w.writeheader()
        w.writerows(out)
    with_pin = sum(1 for r in out if r["pincode"])
    with_village = sum(1 for r in out if r["village"])
    print(f"✅ {len(out)} temples -> {OUT_FILE}")
    print(f"   {with_pin} with pincode, {with_village} with a village/locality, "
          f"{only_tamil} Tamil-scrape-only rows appended")
    print(f"Next: python sources/match_registry.py {OUT_FILE} --category \"tn hrce temples\" --village-fallback")


if __name__ == "__main__":
    main()
