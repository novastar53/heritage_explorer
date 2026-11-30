"""Download the Tamil Nadu HR&CE registered-temple list (all districts).

The public temple search at hrce.tn.gov.in/hrcehome/temple_list.php is backed
by an AJAX endpoint that returns JSON per district. This script replays that
flow politely (one request per district, pauses between) and writes the raw
registry to registries/tn_hrce_temples.csv.

The registry has NO coordinates — names are Tamil with a Latin village name
and pincode, e.g. "அருள்மிகு வைத்தியநாதசுவாமி திருக்கோயில், Thirumalapadi - 621851".
Use sources/match_registry.py to attach coordinates by name-matching against
the mapped data.

Usage:
    python sources/tn_hrce.py            # fetch all districts
    python sources/tn_hrce.py --only 17  # one district code (debugging)
"""

import csv
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import http.cookiejar

BASE = "https://hrce.tn.gov.in/hrcehome"
REGISTRY_DIR = "registries"
OUT_FILE = os.path.join(REGISTRY_DIR, "tn_hrce_temples.csv")
PAUSE = 2.5  # seconds between district requests

# District codes as used by the portal's #district_code select.
DISTRICTS = {
    "01": "Tiruvallur", "02": "Chennai", "03": "Kancheepuram", "04": "Vellore",
    "05": "Dharmapuri", "06": "Tiruvannamalai", "07": "Viluppuram", "08": "Salem",
    "09": "Namakkal", "10": "Erode", "11": "Nilgiris", "12": "Coimbatore",
    "13": "Dindigul", "14": "Karur", "15": "Tiruchirappalli", "16": "Perambalur",
    "17": "Ariyalur", "18": "Cuddalore", "19": "Nagapattinam", "20": "Tiruvarur",
    "21": "Thanjavur", "22": "Pudukkottai", "23": "Sivaganga", "24": "Madurai",
    "25": "Theni", "26": "Virudhunagar", "27": "Ramanathapuram", "28": "Tuticorin",
    "29": "Tirunelveli", "30": "Kanyakumari", "31": "Krishnagiri", "32": "Tiruppur",
    "33": "Kallakurichi", "34": "Tenkasi", "35": "Chengalpattu", "36": "Tirupattur",
    "37": "Ranipet", "38": "Mayiladuthurai",
}

# "…, Village Name - 621851" suffix on most temple names
VILLAGE_PIN_RE = re.compile(r"^(?P<name>.*?),\s*(?P<village>[^,]*?)\s*-\s*(?P<pin>\d{6})\s*$")


def make_opener():
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = [("User-Agent", "Mozilla/5.0 (heritage-explorer; personal research)")]
    return opener


def fetch_district(opener, code, retries=3):
    form_data = json.dumps({
        "district_code": code, "jc_code": "", "ac_code": "",
        "report_data": [{"district_code": ""}], "filter_data": [{}], "data_parameter": [{}],
    })
    # the endpoint expects multipart (the page sends FormData) and a Referer
    boundary = "----heritageexplorer"
    parts = []
    for k, v in (("form_data", form_data), ("tokenp", ""), ("pg", "district_templelist")):
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n')
    body = ("".join(parts) + f"--{boundary}--\r\n").encode()
    req = urllib.request.Request(
        f"{BASE}/ajax/homepage_view.php", data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}",
                 "Referer": f"{BASE}/temple_list.php",
                 "X-Requested-With": "XMLHttpRequest"})
    for attempt in range(retries):
        try:
            out = opener.open(req, timeout=180).read().decode("utf-8", "replace")
            if out.startswith("success~~"):
                return json.loads(out[len("success~~"):])
            print(f"  ⚠️  district {code}: unexpected response ({out[:60]!r})")
        except Exception as e:
            print(f"  ⚠️  district {code} attempt {attempt + 1} failed: {e}")
        time.sleep(5 * (attempt + 1))
    return None


def parse_name(raw):
    """Split 'அருள்மிகு X திருக்கோயில், Village - 621851' into parts."""
    m = VILLAGE_PIN_RE.match(raw or "")
    if m:
        return m.group("name").strip(), m.group("village").strip(), m.group("pin")
    return (raw or "").strip(), "", ""


def main():
    only = None
    if "--only" in sys.argv:
        only = sys.argv[sys.argv.index("--only") + 1]

    os.makedirs(REGISTRY_DIR, exist_ok=True)
    opener = make_opener()
    opener.open(f"{BASE}/temple_list.php", timeout=60).read()  # session cookie

    rows, failed = [], []
    for code, district in DISTRICTS.items():
        if only and code != only:
            continue
        recs = fetch_district(opener, code)
        if recs is None:
            failed.append(code)
            continue
        for r in recs:
            name, village, pin = parse_name(r.get("temple_name", ""))
            rows.append({
                "temple_id": r.get("temple_id", ""),
                "name": name,
                "village": village,
                "pincode": pin,
                "district_code": code,
                "district": district,
            })
        print(f"✅ {district}: {len(recs)} temples")
        time.sleep(PAUSE)

    with open(OUT_FILE, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["temple_id", "name", "village", "pincode",
                                          "district_code", "district"])
        w.writeheader()
        w.writerows(rows)
    print(f"\n✅ {len(rows)} temples -> {OUT_FILE}")
    if failed:
        print(f"⚠️  failed districts: {', '.join(failed)} — re-run to retry")
    print("Next: python sources/match_registry.py", OUT_FILE, '--category "tn hrce temples"')


if __name__ == "__main__":
    main()
