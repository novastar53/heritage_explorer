# Heritage Explorer

A personal explorer for heritage sites collected as Google Maps lists: temples,
forts, stepwells, Buddhist sites, palaces, Harappan sites, and more.

## How it works

```
google_lists/*.csv   (Google Maps list exports)
        │  convert.py  (Playwright scrapes lat/lng from each place URL)
        ▼
processed/<list>.json   (one per list, with name / lat / lng / url / note / tags)
        ▲
external/<source>.json  (Wikidata designations, imported ASI/state/university lists —
        │                written by sources/*.py adapters, same record shape)
        │  convert.py merge: dedup by place ID, then name+proximity matching
        ▼
processed/all.json      (combined, deduplicated; compact urls + place IDs + eras)
processed/eras.json     (era keys + labels, chronological — feeds the era filter)
processed/duplicates.csv (dedup audit: same-name places within 200 m, coord drift)
        │  explorer.html  (Leaflet map: heatmap, clustered markers, search, filters)
        ▼
   http://localhost:8000/explorer.html
```

## Setup

```bash
pip install -r requirements.txt
playwright install chromium
```

## Updating the data

```bash
python convert.py                # scrape any new places (cached), rebuild all.json
python convert.py --merge-only   # just rebuild processed/all.json from existing JSON
```

## External sources (ASI, state boards, Wikidata…)

Lists beyond your own Google Maps exports live in `external/`, one JSON per
source, in the same record shape. Two adapters produce them:

- **`sources/wikidata.py`** — fetches heritage designations from Wikidata via
  one SPARQL query: Monuments of National Importance (ASI), State Protected
  Monuments, UNESCO World Heritage Sites, plus disabled-by-default extras
  (Kolkata/Pune municipal grades, West Bengal Heritage Commission, Railways
  heritage…). Toggle them in `DESIGNATIONS`. Records carry a Wikipedia/
  Wikidata source link, the state (shown as the note), and a per-item era
  derived from the inception date where Wikidata has one.

  ```bash
  python sources/wikidata.py && python convert.py --merge-only
  ```

  The WDQS endpoint sometimes rate-limits to 1 req/min; the script waits it
  out and never overwrites an existing file with an empty result.

- **`sources/osm.py`** — bulk-fetches heritage-relevant OpenStreetMap data for
  all of India via Overpass: ~42,000 Hindu temples plus mosques, churches,
  Jain/Buddhist/Sikh places of worship, forts, archaeological sites and
  stepwells. OSM is the only source that approaches exhaustive coverage
  *with coordinates*. Objects tagged with a Wikidata QID are automatically
  unified with the Wikidata designation records during the merge.

  ```bash
  python sources/osm.py && python convert.py --merge-only
  ```

  These categories are large, so the explorer leaves them **off by default** —
  enable them from the category panel (they render on a canvas layer with
  chunked cluster loading, so tens of thousands of markers stay usable).

- **`sources/tn_hrce.py` + `sources/match_registry.py`** — registry geocoding
  by name-matching. `tn_hrce.py` downloads the Tamil Nadu HR&CE registered
  temple list (~46,000 temples, all 38 districts) from the department's public
  search endpoint into `registries/tn_hrce_temples.csv`. The registry has no
  coordinates, so `match_registry.py` attaches them by matching against the
  already-mapped data:

  1. *Village-anchored*: the entry's village is geolocated against OSM
     village/town/hamlet nodes (`registries/tn_villages.json`, cached), then a
     mapped temple within 2 km sharing a distinctive name token wins.
  2. *Name-only*: accepted only for unambiguous, distinctive names with a
     clear margin — common deity names (Vinayagar, Mariamman…) and matches
     where many registry entries claim the same mapped place are rejected.

  Matching is script-independent: names reduce to consonant skeletons, so
  Tamil கைலாசநாதர் matches Latin "Kailasanathar". Matched entries adopt the
  mapped place's coordinates, so the merge tags the existing record with the
  registry category (~3,300 entries matched, ~1,100 distinct places; the rest
  land in `registries/tn_hrce_temples_unmatched.csv` for future geocoding).
  The same matcher works for any registry CSV with name/village columns.

  ```bash
  python sources/tn_hrce.py
  python sources/match_registry.py registries/tn_hrce_temples.csv --category "tn hrce temples"
  python convert.py --merge-only
  ```

- **`sources/goel_list.py`** — extracts the temple-site lists from Sita Ram
  Goel's *Hindu Temples: What Happened to Them* (factual list entries only)
  into `registries/goel_temples.csv`, and geocodes each *place* against the
  GeoNames India dump. Vol 1 (`--vol1`, the default) is the state-by-state
  survey — 1,544 entries. `--vol2` parses the epigraphic-evidence chapter's
  numbered site list (26 sites with temple-destruction inscriptions).
  Precision is town-level (records are flagged `location=approx town
  centroid`); geocoding accepts pre-2000 state boundaries (Bodhan under
  "Andhra Pradesh" matches today's Telangana, etc.). Entries whose place
  can't be found go to `registries/goel_*_unmatched.csv`. Needs the book's
  OCR text (archive.org) and GeoNames `IN.txt` + admin code files.

  ```bash
  python sources/goel_list.py /path/to/vol1.txt --geonames /path/to/geonames
  python sources/goel_list.py /path/to/vol2.txt --geonames /path/to/geonames --vol2
  python convert.py --merge-only
  ```

- **`sources/tirtha_list.py`** — extracts the tirtha lists from Lakshmidhara's
  *Tirthavivecana-kanda* (Krtya-kalpataru, 12th c.; Baroda 1942 edition, CC-0
  digitization): the Classified Index's ~370 subsidiary tirtha names grouped
  under their parent kshetras, plus the edition's Topographical Notes.
  The ~25 major kshetras (Kashi, Prayaga, Gaya, Kuruksetra, Puskara, Mathura,
  Ujjayini, Badrika, Dvaraka, Kedara, Naimisa, Prabhasa…) are placed at their
  modern cities via state-filtered GeoNames lookups (tirtha names are common
  temple names, so state filters and curated coordinates guard against
  same-named villages elsewhere). Subsidiary names are kept in
  `registries/tirtha_index.csv` with transliterations — most are medieval
  local tirthas that can't be reliably located today.

  ```bash
  python sources/tirtha_list.py /path/to/tirtha.txt --geonames /path/to/geonames
  python convert.py --merge-only
  ```

- **`sources/puranic_tirthas.py`** — imports a pre-1200 tirtha gazetteer (JSON
  extracts from 11 Sanskrit sources: Mahabharata, Kurma/Matsya/Vamana/Kalika/
  Agni/Vayu/Brahmanda Puranas, Vishnusmriti, Early Skandapurana, Krtyakalpataru).
  Each source becomes one category (`tirthas (mahabharata)`, …). Entries are
  placed at their proposed modern identification via state-filtered GeoNames
  lookup (parenthetical alternatives like "Prabhas Patan (Somnath)" are tried
  part by part); rivers, regions and unresolved entries stay in
  `registries/puranic_tirthas.csv`. Records carry the textual reference
  (e.g. "Mahābhārata 13.26.9"), attestation status and identification
  confidence in their tags.

  ```bash
  python sources/puranic_tirthas.py /path/to/pre1200_tirtha_json --geonames /path/to/geonames
  python convert.py --merge-only
  ```

- **`sources/import_csv.py`** — the catch-all for anything you can get into a
  CSV or GeoJSON *with coordinates*: ASI circle lists, state archaeology board
  notifications, university department gazetteers. Column names are matched
  loosely (name/title/monument, lat/latitude, lng/lon/longitude…):

  ```bash
  python sources/import_csv.py asi_aurangabad.csv --category "asi aurangabad circle"
  python convert.py --merge-only
  ```

  Note on government registries (e.g. TN HR&CE's ~46,000 temples): they
  publish names by district but generally **no coordinates** — see
  `sources/tn_hrce.py` + `sources/match_registry.py` above for the
  name-matching route.

The merge dedups external records against your Google places by normalized
name within 200 m, so e.g. the Wikidata entry for a fort already in your
lists becomes one marker with both categories, the ASI designation, and the
source link.

Scraped results are cached in `places_cache.json` keyed by Google Place ID, so
re-runs only visit new places. Failures are listed in `processed/failed.csv`.

During the merge, split lists are combined into canonical categories: numeric
suffixes (`Hindu temple ruins 3`, `Harappan Sites(1)`) are stripped, and
spelling variants are aliased (`old_hindu_temples`, American/British
"Favorite/Favourite"). "Favourite …" lists stay as their own categories,
separate from the base list (e.g. `favourite forts of india` vs `forts of
india`). Raw per-list JSONs keep the original names; the combining happens in
`processed/all.json` only. To adjust this, edit `SUFFIX_RE` /
`CATEGORY_ALIASES` in `convert.py`.

The merge also:

- **Slims the payload** — `all.json` is written compact (no indentation), and
  each place's Google Maps URL is reduced to the stable ~50-byte
  `?cid=<feature id>` form (full URLs stay in the per-list JSONs and the
  scrape cache). The hex place ID is kept in a `pid` field for the photos API.
- **Assigns eras** — each category maps to one or more historical eras via
  `CATEGORY_ERAS` in `convert.py` (approximate: spanning lists like "forts of
  india" get several eras). Places inherit the union of their categories'
  eras; unmapped categories (personal trips, vernacular) are `unclassified`.
  The order and labels live in `ERA_ORDER`.
- **Audits dedup** — `processed/duplicates.csv` lists suspected duplicates
  that survived the place-ID merge (same normalized name within 200 m under
  different IDs) and same-ID records whose coordinates drifted >50 m between
  scrapes.

## Viewing the site

The page fetches JSON, so it needs HTTP (opening the file directly won't work):

```bash
python3 -m http.server 8000    # or: python serve.py
# then open http://localhost:8000/explorer.html
```

### Google Maps photos (optional)

Place details show Wikipedia/Wikimedia Commons content by default. For Google
Maps photos instead:

1. Google Cloud Console → enable the **Places API** → create an **API key**
   (personal use stays well within the monthly free tier — photos are only
   fetched for places you actually click).
2. `echo YOUR_KEY > api_key.txt` (gitignored) or `export GOOGLE_API_KEY=...`
3. Restart `serve.py` — it proxies the Places API so the key never reaches the
   browser, and shows Google photos (with the required attributions) in the
   details panel, falling back to Wikipedia/Commons when Google has none.

Note: headless scraping of Google Maps photos no longer works reliably — the
signed-out page is served without photo content — so the Places API is the
supported route.

### Pages

- **`index.html`** — landing page.
- **`explorer.html`** — the explorer: category filter, era filter, heatmap or
  clustered markers, cross-list heat weighting, name search, "near me" radius,
  dark basemap. Clicking a marker opens a details panel with a Wikipedia
  summary and photos from Wikimedia Commons (fetched live in the browser, no
  API key; cached in localStorage).

  The full UI state lives in the URL hash — selected categories, search, era,
  display mode, heat sliders, theme, and map view — so any view is a
  shareable link, e.g.
  `explorer.html#cats=forts+of+india,stepwells&era=late-medieval&mode=heat&v=7/17.4,78.5`.
