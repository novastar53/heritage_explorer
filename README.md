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

The merge also refreshes the static files in `processed/browse/`. The home page
reads a small site count, the map and viewer load compressed packs for the
selected lists, and the search and nearby panels load their indexes on demand.
Run `python browse_data.py` to regenerate these files from an existing merged
catalogue. Include `processed/browse/` when publishing a catalogue update.

Search matches names, aliases, and recorded addresses and localities. It also
indexes districts or local subdivisions, regions, and countries from the map's
geoBoundaries files. A query can combine site and address terms, such as
`stepwell, Patan, Gujarat`. The built search index works on GitHub Pages.
Use **Include … outside filters** to search across the map's current
filter settings. Choose **Browse these results** to open the current results
in the Site Viewer. The selection and its return view are kept in the browser
tab. Expand **What’s nearby?** from a site's details to see other mapped sites
sorted by straight-line distance.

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

  The map leaves OpenStreetMap and other bulk source lists off by default.
  Enable them under **Lists → Public datasets**. Curated collections are grouped
  separately, and OpenStreetMap lists show the source in their labels.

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

The Site Viewer can show Google Maps photos alongside Wikimedia photos.
Enable **Places API (New)** in a billing-enabled Google Cloud project and put
its key in the gitignored `api_key.txt` file or the `GOOGLE_API_KEY` environment
variable. Restart `python3 serve.py` to activate it. The static site shows
Wikimedia photos.

The local server uses the mapped name and coordinates to resolve saved Maps
feature IDs to Google Places IDs. It looks up photos for the site being viewed
and displays the photographer's credit. If the site has no Google photos,
the viewer checks for the nearest photographed Google Maps marker within
10 metres. It labels nearby photos with the other place and its distance,
while keeping the site's own address and map pin. The API key stays on the server.
See [Google's Place Photos documentation](https://developers.google.com/maps/documentation/places/web-service/place-photos).

### Pages

- **`index.html`** — landing page.
- **`viewer.html`** — browse one site at a time from any curated or source list.
  The viewer opens Google Maps satellite imagery at the site's coordinates,
  requesting zoom level 21. The matched Google Places address, recorded details,
  sourced photos, and background appear when available. Use Previous and Next (or the arrow keys), or
  select Randomize to shuffle the current list. The address bar tracks both the
  list and the site, so copying the URL shares the site you're viewing. A
  list-only link such as `viewer.html?list=favourite+stepwells` still opens the list.
  **Lists** shows the site's shared collections and your private favourites.
  On the local Python server, use **Edit shared lists** to add or remove
  memberships. These changes are saved in `site_memberships.json`. Sites
  removed from all shared lists are available under **Unlisted sites**.
  Use **Edit favourite lists** with Google sign-in to manage the site's
  memberships in your private lists. Publish shared membership edits by
  committing the overrides file and the rebuilt `processed/` data.
- **`explorer.html`** — a terrain atlas with a searchable site list.
  Filter by list, era, or distance and switch between clustered pins and a
  heatmap. The basemap menu offers terrain, streets, and satellite imagery.
  Terrain switches to street-level detail as you zoom in.
  Select a site in the list or on the map for its sources, photos, and details.
  The URL retains the filters, view, and basemap.

### Atlas layers

The Explorer reads `atlas.json`, an export generated with
[Xatra](https://indike.org/xatra/) and
[Natural Earth river data](https://www.naturalearthdata.com/downloads/50m-physical-vectors/50m-rivers-lake-centerlines/).
The browser combines those layers with the current `processed/all.json` site
records. The checked-in atlas works on GitHub Pages and the local server.
Editing site lists does not require rebuilding the atlas.

Choose **Xatra · Ancient nations** or **Xatra · Districts** in the basemap
menu to draw srajma’s [historical regions](https://xatra.indike.org/nations_indic)
or [districts of the subcontinent](https://xatra.indike.org/admin_india_2)
beneath the Explorer’s markers and heatmap on GitHub Pages or the local Explorer.
The browser loads [Xatra’s published GADM boundaries](https://huggingface.co/datasets/srajma/xatra-data)
on demand and applies the definitions in `xatra-sources.json`. The first load
can take a few seconds. These layers use the Explorer’s Natural Earth rivers.
If the browser cannot load the source files, the local server can fall back to
the published Xatra export.

The geography filters follow the basemap. **Xatra · Ancient nations** filters
by the historical regions in that map, and **Xatra · Districts** uses the
administrative subdivisions shown in that map. On terrain, street, and satellite
maps, use **Country** and the region and subdivision menus. Those maps use
simplified [geoBoundaries gbOpen](https://www.geoboundaries.org/) polygons for
Afghanistan, Bangladesh, Bhutan, India, Nepal, Pakistan, and Sri Lanka.
Selections are remembered while switching basemaps and the shared URL stores
the selection for the current map.
The source URLs, dates, and licenses are in each
country file in `admin-boundaries/`. Applicable Open Database License data
remain available there under the [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/).
`build_admin_boundaries.py` regenerates the files from the source GeoJSON and
metadata using Shapely 2.1+.

### Political timeline

Choose **Xatra · Timeline (600 BCE–1947 CE)** from the **Basemap** menu to
scrub through Xatra's political atlas of India, just like
[xatra.indike.org/india](https://xatra.indike.org/india#-600). You can drag the
year slider, pick one of the 48 named periods, step year by year (arrow keys;
hold Shift for 25 years), or press Play (Space). Kingdoms, vassals, contested
claims and capital cities update for the chosen year over the physical map,
replacing any other historical basemap. Click open territory to see the ruling polity, its reigning rulers and
historical note, with a link to open the same year on Xatra. Close the timeline
bar to return to the default basemap.

With **Sites** checked (the default), the timeline also syncs the sidebar's
historical-era filter as you cross into ancient (–600 CE), early medieval
(600–1200), late medieval (1200–1750), or colonial (1750–1947) years. The
selected year is saved in the URL hash (`&base=timeline&year=-250`) so timeline
views can be shared.

The timeline reads `processed/xatra-timeline.json.gz`, compiled from the atlas
embedded in Xatra's published `/india` page and loaded only when the timeline
is enabled. To refresh it after Xatra updates the atlas:

```bash
python3 build_xatra_timeline.py
```

Political atlas data: [Xatra by Indike](https://xatra.indike.org/india) and
[srajma/xatra-data](https://huggingface.co/datasets/srajma/xatra-data)
(CC BY 4.0); base boundaries from GADM 4.1.

To rebuild the geographic layers, use Python 3.12 or later.

```bash
python3 -m pip install xatra==2.16.0
python3 build_atlas.py
python3 build_xatra_sources.py
```

  The full UI state lives in the URL hash — selected categories, search, era,
  display mode, heat sliders, theme, and map view — so any view is a
  shareable link, e.g.
  `explorer.html#cats=forts+of+india,stepwells&era=late-medieval&mode=heat&v=7/17.4,78.5`.

From either the Explorer's site details or the Site Viewer, choose **Draft an X
post** to edit a short description of the site with a hashtag based on its list.
The Site Viewer uses the list you're browsing, such as `#FavouriteStepwells`.
The generated description omits links and addresses.
Select up to four photos from the gallery. For Wikimedia Commons photos with
a supported reuse license, download the image and use **Copy credit** for the
attribution. For Google Maps photos, **Add Maps link to draft** adds a link to
the place on Google Maps. **Post on X** opens X's composer with the edited text.
Attach downloaded files with X's media button.

## Private favourites

Sign in with Google to create private lists and save sites from the map or the
Site Viewer. Choose **My favourites** to open a list. It also appears in the
Site Viewer list picker and the Explorer map filters. Browsing the public map
and shared lists is available without an account. Review and edits to shared
lists still use the local server.

The web app uses Firebase Authentication and Cloud Firestore directly from the
browser. `firebase-config.json` contains the public Firebase web configuration.
`firestore.rules` restricts list access to the signed-in owner's UID. For a
separate deployment, enable the Google provider, authorize its site domain in
Firebase Authentication, and deploy `firestore.rules` to that Firebase project.

To import earlier lists, sign in with the intended account and select **Import
favourites** in **My favourites**. A `heritage-explorer-favourites-v1` JSON
export stores the list names and site IDs. Reimporting it adds missing sites
without duplicating existing memberships. Keep the export outside the public
repository. Previously published files and Git history may still include the
old public memberships.

## Discovering and reviewing new sites

The discovery and review tools appear only on the local deployment. Run
`python3 serve.py` from this directory and open **Discover and review sites**
on the home page. The review page uses the local Python server. The public map
can still be served as static files.

- The server scans the OpenStreetMap, Wikidata and other datasets already in
  `external/` against the shared curated lists at startup. Use **Scan saved
  sources** to rerun the scan after updating those datasets. The list selector shows
  how many candidates are available for each list.
- **Search Wikipedia** pulls another page of geocoded articles for the selected
  list, or searches every list when **All lists** is selected. Add a state,
  district, country, or other search phrase to narrow the Wikipedia query.
  Saved sources and earlier search results remain available. To refresh the
  saved OpenStreetMap or Wikidata data first, use their existing commands in
  [External sources](#external-sources-asi-state-boards-wikidata).
- **Search Google Maps** uses Places API (New) to look for sites for the
  selected list or all lists. The **Show** filter switches between Google
  matches and the full review queue. Google search results are kept in the
  running review session. Search the same area again to fetch another page.
- Paste a Google Maps place URL or short **Share** link into **Google Maps
  link**, then select **Look up site**. The card shows the site's map, photos,
  Google Places details, and any matched Wikipedia or OpenStreetMap information.
  Review it before adding a pin or saving its Google Maps link to your lists.
  Short Share links use the Google Maps Experience agent tools API
  (`mapstools.googleapis.com`) when enabled for the project's API key.
  The review server can also follow a standard Google Maps redirect.
- Enter decimal coordinates such as `27.17953, 78.02111` and select
  **Look up coordinates** to search Google Maps and OpenStreetMap within
  250 metres. Choose a match to see its source details, satellite view, and
  available Wikipedia context and photos. The lookup shows up to five named
  sites, sorted by distance, and can work with either source on its own.
  When the live OpenStreetMap lookup fails, it also checks the saved imports.
  Choose **Add a site manually** in the **Nearby site** menu to enter a
  different site at those coordinates. If there are no matches, the form opens
  directly. Enter the site name, add optional notes and a source link, and
  select one or more lists to save a new map pin.
- To search a specific phrase, enter it in **Google Maps search** and choose
  **Find random sites**. Include the area in the phrase, for example `old Hindu
  temples in India`. A search shows up to five randomly selected candidates.
  Repeat the query to draw another sample from the remaining candidates.
- Review cards look for photos from Google Maps and Wikimedia as they come
  into view. For a Google-only candidate, the form prefills the name and
  coordinates from Google Maps. You can save a pin with those details and add
  an optional independent source link. **Find on OpenStreetMap** looks for a nearby
  named match and can fill in the details from that source.
  A matching Wikipedia article can also fill in the details. The Google Place
  ID is kept to link to the marker and request its photos.
  If you only have a Google Maps result, **Save a link without coordinates**
  adds it to the selected lists in the Site Viewer. It becomes a clickable
  Google Maps link with an optional label you enter.
- Discovery requires a specific building, complex, or mapped site. It filters
  out town and city pins even when the source article mentions a monument nearby.
  An archaeological excavation or ruin can qualify when the source identifies
  the pin as the site itself.
- Discovery skips sites already in any curated list by matching stable IDs
  and nearby names, including short and descriptive versions of a name. Each
  site appears once with checkboxes for every suggested list and the evidence
  for each suggestion. Expand **Other lists** to choose any other curated list.
  Favourite lists are unchecked until you select them.
  **Show possible matches** reveals
  candidates near a differently named curated place or almost on top of a
  separate map pin. Choose **Already listed** to exclude a confirmed match from
  every list. Check dates, attribution, and location before adding a site.
  Sparse lists may need a different search area or source.
- **Add to selected lists** saves the site's source and all checked memberships
  in `reviewed_sites.json` and rebuilds the map once. Open or reload the Explorer
  to see the site on each list. **Dismiss** skips its current suggestions.
  Wikipedia search progress and dismissals stay in the ignored `.discovery/`
  directory. Retain `reviewed_sites.json` with the generated `processed/`
  files when publishing an updated static map.
