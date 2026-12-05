import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import discovery
from convert import merge_processed
from discovery_rules import GOOGLE_QUERIES, RULES
from google_photos import GooglePhotos


class DiscoveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        previous = Path.cwd()
        os.chdir(directory.name)
        self.addCleanup(os.chdir, previous)
        for folder in ("external", "google_lists", "processed"):
            Path(folder).mkdir()
        Path("google_lists/forts of india.csv").touch()

    def test_review_reuses_existing_markers_and_remembers_dismissals(self):
        known = {
            "name": "Main Fort", "lat": 24.0, "lng": 77.0,
            "place_id": "0x1:0x2", "url": "https://www.google.com/maps?cid=2",
        }
        new = {
            "name": "Hill Fort", "lat": 24.1, "lng": 77.1,
            "ext_id": "osm/node/123", "source_url": "https://www.openstreetmap.org/node/123",
        }
        self.write("processed/archaeological sites.json", [known])
        self.write("external/osm forts.json", [
            {**known, "place_id": None, "url": "", "ext_id": "Q123"},
            {"name": "Old Fort", "lat": 24.01, "lng": 77.01, "ext_id": "Q122"},
            new,
            {"name": "Ridge Fort", "lat": 24.2, "lng": 77.2, "ext_id": "Q124"},
        ])
        merge_processed()
        service = discovery.Discovery()
        service.scan(False, "", "")
        cards = {item["record"]["name"]: item for item in service.snapshot("forts of india", 1)["items"]}
        self.assertEqual(cards["Old Fort"]["nearby"], None)
        service.decide(cards["Old Fort"]["id"], False)
        self.assertEqual(cards["Main Fort"]["record"]["place_id"], "0x1:0x2")
        service.decide(cards["Main Fort"]["id"], True)
        service.decide(cards["Hill Fort"]["id"], True)

        service = discovery.Discovery()
        service.scan(False, "", "")
        remaining = service.snapshot("forts of india", 1)["items"]
        self.assertEqual([item["record"]["name"] for item in remaining], ["Ridge Fort"])
        places = json.loads(discovery.ALL_PLACES.read_text())
        forts = [p for p in places if "forts of india" in p["categories"]]
        self.assertEqual(len(forts), 2)
        matched = [p for p in places if p["name"] == "Main Fort"]
        self.assertEqual(len(matched), 1)
        self.assertEqual(set(matched[0]["categories"]), {"archaeological sites", "osm forts", "forts of india"})

        merge_processed()
        self.assertEqual(json.loads(discovery.ALL_PLACES.read_text()), places)

    def test_curated_alias_is_skipped_across_lists_and_approval_clears_other_proposals(self):
        Path("google_lists/stepwells.csv").touch()
        Path("google_lists/Ancient Indian Infrastructure.csv").touch()
        self.write("processed/Ancient Indian Infrastructure.json", [
            {"name": "Surajkund Ancient Reservoir", "lat": 28.4841136, "lng": 77.2838829},
        ])
        self.write("external/osm stepwells.json", [
            {"name": "Surajkund", "lat": 28.48374342, "lng": 77.28289426, "ext_id": "Q7351431"},
            {"name": "Suraj Kund", "lat": 25.0, "lng": 79.0, "ext_id": "test:1"},
            {"name": "Hill Fort Stepwell", "lat": 26.0, "lng": 79.0, "ext_id": "test:2"},
        ])
        merge_processed()
        service = discovery.Discovery()
        service.scan(False, "", "")
        queue = service.snapshot("", 1)["items"]
        self.assertEqual({item["record"]["ext_id"] for item in queue}, {"test:1", "test:2"})
        fort, = service.snapshot("forts of india", 1)["items"]
        self.assertTrue(service.decide(fort["id"], True))
        remaining, = service.snapshot("stepwells", 1)["items"]
        self.assertEqual(remaining["record"]["name"], "Suraj Kund")

    def test_close_source_pins_are_optional_and_known_sites_stay_excluded(self):
        Path("google_lists/archaeological sites.csv").touch()
        self.write("external/osm archaeological sites.json", [
            {"name": "Brahmagiri Edict of Ashoka", "lat": 14.8138171, "lng": 76.8063422,
             "ext_id": "osm/node/9477298695"},
            {"name": "Brahmagiri", "lat": 19.9151855, "lng": 73.5236017, "ext_id": "separate-site"},
        ])
        wiki = {"archaeological sites": {"Q4955533": {
            "name": "Brahmagiri archaeological site", "lat": 14.81388889, "lng": 76.80638889,
            "note": "human settlement in India", "source_label": "Wikipedia", "ext_id": "Q4955533",
        }}}
        self.write("external/asi monuments of national importance.json", [
            {"name": "Ashokan Inscription", "lat": 14.81383787, "lng": 76.80636774, "ext_id": "inscription"},
        ])
        self.write(discovery.WIKI_CACHE, {"records": wiki, "offsets": {}})
        merge_processed()
        service = discovery.Discovery()
        service.scan(False, "", "")
        category = "archaeological sites"
        primary = service.snapshot(category, 1)
        self.assertEqual(primary["possible"], 2)
        self.assertEqual([i["record"]["ext_id"] for i in primary["items"]], ["separate-site"])
        all_items = service.snapshot(category, 1, include_possible=True)["items"]
        wikipedia = next(item for item in all_items if item["record"]["ext_id"] == "Q4955533")
        self.assertTrue(service.decide(wikipedia["id"], False, known=True))

        service = discovery.Discovery()
        service.scan(False, "", "")
        items = service.snapshot(category, 1, include_possible=True)["items"]
        self.assertEqual([i["record"]["ext_id"] for i in items], ["separate-site"])

        reviewed = {wikipedia["id"]: {"category": category, "record": wikipedia["record"]}}
        queue = discovery.build_queue([category], reviewed, {}, wiki)
        self.assertEqual([i["record"]["ext_id"] for i in queue.values()], ["separate-site"])

    def test_grouped_site_can_be_approved_for_selected_lists_in_one_rebuild(self):
        categories = ["stepwells", "archaeological sites"]
        for category in categories:
            Path(f"google_lists/{category}.csv").touch()
        site = {"name": "Boter Kothani Vav", "lat": 24.0, "lng": 77.0,
                "ext_id": "Q101228795", "reason": "A documented stepwell."}
        self.write("external/osm stepwells.json", [site])
        self.write(discovery.WIKI_CACHE, {"records": {"archaeological sites": {
            "other-source": {**site, "name": "Boter Kothani Vav archaeological site",
                             "ext_id": "other-source", "reason": "A documented archaeological site."},
        }}, "offsets": {}})
        merge_processed()
        service = discovery.Discovery()
        service.scan(False, "", "")
        data = service.snapshot("", 1)
        self.assertEqual(data["site_total"], 1)
        self.assertEqual({category: data["counts"][category] for category in categories}, dict.fromkeys(categories, 1))
        item, = data["items"]
        self.assertEqual({s["category"] for s in item["suggestions"]}, set(categories))
        archaeological, = service.snapshot("archaeological sites", 1)["items"]
        self.assertEqual(archaeological["id"], item["id"])
        with self.assertRaises(ValueError):
            service.decide(item["id"], True, categories=["not a curated list"])

        selected = [*categories[:2], "forts of india"]
        with patch("discovery.merge_processed", wraps=merge_processed) as rebuild:
            self.assertTrue(service.decide(item["id"], True, categories=selected))
            self.assertTrue(service.decide(item["id"], True, categories=selected))
            rebuild.assert_called_once()
        self.assertEqual(service.snapshot("", 1)["site_total"], 0)
        places = json.loads(discovery.ALL_PLACES.read_text())
        approved, = [place for place in places if "stepwells" in place["categories"]]
        self.assertEqual(set(approved["categories"]).intersection([*categories, "forts of india"]), set(selected))

    def test_can_approve_for_only_an_unsuggested_list(self):
        Path("google_lists/stepwells.csv").touch()
        self.write("external/osm stepwells.json", [
            {"name": "Hill Stepwell", "lat": 24.0, "lng": 77.0, "ext_id": "only-manual"},
        ])
        merge_processed()
        service = discovery.Discovery()
        service.scan(False, "", "")
        item, = service.snapshot("", 1)["items"]
        self.assertEqual([suggestion["category"] for suggestion in item["suggestions"]], ["stepwells"])
        self.assertTrue(service.decide(item["id"], True, categories=["forts of india"]))
        place, = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual(set(place["categories"]), {"osm stepwells", "forts of india"})
        self.assertEqual(service.snapshot("", 1)["site_total"], 0)

    def test_geocoded_search_results_obey_list_evidence_and_continue(self):
        payload = {"continue": {"gsroffset": 20}, "query": {"pages": [{
            "pageid": 1, "title": "Hill Temple", "fullurl": "https://en.wikipedia.org/wiki/Hill_Temple",
            "coordinates": [{"lat": 24.0, "lon": 77.0, "country": "IN"}],
            "extract": "The hill temple was built in the 12th century.",
        }, {
            "pageid": 2, "title": "Another Temple",
            "coordinates": [{"lat": 24.0, "lon": 77.0, "country": "IN"}],
            "extract": "The temple opened in 2020.",
        }]}}
        rule = RULES["old hindu temples"]
        with patch("urllib.request.urlopen", return_value=io.StringIO(json.dumps(payload))):
            records, next_offset = discovery.wikipedia_page(rule.query, 0, rule)
        self.assertEqual(list(records), ["enwiki:1"])
        self.assertEqual(next_offset, 20)
        self.assertIn("12th century", records["enwiki:1"]["reason"])
        self.assertNotIn("extract", records["enwiki:1"])

        Path("google_lists/old hindu temples.csv").touch()
        service = discovery.Discovery()
        with patch("discovery.wikipedia_page", return_value=(records, next_offset)), patch("discovery.time.sleep"):
            service.scan(True, "old hindu temples", "")
        item, = service.snapshot("old hindu temples", 1)["items"]
        self.assertFalse(item["mapped"])
        self.assertTrue(service.decide(item["id"], True))
        place, = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual(place["categories"], ["old hindu temples"])
        self.assertEqual(place["source_url"], "https://en.wikipedia.org/wiki/Hill_Temple")
        self.assertEqual((place["lat"], place["lng"]), (24.0, 77.0))

    def test_discovery_rejects_settlement_pins_across_sources(self):
        category = "hindu temple ruins"
        Path(f"google_lists/{category}.csv").touch()
        base = {"lat": 24.0, "lng": 77.0, "country": "IN"}
        def page(number, title, description, extract, coordinate_type=""):
            return {
                "pageid": number, "title": title, "terms": {"description": [description]},
                "coordinates": [{"lat": base["lat"] + number / 100, "lon": base["lng"],
                                 "country": "IN", "type": coordinate_type}],
                "extract": extract,
            }
        payload = {"query": {"pages": [
            page(1, "Hajo", "Town in Assam", "Hajo is a town known for the ruins of a Hindu temple."),
            page(2, "Cave Hamlet", "", "Cave Hamlet is a village that contains the remains of a temple."),
            page(3, "Old Market Temple", "", "The Old Market Temple is a temple now in ruins.", "city"),
            page(4, "City Palace Temple", "temple ruins in a town", "The temple ruins are in a city."),
            page(5, "Kumarapada", "", "Kumarapada is an archaeological site preserving the remains of a temple."),
            page(6, "Ramatirtha", "", "Ramatirtha is famous for a ruined Hindu temple."),
        ]}}
        with patch("urllib.request.urlopen", return_value=io.StringIO(json.dumps(payload))):
            records, _ = discovery.wikipedia_page(RULES[category].query, 0, RULES[category])
        self.assertEqual(set(records), {"enwiki:4", "enwiki:5"})

        records.update({
            "cached-town": {**base, "name": "Ramateertham", "note": "village in Andhra Pradesh",
                            "ext_id": "cached-town", "reason": "A ruined temple is mentioned."},
            "cached-site": {**base, "lat": 24.09, "name": "Chandra Temple Complex",
                            "note": "temple complex in a village", "ext_id": "cached-site",
                            "reason": "The source describes a temple complex."},
        })
        external = [
            {**base, "name": "Town of Old Temple", "note": "ruined temple", "ext_id": "external-town"},
            {**base, "name": "Some Temple Ruins", "tags": "place=town", "ext_id": "town-pin"},
            {**base, "name": "Temple Mound", "tags": "location=approx village centroid", "ext_id": "centroid"},
        ]
        self.write("external/state protected monuments.json", external)
        queue = discovery.build_queue([category], {}, {}, {category: records})
        self.assertEqual({i["record"]["ext_id"] for i in queue.values()}, {"enwiki:4", "enwiki:5", "cached-site"})

    def test_rules_cover_the_curated_google_lists(self):
        self.assertEqual(set(discovery.curated_categories(Path(__file__).parent / "google_lists")),
                         RULES.keys())
        self.assertEqual(GOOGLE_QUERIES.keys(), RULES.keys())

    @staticmethod
    def maps_place(place_id, name, lat=24.0, types=("historical_place",), cid=""):
        return {
            "id": place_id, "displayName": {"text": name},
            "location": {"latitude": lat, "longitude": 77.0},
            "types": list(types), "addressComponents": [{"types": ["country"], "shortText": "IN"}],
            "googleMapsUri": f"https://maps.google.com/?cid={cid}" if cid else "",
        }

    def test_google_search_skips_existing_places_and_localities_and_pages_results(self):
        for category in ("stepwells", "favourite stepwells"):
            Path(f"google_lists/{category}.csv").touch()
        self.write("processed/stepwells.json", [
            {"name": "Earlier listing", "lat": 24.09, "lng": 77.0, "place_id": "0x1:0x2"},
        ])
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        first = [
            self.maps_place("ChIJ_Existing12", "Existing Stepwell", cid="2"),
            self.maps_place("ChIJ_Locality12", "Stepwell Village", types=("locality", "political")),
            self.maps_place("ChIJ_NewPlace12", "Historic Test Stepwell"),
        ]
        with patch.object(service.google, "search_sites", side_effect=[(first, "next"), ([], "")]) as search:
            service.scan(False, "stepwells", "Test District", maps=True)
            service.scan(False, "stepwells", "Test District", maps=True)
            service.scan(False, "stepwells", "Test District", maps=True)
        self.assertEqual([call.args for call in search.call_args_list], [
            ("historic stepwells and baolis in Test District", ""),
            ("historic stepwells and baolis in Test District", "next"),
        ])
        item, = service.snapshot("", 1, google_only=True)["items"]
        self.assertEqual(item["record"]["name"], "Historic Test Stepwell")
        self.assertTrue(item["needs_source"])
        self.assertEqual([s["category"] for s in item["suggestions"]], ["stepwells"])
        self.assertNotIn("favourite stepwells", service.snapshot("", 1)["counts"])
        self.assertFalse(discovery.WIKI_CACHE.exists())
        with self.assertRaises(ValueError):
            service.decide(item["id"], True, categories=["stepwells"])
        service.decide(item["id"], True, categories=["stepwells"], verified={
            "name": "Stepwell from local inventory", "point": "24.0001, 77.0002",
            "url": "https://example.org/inventory/stepwell",
        })
        approved, = json.loads(Path(discovery.REVIEWED_FILE).read_text()).values()
        self.assertEqual(approved["record"]["name"], "Stepwell from local inventory")
        self.assertEqual(approved["record"]["lat"], 24.0001)
        self.assertEqual(approved["record"]["google_place_id"], "ChIJ_NewPlace12")
        self.assertNotIn("Historic Test Stepwell", Path(discovery.REVIEWED_FILE).read_text())
        service.scan(False, "", "")
        self.assertEqual(service.snapshot("", 1, google_only=True)["items"], [])

    def test_google_result_can_be_saved_as_a_pin_without_an_independent_url(self):
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        place = self.maps_place("ChIJ_OptionalSource", "Hill Fort")
        with patch.object(service.google, "place_from_link", return_value=place):
            item = service.lookup_link("https://www.google.com/maps?query_place_id=ChIJ_OptionalSource")["item"]
        details = {"name": "Hill Fort", "point": "24, 77"}
        with self.assertRaisesRegex(ValueError, "Use a source link"):
            service.decide(item["id"], True, verified={**details, "url": "invalid URL"})
        self.assertTrue(service.decide(item["id"], True, verified=details))
        saved, = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual((saved["name"], saved["lat"], saved["lng"]), ("Hill Fort", 24.0, 77.0))
        self.assertEqual(saved["google_place_id"], "ChIJ_OptionalSource")
        self.assertEqual(saved["source_label"], "Google Maps")
        self.assertNotIn("source_url", saved)

    def test_link_lookup_keeps_details_for_review_and_can_inspect_a_saved_site(self):
        Path("google_lists/stepwells.csv").touch()
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        place_id = "ChIJ_LookupSite"
        place = {**self.maps_place(place_id, "Fixture Stepwell"), "formattedAddress": "Example address",
                 "photos": [{"name": f"places/{place_id}/photos/fixture"}]}
        url = f"https://www.google.com/maps/search/?query_place_id={place_id}"
        with patch.object(service.google, "place_from_link", return_value=place):
            data = service.lookup_link(url)
            item = data["item"]
            self.assertEqual(data["details"]["address"], "Example address")
            self.assertEqual(data["details"]["photos"][0]["ref"], f"places/{place_id}/photos/fixture")
            self.assertEqual(item["suggestions"][0]["category"], "stepwells")
            self.assertFalse(Path(discovery.REVIEWED_FILE).exists())
            service.decide(item["id"], True, categories=["stepwells"], save_link=True, label="Stepwell")
            self.assertEqual(service.lookup_link(url)["item"]["listed"], {"id": place_id, "categories": ["stepwells"]})
        self.assertNotIn("Example address", Path(discovery.REVIEWED_FILE).read_text())

    def test_manual_site_saves_in_multiple_lists_and_is_safe_to_retry(self):
        Path("google_lists/archaeological sites.csv").touch()
        self.write("processed/forts of india.json", [
            {"name": "West Gate", "lat": 24.01234, "lng": 77.01234},
        ])
        merge_processed()
        service = discovery.Discovery()
        args = ((24.01234, 77.01234), "  Pavilion of the North Court  ", " First surveyed in 1990. ",
                "https://example.org/inventory/pavilion", ["forts of india", "archaeological sites"])
        saved = service.add_manual_site(*args)
        self.assertEqual(service.add_manual_site(*args), saved)
        places = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual(len(places), 2)
        record = next(place for place in places if place.get("ext_id") == saved["id"])
        self.assertEqual(saved["name"], "Pavilion of the North Court")
        self.assertEqual((record["lat"], record["lng"]), args[0])
        self.assertEqual(record["note"], "First surveyed in 1990.")
        self.assertEqual(record["source_url"], args[3])
        self.assertEqual(set(record["categories"]), set(args[4]))
        self.assertEqual(len(json.loads(Path(discovery.REVIEWED_FILE).read_text())), 2)

    def test_manual_site_rejects_existing_sites_and_unknown_lists(self):
        self.write("processed/forts of india.json", [{"name": "Morningside Fort", "lat": 24.0, "lng": 77.0}])
        merge_processed()
        service = discovery.Discovery()
        with self.assertRaisesRegex(ValueError, "already in your lists"):
            service.add_manual_site((24.0001, 77.0), "Morningside", "", "", ["forts of india"])
        with self.assertRaisesRegex(ValueError, "existing lists"):
            service.add_manual_site((24.1, 77), "East Gate", "", "", ["unknown list"])
        with self.assertRaisesRegex(ValueError, "valid source URL"):
            service.add_manual_site((24.1, 77), "East Gate", "", "javascript:example", ["forts of india"])
        self.assertFalse(Path(discovery.REVIEWED_FILE).exists())
        service.add_manual_site((24.1, 77), "East Gate", "", "", ["forts of india"])
        saved = next(place for place in json.loads(discovery.ALL_PLACES.read_text()) if place["name"] == "East Gate")
        self.assertEqual(saved["source_label"], "Manual entry")

    def test_coordinate_lookup_combines_sources_and_uses_independent_data_on_approval(self):
        Path("google_lists/stepwells.csv").touch()
        self.write("processed/independent places.json",
                   [{"name": "Another Temple", "lat": 24.001, "lng": 77.0, "ext_id": "different-source-id"}])
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        point = (24.0, 77.0)
        google_id = "ChIJ_CoordsStepwell"
        places = [
            {**self.maps_place(google_id, "Hill Stepwell", lat=24.0002),
             "formattedAddress": "Google address", "photos": [{"name": f"places/{google_id}/photos/fixture"}]},
            self.maps_place("ChIJ_CoordsTown", "Nearby Town", types=("locality",)),
            self.maps_place("ChIJ_CoordsFar1", "Far Stepwell", lat=24.1),
        ]
        features = [
            {"id": 1, "type": "node", "lat": 24.0001, "lon": 77.0,
             "tags": {"name": "Hill Stepwell", "man_made": "stepwell", "wikidata": "Q12345"}},
            {"id": 2, "type": "node", "lat": 24.001, "lon": 77.0,
             "tags": {"name": "Another Temple", "amenity": "place_of_worship"}},
            {"id": 3, "type": "node", "lat": 24.0005, "lon": 77.0,
             "tags": {"name": "Nearby Town", "place": "town", "historic": "yes"}},
        ]
        with (patch.object(service.google, "nearby_sites", return_value=places) as search,
              patch("discovery.osm_features", return_value=features)):
            data = service.lookup_coordinates(point)
        search.assert_called_once_with(point, discovery.COORDINATE_RADIUS)
        self.assertEqual(data["unavailable"], [])
        near, other = data["results"]
        self.assertLess(near["details"]["meters"], other["details"]["meters"])
        self.assertEqual(near["details"]["address"], "Google address")
        self.assertEqual(near["details"]["osm"]["wikidata"], "Q12345")
        self.assertEqual(other["item"]["record"]["name"], "Another Temple")
        self.assertIsNone(other["item"]["google"])
        self.assertEqual(other["details"]["osm"]["url"], "https://www.openstreetmap.org/node/2")
        self.assertFalse(Path(discovery.REVIEWED_FILE).exists())
        self.assertFalse(near["item"]["needs_source"])
        service.decide(near["item"]["id"], True, categories=["stepwells"])
        approved, = json.loads(Path(discovery.REVIEWED_FILE).read_text()).values()
        self.assertEqual(approved["record"]["lat"], 24.0001)
        self.assertEqual(approved["record"]["source_url"], "https://www.openstreetmap.org/node/1")
        self.assertEqual(approved["record"]["google_place_id"], google_id)
        self.assertNotIn("Google address", Path(discovery.REVIEWED_FILE).read_text())

    def test_coordinate_lookup_returns_google_results_when_openstreetmap_is_unavailable(self):
        service = discovery.Discovery(GooglePhotos("fixture"))
        place = self.maps_place("ChIJ_StillAvailable", "Hill Fort")
        with (patch.object(service.google, "nearby_sites", return_value=[place]),
              patch("discovery.osm_sites_near", side_effect=OSError("unavailable"))):
            data = service.lookup_coordinates((24.0, 77.0))
        self.assertEqual(data["unavailable"], ["OpenStreetMap"])
        self.assertEqual(data["results"][0]["details"]["meters"], 0)

    def test_custom_google_query_samples_results_after_exclusions(self):
        self.write("processed/forts of india.json", [
            {"name": "Earlier listing", "lat": 25.0, "lng": 77.0, "place_id": "0x1:0x2"},
        ])
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        query = "old Hindu temples in India"
        places = [self.maps_place(f"ChIJ_Sample_{i}", f"Temple {i}", lat=24.0 + i / 100) for i in range(8)]
        first = [
            *places[:4],
            self.maps_place("ChIJ_Existing_1", "Earlier listing", lat=25.0, cid="2"),
            self.maps_place("ChIJ_Locality_1", "Temple Town", types=("locality", "political")),
        ]
        with (patch.object(service.google, "search_sites", side_effect=[(first, "next"), (places[4:], "")]) as search,
              patch("discovery.random.sample", side_effect=lambda pool, size: pool[-size:][::-1] if size else [])):
            service.scan(False, "", "Test District", maps=True, query=query)
            sample = service.snapshot("", 1, google_only=True)["items"]
            self.assertEqual([item["google"]["id"] for item in sample],
                             [place["id"] for place in places[:2:-1]])
            self.assertEqual(sample[0]["suggestions"], [])
            self.assertFalse(Path(discovery.REVIEWED_FILE).exists())
            service.decide(sample[0]["id"], False)
            service.scan(False, "", "", maps=True, query=query)
            sample = service.snapshot("", 1, google_only=True)["items"]
            self.assertEqual([item["google"]["id"] for item in sample],
                             [place["id"] for place in places[6:1:-1]])
        self.assertEqual([call.args for call in search.call_args_list], [(query, ""), (query, "next")])
        rejected, = json.loads(discovery.REJECTED_FILE.read_text()).values()
        self.assertEqual(rejected["record"], {"google_place_id": "ChIJ_Sample_7"})

    def test_google_search_joins_existing_source_and_keeps_only_id_on_dismissal(self):
        Path("google_lists/stepwells.csv").touch()
        self.write("external/osm stepwells.json", [
            {"name": "Matched Stepwell", "lat": 24.0001, "lng": 77.0, "ext_id": "osm/node/123",
             "source_label": "OpenStreetMap", "source_url": "https://www.openstreetmap.org/node/123"},
        ])
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        first = [
            self.maps_place("ChIJ_Matched123", "Matched Stepwell"),
            self.maps_place("ChIJ_Dismiss123", "Far Stepwell", lat=24.2),
        ]
        with patch.object(service.google, "search_sites", return_value=(first, "")):
            service.scan(False, "stepwells", "", maps=True)
        cards = {item["record"]["name"]: item for item in service.snapshot("", 1, google_only=True)["items"]}
        matched = cards["Matched Stepwell"]
        self.assertFalse(matched["needs_source"])
        self.assertEqual(matched["record"]["lat"], 24.0001)
        self.assertEqual(matched["google"]["id"], "ChIJ_Matched123")
        service.decide(cards["Far Stepwell"]["id"], False, known=True)
        rejected, = json.loads(discovery.REJECTED_FILE.read_text()).values()
        self.assertEqual(rejected["record"], {"google_place_id": "ChIJ_Dismiss123"})
        service.decide(matched["id"], True, categories=["stepwells"])
        mapped, = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual(mapped["ext_id"], "osm/node/123")
        self.assertEqual(mapped["google_place_id"], "ChIJ_Matched123")

    def test_google_only_link_publishes_and_can_be_moved_without_saving_google_details(self):
        Path("google_lists/stepwells.csv").touch()
        Path("google_lists/archaeological sites.csv").touch()
        merge_processed()
        service = discovery.Discovery(GooglePhotos("fixture"))
        google_id = "ChIJ_Bookmark12"
        with patch.object(service.google, "search_sites", return_value=(
            [self.maps_place(google_id, "Old Stepwell")], "",
        )):
            service.scan(False, "", "", maps=True, query="old stepwells")
            item, = service.snapshot("", 1, google_only=True)["items"]
            with self.assertRaisesRegex(ValueError, "site name and coordinates"):
                service.decide(item["id"], True, categories=["stepwells"])
            service.decide(item["id"], True, categories=["stepwells", "archaeological sites"],
                           save_link=True, label="  Stepwell to visit  ")
            service.scan(False, "", "", maps=True, query="old stepwells")
        self.assertEqual(service.snapshot("", 1, google_only=True)["items"], [])
        record, = json.loads(discovery.ALL_PLACES.read_text())
        self.assertEqual(set(record["categories"]), {"stepwells", "archaeological sites"})
        self.assertEqual(record["name"], "Stepwell to visit")
        self.assertEqual(record["google_place_id"], google_id)
        self.assertIn(f"query_place_id={google_id}", record["url"])
        self.assertIsNone(record["lat"])
        self.assertNotIn("Old Stepwell", Path(discovery.REVIEWED_FILE).read_text())
        result = service.edit_memberships(google_id, {"forts of india"}, {"stepwells"})
        self.assertEqual(set(result["categories"]), {"forts of india", "archaeological sites"})

    def test_openstreetmap_lookup_uses_the_matching_site_instead_of_a_nearer_different_name(self):
        def feature(osm_id, name, lat):
            return {"id": osm_id, "type": "node", "lat": lat, "lon": 77.0,
                    "tags": {"name": name, "amenity": "place_of_worship"}}

        data = {"elements": [feature(1, "Other Temple", 24.0), feature(2, "Sangameshwar Temple", 24.0003)]}
        response = io.BytesIO(json.dumps(data).encode())
        site = {"name": "Sangameshwar Temple (Old Temple)", "lat": 24.0, "lng": 77.0}
        with patch("discovery.urllib.request.urlopen", return_value=response):
            matched = discovery.find_osm_details(site)
        self.assertEqual(matched["url"], "https://www.openstreetmap.org/node/2")
        self.assertEqual(matched["point"], "24.0003, 77.0")

    def test_list_catalog_includes_empty_curated_lists(self):
        Path("google_lists/Buddhist sites outside India(1).csv").touch()
        merge_processed()
        catalog = json.loads(Path("processed/lists.json").read_text())
        self.assertEqual(catalog, ["buddhist sites outside india", "forts of india"])
        self.assertEqual(json.loads(discovery.ALL_PLACES.read_text()), [])

    def test_list_edits_persist_across_rebuilds_without_editing_imports(self):
        source = "external/osm forts.json"
        site = {"name": "Hill Fort", "lat": 24, "lng": 77, "place_id": "0x1:0x2"}
        self.write("processed/forts of india.json", [site])
        self.write(source, [{**site, "place_id": None, "ext_id": "Q123", "eras": ["ancient"]}])
        self.write("external/state protected monuments.json", [])
        Path("google_lists/islamic tombs in india.csv").touch()
        merge_processed()

        service = discovery.Discovery()
        with self.assertRaises(ValueError):
            service.edit_memberships("0x1:0x2", {"unknown list"}, set())
        self.assertFalse(Path(discovery.MEMBERSHIPS_FILE).exists())

        update = service.edit_memberships(
            "0x1:0x2", {"state protected monuments"}, {"forts of india", "osm forts"},
        )
        self.assertEqual(update, {"categories": ["state protected monuments"], "eras": ["ancient"]})
        # A second tab can add a different list without restoring a removed membership.
        service.edit_memberships("0x1:0x2", {"islamic tombs in india"}, set())
        with patch("discovery.merge_processed", wraps=merge_processed) as rebuild:
            service.edit_memberships("0x1:0x2", {"islamic tombs in india"}, {"forts of india"})
            rebuild.assert_not_called()
        merged, = merge_processed()
        self.assertEqual(set(merged["categories"]), {"state protected monuments", "islamic tombs in india"})
        self.assertEqual(merged["eras"], ["ancient", "late-medieval"])
        self.assertEqual(json.loads(Path("processed/forts of india.json").read_text()), [site])
        self.assertEqual(json.loads(Path(source).read_text())[0]["ext_id"], "Q123")

    def test_site_without_memberships_can_be_restored_and_stays_out_of_queue(self):
        Path("google_lists/stepwells.csv").touch()
        site = {"name": "Hill Stepwell", "lat": 24.14, "lng": 77.05, "ext_id": "only"}
        self.write("external/osm stepwells.json", [site])
        self.write("processed/stepwells.json", [site])
        merge_processed()
        service = discovery.Discovery()

        removed = service.edit_memberships("only", set(), {"osm stepwells", "stepwells"})
        self.assertEqual(removed["categories"], [])
        merged, = merge_processed()
        self.assertEqual(merged["ext_id"], "only")
        self.assertEqual(merged["categories"], [])
        service.scan(False, "", "")
        self.assertEqual(service.snapshot("stepwells", 1)["items"], [])
        self.assertEqual(service.edit_memberships("only", {"stepwells"}, set())["categories"], ["stepwells"])

    @staticmethod
    def write(path, records):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(records), encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
