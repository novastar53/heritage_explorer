import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import discovery
from convert import merge_processed
from discovery_rules import FAVOURITES, RULES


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
        categories = ["stepwells", "favourite stepwells", "archaeological sites"]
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
        favourite, = service.snapshot("favourite stepwells", 1)["items"]
        self.assertEqual(favourite["id"], item["id"])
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
                         RULES.keys() | FAVOURITES.keys())

    def test_list_catalog_includes_empty_curated_lists(self):
        Path("google_lists/Buddhist sites outside India(1).csv").touch()
        merge_processed()
        catalog = json.loads(Path("processed/lists.json").read_text())
        self.assertEqual(catalog, ["buddhist sites outside india", "forts of india"])
        self.assertEqual(json.loads(discovery.ALL_PLACES.read_text()), [])

    @staticmethod
    def write(path, records):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(records), encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
