import unittest

from browse_addresses import BoundaryIndex, recorded_address
from sources.osm import to_record


class BrowseAddressTests(unittest.TestCase):
    def test_openstreetmap_keeps_address_components_for_search(self):
        site = to_record({
            "type": "node", "id": 1, "lat": 24.0, "lon": 77.0,
            "tags": {
                "name": "Hill Temple", "addr:housenumber": "7", "addr:street": "Temple Lane",
                "addr:village": "Ashta", "addr:city": "Sehore", "addr:district": "Sehore",
                "addr:state": "Madhya Pradesh", "addr:postcode": "466116",
            },
        }, "Temple")
        self.assertEqual(recorded_address(site), "7 Temple Lane, Ashta, Sehore, Madhya Pradesh, 466116")

    def test_boundary_label_requires_the_site_to_be_in_the_polygon(self):
        index = BoundaryIndex()
        outer = [[0, 0], [3, 0], [3, 3], [0, 3], [0, 0]]
        hole = [[1, 1], [2, 1], [2, 2], [1, 2], [1, 1]]
        index.add({
            "bounds": [0, 0, 3, 3],
            "geometry": {"type": "Polygon", "coordinates": [outer, hole]},
        }, "Patan, Gujarat, India")
        self.assertEqual(index.find(2.5, 2.5), "Patan, Gujarat, India")
        self.assertEqual(index.find(1.5, 1.5), "")
        self.assertEqual(index.find(3.5, 3.5), "")
